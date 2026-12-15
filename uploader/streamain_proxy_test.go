package uploader

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestStreamainProxiedUploadEndToEnd pins the datacenter-IP guest-block fix:
// with the relay configured, the chunk POST goes to <relay>/upload with the
// Streamain session cookies attached explicitly (the cookie jar is keyed by
// host and would otherwise send the relay's request bare — the 419 "CSRF
// token mismatch" class), while the page/CSRF fetch stays direct.
//
// The fake relay only accepts /<key>/upload and asserts the forwarded request
// carries the cookie + CSRF headers; the fake Streamain responds like the live
// service (2026-12-15 verified through the real streamain-proxy Worker: a
// guest chunk POST from Cloudflare egress returns file_link, while the same
// request from the runners' datacenter IPs got 403 "Guest uploads are blocked
// for this address").
func TestStreamainProxiedUploadEndToEnd(t *testing.T) {
	// Fake Streamain: serves /en with a csrf meta + session cookie, and
	// /upload which 403s any request WITHOUT a session cookie (so a bare
	// relayed POST is rejected exactly like the real host does).
	upstreamHits := map[string]int{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/en":
			upstreamHits["page"]++
			http.SetCookie(w, &http.Cookie{Name: "playbob_user_session", Value: "sess-123", Path: "/"})
			_, _ = w.Write([]byte(`<html><meta name="csrf-token" content="csrf-token-value"></html>`))
		case r.URL.Path == "/upload":
			upstreamHits["upload"]++
			if r.Header.Get("Cookie") == "" {
				w.WriteHeader(http.StatusTooManyRequests) // not 403: a 403 here would look like a real block
				_, _ = w.Write([]byte(`{"type":"error","message":"no session"}`))
				return
			}
			if r.Header.Get("X-CSRF-TOKEN") != "csrf-token-value" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"type":"error","message":"csrf mismatch"}`))
				return
			}
			_, _ = w.Write([]byte(`{"type":"success","file_link":"https://streamain.com/abc/watch"}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()

	// Fake relay: only /<key>/upload; forwards with the client's headers.
	relayHits := map[string]int{}
	relayKey := "test-relay-key"
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/"+relayKey+"/upload" {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		relayHits["upload"]++
		// Forward verbatim like the Worker does.
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, upstream.URL+"/upload", r.Body)
		for k, vs := range r.Header {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(body)
	}))

	oldBase, oldUpload, oldProxy := streamainBaseURL, streamainUploadURL, streamainProxyBase
	t.Cleanup(func() { streamainBaseURL, streamainUploadURL, streamainProxyBase = oldBase, oldUpload, oldProxy })
	streamainBaseURL = upstream.URL
	streamainPagePath = "/en"
	streamainUploadURL = upstream.URL + "/upload"
	streamainProxyBase = relay.URL + "/" + relayKey

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "sample.mp4")
	if err := os.WriteFile(videoPath, []byte("fake video bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewStreamainUploader()
	link, err := u.Upload(videoPath)
	if err != nil {
		t.Fatalf("proxied upload failed: %v", err)
	}
	if link != "https://streamain.com/abc/watch" {
		t.Errorf("link = %q, want the fake streamain link", link)
	}
	if relayHits["upload"] != 1 {
		t.Errorf("relay saw %d upload POST(s), want 1", relayHits["upload"])
	}
	if upstreamHits["upload"] != 1 {
		t.Errorf("upstream saw %d upload POST(s), want 1 (relay must forward)", upstreamHits["upload"])
	}
	if upstreamHits["page"] != 1 {
		t.Errorf("page/CSRF fetches = %d, want 1 direct (CSRF stays un-relayed)", upstreamHits["page"])
	}
}

// TestStreamainWithoutProxyStillDirect guards the default path: no proxy
// configured → the chunk POST targets streamain.com/upload directly and no
// explicit Cookie header is needed (the jar handles it).
func TestStreamainWithoutProxyStillDirect(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/en" {
			http.SetCookie(w, &http.Cookie{Name: "playbob_user_session", Value: "sess-1", Path: "/"})
			_, _ = w.Write([]byte(`<html><meta name="csrf-token" content="t"></html>`))
			return
		}
		_, _ = w.Write([]byte(`{"type":"success","file_link":"direct-link"}`))
	}))
	defer upstream.Close()

	oldBase, oldUpload, oldProxy := streamainBaseURL, streamainUploadURL, streamainProxyBase
	t.Cleanup(func() { streamainBaseURL, streamainUploadURL, streamainProxyBase = oldBase, oldUpload, oldProxy })
	streamainBaseURL = upstream.URL
	streamainUploadURL = upstream.URL + "/upload"
	streamainProxyBase = ""

	tmpDir := t.TempDir()
	videoPath := filepath.Join(tmpDir, "sample.mp4")
	if err := os.WriteFile(videoPath, []byte("fake video bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewStreamainUploader()
	link, err := u.Upload(videoPath)
	if err != nil {
		t.Fatalf("direct upload failed: %v", err)
	}
	if link != "direct-link" {
		t.Errorf("link = %q", link)
	}
	if _, err := url.Parse(streamainUploadURL); err != nil {
		t.Errorf("upload target url invalid: %v", err)
	}
	_ = fmt.Sprint
	_ = time.Now
}
