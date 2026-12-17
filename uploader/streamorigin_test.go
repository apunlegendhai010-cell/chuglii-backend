package uploader

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestStreamOriginUploadEndToEnd pins the Stream Origin flow offline:
// Bearer-authenticated /upload/server lookup → multipart POST to the one-use
// upload URL (no key in the body — the URL carries the token) → embed link on
// the embedorigin.cc view base. Mirrors the shapes verified live 2026-12-17.
func TestStreamOriginUploadEndToEnd(t *testing.T) {
	oldAPI, oldView, oldEnv := streamOriginAPIBase, streamOriginViewBase, os.Getenv("STREAMORIGIN_API_KEY")
	t.Cleanup(func() {
		streamOriginAPIBase, streamOriginViewBase = oldAPI, oldView
		os.Setenv("STREAMORIGIN_API_KEY", oldEnv)
	})
	os.Setenv("STREAMORIGIN_API_KEY", "unit-test-key")

	var gotAuth, gotTitle, gotReferer string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			gotAuth = r.Header.Get("Authorization")
			if gotAuth != "Bearer unit-test-key" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK) // API answers 200 with body status
				_, _ = w.Write([]byte(`{"msg":"Wrong auth","status":403}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"msg":"OK","server_time":"2026-12-17 06:00:00","status":200,"result":"http://` + r.Host + `/upload/01?token=Zx8kT2","upload_token":"Zx8kT2","node_id":"node-01","expires_at":"2026-12-17 07:00:00"}`))
		case strings.HasSuffix(r.URL.Path, "/upload/01"):
			gotReferer = r.Header.Get("Referer")
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				gotTitle = r.FormValue("file_title")
			}
			// The upload endpoint uses real HTTP codes; success shape:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"files":[{"filecode":"ahybzmnjba81","filename":"sample.mp4","status":"OK"}]}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	streamOriginAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake mp4 bytes for unit test"), 0o644); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	u := NewStreamOriginUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("Upload: %v", err)
	}
	if link != streamOriginViewBase+"/e/ahybzmnjba81" {
		t.Fatalf("unexpected link %q", link)
	}
	if gotAuth != "Bearer unit-test-key" {
		t.Fatalf("upload/server must use Authorization: Bearer, got %q", gotAuth)
	}
	if !strings.HasPrefix(gotTitle, "sample") {
		t.Fatalf("file_title must default to the file stem, got %q", gotTitle)
	}
	if gotReferer == "" {
		t.Fatalf("upload POST must carry a Referer")
	}
}

// TestStreamOriginErrorClasses pins the documented error classes: 403
// "Wrong auth" rotates the key ring, 400 "Daily upload limit reached" is
// retryable later, and the upload endpoint's { message: ... } failure shape
// surfaces as an error (never as a fake success).
func TestStreamOriginErrorClasses(t *testing.T) {
	oldAPI, oldView, oldEnv := streamOriginAPIBase, streamOriginViewBase, os.Getenv("STREAMORIGIN_API_KEY")
	t.Cleanup(func() {
		streamOriginAPIBase, streamOriginViewBase = oldAPI, oldView
		os.Setenv("STREAMORIGIN_API_KEY", oldEnv)
	})

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake mp4 bytes for unit test"), 0o644); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	t.Run("wrong auth is classified", func(t *testing.T) {
		os.Setenv("STREAMORIGIN_API_KEY", "unit-test-key")
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"msg":"Wrong auth","status":403}`))
		}))
		defer upstream.Close()
		streamOriginAPIBase = upstream.URL + "/api"
		u := NewStreamOriginUploader()
		_, err := u.Upload(p)
		if err == nil {
			t.Fatalf("expected error")
		}
		if !isStreamOriginAuthError(err) {
			t.Fatalf("Wrong auth must be classified as an auth error, got: %v", err)
		}
	})

	t.Run("daily limit is classified", func(t *testing.T) {
		os.Setenv("STREAMORIGIN_API_KEY", "unit-test-key")
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/api/upload/server") {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `/upload/01?token=t"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest) // real HTTP code on the upload endpoint
			_, _ = w.Write([]byte(`{"message":"Daily upload limit reached"}`))
		}))
		defer upstream.Close()
		streamOriginAPIBase = upstream.URL + "/api"
		u := NewStreamOriginUploader()
		_, err := u.Upload(p)
		if err == nil {
			t.Fatalf("expected error")
		}
		if !isStreamOriginDailyLimit(err) {
			t.Fatalf("daily limit must be classified, got: %v", err)
		}
	})

	t.Run("no key configured", func(t *testing.T) {
		os.Setenv("STREAMORIGIN_API_KEY", "")
		u := NewStreamOriginUploader()
		if _, err := u.Upload(p); err == nil || !strings.Contains(err.Error(), "not configured") {
			t.Fatalf("expected not-configured error, got: %v", err)
		}
	})
}
