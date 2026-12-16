package uploader

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestAsiaStreamDirectUploadEndToEnd pins the verified direct flow:
// POST /api/upload (api_key + file) → result[].url embed link on
// streamasia.live. Verified live 2026-12-15 with a real upload.
func TestAsiaStreamDirectUploadEndToEnd(t *testing.T) {
	oldAPI, oldEnv := asiaStreamAPIBase, os.Getenv("ASIASTREAM_API_KEY")
	t.Cleanup(func() {
		asiaStreamAPIBase = oldAPI
		os.Setenv("ASIASTREAM_API_KEY", oldEnv)
	})
	os.Setenv("ASIASTREAM_API_KEY", "unit-test-key")

	var gotFieldKey, gotReferer string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/api/upload") {
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				gotFieldKey = r.FormValue("api_key")
			}
			gotReferer = r.Header.Get("Referer")
			_, _ = w.Write([]byte(`{"status":200,"msg":"OK","result":[{"filecode":"vid_7c6fyktu","fn":"sample.mp4","status":"200","url":"https://streamasia.live/e/vid_7c6fyktu"}]}`))
			return
		}
		http.Error(w, "unexpected path", http.StatusNotFound)
	}))
	defer upstream.Close()
	asiaStreamAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewAsiaStreamUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://streamasia.live/e/vid_7c6fyktu" {
		t.Fatalf("embed link = %q, want the server-provided streamasia.live/e URL", link)
	}
	if gotFieldKey != "unit-test-key" {
		t.Fatalf("upload endpoint did not receive api_key field, got %q", gotFieldKey)
	}
	if !strings.Contains(gotReferer, "asiastreampro") {
		t.Fatalf("Referer = %q, want an asiastreampro referer", gotReferer)
	}
}

// TestAsiaStreamChunkedFlow pins the chunked path (ASIASTREAM_CHUNKS>1):
// X-API-Key header on chunk POSTs, videoId/chunkIndex/totalChunks fields,
// then the finalize round-trip. Both endpoints verified live 2026-12-15.
func TestAsiaStreamChunkedFlow(t *testing.T) {
	oldAPI, oldEnv, oldChunks := asiaStreamAPIBase, os.Getenv("ASIASTREAM_API_KEY"), os.Getenv("ASIASTREAM_CHUNKS")
	t.Cleanup(func() {
		asiaStreamAPIBase = oldAPI
		os.Setenv("ASIASTREAM_API_KEY", oldEnv)
		os.Setenv("ASIASTREAM_CHUNKS", oldChunks)
	})
	os.Setenv("ASIASTREAM_API_KEY", "unit-test-key")
	os.Setenv("ASIASTREAM_CHUNKS", "2")

	chunks := map[int]bool{}
	var gotAPIKeyHeader string
	var finBody map[string]interface{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/transcode/upload-chunk"):
			gotAPIKeyHeader = r.Header.Get("X-API-Key")
			if err := r.ParseMultipartForm(16 << 20); err == nil {
				idx := 0
				fmt.Sscanf(r.FormValue("chunkIndex"), "%d", &idx)
				chunks[idx] = true
				if r.FormValue("videoId") == "" {
					t.Errorf("chunk %d missing videoId", idx)
				}
				if r.FormValue("totalChunks") != "2" {
					t.Errorf("chunk %d totalChunks = %q, want 2", idx, r.FormValue("totalChunks"))
				}
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"success":true,"chunkIndex":%d,"received":%d,"totalChunks":2}`, idxCount(chunks), len(chunks))))
		case strings.HasSuffix(r.URL.Path, "/api/transcode/upload-finalize"):
			if err := json.NewDecoder(r.Body).Decode(&finBody); err != nil {
				t.Errorf("finalize body: %v", err)
			}
			if finBody["totalChunks"] != float64(2) {
				t.Errorf("finalize totalChunks = %v, want 2", finBody["totalChunks"])
			}
			_, _ = w.Write([]byte(`{"success":true,"videoId":"vid_unit123","title":"x","sizeBytes":100,"status":"processing"}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	asiaStreamAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	// 16 KB → exactly 2 chunks of 8 KB; chunk size is 8 MB in production,
	// shrunk here for the test.
	oldChunkSize := asiaStreamChunkSize
	asiaStreamChunkSize = 8 << 10
	t.Cleanup(func() { asiaStreamChunkSize = oldChunkSize })

	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, make([]byte, 16<<10), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewAsiaStreamUploader()
	if u.chunks != 2 {
		t.Fatalf("chunks = %d, want 2 from ASIASTREAM_CHUNKS", u.chunks)
	}
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if len(chunks) != 2 {
		t.Fatalf("server received %d chunks, want 2", len(chunks))
	}
	if gotAPIKeyHeader != "unit-test-key" {
		t.Fatalf("chunk POSTs did not carry X-API-Key, got %q", gotAPIKeyHeader)
	}
	if link != "https://streamasia.live/e/"+finBody["videoId"].(string) {
		t.Fatalf("embed link = %q, want streamasia.live/e/<videoId>", link)
	}
}

func idxCount(m map[int]bool) int { return len(m) }

// TestAsiaStreamChunkFallbackToDirect: when the chunk endpoint fails, the
// uploader must fall back to the direct POST instead of failing the file.
func TestAsiaStreamChunkFallbackToDirect(t *testing.T) {
	oldAPI, oldEnv, oldChunks := asiaStreamAPIBase, os.Getenv("ASIASTREAM_API_KEY"), os.Getenv("ASIASTREAM_CHUNKS")
	t.Cleanup(func() {
		asiaStreamAPIBase = oldAPI
		os.Setenv("ASIASTREAM_API_KEY", oldEnv)
		os.Setenv("ASIASTREAM_CHUNKS", oldChunks)
	})
	os.Setenv("ASIASTREAM_API_KEY", "unit-test-key")
	os.Setenv("ASIASTREAM_CHUNKS", "2")

	oldChunkSize := asiaStreamChunkSize
	asiaStreamChunkSize = 8 << 10
	t.Cleanup(func() { asiaStreamChunkSize = oldChunkSize })

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/transcode/upload-chunk"):
			http.Error(w, `{"success":false,"error":"waf"}`, http.StatusForbidden)
		case strings.HasSuffix(r.URL.Path, "/api/upload"):
			_, _ = w.Write([]byte(`{"status":200,"msg":"OK","result":[{"filecode":"vid_direct1","url":"https://streamasia.live/e/vid_direct1"}]}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	asiaStreamAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, make([]byte, 16<<10), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewAsiaStreamUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("chunk failure should fall back to direct upload, got %v", err)
	}
	if link != "https://streamasia.live/e/vid_direct1" {
		t.Fatalf("embed link = %q, want the direct-path URL", link)
	}
}

// TestAsiaStreamNoKeyFailsFast: no env key → immediate, non-retried error.
func TestAsiaStreamNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("ASIASTREAM_API_KEY")
	t.Cleanup(func() { os.Setenv("ASIASTREAM_API_KEY", oldEnv) })
	os.Unsetenv("ASIASTREAM_API_KEY")

	u := NewAsiaStreamUploader()
	_, err := u.Upload(filepath.Join(t.TempDir(), "x.mp4"))
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not-configured error, got %v", err)
	}
}

func TestAsiaStreamQuotaErrorIsNotReportedAsAllKeysExhausted(t *testing.T) {
	oldAPI, oldEnv, oldChunks := asiaStreamAPIBase, os.Getenv("ASIASTREAM_API_KEY"), os.Getenv("ASIASTREAM_CHUNKS")
	t.Cleanup(func() {
		asiaStreamAPIBase = oldAPI
		os.Setenv("ASIASTREAM_API_KEY", oldEnv)
		os.Setenv("ASIASTREAM_CHUNKS", oldChunks)
	})
	os.Setenv("ASIASTREAM_API_KEY", "unit-test-key")
	os.Setenv("ASIASTREAM_CHUNKS", "1")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":200,"msg":"You have reached the upload limit","result":[]}`))
	}))
	defer upstream.Close()
	asiaStreamAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}
	u := NewAsiaStreamUploader()
	_, err := u.Upload(p)
	if err == nil {
		t.Fatal("expected quota rejection")
	}
	if strings.Contains(strings.ToLower(err.Error()), "all keys exhausted") {
		t.Fatalf("valid key hitting quota must not report all keys exhausted: %v", err)
	}
	if !strings.Contains(err.Error(), "upload limit") {
		t.Fatalf("error should preserve provider wording, got: %v", err)
	}
}

func TestAsiaStreamRateLimitIsRetriedPerChunkNotAsQuota(t *testing.T) {
	oldAPI, oldEnv, oldChunks, oldSize, oldWait := asiaStreamAPIBase, os.Getenv("ASIASTREAM_API_KEY"), os.Getenv("ASIASTREAM_CHUNKS"), asiaStreamChunkSize, asiaStreamWait
	t.Cleanup(func() {
		asiaStreamAPIBase = oldAPI
		os.Setenv("ASIASTREAM_API_KEY", oldEnv)
		os.Setenv("ASIASTREAM_CHUNKS", oldChunks)
		asiaStreamChunkSize = oldSize
		asiaStreamWait = oldWait
	})
	os.Setenv("ASIASTREAM_API_KEY", "unit-test-key")
	os.Setenv("ASIASTREAM_CHUNKS", "2")
	asiaStreamChunkSize = 4
	asiaStreamWait = func(time.Duration) {}

	attempts := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/api/transcode/upload-chunk") {
			attempts++
			if attempts == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"type":"error","message":"rate limit reached"}`))
				return
			}
			w.Header().Set("X-Asia-Upload-Node", "eu1.asiastreampro.com")
			_, _ = w.Write([]byte(`{"success":true,"chunkIndex":0}`))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/api/transcode/upload-finalize") {
			_, _ = w.Write([]byte(`{"success":true,"videoId":"vid_x","status":"processing"}`))
			return
		}
		http.Error(w, "unexpected", http.StatusNotFound)
	}))
	defer upstream.Close()
	asiaStreamAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "chunked.mp4")
	if err := os.WriteFile(p, []byte("0123456789abcdef"), 0o644); err != nil {
		t.Fatal(err)
	}
	u := NewAsiaStreamUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("transient per-chunk rate limit should be retried: %v", err)
	}
	if link == "" {
		t.Fatal("expected a link after successful chunk retry")
	}
	if attempts < 2 {
		t.Fatalf("expected the rate-limited chunk to be retried, attempts=%d", attempts)
	}
}
