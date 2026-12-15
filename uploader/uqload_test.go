package uploader

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestUqloadUploadEndToEnd pins the Uqload flow offline: /api/upload/server
// (key query param) → multipart POST carrying key + file_adult → embed link
// on uqload.vc/embed-<code>.html. Verified live 2026-12-15 with a real
// 20-second upload.
func TestUqloadUploadEndToEnd(t *testing.T) {
	oldAPI, oldView, oldEnv := uqloadAPIBase, uqloadViewBase, os.Getenv("UQLOAD_API_KEY")
	t.Cleanup(func() {
		uqloadAPIBase, uqloadViewBase = oldAPI, oldView
		os.Setenv("UQLOAD_API_KEY", oldEnv)
	})
	os.Setenv("UQLOAD_API_KEY", "unit-test-key")

	var gotFieldKey, gotAdult, gotReferer string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			if r.URL.Query().Get("key") != "unit-test-key" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"msg":"Invalid key","status":403}`))
				return
			}
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `/upload/02"}`))
		case strings.HasSuffix(r.URL.Path, "/upload/02"):
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				gotFieldKey = r.FormValue("key")
				gotAdult = r.FormValue("file_adult")
			}
			gotReferer = r.Header.Get("Referer")
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"files":[{"filecode":"7nq5iv71pob4","filename":"sample.mp4","status":"OK"}]}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	uqloadAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewUqloadUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://uqload.vc/embed-7nq5iv71pob4.html" {
		t.Fatalf("embed link = %q, want uqload.vc/embed-<code>.html", link)
	}
	if gotFieldKey != "unit-test-key" {
		t.Fatalf("upload node did not receive key field, got %q", gotFieldKey)
	}
	if gotAdult != "1" {
		t.Fatalf("file_adult field = %q, want 1 (adult flag)", gotAdult)
	}
	if !strings.Contains(gotReferer, "uqload") {
		t.Fatalf("Referer = %q, want a uqload referer", gotReferer)
	}
}

// TestUqloadTooShortIsPerFile pins the live-observed rejection shape: the
// server returns files[].status = "0:0:0:video is too short" (a STRING that
// would break the shared doodStreamInt decoder) with no filecode. The error
// must be classified as a per-file rejection — no retry churn.
func TestUqloadTooShortIsPerFile(t *testing.T) {
	oldAPI, oldEnv := uqloadAPIBase, os.Getenv("UQLOAD_API_KEY")
	t.Cleanup(func() {
		uqloadAPIBase = oldAPI
		os.Setenv("UQLOAD_API_KEY", oldEnv)
	})
	os.Setenv("UQLOAD_API_KEY", "unit-test-key")

	attempts := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/api/upload/server") {
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `/upload/02"}`))
			return
		}
		attempts++
		_, _ = w.Write([]byte(`{"msg":"OK","status":200,"files":[{"filecode":"","filename":"sample.mp4","status":"0:0:0:video is too short"}]}`))
	}))
	defer upstream.Close()
	uqloadAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewUqloadUploader()
	_, err := u.Upload(p)
	if err == nil || !strings.Contains(err.Error(), "too short") {
		t.Fatalf("expected too-short rejection, got %v", err)
	}
	if attempts != 1 {
		t.Fatalf("per-file rejection retried %d times, want exactly 1 attempt", attempts)
	}
}

// TestUqloadNoKeyFailsFast: no env key → immediate, non-retried error.
func TestUqloadNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("UQLOAD_API_KEY")
	t.Cleanup(func() { os.Setenv("UQLOAD_API_KEY", oldEnv) })
	os.Unsetenv("UQLOAD_API_KEY")

	u := NewUqloadUploader()
	_, err := u.Upload(filepath.Join(t.TempDir(), "x.mp4"))
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not-configured error, got %v", err)
	}
}
