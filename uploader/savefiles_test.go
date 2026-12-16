package uploader

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSaveFilesUploadEndToEnd pins the verified live flow (2026-12-16):
// /api/upload/server returns a bare node URL, the multipart POST carries
// key + file_public + file_adult, the response carries a top-level files[]
// array, and the link is savefiles.com/e/<code>.
func TestSaveFilesUploadEndToEnd(t *testing.T) {
	oldBase, oldEnv := saveFilesAPIBase, os.Getenv("SAVEFILES_API_KEY")
	t.Cleanup(func() { saveFilesAPIBase = oldBase; os.Setenv("SAVEFILES_API_KEY", oldEnv) })
	os.Setenv("SAVEFILES_API_KEY", "unit-test-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			if r.URL.Query().Get("key") != "unit-test-key" {
				_, _ = w.Write([]byte(`{"msg":"Invalid key","status":400}`))
				return
			}
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `/upload/01"}`))
		case strings.HasSuffix(r.URL.Path, "/upload/01"):
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				if got := r.FormValue("key"); got != "unit-test-key" {
					t.Errorf("key = %q, want unit-test-key", got)
				}
				if got := r.FormValue("file_public"); got != "1" {
					t.Errorf("file_public = %q, want 1", got)
				}
				if got := r.FormValue("file_adult"); got != "1" {
					t.Errorf("file_adult = %q, want 1", got)
				}
			}
			// Verified live shape: files[] at the top level, status "OK".
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"files":[{"filecode":"sf12ab3cd","filename":"x.mp4","status":"OK"}]}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	saveFilesAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "master.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewSaveFilesUploader("")
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://savefiles.com/e/sf12ab3cd" {
		t.Fatalf("link = %q, want savefiles.com/e/<code>", link)
	}
}

// TestSaveFilesShortVideoRejected pins the tolerant decode of SaveFiles'
// per-file rejection: an empty filecode with the string status
// "0:0:0:video is too short" must surface that reason, not a decode error.
func TestSaveFilesShortVideoRejected(t *testing.T) {
	oldBase, oldEnv := saveFilesAPIBase, os.Getenv("SAVEFILES_API_KEY")
	t.Cleanup(func() { saveFilesAPIBase = oldBase; os.Setenv("SAVEFILES_API_KEY", oldEnv) })
	os.Setenv("SAVEFILES_API_KEY", "unit-test-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `/upload/01"}`))
		case strings.HasSuffix(r.URL.Path, "/upload/01"):
			// Observed live 2026-12-16 on a 60 s clip.
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"files":[{"filecode":"","filename":"x.mp4","status":"0:0:0:video is too short"}]}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	saveFilesAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "short.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewSaveFilesUploader("")
	_, err := u.Upload(p)
	if err == nil || !strings.Contains(err.Error(), "video is too short") {
		t.Fatalf("expected video-too-short rejection, got %v", err)
	}
}

// TestSaveFilesNoKeyFailsFast: no env key → immediate, non-retried error.
func TestSaveFilesNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("SAVEFILES_API_KEY")
	t.Cleanup(func() { os.Setenv("SAVEFILES_API_KEY", oldEnv) })
	os.Unsetenv("SAVEFILES_API_KEY")

	u := NewSaveFilesUploader("")
	_, err := u.Upload(filepath.Join(t.TempDir(), "x.mp4"))
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not-configured error, got %v", err)
	}
}
