package uploader

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestVidaraUploadEndToEnd pins the Vidara flow offline: /v1/upload/server
// lookup (api_key query param) → multipart POST carrying api_key → the
// response's filecode field IS the finished embed URL (verified live
// 2026-12-15: {"filecode":"https://vidara.to/e/9BSb2x6aUGAlC",...}).
func TestVidaraUploadEndToEnd(t *testing.T) {
	oldAPI, oldView, oldEnv := vidaraAPIBase, vidaraViewBase, os.Getenv("VIDARA_API_KEY")
	t.Cleanup(func() {
		vidaraAPIBase, vidaraViewBase = oldAPI, oldView
		os.Setenv("VIDARA_API_KEY", oldEnv)
	})
	os.Setenv("VIDARA_API_KEY", "unit-test-key")

	var gotFieldKey, gotReferer string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/v1/upload/server"):
			if r.URL.Query().Get("api_key") != "unit-test-key" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"msg":"Invalid api_key","status":403}`))
				return
			}
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":{"upload_server":"http://` + r.Host + `/api/upload"}}`))
		case strings.HasSuffix(r.URL.Path, "/api/upload"):
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				gotFieldKey = r.FormValue("api_key")
			}
			gotReferer = r.Header.Get("Referer")
			_, _ = w.Write([]byte(`{"filecode":"https://vidara.to/e/9BSb2x6aUGAlC","video_id":7044332,"title":"sample","quota":{"enabled":true,"remaining_today":399,"limit_basis":"new_account"}}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	vidaraAPIBase = upstream.URL + "/v1"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewVidaraUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://vidara.to/e/9BSb2x6aUGAlC" {
		t.Fatalf("embed link = %q, want the server-provided vidara.to/e URL", link)
	}
	if gotFieldKey != "unit-test-key" {
		t.Fatalf("upload node did not receive api_key field, got %q", gotFieldKey)
	}
	if !strings.Contains(gotReferer, "vidara") {
		t.Fatalf("Referer = %q, want a vidara referer", gotReferer)
	}
}

// TestVidaraRejectionSurfacesError: a rejection (no filecode, error message
// present) must come back as an error, not an empty link.
func TestVidaraRejectionSurfacesError(t *testing.T) {
	oldAPI, oldEnv := vidaraAPIBase, os.Getenv("VIDARA_API_KEY")
	t.Cleanup(func() {
		vidaraAPIBase = oldAPI
		os.Setenv("VIDARA_API_KEY", oldEnv)
	})
	os.Setenv("VIDARA_API_KEY", "unit-test-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/v1/upload/server") {
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":{"upload_server":"http://` + r.Host + `/api/upload"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"error":"daily upload quota reached"}`))
	}))
	defer upstream.Close()
	vidaraAPIBase = upstream.URL + "/v1"

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewVidaraUploader()
	if _, err := u.Upload(p); err == nil || !strings.Contains(err.Error(), "quota") {
		t.Fatalf("expected quota rejection error, got %v", err)
	}
}

// TestVidaraNoKeyFailsFast: no env key → immediate, non-retried error.
func TestVidaraNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("VIDARA_API_KEY")
	t.Cleanup(func() { os.Setenv("VIDARA_API_KEY", oldEnv) })
	os.Unsetenv("VIDARA_API_KEY")

	u := NewVidaraUploader()
	_, err := u.Upload(filepath.Join(t.TempDir(), "x.mp4"))
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not-configured error, got %v", err)
	}
}
