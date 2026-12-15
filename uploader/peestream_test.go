package uploader

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPeeStreamUploadEndToEnd pins the PeeStream flow offline: upload-server
// lookup → multipart POST carrying the api_key (field + query) → embed link
// on the peeplayer.com view base. PeeStream speaks the DoodStream dialect and
// answers some endpoints with "status":"OK" instead of a number — the parser
// must accept both shapes.
func TestPeeStreamUploadEndToEnd(t *testing.T) {
	oldAPI, oldView, oldEnv := peeStreamAPIBase, peeStreamViewBase, os.Getenv("PEESTREAM_API_KEY")
	t.Cleanup(func() {
		peeStreamAPIBase, peeStreamViewBase = oldAPI, oldView
		os.Setenv("PEESTREAM_API_KEY", oldEnv)
	})
	os.Setenv("PEESTREAM_API_KEY", "unit-test-key")

	var gotQueryKey, gotFieldKey, gotReferer string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			if r.URL.Query().Get("key") != "unit-test-key" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"msg":"Invalid key","status":403}`))
				return
			}
			_, _ = w.Write([]byte(`{"msg":"OK","status":"OK","result":"` + "http://" + r.Host + `/upload/01?utok=x"}`))
		case strings.HasSuffix(r.URL.Path, "/upload/01"):
			gotQueryKey = r.URL.Query().Get("api_key")
			gotReferer = r.Header.Get("Referer")
			// multipart field read requires parsing; just record presence via length
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				gotFieldKey = r.FormValue("api_key")
			}
			// "status":"OK" (string) — the live PeeStream shape.
			_, _ = w.Write([]byte(`{"msg":"OK","status":"OK","files":[{"filecode":"AbCdEf123","filename":"sample.mp4","status":"OK","size":123}]}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	peeStreamAPIBase = upstream.URL + "/api"
	// The fake server hands back its own host as the upload node; the view
	// base stays the real one so the link-shape assertion is meaningful.
	t.Cleanup(func() {})
	_ = peeStreamViewBase

	dir := t.TempDir()
	p := filepath.Join(dir, "sample.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewPeeStreamUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if !strings.HasPrefix(link, "https://peeplayer.com/e/") || !strings.HasSuffix(link, "/e/AbCdEf123") {
		t.Errorf("link = %q, want https://peeplayer.com/e/AbCdEf123", link)
	}
	if gotQueryKey != "unit-test-key" || gotFieldKey != "unit-test-key" {
		t.Errorf("api_key must ride both the query (%q) and the multipart field (%q)", gotQueryKey, gotFieldKey)
	}
	if !strings.HasPrefix(gotReferer, "https://peeplayer.com") {
		t.Errorf("referer = %q, want the peeplayer.com base", gotReferer)
	}
}

// TestPeeStreamNoKeyFailsFast pins the unconfigured behaviour: no env key →
// a clear configuration error, no network call.
func TestPeeStreamNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("PEESTREAM_API_KEY")
	t.Cleanup(func() { os.Setenv("PEESTREAM_API_KEY", oldEnv) })
	os.Unsetenv("PEESTREAM_API_KEY")

	u := NewPeeStreamUploader()
	if u.keys.count() != 0 {
		t.Fatalf("expected empty key ring, got %d", u.keys.count())
	}
	_, err := u.Upload("whatever.mp4")
	if err == nil || !strings.Contains(err.Error(), "key not configured") {
		t.Errorf("err = %v, want a key-not-configured error", err)
	}
}
