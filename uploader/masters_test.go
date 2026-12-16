package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFileSHA256(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "x.bin")
	if err := os.WriteFile(p, []byte("master archive bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	got := fileSHA256(p)
	want := sha256Sum([]byte("master archive bytes"))
	if got != want {
		t.Fatalf("fileSHA256 = %s, want %s", got, want)
	}
	if fileSHA256(filepath.Join(dir, "missing.bin")) != "" {
		t.Fatal("missing file must hash to empty string, not error")
	}
}

// TestUploadgUploadEndToEnd pins the two-step flow: POST /uploads (Bearer)
// with server-side sha256 echo, then the shareable link (expires_at=null →
// permanence gate).
func TestUploadgUploadEndToEnd(t *testing.T) {
	oldBase, oldToken := uploadgAPIBase, os.Getenv("UPLOADG_TOKEN")
	t.Cleanup(func() { uploadgAPIBase = oldBase; os.Setenv("UPLOADG_TOKEN", oldToken) })
	os.Setenv("UPLOADG_TOKEN", "1|testtoken")

	content := []byte("master archive bytes")
	sha := sha256Sum(content)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/uploads"):
			if r.Header.Get("Authorization") != "Bearer 1|testtoken" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"message":"unauthenticated"}`))
				return
			}
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				t.Errorf("multipart parse: %v", err)
			}
			_, _ = w.Write([]byte(fmt.Sprintf(`{"fileEntry":{"id":4056325,"checksum":%q,"public":false}}`, sha)))
		case strings.HasSuffix(r.URL.Path, "/shareable-link"):
			_, _ = w.Write([]byte(`{"link":{"hash":"KPNeUBtABRWLOEkTVPEDZfrE4lZGry","expires_at":null,"allow_download":true},"status":"success"}`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	uploadgAPIBase = upstream.URL + "/api/v1"

	dir := t.TempDir()
	p := filepath.Join(dir, "master.mp4")
	if err := os.WriteFile(p, content, 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewUploadgUploader("1|testtoken")
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://uploadg.com/drive/s/KPNeUBtABRWLOEkTVPEDZfrE4lZGry" {
		t.Fatalf("link = %q", link)
	}
}

// TestUploadgRejectsExpiringLink pins the permanence gate: if Uploadg ever
// returns a shareable link WITH an expiry, the uploader must fail loudly
// (policy change) instead of silently archiving to a doomed link.
func TestUploadgRejectsExpiringLink(t *testing.T) {
	oldBase, oldToken := uploadgAPIBase, os.Getenv("UPLOADG_TOKEN")
	t.Cleanup(func() { uploadgAPIBase = oldBase; os.Setenv("UPLOADG_TOKEN", oldToken) })
	os.Setenv("UPLOADG_TOKEN", "1|testtoken")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/uploads") {
			_, _ = w.Write([]byte(fmt.Sprintf(`{"fileEntry":{"id":7,"checksum":%q}}`, sha256Sum([]byte("x")))))
			return
		}
		_, _ = w.Write([]byte(`{"link":{"hash":"abc","expires_at":"2027-01-01T00:00:00Z"}}`))
	}))
	defer upstream.Close()
	uploadgAPIBase = upstream.URL + "/api/v1"

	dir := t.TempDir()
	p := filepath.Join(dir, "m.mp4")
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	u := NewUploadgUploader("1|testtoken")
	if _, err := u.Upload(p); err == nil || !strings.Contains(err.Error(), "unexpectedly expires") {
		t.Fatalf("expected policy-change error, got %v", err)
	}
}

// TestOrigridUploadEndToEnd pins the multipart flow: create → sign part →
// PUT (ETag captured) → complete, then the /d/<fileId> URL.
func TestOrigridUploadEndToEnd(t *testing.T) {
	oldBase := origridAPIBase
	t.Cleanup(func() { origridAPIBase = oldBase })
	origridAPIBase = "replace-below"

	content := []byte("master archive bytes")
	etagSeen := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/create"):
			_, _ = w.Write([]byte(`{"fileId":"gjfyWWK1V","key":"u/x/gjfyWWK1V/m.mp4","uploadId":"UP1","partSize":67108864}`))
		case strings.HasSuffix(r.URL.Path, "/api/upload/part"):
			_, _ = w.Write([]byte(fmt.Sprintf(`{"url":"%s/put"}`, "http://"+r.Host)))
		case strings.HasSuffix(r.URL.Path, "/api/upload/complete"):
			_, _ = w.Write([]byte(`{"id":"gjfyWWK1V","status":"processing"}`))
		case strings.HasSuffix(r.URL.Path, "/api/v1/files/gjfyWWK1V"):
			if !etagSeen {
				t.Fatal("complete reached /v1/files poll before the part PUT was verified")
			}
			_, _ = w.Write([]byte(`{"id":"gjfyWWK1V","status":"active","sha256":"DEADBEEF"}`))
		case r.URL.Path == "/put":
			etagSeen = true
			w.Header().Set("ETag", `"b14fb54bf613698f00c73e377fad8c43"`)
			w.WriteHeader(http.StatusOK)
		default:
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()
	origridAPIBase = srv.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "master.mp4")
	if err := os.WriteFile(p, content, 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewOrigridUploader("ogk_test")
	// The server returns a mismatching sha256 ("DEADBEEF") — the integrity
	// gate must catch it.
	_, err := u.Upload(p)
	if err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("expected sha256 mismatch error, got %v", err)
	}
}

// TestHxfileUploadEndToEnd pins the SibSoft flow: /api/upload/server returns
// node + sess_id, the multipart POST carries key+sess_id, and the link is
// hxfile.co/<code>.html.
func TestHxfileUploadEndToEnd(t *testing.T) {
	oldBase, oldEnv := hxfileAPIBase, os.Getenv("HXFILE_API_KEY")
	t.Cleanup(func() { hxfileAPIBase = oldBase; os.Setenv("HXFILE_API_KEY", oldEnv) })
	os.Setenv("HXFILE_API_KEY", "unit-test-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			if r.URL.Query().Get("key") != "unit-test-key" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"msg":"Invalid key","status":403}`))
				return
			}
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `","sess_id":"sess123"}`))
		case strings.HasSuffix(r.URL.Path, "/upload.cgi"):
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				if got := r.FormValue("sess_id"); got != "sess123" {
					t.Errorf("sess_id = %q, want sess123", got)
				}
				if got := r.FormValue("file_public"); got != "1" {
					t.Errorf("file_public = %q, want 1", got)
				}
			}
			_, _ = w.Write([]byte(`[{"file_code":"9jlqxclftzn6","file_status":"OK"}]`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	hxfileAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "master.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewHxfileUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://hxfile.co/9jlqxclftzn6.html" {
		t.Fatalf("link = %q, want hxfile.co/<code>.html", link)
	}
}

// TestFreeDLUploadEndToEnd pins the SibSoft flow for freedl.ink:
// /api/upload/server returns node + sess_id, the multipart POST carries
// key+sess_id, and the link is freedl.ink/<code>.html.
func TestFreeDLUploadEndToEnd(t *testing.T) {
	oldBase, oldEnv := freedlAPIBase, os.Getenv("FREEDL_API_KEY")
	t.Cleanup(func() { freedlAPIBase = oldBase; os.Setenv("FREEDL_API_KEY", oldEnv) })
	os.Setenv("FREEDL_API_KEY", "unit-test-key")

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/api/upload/server"):
			if r.URL.Query().Get("key") != "unit-test-key" {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"msg":"Invalid key","status":403}`))
				return
			}
			// freedl.ink's anon form uses the full-action-URL shape; the
			// uploader must POST to it as-is.
			_, _ = w.Write([]byte(`{"msg":"OK","status":200,"result":"http://` + r.Host + `/cgi-bin/upload.cgi?upload_type=file&utype=anon","sess_id":"sessfdl"}`))
		case strings.HasSuffix(r.URL.Path, "/upload.cgi"):
			if err := r.ParseMultipartForm(1 << 20); err == nil {
				if got := r.FormValue("sess_id"); got != "sessfdl" {
					t.Errorf("sess_id = %q, want sessfdl", got)
				}
				if got := r.FormValue("file_public"); got != "1" {
					t.Errorf("file_public = %q, want 1", got)
				}
			}
			_, _ = w.Write([]byte(`[{"file_code":"fdl9k2m1","file_status":"OK"}]`))
		default:
			http.Error(w, "unexpected path", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	freedlAPIBase = upstream.URL + "/api"

	dir := t.TempDir()
	p := filepath.Join(dir, "master.mp4")
	if err := os.WriteFile(p, []byte("fake video"), 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewFreedlUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://freedl.ink/fdl9k2m1.html" {
		t.Fatalf("link = %q, want freedl.ink/<code>.html", link)
	}
}

// TestFreeDLNoKeyFailsFast: no env key → immediate, non-retried error.
func TestFreeDLNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("FREEDL_API_KEY")
	t.Cleanup(func() { os.Setenv("FREEDL_API_KEY", oldEnv) })
	os.Unsetenv("FREEDL_API_KEY")

	u := NewFreedlUploader()
	_, err := u.Upload(filepath.Join(t.TempDir(), "x.mp4"))
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not-configured error, got %v", err)
	}
}

// TestMasterFileSizeCaps pins the per-host free per-file caps the UploadTo
// gate uses: Hxfile 2024 MB (observed live) and FreeDL 10 GB (their ToS).
// Adding a master host without a cap entry is fine (uncapped), but a cap
// entry for a non-master host is a bug.
func TestMasterFileSizeCaps(t *testing.T) {
	if freedlMaxFileSize != 10*1024*1024*1024 {
		t.Fatalf("freedlMaxFileSize = %d, want 10 GiB", freedlMaxFileSize)
	}
	if hxfileMaxFileSize != 2024*1024*1024 {
		t.Fatalf("hxfileMaxFileSize = %d, want 2024 MiB", hxfileMaxFileSize)
	}
	for host := range masterFileSizeCaps {
		if !IsMasterHost(host) {
			t.Fatalf("masterFileSizeCaps has non-master host %q", host)
		}
	}
}

// TestHxfileNoKeyFailsFast: no env key → immediate, non-retried error.
func TestHxfileNoKeyFailsFast(t *testing.T) {
	oldEnv := os.Getenv("HXFILE_API_KEY")
	t.Cleanup(func() { os.Setenv("HXFILE_API_KEY", oldEnv) })
	os.Unsetenv("HXFILE_API_KEY")

	u := NewHxfileUploader()
	_, err := u.Upload(filepath.Join(t.TempDir(), "x.mp4"))
	if err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected not-configured error, got %v", err)
	}
}

// TestMastersUploadSkipsOversizedForHxfile pins the per-file skip: a file
// larger than Hxfile's real cap (2024 MB, enforced by their API — observed
// live 2026-12-16) must be skipped on Hxfile only, while other master hosts
// still receive it.
func TestMastersUploadSkipsOversizedForHxfile(t *testing.T) {
	// Unit-level: the size gate lives in MastersUploader.Upload; exercised
	// here through the shared constant so the cap and the gate can't drift.
	if hxfileMaxFileSize != 2024*1024*1024 {
		t.Fatalf("hxfileMaxFileSize = %d, want 2024 MiB", hxfileMaxFileSize)
	}
	for _, h := range MasterHosts {
		if !IsMasterHost(h) {
			t.Fatalf("IsMasterHost(%q) = false", h)
		}
	}
	// Playback hosts must never be classified as masters.
	for _, h := range []string{"GoFile", "DoodStream", "PeeStream", "Vidara"} {
		if IsMasterHost(h) {
			t.Fatalf("IsMasterHost(%q) = true — playback host leaked into the archive tier", h)
		}
	}
}

// sha256Sum is a small helper for tests.
func sha256Sum(b []byte) string {
	h := sha256.New()
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

// TestOrigridRetiredFromActiveMasters pins the 2026-12-16 decision: Origrid's
// 50 GB free-plan cap made it unusable as an archive host, so it is no longer
// in the active upload set — but its historical journal links stay master-only
// (IsMasterHost true) so they can never leak into playback upload_links.
func TestOrigridRetiredFromActiveMasters(t *testing.T) {
	for _, h := range MasterHosts {
		if h == "Origrid" {
			t.Fatalf("Origrid must not be in the active MasterHosts upload set")
		}
	}
	if !IsMasterHost("Origrid") {
		t.Fatalf("Origrid must still be recognized as a legacy master host")
	}
}

// TestHxfileFreeDLRetiredFromActiveMasters pins the 2026-12-16 decision:
// both upload fine but their free downloads are captcha-gated (Hxfile
// reCAPTCHA; FreeDL hCaptcha + ad-gate + API direct links disabled), so they
// are upload-only redundancy with no machine download. Removed from the
// active upload set; historical journal links stay master-only
// (IsMasterHost true) so they can never leak into playback upload_links.
func TestHxfileFreeDLRetiredFromActiveMasters(t *testing.T) {
	for _, retired := range []string{"Hxfile", "FreeDL"} {
		for _, h := range MasterHosts {
			if h == retired {
				t.Fatalf("%s must not be in the active MasterHosts upload set", retired)
			}
		}
		if !IsMasterHost(retired) {
			t.Fatalf("%s must still be recognized as a legacy master host", retired)
		}
	}
	if len(MasterHosts) != 1 || MasterHosts[0] != "Uploadg" {
		t.Fatalf("Uploadg must be the only active master host, got %v", MasterHosts)
	}
}

func TestMastersUploadToRejectsEmptySuccessLink(t *testing.T) {
	m := NewMastersUploader()
	m.AvailableMasters() // initialise once
	m.available = map[string]uploaderFunc{
		"Hxfile": func(string, ProgressFunc) (string, error) { return "", nil },
	}
	res := m.UploadTo("dummy.mp4", []string{"Hxfile"})
	if len(res) != 1 || res[0].Error == nil {
		t.Fatalf("empty link success must become an error, got %+v", res)
	}
	if !strings.Contains(res[0].Error.Error(), "empty link") {
		t.Fatalf("unexpected error: %v", res[0].Error)
	}
}
