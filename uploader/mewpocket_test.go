package uploader

import (
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// newTestMewPocketUploader builds an uploader pointed at a test server.
func newTestMewPocketUploader(t *testing.T, base, userhash string) *MewPocketUploader {
	t.Helper()
	t.Setenv("MEWPOCKET_BASE_URL", base)
	t.Setenv("MEWPOCKET_USERHASH", userhash)
	return NewMewPocketUploader()
}

func writeTempFile(t *testing.T, name string, size int) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name)
	payload := make([]byte, size)
	for i := range payload {
		payload[i] = byte(i % 251)
	}
	if err := os.WriteFile(path, payload, 0o644); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	return path
}

// TestMewPocketUploadUsesCatboxProtocol pins the contract the host actually
// implements (verified live 2026-12-18): one multipart POST to /user/api.php
// carrying reqtype=fileupload + userhash + the file, answered with the bare URL
// as plain text.
func TestMewPocketUploadUsesCatboxProtocol(t *testing.T) {
	clearTimedDisablesForTest()

	var (
		gotPath   string
		gotUser   string
		gotReq    string
		gotFile   string
		gotBytes  int64
		gotAuth   string
		userAgent string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		userAgent = r.Header.Get("User-Agent")
		mediaType, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
			http.Error(w, "not multipart", http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		for {
			part, err := mr.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(part)
			switch part.FormName() {
			case "reqtype":
				gotReq = string(data)
			case "userhash":
				gotUser = string(data)
			case "fileToUpload":
				gotFile = part.FileName()
				gotBytes = int64(len(data))
			}
		}
		_, _ = w.Write([]byte("https://mew-pocket.example/files/abc123.mp4\n"))
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh-from-secret")
	path := writeTempFile(t, "master.mp4", 4096)

	link, err := u.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if link != "https://mew-pocket.example/files/abc123.mp4" {
		t.Fatalf("link = %q", link)
	}
	if gotPath != "/user/api.php" {
		t.Errorf("path = %q, want /user/api.php", gotPath)
	}
	if gotReq != "fileupload" {
		t.Errorf("reqtype = %q, want fileupload", gotReq)
	}
	if gotUser != "uh-from-secret" {
		t.Errorf("userhash = %q, want the configured account hash", gotUser)
	}
	if gotFile != "master.mp4" {
		t.Errorf("filename = %q", gotFile)
	}
	if gotBytes != 4096 {
		t.Errorf("streamed %d bytes, want 4096", gotBytes)
	}
	if userAgent == "" {
		t.Error("no User-Agent sent")
	}
	_ = gotAuth
}

// TestMewPocketNotConfiguredIsUnavailable keeps the fleet untouched until the
// credentials land: with no base URL the host must report itself unavailable
// rather than upload to an empty host.
func TestMewPocketNotConfiguredIsUnavailable(t *testing.T) {
	t.Setenv("MEWPOCKET_BASE_URL", "")
	t.Setenv("MEWPOCKET_URL", "")
	t.Setenv("MEWPOCKET_USERHASH", "")
	u := NewMewPocketUploader()
	if u.Configured() {
		t.Fatal("uploader must stay unconfigured without MEWPOCKET_BASE_URL")
	}
	if _, err := u.UploadWithProgress(writeTempFile(t, "x.mp4", 16), nil); err == nil {
		t.Fatal("expected an error when unconfigured")
	}
}

// TestMewPocketSizeCapSkipsWithoutUploading verifies the tier ceiling is a
// per-file SKIP (the other masters still get the copy), not a failed upload.
func TestMewPocketSizeCapSkipsWithoutUploading(t *testing.T) {
	clearTimedDisablesForTest()
	t.Setenv("MEWPOCKET_MAX_FILE", "1kb")

	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hit = true
		_, _ = w.Write([]byte("https://mew-pocket.example/files/x.mp4"))
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh")
	_, err := u.UploadWithProgress(writeTempFile(t, "big.mp4", 4096), nil)
	if err == nil {
		t.Fatal("expected the size cap to skip the upload")
	}
	if !strings.Contains(err.Error(), "above the") {
		t.Errorf("error should explain the size skip, got %v", err)
	}
	if hit {
		t.Error("the host was contacted even though the file exceeds the tier ceiling")
	}
}

// TestMewPocket401DisablesHostFleetWide covers the credential-rotation path: a
// 401 must not be retried on every recording, it must back the host off.
func TestMewPocket401DisablesHostFleetWide(t *testing.T) {
	clearTimedDisablesForTest()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "That userhash is not valid.", http.StatusUnauthorized)
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "bad")
	path := writeTempFile(t, "master.mp4", 128)
	if _, err := u.UploadWithProgress(path, nil); err == nil {
		t.Fatal("expected a 401 error")
	}
	if calls != 1 {
		t.Errorf("host was called %d times, want exactly 1 (401 is final)", calls)
	}
	if !isHostTimedOut("MewPocket") {
		t.Error("a 401 must time the host out so the fleet stops hammering it")
	}
	// Second call is short-circuited by the backoff, not retried.
	if _, err := u.UploadWithProgress(path, nil); err == nil || !strings.Contains(err.Error(), "backed off") {
		t.Errorf("second upload should be skipped by the backoff, got %v", err)
	}
	if calls != 1 {
		t.Errorf("host was called %d times after backoff, want 1", calls)
	}
}

// TestMewPocket413IsAFinalSizeRejection keeps an over-limit file from being
// retried three times.
func TestMewPocket413IsAFinalSizeRejection(t *testing.T) {
	clearTimedDisablesForTest()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "Files up to 20.0 MB go to Discord. Larger files (up to 2.00 GB) use the direct bucket upload.", http.StatusRequestEntityTooLarge)
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh")
	if _, err := u.UploadWithProgress(writeTempFile(t, "big.mp4", 256), nil); err == nil {
		t.Fatal("expected a 413 error")
	}
	if calls != 1 {
		t.Errorf("413 was retried %d times, want 1 (size rejections are final)", calls)
	}
}

// TestMewPocketRetriesTransient5xx covers the retryable side: a 502 must be
// retried and a later success accepted.
func TestMewPocketRetriesTransient5xx(t *testing.T) {
	clearTimedDisablesForTest()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte("https://mew-pocket.example/files/ok.mp4"))
	}))
	defer srv.Close()

	u := newTestMewPocketUploader(t, srv.URL, "uh")
	link, err := u.UploadWithProgress(writeTempFile(t, "master.mp4", 512), nil)
	if err != nil {
		t.Fatalf("upload after retry: %v", err)
	}
	if link != "https://mew-pocket.example/files/ok.mp4" {
		t.Fatalf("link = %q", link)
	}
	if calls != 2 {
		t.Errorf("calls = %d, want 2 (one retry)", calls)
	}
}

// TestParseByteSize covers the tier-ceiling env parsing.
func TestParseByteSize(t *testing.T) {
	cases := map[string]int64{
		"8589934592": 8589934592,
		"8gb":        8 << 30,
		"8 GiB":      8 << 30,
		"512mb":      512 << 20,
		"2 gb":       2 << 30,
		"":           0,
		"nope":       0,
	}
	for in, want := range cases {
		if got := parseByteSize(in); got != want {
			t.Errorf("parseByteSize(%q) = %d, want %d", in, got, want)
		}
	}
}

// TestMewPocketIsAMasterOnlyHost pins the classification that keeps archive
// links out of the site player and lets the processing node read them.
func TestMewPocketIsAMasterOnlyHost(t *testing.T) {
	if !IsMasterHost("MewPocket") {
		t.Error("MewPocket must be classified as a master host so its /files links never reach recordings.links")
	}
	found := false
	for _, h := range MasterHosts {
		if h == "MewPocket" {
			found = true
		}
	}
	if !found {
		t.Fatalf("MewPocket missing from MasterHosts (%v)", MasterHosts)
	}
	if !masterHostSet["MewPocket"] {
		t.Error("MewPocket missing from masterHostSet")
	}
}

// TestMastersUploaderSkipsMewPocketAboveTierCap verifies the recorder-side host
// selection honours the tier ceiling instead of uploading (and failing) anyway.
func TestMastersUploaderSkipsMewPocketAboveTierCap(t *testing.T) {
	clearTimedDisablesForTest()
	t.Setenv("MEWPOCKET_BASE_URL", "https://mew-pocket.example")
	t.Setenv("MEWPOCKET_USERHASH", "uh")
	t.Setenv("MEWPOCKET_MAX_FILE", "1mb")

	m := NewMastersUploader()
	small := m.HostsForSize(512 << 10)
	big := m.HostsForSize(8 << 20)

	hasMew := func(hosts []string) bool {
		for _, h := range hosts {
			if h == "MewPocket" {
				return true
			}
		}
		return false
	}
	if !hasMew(small) {
		t.Errorf("a 512 KiB recording should be offered to MewPocket, got %v", small)
	}
	if hasMew(big) {
		t.Errorf("an 8 MiB recording must be skipped for a 1 MiB tier cap, got %v", big)
	}
}
