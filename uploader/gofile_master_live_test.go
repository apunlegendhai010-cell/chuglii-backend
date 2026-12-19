package uploader

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLiveGoFileMasterUpload is the production-path check for the GoFile
// transfer tier: GoFileMasterUploader creates a guest account, uploads the file
// under it, resolves the direct link with the generated website token and the
// link answers a Range request. Guarded by GOFILE_LIVE=1; run from a runner
// (that is where the fleet uses it).
func TestLiveGoFileMasterUpload(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "gf-master-probe.bin")
	payload := make([]byte, 3_000_000)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	if err := os.WriteFile(path, payload, 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewGoFileMasterUploader()
	start := time.Now()
	link, err := u.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	t.Logf("uploaded 3MB in %s -> %s", time.Since(start).Round(time.Second), link)
	if !strings.Contains(link, "/download/web/") {
		t.Fatalf("resolved link is not a direct download URL: %s", link)
	}

	req, _ := http.NewRequest("GET", link, nil)
	req.Header.Set("User-Agent", goFileUA)
	req.Header.Set("Range", "bytes=0-999999")
	// The direct link is account-scoped: without this cookie GoFile answers the
	// HTML download page instead of the bytes (verified 2026-12-19).
	req.Header.Set("Cookie", strings.Join([]string{"accountToken", u.tokenOrEmpty()}, "="))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	n, _ := io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	t.Logf("range download: %d bytes=%d content-range=%q", resp.StatusCode, n, resp.Header.Get("Content-Range"))
	if resp.StatusCode != 206 {
		t.Fatalf("download status %d, want 206 (cookie missing or link account-scoped)", resp.StatusCode)
	}

	// delete the transfer copy (best effort, same call the processor makes)
	if id := link[strings.Index(link, "/download/web/")+len("/download/web/"):]; id != "" {
		if j := strings.IndexAny(id, "/?#"); j >= 0 {
			id = id[:j]
		}
		tok, terr := u.AccountToken()
		if terr == nil {
			if derr := u.DeleteContent(id, tok); derr != nil {
				t.Logf("delete (best effort): %v", derr)
			} else {
				t.Logf("transfer copy deleted: %s", id)
			}
		}
	}
}

func (u *GoFileMasterUploader) tokenOrEmpty() string {
	t, err := u.AccountToken()
	if err != nil {
		return ""
	}
	return t
}
