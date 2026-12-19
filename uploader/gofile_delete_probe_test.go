package uploader

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLiveGoFileCookieAndDelete checks the last two unknowns of the GoFile
// transfer tier from a fleet runner:
//
//  1. does the resolved direct link need the accountToken cookie (expect 206
//     with it, the HTML download page without),
//  2. which delete call works for a guest account and its own content.
func TestLiveGoFileCookieAndDelete(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	u := NewGoFileMasterUploader()
	tok, err := u.AccountToken()
	if err != nil {
		t.Fatalf("account: %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "cookie-probe.bin")
	payload := make([]byte, 1_000_000)
	for i := range payload {
		payload[i] = byte(i)
	}
	os.WriteFile(path, payload, 0o644)
	link, err := u.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	t.Logf("link: %s", link)

	// 1. with and without the cookie
	for _, withCookie := range []bool{false, true} {
		req, _ := http.NewRequest("GET", link, nil)
		req.Header.Set("User-Agent", goFileUA)
		req.Header.Set("Range", "bytes=0-99999")
		if withCookie {
			req.Header.Set("Cookie", strings.Join([]string{"accountToken", tok}, "="))
		}
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Logf("cookie=%v: %v", withCookie, derr)
			continue
		}
		n, _ := io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		t.Logf("cookie=%v -> %d bytes=%d content-range=%q", withCookie, resp.StatusCode, n, resp.Header.Get("Content-Range"))
	}

	id := link[strings.Index(link, "/download/web/")+len("/download/web/"):]
	if j := strings.IndexAny(id, "/?#"); j >= 0 {
		id = id[:j]
	}

	// 2. delete variants
	call := func(name, method, url, body string) {
		req, _ := http.NewRequest(method, url, strings.NewReader(body))
		req.Header.Set("User-Agent", goFileUA)
		req.Header.Set("Authorization", "Bearer "+tok)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Cookie", strings.Join([]string{"accountToken", tok}, "="))
		resp, derr := http.DefaultClient.Do(req)
		if derr != nil {
			t.Logf("%s: %v", name, derr)
			return
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 400))
		resp.Body.Close()
		t.Logf("%s -> %d %s", name, resp.StatusCode, snippet(b))
	}
	body, _ := json.Marshal(map[string]string{"contentsId": id})
	call("DELETE /contents/{id}", "DELETE", goFileAPIBase+"/contents/"+id, "")
	call("DELETE /contents (body)", "DELETE", goFileAPIBase+"/contents", string(body))
	call("POST /contents/{id}/delete", "POST", goFileAPIBase+"/contents/"+id+"/delete", "")
	call("DELETE /contents/{id} (again)", "DELETE", goFileAPIBase+"/contents/"+id, "")
	time.Sleep(2 * time.Second)
}
