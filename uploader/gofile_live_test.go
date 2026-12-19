package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestLiveGoFileTransferProbe answers the questions that decide whether GoFile
// can serve as the master TRANSFER tier when Uploadg's download quota is
// exhausted (2026-12-19):
//
//  1. can a fleet runner reach the GoFile API at all?
//  2. does a guest account + upload return enough to fetch the file back?
//  3. which website-token (wt) formula does /contents accept, if any?
//  4. once a link is resolved, how fast does a Range download run?
//
// Guarded by GOFILE_LIVE=1. Run it from a runner (datacenter IP), because that
// is where the fleet would use it.
func TestLiveGoFileTransferProbe(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	const ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	const lang = "en-US"
	client := &http.Client{Timeout: 60 * time.Second}

	// ── 1. guest account ────────────────────────────────────────────────
	req, _ := http.NewRequest("POST", "https://api.gofile.io/accounts", nil)
	req.Header.Set("User-Agent", ua)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("qr1 accounts: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	t.Logf("accounts: %d %s", resp.StatusCode, snippet(body))
	var acc struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	json.Unmarshal(body, &acc)
	token := acc.Data.Token
	if token == "" {
		t.Fatalf("no guest token")
	}

	// ── 2. upload a small file owned by that account ─────────────────────
	dir := t.TempDir()
	path := filepath.Join(dir, "gf-probe.bin")
	payload := make([]byte, 300_000)
	for i := range payload {
		payload[i] = byte(i)
	}
	os.WriteFile(path, payload, 0o644)

	srvReq, _ := http.NewRequest("GET", "https://api.gofile.io/servers", nil)
	srvReq.Header.Set("User-Agent", ua)
	sresp, serr := client.Do(srvReq)
	if serr != nil {
		t.Fatalf("servers: %v", serr)
	}
	sbody, _ := io.ReadAll(sresp.Body)
	sresp.Body.Close()
	var srv struct {
		Data struct {
			Servers []struct {
				Name string `json:"name"`
			} `json:"servers"`
		} `json:"data"`
	}
	json.Unmarshal(sbody, &srv)
	if len(srv.Data.Servers) == 0 {
		t.Fatalf("no upload server: %s", snippet(sbody))
	}
	uploadURL := fmt.Sprintf("https://%s.gofile.io/contents/uploadfile", srv.Data.Servers[0].Name)

	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		defer pw.Close()
		part, _ := mw.CreateFormFile("file", filepath.Base(path))
		part.Write(payload)
		mw.Close()
	}()
	upReq, _ := http.NewRequest("POST", uploadURL, pr)
	upReq.Header.Set("User-Agent", ua)
	upReq.Header.Set("Authorization", "Bearer "+token)
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upResp, uerr := client.Do(upReq)
	if uerr != nil {
		t.Fatalf("upload: %v", uerr)
	}
	ubody, _ := io.ReadAll(upResp.Body)
	upResp.Body.Close()
	t.Logf("upload: %d %s", upResp.StatusCode, snippet(ubody))
	var up struct {
		Data struct {
			Code             string   `json:"code"`
			ParentFolderCode string   `json:"parentFolderCode"`
			ID               string   `json:"id"`
			Name             string   `json:"name"`
			Servers          []string `json:"servers"`
		} `json:"data"`
	}
	json.Unmarshal(ubody, &up)
	if up.Data.Code == "" {
		t.Fatalf("upload gave no code")
	}

	// ── 3. try website-token formulas against /contents ─────────────────
	salts := []string{"12af056dacea0b"}
	if s := os.Getenv("GOFILE_WT_SALT"); s != "" {
		salts = append([]string{s}, salts...)
	}
	now := time.Now().Unix()
	for _, salt := range salts {
		for _, win := range []int64{now / 14400, now/14400 - 1} {
			wt := sha256.Sum256([]byte(fmt.Sprintf("%s::%s::%s::%d::%s", ua, lang, token, win, salt)))
			wthex := hex.EncodeToString(wt[:])
			for _, code := range []string{up.Data.ParentFolderCode, up.Data.Code} {
				u := fmt.Sprintf("https://api.gofile.io/contents/%s?wt=%s&contentFilter=&page=1&pageSize=1000&sortField=name&sortDirection=1", code, wthex)
				cReq, _ := http.NewRequest("GET", u, nil)
				cReq.Header.Set("User-Agent", ua)
				cReq.Header.Set("X-BL", lang)
				cReq.Header.Set("Authorization", "Bearer "+token)
				cresp, cerr := client.Do(cReq)
				if cerr != nil {
					t.Logf("contents(%s) salt=%s win=%d: %v", code[:4], salt, win, cerr)
					continue
				}
				cbody, _ := io.ReadAll(cresp.Body)
				cresp.Body.Close()
				t.Logf("contents(%s) salt=%s win=%d: %d %s", code[:4], salt, win, cresp.StatusCode, snippet(cbody))
				if strings.Contains(string(cbody), "store-") && strings.Contains(string(cbody), `"status":"ok"`) {
					t.Logf("RESOLVED with salt=%s win=%d", salt, win)
					var cr struct {
						Data struct {
							Children map[string]struct {
								Link string `json:"link"`
							} `json:"children"`
						} `json:"data"`
					}
					json.Unmarshal(cbody, &cr)
					for _, ch := range cr.Data.Children {
						if ch.Link == "" {
							continue
						}
						dReq, _ := http.NewRequest("GET", ch.Link, nil)
						dReq.Header.Set("User-Agent", ua)
						dReq.Header.Set("Cookie", "accountToken="+token)
						dReq.Header.Set("Range", "bytes=0-99999")
						start := time.Now()
						dresp, derr := client.Do(dReq)
						if derr != nil {
							t.Logf("download err: %v", derr)
							continue
						}
						n, _ := io.Copy(io.Discard, dresp.Body)
						dresp.Body.Close()
						t.Logf("download: %d bytes=%d in %s link=%s", dresp.StatusCode, n, time.Since(start).Round(time.Millisecond), ch.Link)
					}
					return
				}
			}
		}
	}
	t.Fatalf("no wt formula accepted")
}
