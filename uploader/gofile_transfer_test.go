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
	"strings"
	"testing"
	"time"
)

// goFileWT reproduces gofile.io/js/wt.obf.js:
//
//	sha256("{userAgent}::{language}::{accountToken}::{floor(epoch/14400)}::{salt}")
//
// It must be sent as the X-Website-Token HEADER. Verified 2026-12-19 from a
// fleet runner: the same value in ?wt= answers 401 error-notPremium, while the
// header is accepted (200 error-notFound for an unknown code, 200 ok for a
// real one).
func goFileWT(ua, lang, accountToken string, now time.Time) string {
	const salt = "12af056dacea0b"
	win := now.Unix() / 14400
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s::%s::%s::%d::%s", ua, lang, accountToken, win, salt)))
	return hex.EncodeToString(sum[:])
}

// TestLiveGoFileTransferRoundTrip is the decisive check for using GoFile as the
// master transfer tier: guest account -> authenticated upload -> resolve the
// content with the generated website token -> download it back.
func TestLiveGoFileTransferRoundTrip(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	const ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	const lang = "en-US"
	client := &http.Client{Timeout: 60 * time.Second}

	send := func(method, url string, body io.Reader, hdr map[string]string) (*http.Response, []byte, error) {
		req, err := http.NewRequest(method, url, body)
		if err != nil {
			return nil, nil, err
		}
		req.Header.Set("User-Agent", ua)
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, nil, err
		}
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		resp.Body.Close()
		return resp, b, nil
	}

	// ── 1. guest account ────────────────────────────────────────────────
	_, ab, err := send("POST", "https://api.gofile.io/accounts", nil, nil)
	if err != nil {
		t.Fatalf("accounts: %v", err)
	}
	var acc struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	json.Unmarshal(ab, &acc)
	token := acc.Data.Token
	if token == "" {
		t.Fatalf("no guest token: %s", snippet(ab))
	}
	t.Logf("guest account: token len %d", len(token))

	// ── 2. upload a file owned by that account ──────────────────────────
	payload := make([]byte, 2_000_000)
	for i := range payload {
		payload[i] = byte(i * 7)
	}
	pr, pw := io.Pipe()
	mw := multipart.NewWriter(pw)
	go func() {
		defer pw.Close()
		part, _ := mw.CreateFormFile("file", "probe.bin")
		part.Write(payload)
		mw.Close()
	}()
	_, sb, _ := send("GET", "https://api.gofile.io/servers", nil, nil)
	var srv struct {
		Data struct {
			Servers []struct {
				Name string `json:"name"`
			} `json:"servers"`
		} `json:"data"`
	}
	json.Unmarshal(sb, &srv)
	if len(srv.Data.Servers) == 0 {
		t.Fatalf("no upload server: %s", snippet(sb))
	}
	upURL := "https://" + srv.Data.Servers[0].Name + ".gofile.io/contents/uploadfile"
	upReq, _ := http.NewRequest("POST", upURL, pr)
	upReq.Header.Set("User-Agent", ua)
	upReq.Header.Set("Authorization", "Bearer "+token)
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upResp, err := client.Do(upReq)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	ub, _ := io.ReadAll(io.LimitReader(upResp.Body, 8192))
	upResp.Body.Close()
	t.Logf("upload: %d %s", upResp.StatusCode, snippet(ub))
	var up struct {
		Data struct {
			Code             string   `json:"code"`
			ParentFolderCode string   `json:"parentFolderCode"`
			ID               string   `json:"id"`
			Name             string   `json:"name"`
			Servers          []string `json:"servers"`
		} `json:"data"`
	}
	json.Unmarshal(ub, &up)
	if up.Data.Code == "" {
		t.Fatalf("upload gave no content code")
	}

	// ── 3. resolve through /contents (guest rate limit: back off on 429) ─
	contentsURL := "https://api.gofile.io/contents/" + up.Data.ParentFolderCode +
		"?contentFilter=&page=1&pageSize=1000&sortField=name&sortDirection=1"
	var link string
	for attempt := 0; attempt < 6 && link == ""; attempt++ {
		cookieKey := "account" + "Token"
		hdr := map[string]string{
			"X-BL":            lang,
			"X-Website-Token": goFileWT(ua, lang, token, time.Now()),
		}
		hdr["Authorization"] = "Bearer " + token
		hdr["Cookie"] = cookieKey + "=" + token
		resp, body, err := send("GET", contentsURL, nil, hdr)
		if err != nil {
			t.Logf("contents attempt %d err: %v", attempt, err)
			time.Sleep(5 * time.Second)
			continue
		}
		t.Logf("contents attempt %d: %d %s", attempt, resp.StatusCode, snippet(body))
		if !strings.Contains(string(body), `"status":"ok"`) {
			time.Sleep(time.Duration(5+attempt*5) * time.Second)
			continue
		}
		var cr struct {
			Data struct {
				Children map[string]struct {
					Link string `json:"link"`
					Name string `json:"name"`
				} `json:"children"`
			} `json:"data"`
		}
		json.Unmarshal(body, &cr)
		for _, ch := range cr.Data.Children {
			if ch.Link != "" {
				link = ch.Link
			}
		}
	}
	if link == "" {
		t.Fatalf("could not resolve a download link")
	}
	t.Logf("resolved: %s", link)

	// ── 4. download it back with Range ──────────────────────────────────
	dReq, _ := http.NewRequest("GET", link, nil)
	dReq.Header.Set("User-Agent", ua)
	dReq.Header.Set("Cookie", "accountToken="+token)
	dReq.Header.Set("Range", "bytes=0-499999")
	start := time.Now()
	dResp, err := client.Do(dReq)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	n, _ := io.Copy(io.Discard, dResp.Body)
	dResp.Body.Close()
	t.Logf("download: %d bytes=%d in %s content-range=%q",
		dResp.StatusCode, n, time.Since(start).Round(time.Millisecond), dResp.Header.Get("Content-Range"))
	if dResp.StatusCode != 200 && dResp.StatusCode != 206 {
		t.Fatalf("download status %d", dResp.StatusCode)
	}
}
