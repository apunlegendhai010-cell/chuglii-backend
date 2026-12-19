package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// TestLiveGoFileWtMatrix works out HOW the generated website token has to be
// presented: the obfuscated gofile.io/js/wt.obf.js exposes
//
//	generateWT(accountToken) = sha256("{UA}::{lang}::{accountToken}::{win}::{salt}")
//
// with salt 12af056dacea0b (captured 2026-12-19). The remaining question is
// whether the server wants it as X-Website-Token header, ?wt= query, both, plus
// which cookie/authorization combination — this test tries the matrix.
func TestLiveGoFileWtMatrix(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	const ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
	const lang = "en-US"
	const salt = "12af056dacea0b"
	client := &http.Client{Timeout: 40 * time.Second}

	// guest account
	req, _ := http.NewRequest("POST", "https://api.gofile.io/accounts", nil)
	req.Header.Set("User-Agent", ua)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("accounts: %v", err)
	}
	ab, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var acc struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	json.Unmarshal(ab, &acc)
	token := acc.Data.Token
	if token == "" {
		t.Fatalf("no token: %s", snippet(ab))
	}

	code := os.Getenv("GOFILE_PROBE_CODE")
	if code == "" {
		code = "0h4P1M" // placeholder; the reply status is what matters
	}

	gen := func(acct string, win int64) string {
		h := sha256.Sum256([]byte(fmt.Sprintf("%s::%s::%s::%d::%s", ua, lang, acct, win, salt)))
		return hex.EncodeToString(h[:])
	}
	now := time.Now().Unix()
	variants := []struct {
		name string
		wt   string
	}{
		{"acct/now", gen(token, now/14400)},
		{"acct/-1", gen(token, now/14400-1)},
		{"acct/+1", gen(token, now/14400+1)},
		{"empty/now", gen("", now/14400)},
		{"static", "4fd6sg89d7s6"},
	}
	styles := []string{"header", "query", "both"}

	for _, v := range variants {
		for _, st := range styles {
			u := "https://api.gofile.io/contents/" + code + "?contentFilter=&page=1&pageSize=1000&sortField=name&sortDirection=1"
			if st == "query" || st == "both" {
				u += "&wt=" + v.wt
			}
			r, _ := http.NewRequest("GET", u, nil)
			r.Header.Set("User-Agent", ua)
			r.Header.Set("X-BL", lang)
			r.Header.Set("Authorization", "Bearer "+token)
			r.Header.Set("Cookie", "accountToken="+token)
			if st == "header" || st == "both" {
				r.Header.Set("X-Website-Token", v.wt)
			}
			rr, err := client.Do(r)
			if err != nil {
				t.Logf("%-10s %-6s err %v", v.name, st, err)
				continue
			}
			b, _ := io.ReadAll(io.LimitReader(rr.Body, 1024))
			rr.Body.Close()
			t.Logf("%-10s %-6s -> %d %s", v.name, st, rr.StatusCode, snippet(b))
			if strings.Contains(string(b), `"status":"ok"`) {
				t.Fatalf("FOUND: variant=%s style=%s", v.name, st)
			}
		}
	}
}
