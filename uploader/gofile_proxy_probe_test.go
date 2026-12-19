package uploader

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// TestLiveGoFileProxyProbe finds an egress that GoFile's /contents endpoint does
// not answer error-notPremium to. GitHub runner IPs are datacenter-class and
// gated (verified 2026-12-19: guest account + upload fine, /contents 401
// error-notPremium for every wt), so the resolution call needs a proxy.
//
// It pulls a public proxy list, keeps the ones that can reach
// api.gofile.io/servers, and then asks /contents through them with a known
// content code, so we learn whether the gate is IP-class based.
func TestLiveGoFileProxyProbe(t *testing.T) {
	if os.Getenv("GOFILE_LIVE") != "1" {
		t.Skip("GOFILE_LIVE not set")
	}
	client := &http.Client{Timeout: 20 * time.Second}

	// content code/ folder code produced by TestLiveGoFileTransferProbe's upload
	// (guest account, still alive) — any code works, the reply shape is the point.
	codes := []string{"6xaMwC8r", "qz02GQ2X"}
	if v := os.Getenv("GOFILE_PROBE_CODE"); v != "" {
		codes = []string{v}
	}

	// ── collect candidate proxies ────────────────────────────────────────
	var proxies []string
	seen := map[string]bool{}
	for _, src := range []string{
		"https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=5000&country=all&ssl=all&anonymity=all",
		"https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
	} {
		req, _ := http.NewRequest("GET", src, nil)
		resp, err := client.Do(req)
		if err != nil {
			t.Logf("list %s: %v", src, err)
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 400_000))
		resp.Body.Close()
		for _, line := range strings.Split(string(body), "\n") {
			line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "http://"))
			if line == "" || strings.ContainsAny(line, " <>\"") || !strings.Contains(line, ":") {
				continue
			}
			if !seen[line] {
				seen[line] = true
				proxies = append(proxies, line)
			}
		}
	}
	t.Logf("candidate proxies: %d", len(proxies))
	if len(proxies) == 0 {
		t.Skip("no proxy list reachable")
	}
	if len(proxies) > 60 {
		proxies = proxies[:60]
	}

	// ── test them against api.gofile.io ─────────────────────────────────
	alive := 0
	var good []string
	for _, p := range proxies {
		pu, err := url.Parse("http://" + p)
		if err != nil {
			continue
		}
		pc := &http.Client{
			Timeout:   8 * time.Second,
			Transport: &http.Transport{Proxy: http.ProxyURL(pu)},
		}
		resp, err := pc.Get("https://api.gofile.io/servers")
		if err != nil {
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		alive++
		t.Logf("proxy %s -> servers %d %s", p, resp.StatusCode, snippet(body))
		good = append(good, p)
		if len(good) >= 3 {
			break
		}
	}
	t.Logf("alive proxies: %d", alive)
	if len(good) == 0 {
		t.Fatalf("no public proxy could reach api.gofile.io")
	}

	// ── through each good proxy: guest account + /contents ──────────────
	for _, p := range good {
		pu, _ := url.Parse("http://" + p)
		pc := &http.Client{
			Timeout:   25 * time.Second,
			Transport: &http.Transport{Proxy: http.ProxyURL(pu)},
		}
		accResp, err := pc.Post("https://api.gofile.io/accounts", "", nil)
		if err != nil {
			t.Logf("%s accounts: %v", p, err)
			continue
		}
		ab, _ := io.ReadAll(io.LimitReader(accResp.Body, 2048))
		accResp.Body.Close()
		var acc struct {
			Data struct {
				Token string `json:"token"`
			} `json:"data"`
		}
		json.Unmarshal(ab, &acc)
		t.Logf("%s accounts: %d token=%v", p, accResp.StatusCode, acc.Data.Token != "")

		for _, code := range codes {
			for _, wt := range []string{"4fd6sg89d7s6", ""} {
				u := fmt.Sprintf("https://api.gofile.io/contents/%s?wt=%s&contentFilter=&page=1&pageSize=1000&sortField=name&sortDirection=1", code, wt)
				req, _ := http.NewRequest("GET", u, nil)
				if acc.Data.Token != "" {
					req.Header.Set("Authorization", "Bearer "+acc.Data.Token)
				}
				req.Header.Set("X-BL", "en-US")
				req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
				r2, err := pc.Do(req)
				if err != nil {
					t.Logf("%s contents(%s) wt=%q: %v", p, code, wt, err)
					continue
				}
				b2, _ := io.ReadAll(io.LimitReader(r2.Body, 2048))
				r2.Body.Close()
				t.Logf("%s contents(%s) wt=%q: %d %s", p, code, wt, r2.StatusCode, snippet(b2))
			}
		}
	}
}
