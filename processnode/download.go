// Package processnode implements the dedicated processing node (node-6).
//
// Recording nodes archive finished recordings to the master hosts (Uploadg,
// Origrid, Hxfile) and enqueue them on processing_queue. This node never
// records and is never assigned a channel: it claims queued jobs, downloads
// the master copy back from an archive host, processes the video with
// FFmpeg (faststart remux + thumbnail/sprite/preview generation) and uploads
// the processed video to every playback video host, saving links + metadata.
package processnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/teacat/chaturbate-dvr/internal"
	"time"
)

const browserUA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

// downloadMasterURLs is the preference order for pulling a recording back
// from the master archives. Origrid is the most reliable machine download
// (token page → /dl/<token>); Uploadg is the permanent primary (share-gate
// proof-of-work + download ticket). Hxfile is not machine-downloadable yet.
var downloadMasterURLs = []string{"Origrid", "Uploadg"}

// DownloadMaster downloads a recording from one of its master-archive links
// into dest (a file path). When expectedHash is non-empty the downloaded
// bytes are sha256-checked against it (the journal's file hash).
func DownloadMaster(ctx context.Context, links map[string]string, dest, filename, expectedHash string, logf func(string, ...any)) error {
	var errs []string
	tried := false
	for _, host := range downloadMasterURLs {
		link := links[host]
		if link == "" {
			continue
		}
		tried = true
		logf("processing: downloading master from %s: %s", host, link)
		part := dest + ".part"
		os.Remove(part)
		var err error
		switch host {
		case "Origrid":
			err = downloadOrigrid(ctx, link, part)
		case "Uploadg":
			err = downloadUploadg(ctx, link, filename, part)
		}
		if err == nil {
			err = verifyDownloadedFile(part, expectedHash)
		}
		if err != nil {
			os.Remove(part)
			errs = append(errs, fmt.Sprintf("%s: %v", host, err))
			logf("processing: %s download failed: %v", host, err)
			continue
		}
		if rnErr := os.Rename(part, dest); rnErr != nil {
			os.Remove(part)
			return fmt.Errorf("rename downloaded file: %w", rnErr)
		}
		return nil
	}
	if !tried {
		var hosts []string
		for h := range links {
			hosts = append(hosts, h)
		}
		return fmt.Errorf("no machine-downloadable master link (have: %s)", strings.Join(hosts, ","))
	}
	return fmt.Errorf("all master downloads failed: %s", strings.Join(errs, "; "))
}

func verifyDownloadedFile(path, expectedHash string) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return fmt.Errorf("downloaded file is empty")
	}
	if expectedHash == "" {
		return nil
	}
	// The pipeline's file_hash is internal.FastFileHash (sha256 of first 64KB +
	// last 64KB + file size — see channel/pipeline.go), NOT a full-file sha256.
	// Real recordings therefore always mismatched a full-file sha256 here
	// (observed live: every node-6 job failed "sha256 mismatch" while the
	// Uploadg copy was intact). Compare the fast hash first; fall back to full
	// sha256 for callers/tests that pass a real sha256.
	if got, ferr := internal.FastFileHash(path); ferr == nil && strings.EqualFold(got, expectedHash) {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	full := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(full, expectedHash) {
		return fmt.Errorf("hash mismatch (size %d): got %s want %s", st.Size(), full[:16], expectedHash[:minInt(16, len(expectedHash))])
	}
	return nil
}

// ── Origrid ─────────────────────────────────────────────────────────────────
//
// The public page https://origrid.io/d/<id> embeds a signed download token;
// GET https://origrid.io/dl/<token> redirects to the file (supports Range).

var origridTokenRe = regexp.MustCompile(`token:"([^"]+)"`)

func downloadOrigrid(ctx context.Context, pageURL, dest string) error {
	u, err := url.Parse(pageURL)
	if err != nil {
		return fmt.Errorf("parse origrid link: %w", err)
	}
	id := strings.Trim(strings.Trim(u.Path, "/"), " ")
	if i := strings.LastIndex(id, "/"); i >= 0 {
		id = id[i+1:]
	}
	if id == "" {
		return fmt.Errorf("origrid link has no file id: %s", pageURL)
	}
	page := "https://origrid.io/d/" + id

	client := &http.Client{Timeout: 30 * time.Second}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, page, nil)
	req.Header.Set("User-Agent", browserUA)
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("origrid page: %w", err)
	}
	html, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("origrid page HTTP %d", resp.StatusCode)
	}
	m := origridTokenRe.FindSubmatch(html)
	if len(m) < 2 {
		return fmt.Errorf("origrid page has no download token")
	}
	token := string(m[1])

	dlURL := "https://origrid.io/dl/" + token
	return streamToFile(ctx, dlURL, dest, map[string]string{
		"User-Agent": browserUA,
		"Referer":    page,
	})
}

// ── Uploadg ─────────────────────────────────────────────────────────────────
//
// Share links are https://uploadg.com/drive/s/<hash>. Downloading requires
// the share-gate flow the web client uses:
//   1. GET the share page → csrf_token + session cookies
//   2. GET  /api/v1/share-gate/challenge?hash=<hash>      → PoW challenge
//   3. solve sha256(salt + number) == challenge (number <= maxnumber)
//   4. POST /api/v1/share-gate/verify                     → verified
//   5. POST /api/v1/shareable-links/<hash>/download-ticket → ticket + waitSeconds
//   6. entry hash from /api/v1/file-entries?hash=<hash>
//   7. GET  /api/v1/file-entries/download/<entryHash>?download_ticket=… → CDN

var (
	uploadgCSRFRe = regexp.MustCompile(`csrf_token":"([^"]+)"`)
	uploadgHashRe = regexp.MustCompile(`uploadg\.com/drive/s/([A-Za-z0-9]+)`)
)

type uploadgClient struct {
	base   string
	hash   string
	token  string
	csrf   string
	client *http.Client
}

func (c *uploadgClient) do(method, rawPath string, body io.Reader, headers map[string]string) (*http.Response, []byte, error) {
	req, err := http.NewRequest(method, rawPath, body)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("User-Agent", browserUA)
	req.Header.Set("Origin", "https://uploadg.com")
	req.Header.Set("Referer", "https://uploadg.com/drive/s/"+c.hash)
	if c.csrf != "" {
		req.Header.Set("X-CSRF-TOKEN", c.csrf)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	resp.Body.Close()
	return resp, b, nil
}

// uploadgDownloadMu serializes Uploadg master downloads. Uploadg's download
// ticket flow is account-scoped server-side: with several workers downloading
// different recordings at once the API handed back another job's file (size and
// hash exactly matched a concurrently-downloading recording — observed live on
// node-6, where every worker got the newest ticket's file). One download at a
// time keeps each ticket bound to its own file.
var uploadgDownloadMu sync.Mutex

// findEntryHash locates the Drive entry hash for a recording filename. The
// list API has no working name/hash filter, so page through entries and match
// the exact stored name.
func (c *uploadgClient) findEntryHash(filename string, auth map[string]string) (string, error) {
	type entry struct {
		Hash string `json:"hash"`
		Name string `json:"name"`
	}
	for page := 1; page <= 25; page++ {
		path := fmt.Sprintf("%s/file-entries?per_page=100&page=%d", c.base, page)
		resp, body, err := c.do(http.MethodGet, path, nil, auth)
		if err != nil {
			return "", fmt.Errorf("uploadg list entries: %w", err)
		}
		if resp.StatusCode != 200 {
			return "", fmt.Errorf("uploadg list entries HTTP %d: %s", resp.StatusCode, snippet(body))
		}
		var out struct {
			Pagination struct {
				Data []entry `json:"data"`
			} `json:"pagination"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return "", fmt.Errorf("uploadg list entries decode: %w", err)
		}
		if len(out.Pagination.Data) == 0 {
			break
		}
		for _, e := range out.Pagination.Data {
			if e.Hash != "" && (filename == "" || e.Name == filename) {
				return e.Hash, nil
			}
		}
		if len(out.Pagination.Data) < 100 {
			break // last page
		}
	}
	return "", fmt.Errorf("uploadg file entry not found for %q", filename)
}

func downloadUploadg(ctx context.Context, shareURL, filename, dest string) error {
	uploadgDownloadMu.Lock()
	defer uploadgDownloadMu.Unlock()

	m := uploadgHashRe.FindStringSubmatch(shareURL)
	if len(m) < 2 {
		return fmt.Errorf("unrecognized uploadg share link: %s", shareURL)
	}
	jar, _ := cookiejar.New(nil)
	c := &uploadgClient{
		base:  "https://uploadg.com/api/v1",
		hash:  m[1],
		token: strings.TrimSpace(os.Getenv("UPLOADG_TOKEN")),
		client: &http.Client{
			Jar:     jar,
			Timeout: 60 * time.Second,
		},
	}

	// 1. share page → csrf_token (+ cookies)
	resp, html, err := c.do(http.MethodGet, "https://uploadg.com/drive/s/"+c.hash, nil, map[string]string{"Accept": "text/html"})
	if err != nil {
		return fmt.Errorf("uploadg share page: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg share page HTTP %d", resp.StatusCode)
	}
	if cm := uploadgCSRFRe.FindSubmatch(html); len(cm) >= 2 {
		c.csrf = string(cm[1])
	}

	auth := map[string]string{
		"Authorization": "Bearer " + c.token,
		"Content-Type":  "application/json",
		"Accept":        "application/json",
	}

	// 2. challenge
	resp, body, err := c.do(http.MethodGet, c.base+"/share-gate/challenge?hash="+url.QueryEscape(c.hash), nil, auth)
	if err != nil {
		return fmt.Errorf("uploadg challenge: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg challenge HTTP %d: %s", resp.StatusCode, snippet(body))
	}
	var ch struct {
		Algorithm string `json:"algorithm"`
		Challenge string `json:"challenge"`
		Salt      string `json:"salt"`
		MaxNumber int    `json:"maxnumber"`
		Signature string `json:"signature"`
		Expires   int64  `json:"expires"`
	}
	if err := json.Unmarshal(body, &ch); err != nil {
		return fmt.Errorf("decode uploadg challenge: %w", err)
	}

	// 3. proof of work: sha256(salt + decimal(number)) == challenge
	target, err := hex.DecodeString(ch.Challenge)
	if err != nil {
		return fmt.Errorf("uploadg challenge hex: %w", err)
	}
	number := -1
	sum := make([]byte, 32)
	for i := 0; i <= ch.MaxNumber; i++ {
		h := sha256.Sum256([]byte(ch.Salt + strconv.Itoa(i)))
		if string(h[:]) == string(target) {
			copy(sum, h[:])
			number = i
			break
		}
	}
	if number < 0 {
		return fmt.Errorf("uploadg proof-of-work not solved within %d", ch.MaxNumber)
	}

	// 4. verify
	verifyBody, _ := json.Marshal(map[string]any{
		"salt": ch.Salt, "challenge": ch.Challenge, "number": number,
		"signature": ch.Signature, "expires": ch.Expires, "hash": c.hash,
		"botd": map[string]any{"bot": false, "kind": "none"},
	})
	resp, body, err = c.do(http.MethodPost, c.base+"/share-gate/verify", strings.NewReader(string(verifyBody)), auth)
	if err != nil {
		return fmt.Errorf("uploadg verify: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg verify HTTP %d: %s", resp.StatusCode, snippet(body))
	}

	// 5. download ticket
	resp, body, err = c.do(http.MethodPost, c.base+"/shareable-links/"+url.QueryEscape(c.hash)+"/download-ticket", strings.NewReader("{}"), auth)
	if err != nil {
		return fmt.Errorf("uploadg ticket: %w", err)
	}
	if resp.StatusCode != 200 {
		return fmt.Errorf("uploadg ticket HTTP %d: %s", resp.StatusCode, snippet(body))
	}
	var ticket struct {
		Ticket      string `json:"ticket"`
		WaitSeconds int    `json:"waitSeconds"`
	}
	if err := json.Unmarshal(body, &ticket); err != nil || ticket.Ticket == "" {
		return fmt.Errorf("uploadg ticket missing in response: %s", snippet(body))
	}

	// 6. entry hash (the download endpoint keys on the file entry hash).
	// /file-entries ignores the ?hash= filter and returns the account's entries
	// newest-first (verified live 2026-12-16), so taking data[0] downloaded a
	// DIFFERENT, newer recording whenever several nodes were uploading. Match
	// the entry by the recording filename instead (all pages).
	entryHash, err := c.findEntryHash(filename, auth)
	if err != nil {
		return err
	}

	// The share gate enforces a short wait between ticket and download.
	if ticket.WaitSeconds > 0 && ticket.WaitSeconds < 60 {
		time.Sleep(time.Duration(ticket.WaitSeconds+1) * time.Second)
	}

	// 7. download (the API redirects to the CDN; keep cookies + Bearer).
	// The CDN sometimes answers 206 Partial Content with only part of the file
	// (or a short body), which previously passed io.Copy as "complete" and
	// produced a silently truncated master (hash mismatch — observed live on
	// node-6). Download with Range requests, require Content-Range/Content-
	// Length completeness, and resume from the bytes already written until the
	// whole file is on disk.
	dlClient := &http.Client{Jar: jar, Timeout: 0}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer f.Close()

	var written int64
	total := int64(-1)
	dlURLBase := fmt.Sprintf("%s/file-entries/download/%s?download_ticket=%s",
		c.base, url.PathEscape(entryHash), url.QueryEscape(ticket.Ticket))

	for attempt := 0; attempt < 500; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		nonce := fmt.Sprintf("%d-%.8x", time.Now().UnixMilli(), time.Now().UnixNano()&0xffffffff)
		dlURL := dlURLBase + "&_download_nonce=" + nonce
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, dlURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", browserUA)
		req.Header.Set("Authorization", "Bearer "+c.token)
		req.Header.Set("Referer", "https://uploadg.com/drive/s/"+c.hash)
		if written > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", written))
		}
		resp2, err := dlClient.Do(req)
		if err != nil {
			return fmt.Errorf("uploadg download: %w", err)
		}
		if resp2.StatusCode == http.StatusRequestedRangeNotSatisfiable && total > 0 && written == total {
			resp2.Body.Close()
			break
		}
		if resp2.StatusCode != 200 && resp2.StatusCode != 206 {
			b, _ := io.ReadAll(io.LimitReader(resp2.Body, 4096))
			resp2.Body.Close()
			return fmt.Errorf("uploadg download HTTP %d: %s", resp2.StatusCode, snippet(b))
		}
		// Resolve the expected total from Content-Range (206) or Content-Length (200).
		if resp2.StatusCode == 206 {
			if cr := resp2.Header.Get("Content-Range"); cr != "" {
				// bytes start-end/total
				var rs, re, rt int64
				if _, perr := fmt.Sscanf(cr, "bytes %d-%d/%d", &rs, &re, &rt); perr == nil && rt > 0 {
					if rs != written {
						resp2.Body.Close()
						return fmt.Errorf("uploadg range mismatch: server started at %d, wrote %d", rs, written)
					}
					total = rt
				}
			}
		} else if total < 0 {
			if cl := resp2.Header.Get("Content-Length"); cl != "" {
				if n, perr := strconv.ParseInt(cl, 10, 64); perr == nil && n > 0 {
					total = written + n
				}
			}
		}
		if resp2.StatusCode == 200 && written > 0 {
			// Server ignored Range: restart the body from zero.
			if _, serr := f.Seek(0, io.SeekStart); serr != nil {
				resp2.Body.Close()
				return serr
			}
			if terr := f.Truncate(0); terr != nil {
				resp2.Body.Close()
				return terr
			}
			written = 0
			total = -1
			if cl := resp2.Header.Get("Content-Length"); cl != "" {
				if n, perr := strconv.ParseInt(cl, 10, 64); perr == nil && n > 0 {
					total = n
				}
			}
		}
		n, copyErr := io.Copy(f, resp2.Body)
		resp2.Body.Close()
		written += n
		if copyErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("uploadg download stream: %w", copyErr)
		}
		if total > 0 {
			if written >= total {
				break
			}
			if n == 0 {
				return fmt.Errorf("uploadg download stalled at %d/%d bytes", written, total)
			}
			continue // request the remaining bytes with Range
		}
		// No length metadata at all: a single 200 body is the best we can do.
		if resp2.StatusCode == 200 {
			break
		}
		return fmt.Errorf("uploadg download: 206 response without a total size")
	}
	if total > 0 && written != total {
		return fmt.Errorf("uploadg download incomplete: wrote %d of %d bytes", written, total)
	}
	return f.Close()
}

// streamToFile downloads url into dest with optional extra headers.
func streamToFile(ctx context.Context, rawURL, dest string, headers map[string]string) error {
	client := &http.Client{Timeout: 0}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 && resp.StatusCode != 206 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("download HTTP %d: %s", resp.StatusCode, snippet(b))
	}
	return writeStreamToFile(resp.Body, dest)
}

func writeStreamToFile(r io.Reader, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, r); err != nil {
		f.Close()
		os.Remove(dest)
		return err
	}
	return f.Close()
}

func snippet(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
