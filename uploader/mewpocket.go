package uploader

import (
	"bytes"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// MewPocket — the self-hosted file host (mew-pocket.de5.net) used as the second
// master-archive tier.
//
// It speaks the Catbox protocol: one multipart POST to /user/api.php with
// reqtype=fileupload + userhash, answered with the bare file URL as plain text.
// That is the whole integration — verified live 2026-12-18:
//
//	POST /user/api.php  (multipart: reqtype, userhash, fileToUpload)
//	→ 200 text/plain  https://mew-pocket.de5.net/files/<shortname>
//
// The returned link is stable, served with `Accept-Ranges: bytes` (206 on a
// Range request) and has no expiry, which is exactly what the processing node
// needs to pull the master back.
//
// WHY IT EXISTS: Uploadg enforces a DAILY API download limit
// (429 pat_download_limit_exceeded). Once that quota is spent the processing
// node cannot read any master and nothing reaches the site (2026-12-18: 17 h
// with zero new playback links). A second copy on a host with no download quota
// keeps the fan-out alive while Uploadg's window is closed.
const (
	mewPocketUploadPath  = "/user/api.php"
	mewPocketMaxFieldLen = 64 * 1024
)

type MewPocketUploader struct {
	base     string
	userHash string
	token    string
	client   *http.Client
}

// NewMewPocketUploader builds the uploader from the environment. Everything is
// optional: with no base URL the host reports itself unavailable, so the fleet
// behaves exactly as before until the credentials are configured.
func NewMewPocketUploader() *MewPocketUploader {
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("MEWPOCKET_BASE_URL")), "/")
	if base == "" {
		base = strings.TrimRight(strings.TrimSpace(os.Getenv("MEWPOCKET_URL")), "/")
	}
	return &MewPocketUploader{
		base:     base,
		userHash: strings.TrimSpace(os.Getenv("MEWPOCKET_USERHASH")),
		token:    strings.TrimSpace(os.Getenv("MEWPOCKET_TOKEN")),
		client: &http.Client{
			// Masters are 1-4 GB: no client timeout, the caller's context
			// carries the deadline (same shape as the Uploadg tus uploader).
			Timeout: 0,
			Transport: &http.Transport{
				DialContext:         DohDialContext,
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
				TLSHandshakeTimeout: 20 * time.Second,
				// A 4 GB body must never be replayed: we set Content-Length
				// ourselves and stream from disk.
				ExpectContinueTimeout: time.Second,
			},
		},
	}
}

// Configured reports whether the host has enough configuration to be used.
func (u *MewPocketUploader) Configured() bool {
	return u != nil && u.base != "" && u.userHash != ""
}

// MaxFileSize reports the per-file ceiling for this tier (env override, default
// 8 GiB — the storage-bucket path allows far more, this is a sanity bound so a
// mis-sized file never starts a multi-GB upload it cannot finish).
func (u *MewPocketUploader) MaxFileSize() int64 {
	if v := strings.TrimSpace(os.Getenv("MEWPOCKET_MAX_FILE")); v != "" {
		if n := parseByteSize(v); n > 0 {
			return n
		}
	}
	return 8 << 30
}

// UploadWithProgress uploads filePath and returns the public file URL.
func (u *MewPocketUploader) UploadWithProgress(filePath string, _ ProgressFunc) (string, error) {
	if !u.Configured() {
		return "", fmt.Errorf("mewpocket: not configured (MEWPOCKET_BASE_URL / MEWPOCKET_USERHASH)")
	}
	if isHostTimedOut("MewPocket") || isFleetHostBackedOff("MewPocket") {
		return "", fmt.Errorf("mewpocket: skipped — host backed off until %s",
			hostTimedOutUntil("MewPocket").Format(time.RFC3339))
	}
	release, ok := acquireHostSem("MewPocket")
	if !ok {
		return "", fmt.Errorf("mewpocket: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	st, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: stat file: %w", err)
	}
	if max := u.MaxFileSize(); max > 0 && st.Size() > max {
		return "", fmt.Errorf("mewpocket: file is %d bytes, above the %d-byte tier ceiling — skipped",
			st.Size(), max)
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1<<uint(attempt)) * time.Second) // 2s, 4s
		}
		link, err := u.uploadOnce(filePath)
		if err == nil {
			return link, nil
		}
		lastErr = err
		// 4xx (auth, quota, size) is final; only transport/5xx are retried.
		if !isRetryableMewPocketError(err) {
			return "", err
		}
	}
	return "", lastErr
}

// uploadOnce performs a single Catbox-protocol upload, streaming the file so a
// 4 GB master is never buffered in RAM.
func (u *MewPocketUploader) uploadOnce(filePath string) (string, error) {
	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: stat file: %w", err)
	}

	var preamble bytes.Buffer
	mw := multipart.NewWriter(&preamble)
	if err := mw.WriteField("reqtype", "fileupload"); err != nil {
		return "", fmt.Errorf("mewpocket: write reqtype: %w", err)
	}
	if u.userHash != "" {
		if err := mw.WriteField("userhash", u.userHash); err != nil {
			return "", fmt.Errorf("mewpocket: write userhash: %w", err)
		}
	}
	if _, err := mw.CreateFormFile("fileToUpload", filepath.Base(filePath)); err != nil {
		return "", fmt.Errorf("mewpocket: create form file: %w", err)
	}
	closing := fmt.Sprintf("\r\n--%s--\r\n", mw.Boundary())
	contentType := mw.FormDataContentType()

	file, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("mewpocket: open file: %w", err)
	}
	defer file.Close()

	totalLen := int64(preamble.Len()) + fi.Size() + int64(len(closing))
	body := io.MultiReader(&preamble, file, bytes.NewReader([]byte(closing)))

	req, err := http.NewRequest(http.MethodPost, u.base+mewPocketUploadPath, body)
	if err != nil {
		return "", fmt.Errorf("mewpocket: create request: %w", err)
	}
	req.ContentLength = totalLen
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "*/*")
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36")
	if u.token != "" {
		req.Header.Set("Authorization", "Bearer "+u.token)
	}
	if ref := strings.TrimRight(u.base, "/"); ref != "" {
		req.Header.Set("Referer", ref+"/")
	}

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("mewpocket: send request: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, mewPocketMaxFieldLen))
	if err != nil {
		return "", fmt.Errorf("mewpocket: read response: %w", err)
	}
	text := strings.TrimSpace(string(raw))

	switch {
	case resp.StatusCode == http.StatusUnauthorized:
		// The userhash/token was rejected: stop trying on every recording.
		disableHostFor("MewPocket", 60*time.Minute, "HTTP 401 invalid userhash/token")
		return "", fmt.Errorf("mewpocket: status 401: %s", text)
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		// Above the host's per-file ceiling. Not a transport failure — other
		// masters still get the copy.
		return "", fmt.Errorf("mewpocket: status 413 (above the host's file ceiling): %s", text)
	case resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == 507:
		disableHostFor("MewPocket", 30*time.Minute, fmt.Sprintf("HTTP %d (storage unavailable/full)", resp.StatusCode))
		return "", fmt.Errorf("mewpocket: status %d: %s", resp.StatusCode, text)
	case resp.StatusCode != http.StatusOK:
		return "", fmt.Errorf("mewpocket: status %d: %s", resp.StatusCode, text)
	}
	if text == "" {
		return "", fmt.Errorf("mewpocket: empty response")
	}
	if !strings.HasPrefix(text, "http://") && !strings.HasPrefix(text, "https://") {
		return "", fmt.Errorf("mewpocket: unexpected response: %s", text)
	}
	return text, nil
}

// Delete removes files by short name (owner-scoped) — used by the archive
// reaper, batched so one call covers up to 50 names.
func (u *MewPocketUploader) Delete(names []string) error {
	if !u.Configured() || len(names) == 0 {
		return nil
	}
	for start := 0; start < len(names); start += 50 {
		end := start + 50
		if end > len(names) {
			end = len(names)
		}
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		_ = mw.WriteField("reqtype", "deletefiles")
		_ = mw.WriteField("userhash", u.userHash)
		_ = mw.WriteField("files", strings.Join(names[start:end], " "))
		if err := mw.Close(); err != nil {
			return err
		}
		req, err := http.NewRequest(http.MethodPost, u.base+mewPocketUploadPath, &body)
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", mw.FormDataContentType())
		if u.token != "" {
			req.Header.Set("Authorization", "Bearer "+u.token)
		}
		resp, err := u.client.Do(req)
		if err != nil {
			return fmt.Errorf("mewpocket delete: %w", err)
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, mewPocketMaxFieldLen))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("mewpocket delete: status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		}
	}
	return nil
}

// parseByteSize accepts "8589934592", "512mb", "8gb", "2 gib" (case-insensitive)
// so the tier ceiling can be set in whatever form the operator prefers.
func parseByteSize(v string) int64 {
	s := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(v, "_", "")))
	s = strings.ReplaceAll(s, " ", "")
	mult := int64(1)
	for _, suffix := range []struct {
		suf string
		mul int64
	}{{"gib", 1 << 30}, {"gb", 1 << 30}, {"mib", 1 << 20}, {"mb", 1 << 20},
		{"kib", 1 << 10}, {"kb", 1 << 10}, {"b", 1}} {
		if strings.HasSuffix(s, suffix.suf) {
			mult = suffix.mul
			s = strings.TrimSuffix(s, suffix.suf)
			break
		}
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || n <= 0 {
		return 0
	}
	return int64(n * float64(mult))
}

// isRetryableMewPocketError reports whether an upload error is worth another
// attempt: transport failures and 5xx (except 507/503, which are handled by the
// host backoff above) are transient; 4xx is final.
func isRetryableMewPocketError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "status 401") || strings.Contains(msg, "status 403") ||
		strings.Contains(msg, "status 413") {
		return false
	}
	if strings.Contains(msg, "status 5") || strings.Contains(msg, "send request") ||
		strings.Contains(msg, "read response") {
		return true
	}
	return false
}
