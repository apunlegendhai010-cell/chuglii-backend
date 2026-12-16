package uploader

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// hxfileAPIBase is a var so tests can point it at a fake server.
//
// Hxfile (hxfile.co) is a fleet MASTER-ARCHIVE host, established 2019:
// unlimited storage, files deleted only after 180 days of inactivity (the
// longest retention in the fleet's roster), SibSoft-style API — the same
// dialect as our DoodStream integrator. Verified live 2026-12-15: account
// info (storage_left "inf"), upload server lookup, and a real multipart
// upload returning [{"file_code":...,"file_status":"OK"}].
//
// Free-tier limits (their FAQ): 5 GB per file, 200 GB/day upload — masters
// larger than 5 GB are skipped for this host by MastersUpload (per-file
// skip, no host-disable). Adult content is allowed per their active
// WJunction thread (their older FAQ says otherwise — flagged; if Hxfile
// ever purges adult files the journal shows it and the sweep reports it).
var hxfileAPIBase = "https://hxfile.co/api"

// HxfileUploader uploads master-archive copies to hxfile.co.
type HxfileUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewHxfileUploader creates a new Hxfile uploader instance.
func NewHxfileUploader() *HxfileUploader {
	ring := buildRingFromEnv("HXFILE_API_KEY", "")
	ring.host = "Hxfile"
	return &HxfileUploader{
		keys: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute,
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
				DisableCompression:  true,
				// DoH-resilient dialer: some networks blackhole hxfile.co via
				// DNS (loopback answer). Falls back to DoH and dials the real
				// Cloudflare edge directly with the normal TLS SNI.
				DialContext: dohDialContext,
			},
		},
	}
}

// Upload uploads a file to Hxfile and returns its file page URL.
func (u *HxfileUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Hxfile and reports progress.
// Same SibSoft lifecycle as DoodStream: /api/upload/server → multipart POST
// to the CDN node with key + sess_id + file → file_code.
func (u *HxfileUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("Hxfile API key not configured")
	}

	release, ok := acquireHostSem("Hxfile")
	if !ok {
		return "", fmt.Errorf("hxfile: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	var bodyFullySent bool
	wrapped := func(host string, current, total int64) {
		if total > 0 && current >= total {
			bodyFullySent = true
		}
		if progress != nil {
			progress(host, current, total)
		}
	}

	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}
		link, err := u.uploadFile(filePath, u.keys.current(), wrapped)
		if err == nil {
			return link, nil
		}
		lastErr = fmt.Errorf("upload file: %w", err)
		if bodyFullySent {
			return "", lastErr
		}
		if isDoodStreamAuthError(err) {
			u.keys.rotateReason("authentication rejected")
			lastErr = nil
			continue
		}
		if isUploadRateLimited(err) {
			time.Sleep(uploadBackoff(attempt, err))
			lastErr = nil
			continue
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("Hxfile upload failed: all keys exhausted")
	}
	return "", lastErr
}

// hxfileServerResponse carries the upload node plus the SibSoft session id
// that must accompany the multipart upload.
type hxfileServerResponse struct {
	Msg    string `json:"msg"`
	Status int    `json:"status"`
	Result string `json:"result"`
	SessID string `json:"sess_id"`
}

func (u *HxfileUploader) getUploadServer(key string) (server, sessID string, err error) {
	req, err := http.NewRequest("GET", hxfileAPIBase+"/upload/server?key="+url.QueryEscape(key), nil)
	if err != nil {
		return "", "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	resp, err := u.client.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("request upload server: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", "", fmt.Errorf("get upload server failed with status %d: %s", resp.StatusCode, string(b))
	}
	var sr hxfileServerResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return "", "", fmt.Errorf("decode server response: %w", err)
	}
	if sr.Status != 200 || sr.Result == "" {
		msg := strings.TrimSpace(sr.Msg)
		if msg == "" {
			msg = "empty upload server"
		}
		return "", "", fmt.Errorf("server status not ok: %d (msg: %s)", sr.Status, msg)
	}
	return sr.Result, sr.SessID, nil
}

func (u *HxfileUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	server, sessID, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	// SibSoft upload contract: key as field, sess_id session binding, and
	// file_public=1 so the file is publicly listed/reachable.
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"key": key, "sess_id": sessID, "file_public": "1"},
		"file", filePath, "Hxfile", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", server+"/cgi-bin/upload.cgi", body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Referer", "https://hxfile.co/")
	req.ContentLength = contentLen

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("upload failed with status %d: %s", resp.StatusCode, string(b))
	}

	var files []struct {
		FileCode   string `json:"file_code"`
		FileStatus string `json:"file_status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&files); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}
	for _, f := range files {
		if f.FileCode == "" {
			if f.FileStatus != "" && f.FileStatus != "OK" {
				return "", fmt.Errorf("upload rejected: %s", f.FileStatus)
			}
			continue
		}
		return "https://hxfile.co/" + f.FileCode + ".html", nil
	}
	return "", fmt.Errorf("upload response contained no file code")
}
