package uploader

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// freedlAPIBase is a var so tests can point it at a fake server.
//
// FreeDL (freedl.ink) is a fleet MASTER-ARCHIVE host (added 2026-12-16):
// unlimited storage, files kept 180 days even with zero downloads (their
// own ToS: "Unlimited Storage for 180 days on each files (0 downloads)") —
// the same inactivity clock as Hxfile, so the master-keeper worker covers
// it with no extra wiring. 10 GB per-file free cap, 40 Gbps ingest, legal
// adult content explicitly allowed, FTP/remote/API upload.
//
// Chosen over the other candidates researched 2026-12-16: BigWarp (shutdown
// announced by its owner on WJunction), Uqload (ToS contradicts its earn
// page on adult content — needs a probe), Vidara (400→800 files/day ramp),
// Ex-Load (45-day retention, partner-only uploads), Byse (traffic-gated
// expiry).
//
// Master hosts are ARCHIVE-only: their links are journaled but never shown
// on the site (they are file-host download pages, not players). See
// MastersUpload in masters.go.
//
// Status (verified live 2026-12-16 with a real account key): upload works
// end-to-end — /api/upload/server returns a node in the full-action-URL
// shape (e3.urleecher.com/cgi-bin/upload.cgi?utype=reg&...), and a real
// 2 MB multipart POST returned [{"file_code":...,"file_status":"OK"}] →
// https://freedl.ink/<code>.html (which 302s to the frdl.hk mirror).
//
// DOWNLOAD CAVEAT: free downloads run a 60 s countdown + hCaptcha (verified
// live, guest AND account-cookie flows) — NOT machine-downloadable on the
// free tier. The processor's downloadSibSoft flow detects the captcha and
// errors fast, so FreeDL is an upload-only redundancy master (same status
// as Hxfile) until a premium plan ($8.95/30d, "no waiting time") or a
// captcha-solving path is bought. Download order stays Origrid → Uploadg.
//
// Auth: SibSoft API key from freedl.ink account settings (env
// FREEDL_API_KEY, single value or a rotation list like HXFILE_API_KEY).
var freedlAPIBase = "https://freedl.ink/api"

// freedlMaxFileSize is FreeDL's free per-file cap (10 GB, their ToS).
// Oversized files are skipped for this host by MastersUploader (per-file
// skip, no host-disable).
const freedlMaxFileSize = 10 * 1024 * 1024 * 1024

// FreedlUploader uploads master-archive copies to freedl.ink.
type FreedlUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewFreedlUploader creates a new FreeDL uploader instance.
func NewFreedlUploader() *FreedlUploader {
	ring := buildRingFromEnv("FREEDL_API_KEY", "")
	ring.host = "FreeDL"
	return &FreedlUploader{
		keys: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute,
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
				DisableCompression:  true,
				DialContext:         (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

// Upload uploads a file to FreeDL and returns its file page URL.
func (u *FreedlUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to FreeDL and reports progress.
// Same SibSoft lifecycle as Hxfile: /api/upload/server → multipart POST to
// the CDN node with key + sess_id + file → file_code.
func (u *FreedlUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("FreeDL API key not configured")
	}

	release, ok := acquireHostSem("FreeDL")
	if !ok {
		return "", fmt.Errorf("freedl: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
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
		lastErr = fmt.Errorf("FreeDL upload failed: all keys exhausted")
	}
	return "", lastErr
}

// freedlServerResponse carries the upload node plus the SibSoft session id
// that must accompany the multipart upload.
type freedlServerResponse struct {
	Msg    string `json:"msg"`
	Status int    `json:"status"`
	Result string `json:"result"`
	SessID string `json:"sess_id"`
}

func (u *FreedlUploader) getUploadServer(key string) (server, sessID string, err error) {
	req, err := http.NewRequest("GET", freedlAPIBase+"/upload/server?key="+url.QueryEscape(key), nil)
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
	var sr freedlServerResponse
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

// freedlUploadURL normalises the upload-server result into a POST URL.
// SibSoft hosts differ on whether /api/upload/server returns a bare node
// base ("https://s1.host") or a full action URL with query ("…/cgi-bin/
// upload.cgi?upload_type=file&utype=anon") — freedl.ink's anon form uses
// the latter shape, so accept both.
func freedlUploadURL(server string) string {
	server = strings.TrimRight(strings.TrimSpace(server), "/")
	if strings.Contains(server, "/cgi-bin/") || strings.Contains(server, "/upload/") {
		return server
	}
	return server + "/cgi-bin/upload.cgi"
}

func (u *FreedlUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	server, sessID, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	// SibSoft upload contract: key as field, sess_id session binding, and
	// file_public=1 so the file is publicly listed/reachable.
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"key": key, "sess_id": sessID, "file_public": "1"},
		"file", filePath, "FreeDL", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", freedlUploadURL(server), body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Referer", "https://freedl.ink/")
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
		return "https://freedl.ink/" + f.FileCode + ".html", nil
	}
	return "", fmt.Errorf("upload response contained no file code")
}
