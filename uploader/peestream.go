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

// peeStreamAPIBase and peeStreamViewBase are vars so tests can point them at
// fake servers.
//
// PeeStream (peestream.com) exposes a DoodStream/SibSoft-style API: same
// /api/upload/server, /api/file/info, /api/file/delete paths and the same
// JSON shapes (verified live 2026-12-15: account/info, upload/server,
// a real upload returning files[].filecode, file/info and file/delete all
// answered in the DoodStream dialect). The public player/embed lives on
// peeplayer.com (/v/<code>, /e/<code>).
//
// Why PeeStream matters to the fleet: unlimited storage, up to 20 GB per
// file, legal adult content allowed (18+ consenting performers), and — their
// own FAQ — "We never delete videos for inactivity", which no other host in
// the fleet's set guarantees.
var (
	peeStreamAPIBase  = "https://peestream.com/api"
	peeStreamViewBase = "https://peeplayer.com"
)

// PeeStreamUploader uploads files to peestream.com.
//
// Provisioning is env-only for now (PEESTREAM_API_KEY, single key or a
// comma-separated ring) — same mechanism as CATBOX_USERHASH — so the node
// fleet gets the key via the workflow secret without touching the admin
// key-store plumbing. Admin-store support can follow later.
type PeeStreamUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewPeeStreamUploader creates a new PeeStream uploader instance.
func NewPeeStreamUploader() *PeeStreamUploader {
	ring := buildRingFromEnv("PEESTREAM_API_KEY", "")
	ring.host = "PeeStream"
	return &PeeStreamUploader{
		keys: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute, // long uploads; mirrors DoodStream
			Transport: &http.Transport{
				MaxIdleConns:        100,
				MaxIdleConnsPerHost: 100,
				IdleConnTimeout:     90 * time.Second,
				DisableCompression:  true,
				DialContext:         (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

// Upload uploads a file to PeeStream and returns the embed link.
func (u *PeeStreamUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to PeeStream and reports progress.
//
// Same lifecycle as DoodStream: get upload server → single streamed multipart
// POST → parse the file code. The auth/quota classifiers are shared with
// DoodStream deliberately: PeeStream speaks the same SibSoft API wording
// ("Invalid key", storage/quota messages), so the same error classes apply.
func (u *PeeStreamUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("PeeStream API key not configured")
	}

	release, ok := acquireHostSem("PeeStream")
	if !ok {
		return "", fmt.Errorf("peestream: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	// A failure after the whole body reached the server must not retry: the
	// upload may already exist and re-streaming would duplicate it.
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
	maxAttempts := 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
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
		if isDoodStreamQuotaError(err) {
			u.keys.rotateReason("storage quota full")
			lastErr = nil
			continue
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
		lastErr = fmt.Errorf("PeeStream upload failed: all keys exhausted")
	}
	return "", lastErr
}

// getUploadServer asks PeeStream which upload node this key should use.
func (u *PeeStreamUploader) getUploadServer(key string) (string, error) {
	req, err := http.NewRequest("GET", peeStreamAPIBase+"/upload/server?key="+url.QueryEscape(key), nil)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("request upload server: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("get upload server failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var serverResp doodStreamServerResponse
	if err := json.NewDecoder(resp.Body).Decode(&serverResp); err != nil {
		return "", fmt.Errorf("decode server response: %w", err)
	}

	server := serverResp.uploadServer()
	if int(serverResp.Status) != 200 || server == "" {
		msg := strings.TrimSpace(serverResp.Msg)
		if msg == "" {
			msg = "empty upload server"
		}
		return "", fmt.Errorf("server status not ok: %d (msg: %s)", int(serverResp.Status), msg)
	}
	return server, nil
}

func (u *PeeStreamUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	uploadServer, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	// PeeStream accepts the key as the multipart api_key field and as a query
	// parameter (same convention DoodStream documents); send both.
	sep := "?"
	if strings.Contains(uploadServer, "?") {
		sep = "&"
	}
	uploadURL := uploadServer + sep + "api_key=" + url.QueryEscape(key)

	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"api_key": key},
		"file", filePath, "PeeStream", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", uploadURL, body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Referer", peeStreamViewBase+"/")
	req.ContentLength = contentLen

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("upload failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var uploadResp doodStreamUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	code := uploadResp.fileCode()
	if code == "" {
		msg := strings.TrimSpace(uploadResp.Msg)
		if msg == "" {
			msg = "no file code in response"
		}
		return "", fmt.Errorf("upload rejected: status %d (msg: %s)", int(uploadResp.Status), msg)
	}
	if int(uploadResp.Status) != 200 {
		msg := strings.TrimSpace(uploadResp.Msg)
		if msg == "" {
			msg = "unexpected status"
		}
		return "", fmt.Errorf("upload failed: status %d (msg: %s)", int(uploadResp.Status), msg)
	}

	return peeStreamViewBase + "/e/" + code, nil
}
