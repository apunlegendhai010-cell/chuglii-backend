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

// vidaraAPIBase and vidaraViewBase are vars so tests can point them at fake
// servers.
//
// Vidara (vidara.so, player on vidara.to) exposes a KawaaS/DoodStream-style
// REST API: GET /v1/upload/server returns an upload node, the file is then
// multipart-POSTed there with api_key + file. Verified live 2026-12-15 with a
// real upload: account/info, upload/server and the upload itself all answered
// and the response carried the finished embed URL directly.
//
// Why Vidara matters to the fleet (their own FAQ + WJunction thread):
//   - "Do you remove inactive files? No. We do not delete inactive files."
//   - "Files never expire" / unlimited storage, adult content allowed.
//   - KawaaS-style API, so the error wording largely matches the SibSoft
//     dialect the DoodStream classifiers already understand.
var (
	vidaraAPIBase  = "https://api.vidara.so/v1"
	vidaraViewBase = "https://vidara.to"
)

// VidaraUploader uploads files to vidara.so.
//
// Provisioning is env-only (VIDARA_API_KEY, single key or comma-separated
// ring) — same mechanism as PEESTREAM_API_KEY.
type VidaraUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewVidaraUploader creates a new Vidara uploader instance.
func NewVidaraUploader() *VidaraUploader {
	ring := buildRingFromEnv("VIDARA_API_KEY", "")
	ring.host = "Vidara"
	return &VidaraUploader{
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

// vidaraUploadResponse is the shape Vidara's upload node returns (verified
// live 2026-12-15):
//
//	{"filecode":"https://vidara.to/e/9BSb2x6aUGAlC","video_id":7044332,
//	 "title":"probe","quota":{"enabled":true,...,"remaining_today":399,...}}
//
// filecode already IS the embed URL — pass it through unchanged. On rejection
// the node answers {"error":"..."} (or a non-200 HTTP status).
type vidaraUploadResponse struct {
	Filecode string          `json:"filecode"`
	VideoID  json.RawMessage `json:"video_id"`
	Error    string          `json:"error"`
	Msg      string          `json:"msg"`
	Quota    struct {
		Enabled        bool   `json:"enabled"`
		RemainingToday int64  `json:"remaining_today"`
		LimitBasis     string `json:"limit_basis"`
	} `json:"quota"`
}

// Upload uploads a file to Vidara and returns the embed link.
func (u *VidaraUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Vidara and reports progress.
//
// Lifecycle: get upload server → single streamed multipart POST → the
// response carries the embed URL. A "video is too short" rejection
// (Uqload-style minimum length) and quota/auth wording are classified here so
// the fleet's generic error handling picks the right cooldown.
func (u *VidaraUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("Vidara API key not configured")
	}

	release, ok := acquireHostSem("Vidara")
	if !ok {
		return "", fmt.Errorf("vidara: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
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
		lastErr = fmt.Errorf("Vidara upload failed: all keys exhausted")
	}
	return "", lastErr
}

// getUploadServer asks Vidara which upload node this key should use.
func (u *VidaraUploader) getUploadServer(key string) (string, error) {
	req, err := http.NewRequest("GET", vidaraAPIBase+"/upload/server?api_key="+url.QueryEscape(key), nil)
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

	// {"msg":"OK","status":200,"result":{"upload_server":"https://upl4.../api/upload"}}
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

func (u *VidaraUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	uploadServer, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"api_key": key},
		"file", filePath, "Vidara", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", uploadServer, body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Referer", vidaraViewBase+"/")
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

	var uploadResp vidaraUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	if uploadResp.Filecode == "" {
		msg := strings.TrimSpace(uploadResp.Error)
		if msg == "" {
			msg = strings.TrimSpace(uploadResp.Msg)
		}
		if msg == "" {
			msg = "no file code in response"
		}
		return "", fmt.Errorf("upload rejected: %s", msg)
	}
	if uploadResp.Quota.Enabled && uploadResp.Quota.RemainingToday <= 0 {
		return "", fmt.Errorf("upload rejected: daily upload quota exhausted (%s)", uploadResp.Quota.LimitBasis)
	}

	// The filecode field already holds the full embed URL (verified live:
	// https://vidara.to/e/<code>) — pass it through unchanged.
	return uploadResp.Filecode, nil
}
