package uploader

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// streamOriginAPIBase is a var (not const) so tests can point it at a fake
// server. API reference: https://streamorigin.cc/api-docs — every endpoint
// lives under https://api.streamorigin.cc/api and answers
// { msg, server_time, status, result } with the HTTP status always 200 (check
// the body), EXCEPT the upload endpoint which uses real HTTP codes and
// { message: "..." } errors.
var (
	streamOriginAPIBase  = "https://api.streamorigin.cc/api"
	streamOriginViewBase = "https://embedorigin.cc"
)

// StreamOriginUploader uploads finished recordings to streamorigin.cc.
//
// Why it matters to the fleet (added 2026-12-17 as an archive-tier COLD COPY
// master): their own FAQ — "Do videos expire? No. Videos are kept forever" —
// plus unlimited storage (account/info returns storage_left: -1) and up to
// 50 GB per file. Unique in the scene: the original file is kept exactly as
// uploaded ("The file you upload is the file your viewers watch"), so the
// archive copy is byte-identical to the recording — no transcode drift.
// Verified live 2026-12-17 with a real account: account/info, upload/server,
// a real multipart upload (files[].filecode) and file/info all answered; the
// embed link shape is https://embedorigin.cc/e/<filecode>.
//
// Not machine-downloadable on the free tier (signed HLS playback, domain
// whitelists), so it is an upload-only cold copy: journaled, never played,
// not in processnode's downloadMasterURLs. No master-keeper touching needed
// (no inactivity window).
//
// Auth: API key from the dashboard API page (env STREAMORIGIN_API_KEY,
// comma-separated for rotation), sent as `Authorization: Bearer` (preferred —
// keeps the key out of logs) or the `key` parameter.
type StreamOriginUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewStreamOriginUploader creates a new Stream Origin uploader instance.
func NewStreamOriginUploader() *StreamOriginUploader {
	ring := buildRingFromEnv("STREAMORIGIN_API_KEY", "")
	ring.host = "StreamOrigin"
	return &StreamOriginUploader{
		keys: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute, // long timeout for large video uploads
			Transport: &http.Transport{
				MaxIdleConns:          100,
				MaxIdleConnsPerHost:   100,
				IdleConnTimeout:       90 * time.Second,
				DisableCompression:    true,
				TLSHandshakeTimeout:   30 * time.Second,
				ResponseHeaderTimeout: 90 * time.Second,
				DialContext:           (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
			},
		},
	}
}

// streamOriginServerResponse is the common { msg, server_time, status, result }
// envelope; result is a plain string for /upload/server (the full upload URL).
type streamOriginServerResponse struct {
	Status       json.Number `json:"status"`
	Msg          string      `json:"msg"`
	Result       string      `json:"result"`
	UploadToken  string      `json:"upload_token"`
	NodeID       string      `json:"node_id"`
	ExpiresAt    string      `json:"expires_at"`
	HTTPStatus   int         `json:"http_status,omitempty"`
	ExtraMessage string      `json:"message,omitempty"` // upload-endpoint error shape
}

// streamOriginUploadResponse is the upload endpoint's success shape:
// { msg, status, files: [{ filecode, filename, status }] }.
type streamOriginUploadResponse struct {
	Status    int              `json:"status"`
	Msg       string           `json:"msg"`
	Message   string           `json:"message"` // error shape on real-HTTP failures
	Files     []streamOriginFi `json:"files"`
	RawResult json.RawMessage  `json:"result"`
}

type streamOriginFi struct {
	Filecode string `json:"filecode"`
	Filename string `json:"filename"`
	Status   string `json:"status"`
}

// Upload uploads a file to Stream Origin and returns the embed link.
func (u *StreamOriginUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Stream Origin and reports progress.
//
// Lifecycle: GET /upload/server (Bearer) → one-use upload URL (~1 h expiry) →
// single multipart POST (no key needed; the URL carries the token) → parse
// files[0].filecode → embedorigin.cc/e/<code>. The URL works for exactly one
// request, so every retry must fetch a fresh one (uploadFile does).
func (u *StreamOriginUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("StreamOrigin API key not configured")
	}

	release, ok := acquireHostSem("StreamOrigin")
	if !ok {
		return "", fmt.Errorf("streamorigin: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	// A failure after the whole body reached the server must not retry on the
	// same URL (one-use token), but a fresh URL + re-stream is safe: a
	// completed upload would simply occupy a second slot. Treat "body fully
	// sent" like PeeStream: stop after the body reached the server to avoid
	// duplicates.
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
	var lastRaw error // the last unclassified error, kept for the final message
	maxAttempts := 3
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}

		link, err := u.uploadFile(filePath, u.keys.current(), wrapped)
		if err == nil {
			return link, nil
		}
		lastRaw = err
		lastErr = fmt.Errorf("upload file: %w", err)

		if bodyFullySent {
			return "", lastErr
		}
		if isStreamOriginDailyLimit(err) {
			// Account-wide daily cap: rotating keys only helps with a ring.
			u.keys.rotateReason("daily upload limit")
			lastErr = nil
			continue
		}
		if isStreamOriginAuthError(err) {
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
		lastErr = fmt.Errorf("StreamOrigin upload failed: all keys exhausted (last: %v)", lastRaw)
	}
	return "", lastErr
}

// isStreamOriginDailyLimit reports the documented 400 "Daily upload limit
// reached" — a per-account cap that a later retry (next session) clears.
func isStreamOriginDailyLimit(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "Daily upload limit") ||
		strings.Contains(s, "daily upload limit")
}

// isStreamOriginAuthError reports the documented 403 classes: "Wrong auth"
// (key does not exist / revoked) and "This account is suspended".
func isStreamOriginAuthError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "Wrong auth") ||
		strings.Contains(s, "account is suspended") ||
		strings.Contains(s, "Invalid key")
}

// getUploadURL asks for a fresh one-use upload URL. Auth goes in the
// Authorization header (keeps the key out of access logs).
func (u *StreamOriginUploader) getUploadURL(key string) (string, error) {
	req, err := http.NewRequest("GET", streamOriginAPIBase+"/upload/server", nil)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("request upload server: %w", err)
	}
	defer resp.Body.Close()

	// The API answers HTTP 200 with the real status in the body.
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 16384))
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("get upload server failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var serverResp streamOriginServerResponse
	if err := json.Unmarshal(bodyBytes, &serverResp); err != nil {
		return "", fmt.Errorf("decode server response: %w", err)
	}
	if status, perr := serverResp.Status.Int64(); perr != nil || status != 200 || strings.TrimSpace(serverResp.Result) == "" {
		msg := strings.TrimSpace(serverResp.Msg)
		if msg == "" {
			msg = "empty upload url"
		}
		return "", fmt.Errorf("server status not ok: %s (msg: %s)", serverResp.Status.String(), msg)
	}
	return serverResp.Result, nil
}

func (u *StreamOriginUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	uploadURL, err := u.getUploadURL(key)
	if err != nil {
		return "", fmt.Errorf("get upload url: %w", err)
	}

	// The upload URL already carries the token — send only the file fields.
	// Text fields must come BEFORE the file part (documented).
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"file_title": streamOriginTitle(filePath), "fld_id": "0"},
		"file", filePath, "StreamOrigin", progress,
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
	req.Header.Set("Referer", streamOriginViewBase+"/")
	req.ContentLength = contentLen

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	// Unlike the API, this endpoint answers with real HTTP status codes and
	// { message: "..." } errors.
	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("upload failed with status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var uploadResp streamOriginUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	code := ""
	filename := ""
	fileStatus := ""
	for _, f := range uploadResp.Files {
		if strings.TrimSpace(f.Filecode) != "" {
			code, filename, fileStatus = f.Filecode, f.Filename, f.Status
			break
		}
	}
	if code == "" {
		msg := strings.TrimSpace(uploadResp.Message)
		if msg == "" {
			msg = strings.TrimSpace(uploadResp.Msg)
		}
		if msg == "" {
			msg = "no file code in response"
		}
		return "", fmt.Errorf("upload rejected: %s", msg)
	}
	if fileStatus != "" && !strings.EqualFold(fileStatus, "OK") {
		return "", fmt.Errorf("upload failed for %s: status %s", filename, fileStatus)
	}

	return streamOriginViewBase + "/e/" + code, nil
}

// streamOriginTitle derives the upload title from the file name (the API
// defaults to the name without extension; being explicit keeps journal
// filenames and host-side titles aligned).
func streamOriginTitle(filePath string) string {
	base := filePath
	if i := strings.LastIndexByte(base, '/'); i >= 0 {
		base = base[i+1:]
	}
	if i := strings.LastIndexByte(base, '\\'); i >= 0 {
		base = base[i+1:]
	}
	return strings.TrimSuffix(base, "."+streamOriginExt(base))
}

func streamOriginExt(name string) string {
	if i := strings.LastIndexByte(name, '.'); i >= 0 {
		return name[i+1:]
	}
	return ""
}
