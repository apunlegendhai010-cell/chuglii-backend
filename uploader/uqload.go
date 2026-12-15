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

// uqloadAPIBase and uqloadViewBase are vars so tests can point them at fake
// servers.
//
// Uqload (uqload.vc) exposes a SibSoft/DoodStream-style API documented at
// /api.html: GET /api/upload/server?key= returns an upload node, the file is
// multipart-POSTed there with key + file (+ optional file_adult). Verified
// live 2026-12-15 with a real 20-second upload: upload/server, the upload
// itself ({"files":[{"filecode":...,"status":"OK"}]}) and file/info all
// answered in the SibSoft dialect.
//
// Retention caveat (their FAQ): on a FREE account a video that gets no views
// for 60 days is deleted; premium accounts are never removed for inactivity.
// Treat Uqload as a redundancy host, not a permanence anchor — PeeStream and
// Vidara hold the never-expire copies. Adult uploads should set file_adult=1.
var (
	uqloadAPIBase  = "https://uqload.vc/api"
	uqloadViewBase = "https://uqload.vc"
)

// UqloadUploader uploads files to uqload.vc.
//
// Provisioning is env-only (UQLOAD_API_KEY, single key or comma-separated
// ring) — same mechanism as PEESTREAM_API_KEY.
type UqloadUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewUqloadUploader creates a new Uqload uploader instance.
func NewUqloadUploader() *UqloadUploader {
	ring := buildRingFromEnv("UQLOAD_API_KEY", "")
	ring.host = "Uqload"
	return &UqloadUploader{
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

// Upload uploads a file to Uqload and returns the embed link.
func (u *UqloadUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Uqload and reports progress.
//
// Same lifecycle as DoodStream: get upload server → single streamed multipart
// POST → parse the file code. The response is the standard SibSoft shape
// ({"status":200,"files":[{"filecode":...,"status":"OK"}]}), so the shared
// doodStream response decoder handles it. Per-file rejections (e.g. the
// minimum-length check that answered "0:0:0:video is too short" during live
// verification) arrive as a per-file status — classified so the retry layer
// does not burn attempts on a file the host will never accept.
func (u *UqloadUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("Uqload API key not configured")
	}

	release, ok := acquireHostSem("Uqload")
	if !ok {
		return "", fmt.Errorf("uqload: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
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
		if isPerFileRejection(err) {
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
		lastErr = fmt.Errorf("Uqload upload failed: all keys exhausted")
	}
	return "", lastErr
}

// isPerFileRejection reports whether the host refused this specific file
// (too short, unsupported format, per-file size cap) — retrying can't help.
func isPerFileRejection(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "too short") ||
		strings.Contains(msg, "not a valid video") ||
		strings.Contains(msg, "unsupported") ||
		strings.Contains(msg, "file is too big")
}

// getUploadServer asks Uqload which upload node this key should use.
func (u *UqloadUploader) getUploadServer(key string) (string, error) {
	req, err := http.NewRequest("GET", uqloadAPIBase+"/upload/server?key="+url.QueryEscape(key), nil)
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

// uqloadUploadResponse is a tolerant variant of the SibSoft upload response:
// Uqload reports per-file rejections as a STRING in files[].status ("0:0:0:
// video is too short" — verified live), which would break the shared
// doodStreamInt decoder, so the status is kept as raw JSON here.
type uqloadUploadResponse struct {
	Status doodStreamInt      `json:"status"`
	Msg    string             `json:"msg"`
	Files  []uqloadUploadFile `json:"files"`
}

type uqloadUploadFile struct {
	Filecode string          `json:"filecode"`
	Filename string          `json:"filename"`
	Status   json.RawMessage `json:"status"`
}

// statusText returns the raw per-file status text ("OK" or a rejection reason).
func (f uqloadUploadFile) statusText() string {
	s := strings.Trim(strings.TrimSpace(string(f.Status)), `"`)
	return s
}

func (u *UqloadUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	uploadServer, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	// SibSoft upload contract (verified against their live docs and a real
	// upload): key as a multipart field, file, and file_adult=1 for adult
	// content so the file lands in the adult category instead of being
	// flagged later.
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"key": key, "file_adult": "1"},
		"file", filePath, "Uqload", progress,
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
	req.Header.Set("Referer", uqloadViewBase+"/")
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

	var uploadResp uqloadUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	var code string
	var fileStatus string
	for _, f := range uploadResp.Files {
		if c := doodStreamCode(f.Filecode); c != "" {
			code = c
			break
		}
	}
	if code == "" {
		// Per-file rejections surface as a file entry whose status is the
		// reason ("0:0:0:video is too short"), not as a top-level msg.
		for _, f := range uploadResp.Files {
			if s := f.statusText(); s != "" && !strings.EqualFold(s, "OK") {
				fileStatus = s
				break
			}
		}
	}
	if code == "" {
		if fileStatus != "" {
			return "", fmt.Errorf("upload rejected: %s", fileStatus)
		}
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

	return uqloadViewBase + "/embed-" + code + ".html", nil
}
