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

// saveFilesAPIBase is a var (not const) so tests can point it at a fake server.
var saveFilesAPIBase = "https://savefiles.com/api"

// saveFilesViewBase is the public site base used to build canonical embed
// links (Streamtape-family /e/<code> shape).
var saveFilesViewBase = "https://savefiles.com"

// SaveFilesUploader uploads finished recordings to savefiles.com in the
// playback fan-out (NOT the master-archive tier — its free-tier storage
// counter is finite (2 TB), so it does not meet the master tier's truly
// unlimited requirement).
//
// Verified live 2026-12-16 with a real account:
//   - GET /api/upload/server → "https://s4.savefiles.com/upload/01"
//   - multipart POST (key + file_public=1) →
//     {"msg":"OK","status":200,"files":[{"filecode":"...","status":"OK"}]}
//   - /api/file/direct_link → direct MP4 URLs (server transcodes; duration
//     preserved), no captcha — SaveFiles is absent from JDownloader's
//     captcha-required list
//   - videos shorter than ~2 minutes are rejected with the string status
//     "0:0:0:video is too short" (decoded tolerantly, surfaced as an error)
//   - staff (WJunction): legal adult content allowed, 20 GB max video size;
//     free-tier files may be removed after 60 days without a view/download —
//     this is a playback host with real viewer traffic, so that clock is
//     self-sustaining on popular recordings
//
// Auth: API key from the SaveFiles account panel (env SAVEFILES_API_KEY,
// comma-separated for rotation).
type SaveFilesUploader struct {
	keys   *keyRing
	client *http.Client
}

// NewSaveFilesUploader creates a new SaveFiles uploader instance.
func NewSaveFilesUploader(apiKey string) *SaveFilesUploader {
	ring := buildRingFromEnv("SAVEFILES_API_KEY", apiKey)
	ring.host = "SaveFiles"
	return &SaveFilesUploader{
		keys: ring,
		client: &http.Client{
			Timeout: 120 * time.Minute,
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

// Upload uploads a file to SaveFiles and returns the embed link.
func (u *SaveFilesUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to SaveFiles and reports progress.
func (u *SaveFilesUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("SaveFiles API key not configured")
	}

	release, ok := acquireHostSem("SaveFiles")
	if !ok {
		return "", fmt.Errorf("savefiles: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	// A failure after the whole file body reached the server must not trigger
	// a retry: the upload may already exist and re-streaming would duplicate it.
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
	keyAttempts := u.keys.count()
	if keyAttempts < 1 {
		keyAttempts = 1
	}
	for k := 0; k < keyAttempts; k++ {
		key := u.keys.current()
		for attempt := 1; attempt <= 3; attempt++ {
			if attempt > 1 {
				time.Sleep(uploadBackoff(attempt-2, lastErr))
			}
			link, err := u.uploadFile(filePath, key, wrapped)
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
				break
			}
			if isDoodStreamQuotaError(err) {
				u.keys.rotateReason("storage quota full")
				lastErr = nil
				break
			}
			if isUploadRateLimited(err) {
				time.Sleep(uploadBackoff(attempt, err))
				lastErr = nil
				continue
			}
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("SaveFiles upload failed: all keys exhausted")
	}
	return "", lastErr
}

// saveFilesServerResponse mirrors /api/upload/server (verified shape: result
// is a bare URL string).
type saveFilesServerResponse struct {
	Msg    string          `json:"msg"`
	Status doodStreamInt   `json:"status"`
	Result json.RawMessage `json:"result"`
}

func (r saveFilesServerResponse) uploadServer() string {
	var s string
	if json.Unmarshal(r.Result, &s) == nil {
		return strings.TrimSpace(s)
	}
	return ""
}

// saveFilesUploadResponse mirrors the upload POST response. Verified live:
// {"msg":"OK","status":200,"files":[{"filecode":"...","filename":...,
// "status":"OK"}]} — the files array hangs off the top level (like Uqload),
// and per-file rejections come back as string status
// "0:0:0:video is too short", hence the tolerant decoder.
type saveFilesUploadResponse struct {
	Status doodStreamInt    `json:"status"`
	Msg    string           `json:"msg"`
	Files  []doodStreamFile `json:"files"`
	Result json.RawMessage  `json:"result"`
}

// fileCode returns the first usable file code, preferring the top-level
// files[] array (verified live shape) and falling back to result[] / result
// as a bare string for older deployments.
func (r saveFilesUploadResponse) fileCode() string {
	for _, f := range r.Files {
		if c := doodStreamCode(f.Filecode); c != "" {
			return c
		}
		if s := f.Status; s != 0 {
			return ""
		}
	}
	if len(r.Result) > 0 {
		var arr []doodStreamFile
		if json.Unmarshal(r.Result, &arr) == nil {
			for _, f := range arr {
				if c := doodStreamCode(f.Filecode); c != "" {
					return c
				}
			}
		}
		var one doodStreamFile
		if json.Unmarshal(r.Result, &one) == nil {
			if c := doodStreamCode(one.Filecode); c != "" {
				return c
			}
		}
		var s string
		if json.Unmarshal(r.Result, &s) == nil {
			return doodStreamCode(s)
		}
	}
	return ""
}

// rejectedFileStatus returns the per-file rejection string, if any (e.g.
// "0:0:0:video is too short").
func (r saveFilesUploadResponse) rejectedFileStatus() string {
	for _, f := range r.Files {
		if f.Filecode != "" {
			continue
		}
		if f.Msg != "" {
			return f.Msg
		}
		if s, ok := any(f.Status).(doodStreamInt); ok && s != 200 && s != 0 {
			return fmt.Sprintf("%d", int(s))
		}
	}
	return ""
}

func (u *SaveFilesUploader) getUploadServer(key string) (string, error) {
	req, err := http.NewRequest("GET", saveFilesAPIBase+"/upload/server?key="+url.QueryEscape(key), nil)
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
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
		return "", fmt.Errorf("get upload server failed with status %d: %s", resp.StatusCode, string(b))
	}
	var sr saveFilesServerResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return "", fmt.Errorf("decode server response: %w", err)
	}
	server := sr.uploadServer()
	if int(sr.Status) != 200 || server == "" {
		msg := strings.TrimSpace(sr.Msg)
		if msg == "" {
			msg = "empty upload server"
		}
		return "", fmt.Errorf("server status not ok: %d (msg: %s)", int(sr.Status), msg)
	}
	return server, nil
}

func (u *SaveFilesUploader) uploadFile(filePath, key string, progress ProgressFunc) (string, error) {
	uploadServer, err := u.getUploadServer(key)
	if err != nil {
		return "", fmt.Errorf("get upload server: %w", err)
	}

	// Verified live: the key is a multipart field (the doodstream api_key
	// query form is NOT required). file_public=1 keeps the video reachable;
	// file_adult=1 flags the content correctly (staff: legal adult allowed).
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"key": key, "file_public": "1", "file_adult": "1"},
		"file", filePath, "SaveFiles", progress,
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
	req.Header.Set("Referer", saveFilesViewBase+"/")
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

	var upResp saveFilesUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&upResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	code := upResp.fileCode()
	if code == "" {
		if rej := upResp.rejectedFileStatus(); rej != "" {
			return "", fmt.Errorf("upload rejected: %s", rej)
		}
		msg := strings.TrimSpace(upResp.Msg)
		if msg == "" || msg == "OK" {
			msg = "no file code in response"
		}
		return "", fmt.Errorf("upload rejected: status %d (msg: %s)", int(upResp.Status), msg)
	}
	if int(upResp.Status) != 200 {
		msg := strings.TrimSpace(upResp.Msg)
		if msg == "" {
			msg = "unexpected status"
		}
		return "", fmt.Errorf("upload failed: status %d (msg: %s)", int(upResp.Status), msg)
	}

	return saveFilesViewBase + "/e/" + code, nil
}
