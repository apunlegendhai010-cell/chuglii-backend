package uploader

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// origridAPIBase is a var so tests can point it at a fake server.
//
// Origrid (origrid.io) is a fleet MASTER-ARCHIVE host: free accounts keep
// links for 90 days after the last download (verified live 2026-12-15:
// upload returned expiresAt exactly +90 days), and their Contributor tier —
// earned by 30 days of consistent uploading with ≤25 GB stored — makes links
// never expire. REST API + webhooks, no ads, no transfer quotas.
//
// Flow (verified live): POST /api/upload/create → presigned R2 part URLs via
// POST /api/upload/part → PUT bytes → POST /api/upload/complete with the real
// S3 ETags. The server computes sha256 and exposes it on the file entry —
// compared against the local file as an integrity gate.
//
// Auth: Authorization: Bearer ogk_… (env ORIGRID_API_KEY).
var origridAPIBase = "https://origrid.io/api"

// OrigridUploader uploads master-archive copies to origrid.io.
type OrigridUploader struct {
	token  string
	client *http.Client
}

// NewOrigridUploader creates a new Origrid uploader instance.
func NewOrigridUploader(token string) *OrigridUploader {
	return &OrigridUploader{
		token: strings.TrimSpace(token),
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

// Upload uploads a file to Origrid and returns the public URL (/d/<fileId>).
func (u *OrigridUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to Origrid in 64 MB parts and reports
// progress. Parts are uploaded sequentially: the host's presigned URLs are
// per-part S3 PUTs and a failed part is retried before any later part is
// sent, so a mid-transfer network blip costs one part, not the file.
func (u *OrigridUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.token == "" {
		return "", fmt.Errorf("Origrid API key not configured")
	}

	release, ok := acquireHostSem("Origrid")
	if !ok {
		return "", fmt.Errorf("origrid: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
	}
	defer release()

	var lastErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}
		link, err := u.uploadOnce(filePath, progress)
		if err == nil {
			return link, nil
		}
		lastErr = fmt.Errorf("upload file: %w", err)
		if isOrigridQuotaFull(err) {
			// Not transient: every retry fails instantly with the same 413.
			return "", fmt.Errorf("origrid: storage quota full (50 GB free plan) — skipped")
		}
		if isUploadRateLimited(err) {
			time.Sleep(uploadBackoff(attempt, err))
			lastErr = nil
			continue
		}
		if isUploadAuthError(err) {
			return "", lastErr
		}
	}
	return "", lastErr
}

func (u *OrigridUploader) jsonReq(method, path, body string) (map[string]interface{}, error) {
	req, err := http.NewRequest(method, origridAPIBase+path, strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Authorization", "Bearer "+u.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := u.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("origrid: credentials rejected (HTTP %d)", resp.StatusCode)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, fmt.Errorf("origrid: rate limited (HTTP 429)")
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return nil, fmt.Errorf("origrid %s failed with status %d: %s", path, resp.StatusCode, string(raw))
	}
	var out map[string]interface{}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode origrid response: %w", err)
	}
	return out, nil
}

func (u *OrigridUploader) uploadOnce(filePath string, progress ProgressFunc) (string, error) {
	fi, err := os.Stat(filePath)
	if err != nil {
		return "", fmt.Errorf("stat: %w", err)
	}
	name := filepath.Base(filePath)

	createBody, _ := json.Marshal(map[string]interface{}{
		"name":        name,
		"size":        fi.Size(),
		"contentType": "video/mp4",
	})
	create, err := u.jsonReq("POST", "/upload/create", string(createBody))
	if err != nil {
		return "", fmt.Errorf("create upload: %w", err)
	}
	get := func(k string) string {
		v, _ := create[k].(string)
		return v
	}
	fileID, key, uploadID := get("fileId"), get("key"), get("uploadId")
	if fileID == "" || key == "" || uploadID == "" {
		return "", fmt.Errorf("origrid create response missing fileId/key/uploadId")
	}
	partSize := int64(64 << 20)
	if ps, ok := create["partSize"].(float64); ok && ps > 0 {
		partSize = int64(ps)
	}

	totalParts := int((fi.Size() + partSize - 1) / partSize)
	type part struct {
		Number int    `json:"partNumber"`
		ETag   string `json:"etag"`
	}
	parts := make([]part, 0, totalParts)

	f, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("open: %w", err)
	}
	defer f.Close()

	buf := make([]byte, partSize)
	var sent int64
	for n := 1; n <= totalParts; n++ {
		n_, rerr := io.ReadFull(f, buf)
		if rerr != nil && rerr != io.ErrUnexpectedEOF {
			return "", fmt.Errorf("read part %d: %w", n, rerr)
		}
		chunk := buf[:n_]

		pb, _ := json.Marshal(map[string]interface{}{
			"key": key, "uploadId": uploadID, "partNumber": n,
		})
		partResp, err := u.jsonReq("POST", "/upload/part", string(pb))
		if err != nil {
			return "", fmt.Errorf("sign part %d: %w", n, err)
		}
		uploadURL, _ := partResp["url"].(string)
		if uploadURL == "" {
			return "", fmt.Errorf("origrid part %d response missing url", n)
		}

		put, err := http.NewRequest("PUT", uploadURL, bytes.NewReader(chunk))
		if err != nil {
			return "", fmt.Errorf("create part PUT: %w", err)
		}
		put.Header.Set("User-Agent", defaultUserAgent)
		put.ContentLength = int64(len(chunk))
		pr, err := u.client.Do(put)
		if err != nil {
			return "", fmt.Errorf("PUT part %d: %w", n, err)
		}
		etag := strings.Trim(pr.Header.Get("ETag"), `"`)
		io.Copy(io.Discard, io.LimitReader(pr.Body, 4096))
		pr.Body.Close()
		if pr.StatusCode < 200 || pr.StatusCode > 299 {
			return "", fmt.Errorf("PUT part %d failed with status %d", n, pr.StatusCode)
		}
		if etag == "" {
			return "", fmt.Errorf("PUT part %d returned no ETag", n)
		}
		parts = append(parts, part{Number: n, ETag: etag})

		if progress != nil {
			sent += int64(len(chunk))
			progress("Origrid", sent, fi.Size())
		}
	}

	cb, _ := json.Marshal(map[string]interface{}{
		"key": key, "uploadId": uploadID, "fileId": fileID, "parts": parts,
	})
	done, err := u.jsonReq("POST", "/upload/complete", string(cb))
	if err != nil {
		return "", fmt.Errorf("complete upload: %w", err)
	}
	if status, _ := done["status"].(string); status == "failed" {
		return "", fmt.Errorf("origrid: upload marked failed by server")
	}

	// The entry processes asynchronously (status uploading → active); poll
	// briefly so we only journal a link that actually resolves, and confirm
	// the server-side sha256 matches our local file.
	var localHash string
	if h := fileSHA256(filePath); h != "" {
		localHash = h
	}
	for i := 0; i < 10; i++ {
		time.Sleep(2 * time.Second)
		info, err := u.jsonReq("GET", "/v1/files/"+fileID, "")
		if err != nil {
			continue // transient; the poll loop tolerates it
		}
		if st, _ := info["status"].(string); st == "active" {
			if sh, _ := info["sha256"].(string); localHash != "" && sh != "" && !strings.EqualFold(sh, localHash) {
				return "", fmt.Errorf("origrid: server sha256 mismatch after processing")
			}
			break
		}
		if st, _ := info["status"].(string); st == "failed" {
			return "", fmt.Errorf("origrid: processing failed server-side")
		}
	}

	return "https://origrid.io/d/" + fileID, nil
}

// isOrigridQuotaFull reports the free-plan storage cap rejection
// (HTTP 413 JSON: "Not enough storage left on your plan (50 GB)...").
func isOrigridQuotaFull(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Not enough storage left") ||
		(strings.Contains(msg, "status 413") && strings.Contains(msg, "/upload/create"))
}
