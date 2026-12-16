package uploader

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// asiaStreamAPIBase and asiaStreamEmbedBase are vars so tests can point them
// at fake servers.
//
// AsiaStream (asiastreampro.com; player on streamasia.live) exposes a
// SibSoft-style REST API on the main domain (the older blog posts pointing at
// api.asiastream.net with Bearer auth are stale — that host does not even
// resolve; verified 2026-12-15):
//
//	GET  /api/upload/server?key=      -> nearest upload node (documented)
//	POST /api/upload                  -> api_key + file  (verified live)
//	POST /api/transcode/upload-chunk  -> X-API-Key header, videoId/chunkIndex/
//	                                     totalChunks/title/file fields (verified)
//	POST /api/transcode/upload-finalize -> JSON body {videoId,totalChunks,...}
//
// Both the direct POST and the full chunked round-trip were verified live
// with real uploads on 2026-12-15; the finalize response marks the file
// "processing" and it appears in /api/file/list as ready with
// download_url https://streamasia.live/e/<code>.
//
// Why AsiaStream is in the fleet: their WJunction threads promise "100% Free
// Lifetime Storage (Guaranteed: NEVER Deleted!)" and 18+ adult-friendly
// hosting. It is a NEW host (first threads Nov 2026) — treat it as a
// redundancy host, never a permanence anchor, until it has a track record.
//
// Speed note: the chunked endpoint exists so large uploads can use several
// parallel connections (8 MB chunks, same videoId, X-Preferred-Worker header
// pinning from the response's X-Asia-Upload-Node). Measured on a residential
// link, single-connection throughput to AsiaStream was ~1.8 MB/s; parallel
// chunking attacks that per-connection cap. From datacenter runners the gain
// is smaller but still real when the host throttles per connection.
var (
	asiaStreamAPIBase   = "https://asiastreampro.com/api"
	asiaStreamEmbedBase = "https://streamasia.live"
	// asiaStreamWait is stubbed in tests so retry backoff never sleeps.
	asiaStreamWait = time.Sleep
)

// asiaStreamDirectLimit: files above this size use the chunked transcode upload
// because Cloudflare rejects proxied request bodies over 100 MB with 413.
const asiaStreamDirectLimit = 90 << 20

// AsiaStreamUploader uploads files to asiastreampro.com.
//
// Provisioning is env-only (ASIASTREAM_API_KEY, single key or comma-separated
// ring). ASIASTREAM_CHUNKS (default 1) selects the chunked path: N chunks of
// 8 MB sent by up to 4 concurrent connections, falling back to the direct
// POST if any chunk leg fails — the direct path is always the safe default.
type AsiaStreamUploader struct {
	keys    *keyRing
	client  *http.Client
	chunks  int
	workers int // parallel 8 MB chunk connections (default 4; max 4)
}

// NewAsiaStreamUploader creates a new AsiaStream uploader instance.
func NewAsiaStreamUploader() *AsiaStreamUploader {
	ring := buildRingFromEnv("ASIASTREAM_API_KEY", "")
	ring.host = "AsiaStream"
	chunks := 1
	if v := strings.TrimSpace(os.Getenv("ASIASTREAM_CHUNKS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 1 && n <= 16 {
			chunks = n
		}
	}
	workers := 3
	if v := strings.TrimSpace(os.Getenv("ASIASTREAM_CHUNK_WORKERS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 1 && n <= 4 {
			workers = n
		}
	}
	return &AsiaStreamUploader{
		keys:    ring,
		chunks:  chunks,
		workers: workers,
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

// Upload uploads a file to AsiaStream and returns the embed link.
func (u *AsiaStreamUploader) Upload(filePath string) (string, error) {
	return u.UploadWithProgress(filePath, nil)
}

// UploadWithProgress uploads a file to AsiaStream and reports progress.
//
// Direct path: single streamed multipart POST to /api/upload (api_key + file),
// response {"status":200,"result":[{"filecode":"vid_...","url":"https://
// streamasia.live/e/vid_..."}]}. Chunked path (ASIASTREAM_CHUNKS>1): 8 MB
// chunks posted in parallel, then /api/transcode/upload-finalize; any chunk
// failure falls back to the direct path so a WAF hiccup never costs the file.
func (u *AsiaStreamUploader) UploadWithProgress(filePath string, progress ProgressFunc) (string, error) {
	if u.keys.count() == 0 {
		return "", fmt.Errorf("AsiaStream API key not configured")
	}

	release, ok := acquireHostSem("AsiaStream")
	if !ok {
		return "", fmt.Errorf("asiastream: upload slot busy — host saturated, skipped this attempt (deadline exceeded)")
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
	keyCount := u.keys.count()
	maxAttempts := 3
	if keyCount > maxAttempts {
		maxAttempts = keyCount
	}
	authFailures := 0
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if attempt > 1 {
			time.Sleep(uploadBackoff(attempt-2, lastErr))
		}

		// Cloudflare fronts asiastreampro.com and rejects any proxied request
		// body over 100 MB with 413, so files above the direct limit must use
		// the chunked transcode path even when ASIASTREAM_CHUNKS is unset.
		useChunked := u.chunks > 1
		if !useChunked {
			if fi, serr := os.Stat(filePath); serr == nil && fi.Size() > asiaStreamDirectLimit {
				useChunked = true
			}
		}
		var link string
		var err error
		if useChunked {
			link, err = u.uploadChunked(filePath, u.keys.current(), wrapped)
			if err != nil {
				// Never fall back to the direct POST for files above the 90 MB
				// Cloudflare cap: that streams the whole multi-GB body only to
				// get 413 (observed live: queenafina hung 10+ min in fallback
				// direct upload after a chunk hiccup). Let the outer retry loop
				// retry the chunked path instead.
				if fi, serr := os.Stat(filePath); serr != nil || fi.Size() <= asiaStreamDirectLimit {
					link, err = u.uploadDirect(filePath, u.keys.current(), wrapped)
				}
			}
		} else {
			link, err = u.uploadDirect(filePath, u.keys.current(), wrapped)
		}
		if err == nil {
			return link, nil
		}
		lastErr = fmt.Errorf("upload file: %w", err)

		if bodyFullySent {
			return "", lastErr
		}
		// Rate limiting must be checked BEFORE the broad quota matcher:
		// "rate limit reached" contains "limit", which previously got
		// misclassified as a storage quota, rotated a perfectly valid key and
		// logged the misleading "storage quota full" / "all keys exhausted".
		if isUploadRateLimited(err) {
			if useChunked {
				// sendChunk already retried this chunk with backoff; restarting
				// a multi-GB chunked upload from byte zero only multiplies the
				// throttling. Surface the real cause instead.
				return "", fmt.Errorf("AsiaStream rate limited: %w", lastErr)
			}
			asiaStreamWait(uploadBackoff(attempt, err))
			continue
		}
		if isDoodStreamQuotaError(err) {
			u.keys.rotateReason("storage quota full: " + firstLine(err.Error()))
			if keyCount > 1 {
				continue
			}
			// A single valid key hitting a quota/limit is not "no working
			// keys": surface the real provider message so the caller can
			// classify/back off on the actual cause instead of falsely
			// reporting all keys exhausted.
			return "", fmt.Errorf("AsiaStream quota/limit: %w", lastErr)
		}
		if isDoodStreamAuthError(err) {
			u.keys.rotateReason("authentication rejected: " + firstLine(err.Error()))
			authFailures++
			if keyCount > 1 && authFailures < keyCount {
				continue
			}
			return "", fmt.Errorf("AsiaStream upload failed: all keys exhausted: %w", lastErr)
		}
	}

	// Surface the real last cause (network error, 5xx, etc.), never a bogus
	// "all keys exhausted".
	return "", lastErr
}

// asiaStreamUploadResponse is the direct-upload shape (verified live):
// {"status":200,"msg":"OK","result":[{"filecode":"vid_7c6fyktu","fn":...,
//
//	"status":"200","url":"https://streamasia.live/e/vid_7c6fyktu"}]}
type asiaStreamUploadResponse struct {
	Status int              `json:"status"`
	Msg    string           `json:"msg"`
	Result []doodStreamFile `json:"result"`
	Files  []doodStreamFile `json:"files"`
}

func (r asiaStreamUploadResponse) file() (doodStreamFile, bool) {
	for _, f := range r.Result {
		if asiaStreamFileCode(f) != "" {
			return f, true
		}
	}
	for _, f := range r.Files {
		if asiaStreamFileCode(f) != "" {
			return f, true
		}
	}
	return doodStreamFile{}, false
}

// asiaStreamFileCode returns the file's code, preferring the code fields over
// the URL fields so the caller can rebuild the embed URL on the canonical
// player domain.
func asiaStreamFileCode(f doodStreamFile) string {
	for _, v := range []string{f.Filecode, f.FileCode} {
		if c := doodStreamCode(v); c != "" {
			return c
		}
	}
	for _, v := range []string{f.URL, f.DownloadURL, f.ProtectedEmbed, f.ProtectedDL} {
		if c := doodStreamCode(v); c != "" {
			return c
		}
	}
	return ""
}

// newAsiaStreamVideoID mints a videoId for the chunked path: their API accepts
// arbitrary client-chosen ids ("vid_speedtest1" verified live) and reuses the
// value as the file_code, so it must be unique per upload.
func newAsiaStreamVideoID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("vid_%d", time.Now().UnixNano())
	}
	return "vid_" + hex.EncodeToString(b[:])
}

// uploadDirect performs the verified single-request upload.
func (u *AsiaStreamUploader) uploadDirect(filePath, key string, progress ProgressFunc) (string, error) {
	body, contentLen, contentType, file, err := multipartStreamWithProgress(
		map[string]string{"api_key": key},
		"file", filePath, "AsiaStream", progress,
	)
	if err != nil {
		return "", fmt.Errorf("multipart stream: %w", err)
	}
	defer file.Close()

	req, err := http.NewRequest("POST", asiaStreamAPIBase+"/upload", body)
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Referer", "https://asiastreampro.com/")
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

	var uploadResp asiaStreamUploadResponse
	if err := json.NewDecoder(resp.Body).Decode(&uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w", err)
	}

	f, ok := uploadResp.file()
	if !ok {
		msg := strings.TrimSpace(uploadResp.Msg)
		if msg == "" {
			msg = "no file code in response"
		}
		return "", fmt.Errorf("upload rejected: status %d (msg: %s)", uploadResp.Status, msg)
	}
	if uploadResp.Status != 200 && uploadResp.Status != 0 {
		return "", fmt.Errorf("upload failed: status %d (msg: %s)", uploadResp.Status, strings.TrimSpace(uploadResp.Msg))
	}

	// Prefer the server-provided URL (verified live: streamasia.live/e/<code>);
	// rebuild it from the code when the URL field is missing.
	if f.URL != "" || f.DownloadURL != "" {
		if f.URL != "" {
			return f.URL, nil
		}
		return f.DownloadURL, nil
	}
	return asiaStreamEmbedBase + "/e/" + asiaStreamFileCode(f), nil
}

var asiaStreamChunkSize = int64(8 << 20) // 8 MB, per their docs; var so tests can shrink it

// uploadChunked uploads via the resumable chunk endpoint with limited
// parallelism, then finalizes. Returned errors are always retryable-safe:
// the caller falls back to uploadDirect on any chunked-path failure.
func (u *AsiaStreamUploader) uploadChunked(filePath, key string, progress ProgressFunc) (string, error) {
	f, err := os.Open(filePath)
	if err != nil {
		return "", fmt.Errorf("open file: %w", err)
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat file: %w", err)
	}
	total := fi.Size()
	if total < asiaStreamChunkSize {
		// One 8 MB chunk of a smaller file is pointless overhead — go direct.
		return "", fmt.Errorf("file smaller than one chunk; direct upload is faster")
	}

	totalChunks := int((total + asiaStreamChunkSize - 1) / asiaStreamChunkSize)
	videoID := newAsiaStreamVideoID()

	// Read one chunk on demand with ReadAt (safe for concurrent workers) so
	// only workers × 8 MB are in RAM at any time. Pre-loading every chunk
	// allocated the whole file in memory (a 2.8 GB video = 2.8 GB RAM per
	// upload; five workers OOM'd the 16 GB runner).
	readChunk := func(index int) ([]byte, error) {
		offset := int64(index) * asiaStreamChunkSize
		size := asiaStreamChunkSize
		if offset+size > total {
			size = total - offset
		}
		buf := make([]byte, size)
		n, rerr := f.ReadAt(buf, offset)
		if rerr != nil && rerr != io.EOF {
			return nil, fmt.Errorf("read chunk %d: %w", index, rerr)
		}
		return buf[:n], nil
	}

	// Progress aggregation: sum bytes sent across chunk workers so the UI sees
	// one coherent progress bar for the whole file.
	var mu sync.Mutex
	var sent int64
	perChunk := func(chunkBytes int64) {
		mu.Lock()
		sent += chunkBytes
		cur := sent
		mu.Unlock()
		if progress != nil {
			progress("AsiaStream", cur, total)
		}
	}

	// Chunks are stored per upload node (eu2/nl1/...): an unpinned upload
	// spreads chunks across nodes and /upload-finalize then reports
	// "Missing chunks: found N/M" because it only sees one node's store
	// (verified live 2026-12-16). Send chunk 0 alone first to learn the node
	// from X-Asia-Upload-Node, then pin every remaining chunk and the
	// finalize call to that node via X-Preferred-Worker.
	firstData, err := readChunk(0)
	if err != nil {
		return "", fmt.Errorf("chunked upload failed: %w", err)
	}
	pinnedNode, err := u.sendChunk(key, videoID, 0, totalChunks, firstData, perChunk, "")
	if err != nil {
		return "", fmt.Errorf("chunked upload failed: %w", err)
	}
	firstData = nil

	// Parallel chunk connections: the default used to be u.chunks (=1 unless
	// ASIASTREAM_CHUNKS was set) even on the forced chunked path, so a 2.8 GB
	// upload ran hundreds of 8 MB chunks sequentially for 7-10 minutes and
	// held the whole job open (observed live on node-6). Use u.workers
	// (default 4, cap 4) now. If any chunk fails, stop the producer, wait for
	// in-flight chunks, and fall back to the direct upload in the caller.
	workers := u.workers
	if workers <= 0 {
		workers = u.chunks
	}
	if workers <= 1 {
		workers = 3
	}
	if workers > 4 {
		workers = 4
	}

	jobs := make(chan int)
	stop := make(chan struct{})
	var stopOnce sync.Once
	var firstErr error
	var errMu sync.Mutex
	fail := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
		stopOnce.Do(func() { close(stop) })
	}

	go func() {
		defer close(jobs)
		for i := 1; i < totalChunks; i++ {
			select {
			case jobs <- i:
			case <-stop:
				return
			}
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				data, rerr := readChunk(idx)
				if rerr != nil {
					fail(rerr)
					return
				}
				if _, serr := u.sendChunk(key, videoID, idx, totalChunks, data, perChunk, pinnedNode); serr != nil {
					fail(serr)
					return
				}
				data = nil
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return "", fmt.Errorf("chunked upload failed: %w", firstErr)
	}

	return u.finalizeChunked(key, videoID, totalChunks, filePath, pinnedNode)
}

// sendChunk posts one chunk; returns the X-Asia-Upload-Node header value for
// X-Preferred-Worker pinning on subsequent requests (best effort — the header
// was not always present during live testing). The chunk bytes are already in
// memory (8 MB), so the multipart body is built from the buffer instead of
// streaming from disk.
func (u *AsiaStreamUploader) sendChunk(key, videoID string, index, totalChunks int, data []byte, onBytes func(int64), preferredNode string) (string, error) {
	var buf bytes.Buffer
	_, contentType, err := multipartBuffer(
		map[string]string{
			"videoId":     videoID,
			"chunkIndex":  strconv.Itoa(index),
			"totalChunks": strconv.Itoa(totalChunks),
			"title":       videoID,
		},
		"file", "chunk.bin", data, &buf,
	)
	if err != nil {
		return "", fmt.Errorf("multipart buffer: %w", err)
	}
	payload := append([]byte(nil), buf.Bytes()...)

	const maxChunkAttempts = 4
	var lastErr error
	for attempt := 1; attempt <= maxChunkAttempts; attempt++ {
		node, retryable, err := u.sendChunkOnce(key, index, payload, contentType, preferredNode)
		if err == nil {
			if onBytes != nil {
				onBytes(int64(len(data)))
			}
			return node, nil
		}
		lastErr = err
		if !retryable || attempt == maxChunkAttempts {
			return "", lastErr
		}
		asiaStreamWait(uploadBackoff(attempt-1, err))
	}
	return "", lastErr
}

// sendChunkOnce posts one chunk once and reports whether a failure is
// transient enough to retry the same chunk (never the whole multi-GB file).
func (u *AsiaStreamUploader) sendChunkOnce(key string, index int, body []byte, contentType, preferredNode string) (string, bool, error) {
	reqCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, "POST", asiaStreamAPIBase+"/transcode/upload-chunk", bytes.NewReader(body))
	if err != nil {
		return "", false, fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("X-API-Key", key)
	req.Header.Set("Referer", "https://asiastreampro.com/")
	if preferredNode != "" {
		req.Header.Set("X-Preferred-Worker", preferredNode)
	}
	req.ContentLength = int64(len(body))

	resp, err := u.client.Do(req)
	if err != nil {
		return "", true, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	node := resp.Header.Get("X-Asia-Upload-Node")

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		chunkErr := fmt.Errorf("chunk %d failed with status %d: %s", index, resp.StatusCode, string(b))
		retryable := resp.StatusCode == http.StatusRequestTimeout ||
			resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode >= 500 ||
			isUploadRateLimited(chunkErr)
		return node, retryable, chunkErr
	}

	var chunkResp struct {
		Success     bool `json:"success"`
		ChunkIndex  int  `json:"chunkIndex"`
		Received    int  `json:"received"`
		TotalChunks int  `json:"totalChunks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&chunkResp); err != nil {
		// A truncated proxy response is worth one more try on the same chunk.
		return node, true, fmt.Errorf("decode chunk response: %w", err)
	}
	if !chunkResp.Success {
		return node, false, fmt.Errorf("chunk %d rejected by server", index)
	}
	return node, false, nil
}

// finalizeChunked tells the server to assemble the chunks.
func (u *AsiaStreamUploader) finalizeChunked(key, videoID string, totalChunks int, filePath, preferredNode string) (string, error) {
	payload, err := json.Marshal(map[string]interface{}{
		"videoId":     videoID,
		"totalChunks": totalChunks,
		"fileName":    videoID + ".mp4",
		"title":       videoID,
		"folderId":    "root",
	})
	if err != nil {
		return "", fmt.Errorf("marshal finalize: %w", err)
	}

	reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, "POST", asiaStreamAPIBase+"/transcode/upload-finalize", bytes.NewReader(payload))
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("User-Agent", defaultUserAgent)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", key)
	req.Header.Set("Referer", "https://asiastreampro.com/")
	if preferredNode != "" {
		req.Header.Set("X-Preferred-Worker", preferredNode)
	}
	req.ContentLength = int64(len(payload))

	resp, err := u.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("finalize failed with status %d: %s", resp.StatusCode, string(b))
	}

	var finResp struct {
		Success  bool   `json:"success"`
		VideoID  string `json:"videoId"`
		Status   string `json:"status"`
		Error    string `json:"error"`
		Filecode string `json:"filecode"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&finResp); err != nil {
		return "", fmt.Errorf("decode finalize response: %w", err)
	}
	if !finResp.Success {
		msg := strings.TrimSpace(finResp.Error)
		if msg == "" {
			msg = "finalize rejected"
		}
		return "", fmt.Errorf("finalize failed: %s", msg)
	}

	code := videoID
	if finResp.Filecode != "" {
		code = finResp.Filecode
	}
	return asiaStreamEmbedBase + "/e/" + code, nil
}
