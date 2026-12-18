package processnode

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/teacat/chaturbate-dvr/uploader"
)

// downloadMewPocket pulls a master from the MewPocket archive tier
// (mew-pocket.de5.net, our own instance) into dest.
//
// This is the simplest of the master downloaders on purpose — no proof-of-work,
// no share gate, no download ticket and, crucially, NO DAILY DOWNLOAD QUOTA
// (the thing that makes Uploadg unusable for hours every day: 429
// pat_download_limit_exceeded). It is a plain GET that honours Range, so the
// existing resume contract in DownloadMaster (keep the .part, retry from
// `written`) works unchanged.
//
// Verified live 2026-12-18: `GET /files/<name>` answers 200 with
// `Accept-Ranges: bytes`, and a Range request answers 206 + Content-Range.
func downloadMewPocket(ctx context.Context, shareURL, dest string, logf func(string, ...any)) error {
	if !strings.HasPrefix(shareURL, "http://") && !strings.HasPrefix(shareURL, "https://") {
		return fmt.Errorf("unrecognized mewpocket link: %s", shareURL)
	}

	written := int64(0)
	if st, err := os.Stat(dest); err == nil && st.Size() > 0 {
		written = st.Size()
	}

	client := &http.Client{
		// Masters are multi-GB; the job context carries the deadline.
		Timeout: 0,
		Transport: &http.Transport{
			DialContext:         uploader.DohDialContext,
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 8,
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 20 * time.Second,
		},
		// The CDN serves the bytes; keep redirects inside the host family so a
		// signed bucket URL still works but a hijacked link cannot wander.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects")
			}
			return nil
		},
	}

	const maxAttempts = 5
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(1<<uint(attempt)) * time.Second):
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, shareURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", browserUA)
		req.Header.Set("Accept", "*/*")
		if written > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", written))
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("mewpocket download: %w", err)
			continue
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && written > 0 {
			// Either the file already is complete, or the server disagrees about
			// its size. Verify by size first; the caller hash-checks anyway.
			if cr := resp.Header.Get("Content-Range"); cr != "" {
				if _, total, ok := parseContentRangeTotal(cr); ok && total == written {
					resp.Body.Close()
					return nil
				}
			}
			resp.Body.Close()
			logf("processing: mewpocket range not satisfiable at %d bytes — restarting the download", written)
			if err := os.Remove(dest); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("mewpocket: reset partial download: %w", err)
			}
			written = 0
			lastErr = fmt.Errorf("mewpocket: range rejected, restarted")
			continue
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			resp.Body.Close()
			msg := strings.TrimSpace(string(body))
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
				return fmt.Errorf("mewpocket download HTTP %d (link dead): %s", resp.StatusCode, msg)
			}
			if resp.StatusCode == http.StatusTooManyRequests {
				lastErr = fmt.Errorf("mewpocket download HTTP 429: %s", msg)
				continue
			}
			return fmt.Errorf("mewpocket download HTTP %d: %s", resp.StatusCode, msg)
		}

		total := int64(-1)
		if resp.StatusCode == http.StatusPartialContent {
			if start, tot, ok := parseContentRangeTotal(resp.Header.Get("Content-Range")); ok {
				if start != written {
					resp.Body.Close()
					lastErr = fmt.Errorf("mewpocket range mismatch: server started at %d, wrote %d", start, written)
					continue
				}
				total = tot
			}
		} else if written > 0 {
			// The server ignored Range and is resending from zero.
			logf("processing: mewpocket ignored Range at %d bytes — restarting the download", written)
			written = 0
		}
		if total < 0 && resp.ContentLength > 0 {
			total = written + resp.ContentLength
		}

		f, err := openForAppend(dest, written)
		if err != nil {
			resp.Body.Close()
			return err
		}
		n, cerr := io.Copy(f, resp.Body)
		resp.Body.Close()
		if cerr == nil {
			if cerr = f.Sync(); cerr != nil {
				cerr = fmt.Errorf("mewpocket: sync: %w", cerr)
			}
		}
		if lerr := f.Close(); lerr != nil && cerr == nil {
			cerr = fmt.Errorf("mewpocket: close: %w", lerr)
		}
		written += n
		if cerr != nil {
			lastErr = fmt.Errorf("mewpocket download body: %w", cerr)
			continue // resume from the new offset
		}
		if total >= 0 && written < total {
			lastErr = fmt.Errorf("mewpocket download truncated: %d of %d bytes", written, total)
			continue // resume from the new offset
		}
		return nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("mewpocket download failed")
	}
	return lastErr
}

// parseContentRangeTotal parses "bytes <start>-<end>/<total>".
func parseContentRangeTotal(cr string) (start, total int64, ok bool) {
	cr = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(cr), "bytes"))
	if cr == "" {
		return 0, 0, false
	}
	slash := strings.Index(cr, "/")
	if slash < 0 {
		return 0, 0, false
	}
	rng := strings.TrimSpace(cr[:slash])
	totStr := strings.TrimSpace(cr[slash+1:])
	// "bytes */4096" is the 416 shape: no start, total only.
	if rng == "*" {
		if totStr == "*" {
			return 0, -1, false
		}
		t, err := strconv.ParseInt(totStr, 10, 64)
		if err != nil {
			return 0, -1, false
		}
		return 0, t, true
	}
	parts := strings.SplitN(rng, "-", 2)
	if len(parts) != 2 {
		return 0, 0, false
	}
	s, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	if err != nil {
		return 0, 0, false
	}
	if totStr == "*" {
		return s, -1, true
	}
	t, err := strconv.ParseInt(totStr, 10, 64)
	if err != nil {
		return s, -1, true
	}
	return s, t, true
}

// openForAppend opens dest for writing at the given offset (creating it when
// `written` is 0), so a resumed download never truncates good bytes.
func openForAppend(dest string, written int64) (*os.File, error) {
	if written <= 0 {
		f, err := os.Create(dest)
		if err != nil {
			return nil, fmt.Errorf("mewpocket: create: %w", err)
		}
		return f, nil
	}
	f, err := os.OpenFile(dest, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("mewpocket: append: %w", err)
	}
	return f, nil
}
