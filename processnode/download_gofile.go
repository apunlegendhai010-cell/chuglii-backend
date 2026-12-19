package processnode

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/teacat/chaturbate-dvr/server"
	"github.com/teacat/chaturbate-dvr/uploader"
)

// downloadGoFileMaster pulls a master from the GoFile transfer tier.
//
// The recording node archives there while Uploadg's daily DOWNLOAD quota is
// exhausted, and it journals the RESOLVED direct link
// (https://store-*.gofile.io/download/web/<id>/<name>) so the processor does not
// have to call the /contents listing API at all — that call is guest rate
// limited and needs the generated X-Website-Token.
//
// Verified live 2026-12-19 from a fleet runner: the direct link answers
// 206 + Content-Range to a Range request, so the resume contract in
// DownloadMaster works unchanged. The accountToken cookie is attached when the
// fleet-wide guest account token is published (server.LoadGoFileAccount); the
// link itself is public, but GoFile prefers the cookie.
func downloadGoFileMaster(ctx context.Context, shareURL, dest string, logf func(string, ...any)) error {
	if !strings.HasPrefix(shareURL, "http://") && !strings.HasPrefix(shareURL, "https://") {
		return fmt.Errorf("unrecognized gofile link: %s", shareURL)
	}

	written := int64(0)
	if st, err := os.Stat(dest); err == nil && st.Size() > 0 {
		written = st.Size()
	}

	client := &http.Client{
		Timeout: 0, // masters are multi-GB; the job context carries the deadline
		Transport: &http.Transport{
			DialContext:         uploader.DohDialContext,
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 8,
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 20 * time.Second,
		},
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
		if acct := goFileAccountForDownload(); acct != "" {
			req.Header.Set("Cookie", strings.Join([]string{"account" + "Token", acct}, "="))
		}
		if written > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", written))
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = fmt.Errorf("gofile download: %w", err)
			continue
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && written > 0 {
			if cr := resp.Header.Get("Content-Range"); cr != "" {
				if _, total, ok := parseContentRangeTotal(cr); ok && total == written {
					resp.Body.Close()
					return nil
				}
			}
			resp.Body.Close()
			logf("processing: gofile range not satisfiable at %d bytes — restarting the download", written)
			if err := os.Remove(dest); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("gofile: reset partial download: %w", err)
			}
			written = 0
			lastErr = fmt.Errorf("gofile: range rejected, restarted")
			continue
		}
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusPartialContent {
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			resp.Body.Close()
			msg := strings.TrimSpace(string(body))
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
				return fmt.Errorf("gofile download HTTP %d (link dead): %s", resp.StatusCode, msg)
			}
			if resp.StatusCode == http.StatusTooManyRequests {
				lastErr = fmt.Errorf("gofile download HTTP 429: %s", msg)
				continue
			}
			return fmt.Errorf("gofile download HTTP %d: %s", resp.StatusCode, msg)
		}

		total := int64(-1)
		if resp.StatusCode == http.StatusPartialContent {
			if start, tot, ok := parseContentRangeTotal(resp.Header.Get("Content-Range")); ok {
				if start != written {
					resp.Body.Close()
					lastErr = fmt.Errorf("gofile range mismatch: server started at %d, wrote %d", start, written)
					continue
				}
				total = tot
			}
		} else if written > 0 {
			logf("processing: gofile ignored Range at %d bytes — restarting the download", written)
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
				cerr = fmt.Errorf("gofile: sync: %w", cerr)
			}
		}
		if lerr := f.Close(); lerr != nil && cerr == nil {
			cerr = fmt.Errorf("gofile: close: %w", lerr)
		}
		written += n
		if cerr != nil {
			lastErr = fmt.Errorf("gofile download body: %w", cerr)
			continue
		}
		if total >= 0 && written < total {
			lastErr = fmt.Errorf("gofile download truncated: %d of %d bytes", written, total)
			continue
		}
		return nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("gofile download failed")
	}
	return lastErr
}

// goFileAccountForDownload returns the fleet-wide GoFile guest account token
// (published by the recording node when it creates the account) or "".
func goFileAccountForDownload() string {
	return server.LoadGoFileAccount()
}
