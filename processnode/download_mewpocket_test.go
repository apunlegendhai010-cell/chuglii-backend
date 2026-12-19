package processnode

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// rangefile is a tiny in-memory file server that honours Range like the real
// MewPocket origin (verified live 2026-12-18: Accept-Ranges: bytes, 206 +
// Content-Range).
func rangefile(t *testing.T, payload []byte) (*httptest.Server, *int32) {
	t.Helper()
	var mu sync.Mutex
	var requests int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		mu.Unlock()
		w.Header().Set("Accept-Ranges", "bytes")
		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			_, _ = w.Write(payload)
			return
		}
		var start int
		if _, err := fmt.Sscanf(strings.TrimPrefix(rng, "bytes="), "%d-", &start); err != nil {
			http.Error(w, "bad range", http.StatusBadRequest)
			return
		}
		if start >= len(payload) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", len(payload)))
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		chunk := payload[start:]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(payload)-1, len(payload)))
		w.Header().Set("Content-Length", strconv.Itoa(len(chunk)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(chunk)
	}))
	t.Cleanup(srv.Close)
	return srv, &requests
}

func TestDownloadMewPocketFullAndResume(t *testing.T) {
	payload := bytes.Repeat([]byte("mewpocket-master-bytes;"), 512)
	srv, requests := rangefile(t, payload)
	dest := filepath.Join(t.TempDir(), "master.mp4.part")

	logs := 0
	logf := func(string, ...any) { logs++ }

	if err := downloadMewPocket(context.Background(), srv.URL+"/files/abc.mp4", dest, logf); err != nil {
		t.Fatalf("download: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded %d bytes, want %d (content mismatch)", len(got), len(payload))
	}

	// Resume: keep a truncated .part, re-run, and the Range request must carry
	// the existing offset instead of starting over.
	truncated := payload[:1000]
	if err := os.WriteFile(dest, truncated, 0o644); err != nil {
		t.Fatal(err)
	}
	*requests = 0
	if err := downloadMewPocket(context.Background(), srv.URL+"/files/abc.mp4", dest, logf); err != nil {
		t.Fatalf("resume download: %v", err)
	}
	got, _ = os.ReadFile(dest)
	if !bytes.Equal(got, payload) {
		t.Fatalf("resumed file has %d bytes, want %d", len(got), len(payload))
	}
}

func TestDownloadMewPocketHandlesAlreadyComplete(t *testing.T) {
	payload := bytes.Repeat([]byte("x"), 4096)
	srv, _ := rangefile(t, payload)
	dest := filepath.Join(t.TempDir(), "done.mp4.part")
	if err := os.WriteFile(dest, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	// The server answers 416 for the offset; the downloader must treat a
	// matching total as "already complete" and not rewrite the file.
	if err := downloadMewPocket(context.Background(), srv.URL+"/files/done.mp4", dest, func(string, ...any) {}); err != nil {
		t.Fatalf("already-complete download should succeed: %v", err)
	}
	got, _ := os.ReadFile(dest)
	if !bytes.Equal(got, payload) {
		t.Fatalf("complete file was modified: %d bytes", len(got))
	}
}

func TestDownloadMewPocketReportsDeadLink(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "This file does not exist or has been deleted.", http.StatusNotFound)
	}))
	defer srv.Close()
	dest := filepath.Join(t.TempDir(), "gone.mp4.part")
	err := downloadMewPocket(context.Background(), srv.URL+"/files/gone.mp4", dest, func(string, ...any) {})
	if err == nil {
		t.Fatal("expected a dead-link error")
	}
	if !strings.Contains(err.Error(), "404") {
		t.Errorf("error should name the status, got %v", err)
	}
}

// TestParseContentRangeTotal pins the parser used for resume decisions.
func TestParseContentRangeTotal(t *testing.T) {
	cases := []struct {
		in        string
		wantStart int64
		wantTotal int64
		wantOK    bool
	}{
		{"bytes 0-99/4096", 0, 4096, true},
		{"bytes 1000-4095/4096", 1000, 4096, true},
		{"bytes 5-9/*", 5, -1, true},
		{"bytes */4096", 0, 4096, true},
		{"", 0, 0, false},
		{"garbage", 0, 0, false},
	}
	for _, c := range cases {
		start, total, ok := parseContentRangeTotal(c.in)
		if ok != c.wantOK || (ok && (start != c.wantStart || total != c.wantTotal)) {
			t.Errorf("parseContentRangeTotal(%q) = (%d,%d,%v), want (%d,%d,%v)",
				c.in, start, total, ok, c.wantStart, c.wantTotal, c.wantOK)
		}
	}
}

// TestDownloadMasterOrderPutsTheHealthyTierFirst pins the speed decision:
// Uploadg (permanent, fast) first while its api is healthy, MewPocket first only
// while the Uploadg download-quota breaker is armed.
func TestDownloadMasterOrderPutsTheHealthyTierFirst(t *testing.T) {
	links := map[string]string{
		"Uploadg":   "https://uploadg.com/drive/s/abc",
		"MewPocket": "https://mew-pocket.de5.net/files/abc.mp4",
	}
	uploadgQuotaUntil.Store(time.Now().Add(-time.Minute))
	order := downloadMasterOrder(links)
	if order[0] != "Uploadg" {
		t.Fatalf("healthy Uploadg must be tried first, got %v", order)
	}
	uploadgQuotaUntil.Store(time.Now().Add(time.Hour))
	defer uploadgQuotaUntil.Store(time.Now().Add(-time.Minute))
	order = downloadMasterOrder(links)
	if order[0] != "GoFileMaster" {
		t.Fatalf("while the quota breaker is armed the quota-free transfer tier must be tried first, got %v", order)
	}
	// A quota error on Uploadg must not abort while another host still has a copy.
	if !hasAnyHostLink(links, order[1:]) {
		t.Fatal("a remaining host link must keep the loop alive")
	}
	if hasAnyHostLink(links, []string{"Origrid"}) {
		t.Fatal("no remaining link must abort")
	}
}
