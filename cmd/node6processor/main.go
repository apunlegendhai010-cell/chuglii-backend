// node6processor — the dormant dedicated processor node (Phase 4).
//
// Runs on the dedicated box with all storage on D:\videos. It does NOT
// record: it heartbeats as node-6, scans for recordings missing archive
// (master) copies, and — only when a machine-downloadable source is enabled
// via PROCESSOR_SOURCES — re-masters them through the same journal-only
// upload path the recording pipeline uses.
//
// Until a viable source exists (AnonMP4 525s; everything else premium- or
// Turnstile-gated — see docs/UPLOAD_HOST_RESEARCH_2026-12-15.md "Plan A"),
// this process is a heartbeat + queue report. That is the intended state.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/processor"
	"github.com/teacat/chaturbate-dvr/server"
	"github.com/teacat/chaturbate-dvr/uploader"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func main() {
	url := os.Getenv("SUPABASE_URL")
	key := os.Getenv("SUPABASE_SERVICE_ROLE_KEY")
	if url == "" || key == "" {
		log.Fatal("node6processor: SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are required")
	}

	cfg := processor.DefaultConfig()
	cfg.NodeID = envOr("NODE_ID", "node-6")
	cfg.WorkDir = envOr("PROCESSOR_WORK_DIR", `D:\videos`)
	cfg.PollInterval = time.Duration(envInt("PROCESSOR_POLL_MINUTES", 5)) * time.Minute
	cfg.BatchSize = envInt("PROCESSOR_BATCH", 2)
	cfg.ScanDepth = envInt("PROCESSOR_SCAN_DEPTH", 500)
	if s := strings.TrimSpace(os.Getenv("PROCESSOR_SOURCES")); s != "" && !strings.EqualFold(s, "none") {
		for _, name := range strings.Split(s, ",") {
			if name = strings.TrimSpace(name); name != "" {
				cfg.Sources = append(cfg.Sources, name)
			}
		}
	}

	if err := cfg.EnsureDirs(); err != nil {
		log.Fatalf("node6processor: work dir setup failed: %v", err)
	}
	log.Printf("[node-6] work dir %s (scratch %s, stage %s)", cfg.WorkDir, cfg.ScratchDir(), cfg.StageDir())

	client := database.NewClient(strings.TrimRight(url, "/"), key)

	p := processor.New(cfg)

	// Supabase wiring: recordings queue + master-done set + journal writes.
	p.FetchRecordings = func(limit int) ([]processor.QueueItem, error) {
		return fetchRecordings(client, limit)
	}
	p.FetchMasterDone = func(filenames []string) (map[string]bool, error) {
		entries, err := client.GetJournalMasterSuccessesFor(filenames)
		if err != nil {
			return nil, err
		}
		done := make(map[string]bool, len(entries))
		for _, e := range entries {
			done[e.Filename] = true
		}
		return done, nil
	}
	p.JournalMaster = func(item processor.QueueItem, fileHash, host, status, link string, size int64, errMsg string) error {
		return server.SaveJournalEntry(fileHash, item.Filename, host, status, link, size, errMsg)
	}
	p.Heartbeat = func(nodeID string) error {
		host, _ := os.Hostname()
		return client.UpsertNode(&database.Node{
			NodeID:          nodeID,
			Hostname:        host,
			InstanceLabel:   os.Getenv("INSTANCE_LABEL"),
			SoftwareVersion: envOr("SOFTWARE_VERSION", "processor-dormant"),
			Status:          "online",
			CurrentLoad:     0,
			WebURL:          os.Getenv("NODE_WEB_URL"),
		})
	}

	// Wire the real archive uploader, downloader and ffmpeg remux through the
	// package hooks (nil-safe stubs keep the package unit-testable).
	mu := uploader.NewMastersUploader()
	processor.SetUploadMasters(func(path string) []processor.MasterResult {
		out := make([]processor.MasterResult, 0)
		for _, r := range mu.Upload(path) {
			out = append(out, processor.MasterResult{Host: r.Host, Link: r.DownloadLink, Err: r.Error})
		}
		return out
	})
	processor.SetRemux(remuxFFmpeg)
	processor.SetDownloadFile(downloadHTTP)

	if p.Cfg.IsDormant(p.Registry) {
		log.Printf("[node-6] DORMANT: no machine-download source available (PROCESSOR_SOURCES unset/none). Heartbeat + queue reporting only.")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go p.HeartbeatLoop(ctx, 60*time.Second)
	p.WorkerLoop(ctx)
	log.Printf("[node-6] stopped cleanly")
}

// fetchRecordings pulls up to limit recent recordings via PostgREST.
func fetchRecordings(client *database.Client, limit int) ([]processor.QueueItem, error) {
	rows, err := client.GetRecentRecordings(limit)
	if err != nil {
		return nil, err
	}
	out := make([]processor.QueueItem, 0, len(rows))
	for _, r := range rows {
		out = append(out, processor.QueueItem{
			RecordingID: r.ID,
			Filename:    r.Filename,
			FileSize:    r.Filesize,
			EmbedURL:    r.EmbedURL,
			CreatedAt:   r.CreatedAt,
		})
	}
	return out, nil
}

// downloadHTTP streams a direct media URL to disk with resumable-friendly
// semantics (plain streaming is enough for a single-shot re-master job).
func downloadHTTP(ctx context.Context, url, dest string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("download HTTP %d", resp.StatusCode)
	}
	f, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.Copy(f, resp.Body)
	return err
}

// remuxFFmpeg remuxes in -> out without re-encoding (FINALIZE_MODE=remux).
func remuxFFmpeg(ctx context.Context, in, out string) error {
	cmd := exec.CommandContext(ctx, "ffmpeg", "-y", "-i", in, "-c", "copy", "-movflags", "+faststart", out)
	out2, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("ffmpeg: %v: %s", err, strings.TrimSpace(string(out2)))
	}
	return nil
}
