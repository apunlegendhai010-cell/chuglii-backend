package processnode

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/teacat/chaturbate-dvr/channel"
	"github.com/teacat/chaturbate-dvr/config"
	"github.com/teacat/chaturbate-dvr/database"
	"github.com/teacat/chaturbate-dvr/server"
	"github.com/teacat/chaturbate-dvr/uploader"
)

// Logger is the small logging surface the processing node uses.
type Logger interface {
	Info(format string, a ...any)
	Warn(format string, a ...any)
	Error(format string, a ...any)
}

type stdLogger struct{}

func (stdLogger) Info(f string, a ...any)  { log.Printf("INFO "+f, a...) }
func (stdLogger) Warn(f string, a ...any)  { log.Printf("WARN "+f, a...) }
func (stdLogger) Error(f string, a ...any) { log.Printf("ERROR "+f, a...) }

// Config controls the dedicated processing node worker.
type Config struct {
	NodeID       string
	WorkDir      string
	PollInterval time.Duration
	MaxAttempts  int
	RetryBackoff time.Duration
	// Workers is how many queued recordings are processed concurrently. Each
	// job downloads its own master copy and uploads to all playback hosts;
	// the uploader's host semaphores keep per-host concurrency bounded.
	Workers int
	// JobTimeout caps a single job (download + ffmpeg + thumbnails + uploads)
	// so one wedged transfer cannot occupy a worker forever.
	JobTimeout time.Duration
	Logger     Logger
}

// DefaultConfig returns the processing-node defaults.
func DefaultConfig() Config {
	return Config{
		NodeID:       "node-6",
		WorkDir:      "D:\\videos",
		PollInterval: 20 * time.Second,
		MaxAttempts:  5,
		RetryBackoff: 10 * time.Minute,
		Workers:      3,
		JobTimeout:   60 * time.Minute,
		Logger:       stdLogger{},
	}
}

func (c *Config) ensureDirs() error {
	if err := os.MkdirAll(c.WorkDir, 0o755); err != nil {
		return err
	}
	return os.MkdirAll(c.scratchDir(), 0o755)
}

func (c *Config) scratchDir() string { return filepath.Join(c.WorkDir, "scratch") }

// Run is the processing node main loop. It never records and holds no
// channel: it heartbeats as a role='processor' node, claims queued jobs from
// processing_queue, downloads the master copy, processes and uploads it.
func Run(ctx context.Context, cfg Config) error {
	if cfg.Logger == nil {
		cfg.Logger = stdLogger{}
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 1
	}
	if cfg.JobTimeout <= 0 {
		cfg.JobTimeout = 60 * time.Minute
	}
	if err := cfg.ensureDirs(); err != nil {
		return fmt.Errorf("processor work dir: %w", err)
	}
	client := server.GetDBClient()
	if client == nil {
		return fmt.Errorf("processor: Supabase not configured")
	}

	// A processing row present at session boot belongs to a dead session
	// (the workflow concurrency group guarantees one processor session at a
	// time) — put it straight back on the queue instead of waiting for the
	// stale-claim timeout.
	if err := client.RequeueProcessingJobs(); err != nil {
		cfg.Logger.Warn("[%s] boot requeue of processing rows: %v", cfg.NodeID, err)
	}

	go heartbeatLoop(ctx, client, &cfg)

	cfg.Logger.Info("[%s] processing node started — work dir %s, %d worker(s), poll %s, job timeout %s",
		cfg.NodeID, cfg.WorkDir, cfg.Workers, cfg.PollInterval, cfg.JobTimeout)

	var wg sync.WaitGroup
	for i := 0; i < cfg.Workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			workerLoop(ctx, client, &cfg, idx)
		}(i)
	}
	wg.Wait()
	cfg.Logger.Info("[%s] processing node stopped", cfg.NodeID)
	return nil
}

// workerLoop claims and processes jobs until the session context ends.
func workerLoop(ctx context.Context, client *database.Client, cfg *Config, idx int) {
	for {
		if ctx.Err() != nil {
			return
		}
		job, err := client.ClaimNextProcessingJob(cfg.NodeID, cfg.MaxAttempts, cfg.RetryBackoff)
		if err != nil {
			cfg.Logger.Warn("[%s/w%d] claim job: %v", cfg.NodeID, idx, err)
			if !sleepCtx(ctx, cfg.PollInterval) {
				return
			}
			continue
		}
		if job == nil {
			if !sleepCtx(ctx, cfg.PollInterval) {
				return
			}
			continue
		}

		cfg.Logger.Info("[%s/w%d] claimed job %s (attempt %d/%d)", cfg.NodeID, idx, job.Filename, job.Attempts, cfg.MaxAttempts)
		jobCtx, cancel := context.WithTimeout(ctx, cfg.JobTimeout)
		jobErr := func() (err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("panic: %v", r)
				}
			}()
			return processJob(jobCtx, client, cfg, job)
		}()
		cancel()

		// Clean the scratch area on both outcomes.
		os.RemoveAll(filepath.Join(cfg.scratchDir(), job.ID))

		if jobErr != nil {
			if ctx.Err() != nil {
				// Session is ending — release the claim WITHOUT counting the
				// attempt as failed; the next session picks it up immediately.
				cfg.Logger.Info("[%s/w%d] session ending mid-job for %s — releasing to the queue", cfg.NodeID, idx, job.Filename)
				if rerr := client.ReleaseProcessingJob(job.ID, job.Attempts-1); rerr != nil {
					cfg.Logger.Warn("[%s/w%d] release job %s: %v", cfg.NodeID, idx, job.Filename, rerr)
				}
				return
			}
			cfg.Logger.Error("[%s/w%d] job %s failed (attempt %d/%d): %v", cfg.NodeID, idx, job.Filename, job.Attempts, cfg.MaxAttempts, jobErr)
			if ferr := client.FailProcessingJob(job.ID, jobErr.Error()); ferr != nil {
				cfg.Logger.Warn("[%s/w%d] could not record failure for %s: %v", cfg.NodeID, idx, job.Filename, ferr)
			}
			continue
		}
		if cerr := client.CompleteProcessingJob(job.ID); cerr != nil {
			cfg.Logger.Error("[%s/w%d] could not mark %s done: %v", cfg.NodeID, idx, job.Filename, cerr)
		} else {
			cfg.Logger.Info("[%s/w%d] job %s done", cfg.NodeID, idx, job.Filename)
		}
	}
}

func heartbeatLoop(ctx context.Context, client *database.Client, cfg *Config) {
	host, _ := os.Hostname()
	first := true
	for {
		if first {
			// Register (or refresh) the node row with role='processor' so the
			// assignment controller never treats this node as a recorder.
			row := &database.Node{
				NodeID:          cfg.NodeID,
				Hostname:        host,
				InstanceLabel:   os.Getenv("INSTANCE_LABEL"),
				SoftwareVersion: "processor",
				Status:          "online",
				CurrentLoad:     0,
				Role:            "processor",
			}
			if err := client.UpsertNode(row); err != nil {
				cfg.Logger.Warn("[%s] register: %v", cfg.NodeID, err)
			}
			first = false
		}
		// HeartbeatNode writes last_heartbeat=now(); UpsertNode alone does not
		// (its JSON omits the empty timestamp), which left the row stale.
		if err := client.HeartbeatNode(cfg.NodeID, 0); err != nil {
			cfg.Logger.Warn("[%s] heartbeat: %v", cfg.NodeID, err)
		}
		if err := client.EnsureNodeOnline(cfg.NodeID); err != nil {
			cfg.Logger.Warn("[%s] ensure online: %v", cfg.NodeID, err)
		}
		if !sleepCtx(ctx, time.Minute) {
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// processJob runs one recording through: download from master archive →
// ffmpeg process → thumbnails → upload to every playback host → save links.
func processJob(ctx context.Context, client *database.Client, cfg *Config, job *database.ProcessingJob) error {
	logf := cfg.Logger.Info
	warnf := cfg.Logger.Warn

	filename := job.Filename
	workDir := filepath.Join(cfg.scratchDir(), job.ID)
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return fmt.Errorf("mkdir scratch: %w", err)
	}
	rawPath := filepath.Join(workDir, filename)

	// ── 1. master links from the journal ────────────────────────────────
	links, err := client.GetMasterJournalLinks(filename)
	if err != nil {
		return fmt.Errorf("master links: %w", err)
	}
	if len(links) == 0 {
		return fmt.Errorf("no successful master-archive link in the journal for %s", filename)
	}

	// ── 2. metadata row (written by the recording node at enqueue) ──────
	// Checked BEFORE downloading so a missing row fails fast without pulling
	// a multi-GB master copy.
	rec, err := client.GetRecording(filename)
	if err != nil || rec == nil {
		return fmt.Errorf("recording row missing for %s: %v", filename, err)
	}
	username := rec.Username
	if username == "" {
		username = job.Username
	}

	// ── 3. download the master copy ─────────────────────────────────────
	fileHash := job.FileHash
	if err := DownloadMaster(ctx, links, rawPath, filename, fileHash, logf); err != nil {
		return fmt.Errorf("download master: %w", err)
	}

	// ── 4. ffmpeg process (faststart MP4 remux) ─────────────────────────
	// Output keeps the recording's own filename (in its own subdir) so the
	// generated thumbnail/sprite/preview asset names match the recording.
	procDir := filepath.Join(workDir, "processed")
	if err := os.MkdirAll(procDir, 0o755); err != nil {
		return fmt.Errorf("mkdir processed: %w", err)
	}
	processedPath := filepath.Join(procDir, ensureMP4Name(filename))
	if err := ffmpegProcess(ctx, rawPath, processedPath, warnf); err != nil {
		// Non-fatal: fall back to the original master file.
		warnf("processing: ffmpeg remux failed for %s: %v — using the original file", filename, err)
		processedPath = rawPath
	} else {
		// Keep the smallest of the two on disk.
		if st, serr := os.Stat(rawPath); serr == nil && st.Size() > 0 {
			os.Remove(rawPath)
		}
	}
	st, err := os.Stat(processedPath)
	if err != nil {
		return fmt.Errorf("processed file missing: %w", err)
	}
	fileSize := st.Size()

	dur := rec.Duration
	if d, derr := channel.VideoDurationSeconds(processedPath); derr == nil && d > 0 {
		dur = d
	}
	logf("processing: %s processed (%d bytes, %.0fs)", filename, fileSize, dur)

	// ── 5. thumbnails / sprite / preview ────────────────────────────────
	th := channel.GenerateThumbnailForFile(processedPath)
	if th.ThumbURL == "" {
		return fmt.Errorf("thumbnail generation failed for %s", filename)
	}
	if err := server.SavePreviewLinks(filename, th.ThumbURL, th.SpriteURL, th.PreviewURL,
		th.ThumbMirrors, th.SpriteMirrors, th.PreviewMirrors); err != nil {
		warnf("processing: could not save preview links eagerly for %s: %v", filename, err)
	}

	// ── 6. upload to every playback video host ──────────────────────────
	links2, embedURL, err := uploadToPlaybackHosts(filename, processedPath, fileHash, fileSize, cfg)
	if err != nil {
		return err
	}

	// ── 7. persist recording metadata + links + thumbnails ──────────────
	timestamp := rec.Timestamp
	if timestamp == "" {
		timestamp = time.Now().UTC().Format("2006-01-02T15:04:05Z")
	}
	if err := server.SaveRecordingWithLinksWithMirrors(
		username, filename, timestamp,
		rec.RoomTitle, rec.Tags, rec.Viewers,
		rec.Resolution, rec.Framerate, fileSize, dur,
		rec.Gender, rec.EndReason,
		embedURL, th.ThumbURL, th.SpriteURL, th.PreviewURL,
		th.ThumbMirrors, th.SpriteMirrors, th.PreviewMirrors,
		links2,
	); err != nil {
		return fmt.Errorf("save recording metadata: %w", err)
	}
	logf("processing: %s uploaded to %d playback hosts and saved", filename, len(links2))
	return nil
}

// uploadToPlaybackHosts uploads the processed file to every available
// playback host (skipping hosts that already succeeded per the journal) and
// journals each result. Returns host → link and the embed URL.
func uploadToPlaybackHosts(filename, filePath, fileHash string, fileSize int64, cfg *Config) (map[string]string, string, error) {
	sc := server.Config
	if sc == nil {
		return nil, "", fmt.Errorf("server config not loaded")
	}
	upl := uploader.NewMultiHostUploader(
		sc.VoeSXAPIKey,
		sc.StreamtapeLogin,
		sc.StreamtapeKey,
		sc.MixdropEmail,
		sc.MixdropToken,
		sc.LuluStreamKey,
		sc.DoodStreamKey,
		sc.Upload18Key,
		sc.DroploadKey,
		sc.FileHostKey,
		&uploadLogAdapter{cfg.Logger},
	)

	allHosts := upl.AvailableHosts()
	if len(allHosts) == 0 {
		return nil, "", fmt.Errorf("no playback upload hosts configured")
	}

	completed := map[string]bool{}
	if fileHash != "" {
		if hosts, herr := server.LoadCompletedHosts(fileHash); herr == nil {
			for _, h := range hosts {
				if !uploader.IsMasterHost(h) {
					completed[h] = true
				}
			}
		}
	}
	var hostsToTry []string
	for _, h := range allHosts {
		if !completed[h] {
			hostsToTry = append(hostsToTry, h)
		}
	}

	links := map[string]string{}
	// Recover links already earned by previous attempts (possibly in an earlier
	// processor session on a different runner) — LoadJournalByHash merges the
	// local journal with Supabase, so DB-only journal entries are covered.
	if fileHash != "" {
		if entries, jerr := server.LoadJournalByHash(fileHash); jerr == nil {
			for _, e := range entries {
				if e.Status != "success" || e.Link == "" || uploader.IsMasterHost(e.Host) {
					continue
				}
				if _, exists := links[e.Host]; !exists {
					links[e.Host] = e.Link
				}
			}
		}
	}

	if len(hostsToTry) > 0 {
		cfg.Logger.Info("processing: %s uploading to %d playback hosts (%d already done)", filename, len(hostsToTry), len(completed))
		results := upl.UploadSelected(filePath, hostsToTry)
		for _, r := range results {
			status := "success"
			errMsg := ""
			if r.Error != nil {
				status = "failed"
				errMsg = r.Error.Error()
			}
			if fileHash != "" {
				if jerr := server.SaveJournalEntry(fileHash, filename, r.Host, status, r.DownloadLink, fileSize, errMsg); jerr != nil {
					cfg.Logger.Warn("processing: journal write failed for %s/%s: %v", filename, r.Host, jerr)
				}
			}
			if r.Error != nil {
				cfg.Logger.Warn("processing: [%s] failed for %s: %v", r.Host, filename, r.Error)
				continue
			}
			if r.DownloadLink != "" {
				links[r.Host] = r.DownloadLink
				cfg.Logger.Info("processing: [%s] uploaded — %s", r.Host, r.DownloadLink)
			}
		}
	}

	if len(links) == 0 {
		return nil, "", fmt.Errorf("all playback hosts failed for %s", filename)
	}
	embedURL := ""
	for _, h := range allHosts {
		if l := links[h]; l != "" {
			if e := channel.EmbedURLForLink(h, l); e != "" {
				embedURL = e
				break
			}
		}
	}
	return links, embedURL, nil
}

func ensureMP4Name(name string) string {
	ext := strings.ToLower(filepath.Ext(name))
	if ext == ".mp4" {
		return name
	}
	base := strings.TrimSuffix(name, filepath.Ext(name))
	return base + ".mp4"
}

// ffmpegProcess remuxes the downloaded recording into a streamable MP4
// (faststart: moov atom before mdat) with -c copy — the FFmpeg open-source
// media toolchain is the processor's "processing system".
func ffmpegProcess(ctx context.Context, in, out string, warnf func(string, ...any)) error {
	args := []string{
		"-y", "-hide_banner", "-loglevel", "error",
		"-i", in,
		"-c", "copy",
		"-movflags", "+faststart",
		"-f", "mp4",
		out,
	}
	cmd := config.FFmpegCommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ffmpeg: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	st, err := os.Stat(out)
	if err != nil || st.Size() == 0 {
		return fmt.Errorf("ffmpeg produced no output")
	}
	return nil
}

type uploadLogAdapter struct{ l Logger }

func (u *uploadLogAdapter) Info(format string, a ...any)  { u.l.Info(format, a...) }
func (u *uploadLogAdapter) Error(format string, a ...any) { u.l.Error(format, a...) }
