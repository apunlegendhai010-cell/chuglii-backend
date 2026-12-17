// Package processor implements the dormant dedicated processor node
// (Phase 4 of the master-archive plan).
//
// node-6 does NOT record. Its job is re-mastering: find recordings whose
// archive-tier (master) copies are missing, machine-download one surviving
// playback link, remux, and upload through uploader.MastersUploader — the
// same journal-only master path the recording pipeline uses.
//
// It is DORMANT by design (see docs/UPLOAD_HOST_RESEARCH_2026-12-15.md,
// "Plan A"): free machine downloads of playback links are premium- or
// Turnstile-gated everywhere we verified, so there is nothing to download
// with yet. Until that changes (AnonMP4 returning, or a paid tier being
// approved) the processor only heartbeats and reports queue depth. The
// moment a source is viable, set PROCESSOR_SOURCES (e.g. "anonmp4") and the
// loop starts working the queue — no code changes needed.
//
// Everything it touches lives under PROCESSOR_WORK_DIR (D:\videos on the
// dedicated box): scratch/<job>/ for partials, removed after every job.
package processor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// MasterHosts mirrors uploader.MasterHosts's JOURNAL-CLASSIFIED subset (kept
// as a literal so the processor package does not import the uploader's
// key-dependent init paths in tests). PeeStream joined the uploader's fan-out
// list 2026-12-17 as an upload-only cold-copy master, but it is deliberately
// NOT mirrored here: its journal rows are indistinguishable from its playback
// rows (same player link shape), so it must stay playback-classified — see
// uploader/masters.go. StreamOrigin (also 2026-12-17, also cold-copy) IS
// mirrored: the fleet has no StreamOrigin playback stage, so its journal rows
// are exclusively master copies.
// Hxfile (removed from the codebase) and FreeDL were retired 2026-12-16;
// their journaled links still count as masters via the legacy host lists in
// database/server.
var MasterHosts = []string{"Uploadg", "StreamOrigin"}

// Source is one machine-download extractor the processor may use.
type Source struct {
	Name string // e.g. "anonmp4"
	// Extract resolves a recording's embed/page URL to a direct media URL.
	// nil for sources that are not implemented yet.
	Extract func(pageURL string) (string, error)
}

// Config controls the processor node.
type Config struct {
	NodeID       string        // default "node-6"
	WorkDir      string        // default "D:\\videos" — all scratch + staging lives here
	Sources      []string      // PROCESSOR_SOURCES; empty/none => dormant
	PollInterval time.Duration // default 5m
	BatchSize    int           // max recordings attempted per cycle (dormant: ignored)
	ScanDepth    int           // how many recent recordings to scan for missing masters
}

// QueueItem is one recording that lacks a master copy.
type QueueItem struct {
	RecordingID string
	Filename    string
	FileSize    int64
	EmbedURL    string
	CreatedAt   string
}

// Stats is what the processor reports each cycle (and what the fleet sweep
// reads to see the processor's view of the archive).
type Stats struct {
	Scanned     int      `json:"scanned"`
	Missing     int      `json:"missing_master"`
	OldestMiss  string   `json:"oldest_missing_created_at,omitempty"`
	SourcesOn   []string `json:"sources_enabled"`
	Dormant     bool     `json:"dormant"`
	Attempted   int      `json:"attempted"`
	Succeeded   int      `json:"succeeded"`
	LastCycleAt string   `json:"last_cycle_at,omitempty"`
	LastErrors  []string `json:"last_errors,omitempty"`
}

// DefaultConfig returns the dormant-by-default configuration.
func DefaultConfig() Config {
	return Config{
		NodeID:       "node-6",
		WorkDir:      `D:\videos`,
		Sources:      nil,
		PollInterval: 5 * time.Minute,
		BatchSize:    2,
		ScanDepth:    500,
	}
}

// ScratchDir is where partial downloads live during a job.
func (c Config) ScratchDir() string { return filepath.Join(c.WorkDir, "scratch") }

// StageDir is where completed remuxes wait for upload.
func (c Config) StageDir() string { return filepath.Join(c.WorkDir, "stage") }

// EnsureDirs creates the work layout and wipes stale scratch from any
// previous (crashed) job — a dormant node must never carry partial junk.
func (c Config) EnsureDirs() error {
	for _, d := range []string{c.WorkDir, c.ScratchDir(), c.StageDir()} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return fmt.Errorf("create %s: %w", d, err)
		}
	}
	entries, err := os.ReadDir(c.ScratchDir())
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(c.ScratchDir(), e.Name())); err != nil {
			return fmt.Errorf("clean stale scratch %s: %w", e.Name(), err)
		}
	}
	return nil
}

// sourceFor resolves an enabled source name to an implementation.
func (c Config) sourceFor(registry []Source) *Source {
	for _, want := range c.Sources {
		for i := range registry {
			if strings.EqualFold(registry[i].Name, want) && registry[i].Extract != nil {
				return &registry[i]
			}
		}
	}
	return nil
}

// IsDormant reports whether the processor will ever attempt downloads.
func (c Config) IsDormant(registry []Source) bool { return c.sourceFor(registry) == nil }

// FindMissingMasters diffs a page of recent recordings against the set of
// filenames that already have a successful master journal entry. Pure —
// unit-tested without any network.
func FindMissingMasters(recordings []QueueItem, masterFilenames map[string]bool) []QueueItem {
	out := make([]QueueItem, 0, len(recordings))
	for _, r := range recordings {
		if !masterFilenames[r.Filename] {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt < out[j].CreatedAt })
	return out
}

// Processor runs the dormant node loop.
type Processor struct {
	Cfg      Config
	Registry []Source

	// FetchRecordings returns up to limit recent recordings (newest first).
	FetchRecordings func(limit int) ([]QueueItem, error)
	// FetchMasterDone returns the set of filenames with a successful master
	// journal entry among the scanned window.
	FetchMasterDone func(filenames []string) (map[string]bool, error)
	// JournalMaster records a master upload outcome (journal-only — the same
	// rule the pipeline enforces: master links never enter recordings.links).
	// fileHash is the sha256 of the staged file ("proc" marker pre-upload).
	JournalMaster func(item QueueItem, fileHash, host, status, link string, size int64, errMsg string) error
	// Heartbeat upserts node-6's liveness.
	Heartbeat func(nodeID string) error

	mu      sync.Mutex
	stats   Stats
	stopCh  chan struct{}
	stopped chan struct{}
}

// New builds a Processor with defaults.
func New(cfg Config) *Processor {
	if cfg.NodeID == "" {
		cfg.NodeID = "node-6"
	}
	if cfg.WorkDir == "" {
		cfg.WorkDir = `D:\videos`
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Minute
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 2
	}
	if cfg.ScanDepth <= 0 {
		cfg.ScanDepth = 500
	}
	return &Processor{
		Cfg:      cfg,
		Registry: KnownSources(),
		stopCh:   make(chan struct{}),
		stopped:  make(chan struct{}),
	}
}

// KnownSources lists every machine-download source the processor could use.
// All are unimplemented right now (nil Extract) — that is what makes the
// node dormant even if PROCESSOR_SOURCES names one. When AnonMP4 returns
// (or a paid tier is approved), implement Extract here and set
// PROCESSOR_SOURCES=anonmp4 on node-6.
func KnownSources() []Source {
	return []Source{
		{Name: "anonmp4", Extract: nil}, // 525 since 2026-12-14 — watch for return
		{Name: "gofile-premium", Extract: nil},
		{Name: "uqload-premium", Extract: nil},
	}
}

// Stats returns a snapshot of the last cycle.
func (p *Processor) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// RunCycle scans for missing masters and, when a source is enabled,
// processes up to BatchSize items. Returns the cycle stats.
func (p *Processor) RunCycle(ctx context.Context) (Stats, error) {
	st := Stats{SourcesOn: append([]string(nil), p.Cfg.Sources...)}
	st.Dormant = p.Cfg.IsDormant(p.Registry)
	var errs []string

	recs, err := p.fetchQueue(ctx, p.Cfg.ScanDepth)
	if err != nil {
		return st, err
	}
	st.Scanned = len(recs)
	st.Missing = len(recs)
	if len(recs) > 0 {
		st.OldestMiss = recs[0].CreatedAt
	}

	if !st.Dormant {
		src := p.Cfg.sourceFor(p.Registry)
		for i, item := range recs {
			if i >= p.Cfg.BatchSize {
				break
			}
			if ctx.Err() != nil {
				break
			}
			st.Attempted++
			if err := p.processOne(ctx, *src, item); err != nil {
				errs = append(errs, fmt.Sprintf("%s: %v", item.Filename, err))
				_ = p.JournalMaster(item, "proc", "", "failed", "", 0, err.Error())
				continue
			}
			st.Succeeded++
		}
	}

	st.LastCycleAt = time.Now().UTC().Format(time.RFC3339)
	st.LastErrors = errs
	p.mu.Lock()
	p.stats = st
	p.mu.Unlock()
	return st, nil
}

// fetchQueue pulls recent recordings and filters out those with masters.
func (p *Processor) fetchQueue(ctx context.Context, limit int) ([]QueueItem, error) {
	if p.FetchRecordings == nil {
		return nil, nil
	}
	recs, err := p.FetchRecordings(limit)
	if err != nil {
		return nil, err
	}
	if p.FetchMasterDone == nil {
		return recs, nil
	}
	names := make([]string, 0, len(recs))
	for _, r := range recs {
		names = append(names, r.Filename)
	}
	done, err := p.FetchMasterDone(names)
	if err != nil {
		return nil, err
	}
	return FindMissingMasters(recs, done), nil
}

// processOne downloads, remuxes and uploads one recording's master copy.
// Only reachable when a source is enabled (non-dormant).
func (p *Processor) processOne(ctx context.Context, src Source, item QueueItem) error {
	direct, err := src.Extract(item.EmbedURL)
	if err != nil {
		return fmt.Errorf("extract: %w", err)
	}
	scratch := filepath.Join(p.Cfg.ScratchDir(), item.RecordingID)
	if err := os.MkdirAll(scratch, 0o755); err != nil {
		return err
	}
	defer os.RemoveAll(scratch)
	local := filepath.Join(scratch, item.Filename)
	if err := downloadFile(ctx, direct, local); err != nil {
		return fmt.Errorf("download: %w", err)
	}
	// Remux to a clean container before archiving (same FINALIZE_MODE=remux
	// semantics as the recording nodes — a master must be playable).
	if err := os.MkdirAll(p.Cfg.StageDir(), 0o755); err != nil {
		return err
	}
	staged := filepath.Join(p.Cfg.StageDir(), item.Filename)
	if err := remux(ctx, local, staged); err != nil {
		return fmt.Errorf("remux: %w", err)
	}
	fileHash, hashErr := HashFile(staged)
	if hashErr != nil {
		fileHash = ""
	}
	// Archive-tier upload — same journal-only contract as the pipeline.
	results := p.uploadMasters(staged)
	var firstErr error
	anyOK := false
	for _, r := range results {
		if r.Err != nil {
			if firstErr == nil {
				firstErr = r.Err
			}
			_ = p.JournalMaster(item, fileHash, r.Host, "failed", "", 0, r.Err.Error())
			continue
		}
		anyOK = true
		_ = p.JournalMaster(item, fileHash, r.Host, "success", r.Link, fileSizeOf(staged), "")
	}
	os.Remove(staged)
	if !anyOK && firstErr != nil {
		return fmt.Errorf("all master hosts failed: %w", firstErr)
	}
	return nil
}

// MasterResult is one archive host's upload outcome.
type MasterResult struct {
	Host string
	Link string
	Err  error
}

// SetUploadMasters wires the real archive uploader (uploader.MastersUploader)
// in cmd wiring — kept indirect so the package stays unit-testable without
// uploader keys.
func SetUploadMasters(fn func(path string) []MasterResult) { uploadMastersFn = fn }

var uploadMastersFn func(path string) []MasterResult

func (p *Processor) uploadMasters(path string) []MasterResult {
	if uploadMastersFn != nil {
		return uploadMastersFn(path)
	}
	return nil
}

// SetRemux wires the real ffmpeg remux for cmd wiring.
func SetRemux(fn func(ctx context.Context, in, out string) error) { remux = fn }

// SetDownloadFile wires the real HTTP downloader for cmd wiring.
func SetDownloadFile(fn func(ctx context.Context, url, dest string) error) { downloadFile = fn }

// HashFile computes the sha256 of a staged file — the same key the pipeline
// uses for journal entries, so processor-written masters dedup correctly.
func HashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// HeartbeatLoop keeps node-6 visible in the nodes table until ctx is done.
func (p *Processor) HeartbeatLoop(ctx context.Context, interval time.Duration) {
	if p.Heartbeat == nil {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := p.Heartbeat(p.Cfg.NodeID); err != nil {
				log.Printf("[node-6] heartbeat error: %v", err)
			}
		}
	}
}

// WorkerLoop runs cycles on the poll interval until ctx is done.
func (p *Processor) WorkerLoop(ctx context.Context) {
	defer log.Printf("[node-6] worker loop stopped")
	for {
		if _, err := p.RunCycle(ctx); err != nil {
			log.Printf("[node-6] cycle error: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(p.Cfg.PollInterval):
		}
	}
}

var downloadFile = func(ctx context.Context, url, dest string) error {
	// Implemented only when a source exists (dormant node never reaches here
	// in practice); keep the failure explicit rather than silent.
	return fmt.Errorf("download: no transport wired (node dormant)")
}

// remux shells out to ffmpeg (wired in cmd via exec; stubbed here for tests).
var remux = func(ctx context.Context, in, out string) error {
	return fmt.Errorf("remux: ffmpeg not wired (node dormant)")
}

func fileSizeOf(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size()
}
