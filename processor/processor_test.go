package processor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFindMissingMasters(t *testing.T) {
	recs := []QueueItem{
		{Filename: "a.mp4", CreatedAt: "2026-12-15T10:00:00Z"},
		{Filename: "b.mp4", CreatedAt: "2026-12-15T11:00:00Z"},
		{Filename: "c.mp4", CreatedAt: "2026-12-14T09:00:00Z"},
	}
	done := map[string]bool{"b.mp4": true}
	got := FindMissingMasters(recs, done)
	if len(got) != 2 {
		t.Fatalf("expected 2 missing, got %d", len(got))
	}
	// oldest first — the processor works the backlog oldest→newest
	if got[0].Filename != "c.mp4" || got[1].Filename != "a.mp4" {
		t.Fatalf("expected oldest-first order [c a], got [%s %s]", got[0].Filename, got[1].Filename)
	}
}

func TestDefaultConfigDormant(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.NodeID != "node-6" {
		t.Fatalf("node id = %q, want node-6", cfg.NodeID)
	}
	if !strings.Contains(cfg.WorkDir, "videos") {
		t.Fatalf("work dir = %q, want the D:\\videos default", cfg.WorkDir)
	}
	if !cfg.IsDormant(KnownSources()) {
		t.Fatal("default config must be dormant: no implemented machine-download source exists")
	}
}

func TestDormantCycleAttemptsNothing(t *testing.T) {
	recs := []QueueItem{
		{RecordingID: "r1", Filename: "a.mp4", EmbedURL: "https://host/embed/x", CreatedAt: "2026-12-14T10:00:00Z"},
		{RecordingID: "r2", Filename: "b.mp4", EmbedURL: "https://host/embed/y", CreatedAt: "2026-12-14T11:00:00Z"},
	}
	p := New(DefaultConfig())
	p.FetchRecordings = func(int) ([]QueueItem, error) { return recs, nil }
	p.FetchMasterDone = func([]string) (map[string]bool, error) { return map[string]bool{}, nil }
	attempts := 0
	p.JournalMaster = func(QueueItem, string, string, string, string, int64, string) error {
		attempts++
		return nil
	}
	st, err := p.RunCycle(context.Background())
	if err != nil {
		t.Fatalf("cycle: %v", err)
	}
	if !st.Dormant || st.Attempted != 0 || st.Missing != 2 {
		t.Fatalf("dormant cycle must scan+report but attempt nothing: %+v", st)
	}
	if attempts != 0 {
		t.Fatalf("dormant cycle journaled %d entries; must not touch the journal", attempts)
	}
}

func TestEnabledSourceProcessesQueue(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WorkDir = t.TempDir()
	cfg.Sources = []string{"testsrc"}
	p := New(cfg)
	p.Registry = []Source{{Name: "testsrc", Extract: func(string) (string, error) {
		return "https://cdn.example/file.mp4", nil
	}}}
	p.FetchRecordings = func(int) ([]QueueItem, error) {
		return []QueueItem{{RecordingID: "r1", Filename: "a.mp4", EmbedURL: "https://host/e", CreatedAt: "2026-12-14T10:00:00Z"}}, nil
	}
	p.FetchMasterDone = func([]string) (map[string]bool, error) { return map[string]bool{}, nil }
	var journaled []string
	p.JournalMaster = func(_ QueueItem, hash, host, status, link string, _ int64, errMsg string) error {
		journaled = append(journaled, host+":"+status)
		return nil
	}
	// Fake transport + remux so processOne completes without network/ffmpeg.
	SetDownloadFile(func(_ context.Context, _, dest string) error {
		return os.WriteFile(dest, []byte("fake-bytes"), 0o644)
	})
	defer SetDownloadFile(func(context.Context, string, string) error {
		return errDormant()
	})
	SetRemux(func(_ context.Context, in, out string) error { return os.Rename(in, out) })
	defer SetRemux(func(context.Context, string, string) error { return errDormant() })
	SetUploadMasters(func(string) []MasterResult {
		return []MasterResult{{Host: "Uploadg", Link: "https://uploadg.com/drive/s/x"}}
	})
	defer SetUploadMasters(nil)

	st, err := p.RunCycle(context.Background())
	if err != nil {
		t.Fatalf("cycle: %v", err)
	}
	if st.Dormant || st.Attempted != 1 || st.Succeeded != 1 {
		t.Fatalf("enabled source should attempt and succeed: %+v", st)
	}
	if len(journaled) != 1 || journaled[0] != "Uploadg:success" {
		t.Fatalf("expected one Uploadg:success journal entry, got %v", journaled)
	}
	// scratch must be cleaned after the job
	entries, _ := os.ReadDir(p.Cfg.ScratchDir())
	if len(entries) != 0 {
		t.Fatalf("scratch not cleaned: %d entries left", len(entries))
	}
}

func errDormant() error { return &dormantErr{} }

type dormantErr struct{}

func (*dormantErr) Error() string { return "dormant" }

func TestEnsureDirsCleansStaleScratch(t *testing.T) {
	cfg := DefaultConfig()
	cfg.WorkDir = t.TempDir()
	stale := filepath.Join(cfg.ScratchDir(), "oldjob")
	if err := os.MkdirAll(stale, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, "partial.mp4"), []byte("junk"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := cfg.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs: %v", err)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale scratch job survived EnsureDirs")
	}
}
