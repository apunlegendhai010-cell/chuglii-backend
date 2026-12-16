package processnode

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/teacat/chaturbate-dvr/database"
)

func TestNormalizeOutputName(t *testing.T) {
	cases := map[string]string{
		"user_2026-12-16_07-22-55.mp4":            "user_2026-12-16_07-22-55.mp4",
		"user_2026-12-16_07-22-55.mp4.merged.mp4": "user_2026-12-16_07-22-55.mp4",
		"user_2026-12-16_07-22-55.mp4.merged":     "user_2026-12-16_07-22-55.mp4",
		"user_2026-12-16.mkv":                     "user_2026-12-16.mp4",
		"a.mp4.merged.mp4.merged.mp4":             "a.mp4",
	}
	for in, want := range cases {
		if got := normalizeOutputName(in); got != want {
			t.Errorf("normalizeOutputName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCacheFilePathStablePerHash(t *testing.T) {
	cfg := &Config{WorkDir: `D:\videos`}
	j1 := &database.ProcessingJob{Filename: "a.mp4", FileHash: "abcdef0123456789"}
	j2 := &database.ProcessingJob{Filename: "b.mp4", FileHash: "abcdef0123456789"}
	p1 := cacheFilePath(cfg, j1)
	p2 := cacheFilePath(cfg, j2)
	if p1 != p2 {
		t.Fatalf("same file_hash should map to same cache path: %s vs %s", p1, p2)
	}
	if !strings.Contains(p1, "cache") || !strings.HasSuffix(p1, ".mp4") {
		t.Fatalf("unexpected cache path %q", p1)
	}
	j3 := &database.ProcessingJob{Filename: "weird name?.mp4"}
	if p3 := cacheFilePath(cfg, j3); strings.ContainsAny(p3, "? ") {
		t.Fatalf("cache path not sanitized: %q", p3)
	}
}

func TestSibSoftParseInputs(t *testing.T) {
	html := []byte(`<form method="POST" action=""><input type="hidden" name="op" value="download2"><input type="hidden" name="id" value="abc12345"><input type="hidden" name="rand" value="rndval"><input value="x" name="referer"></form>`)
	v := sibsoftParseInputs(html)
	if v["op"] != "download2" || v["id"] != "abc12345" || v["rand"] != "rndval" || v["referer"] != "x" {
		t.Fatalf("unexpected parsed inputs: %#v", v)
	}
}

func TestIsPermanentDownloadError(t *testing.T) {
	if !isPermanentDownloadError(errString("provider requires reCAPTCHA for free downloads")) {
		t.Fatal("reCAPTCHA error should be permanent")
	}
	if isPermanentDownloadError(errString("context canceled")) {
		t.Fatal("canceled should not be permanent")
	}
}

type errString string

func (e errString) Error() string { return string(e) }

func TestPruneCacheSkipsActiveFiles(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{WorkDir: dir}
	if err := os.MkdirAll(cfg.cacheDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	active := filepath.Join(cfg.cacheDir(), "active.mp4")
	idle := filepath.Join(cfg.cacheDir(), "idle.mp4")
	if err := os.WriteFile(active, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idle, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Make the active file the oldest: without the active guard it would be
	// evicted first.
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(active, old, old); err != nil {
		t.Fatal(err)
	}
	acquireActiveCache(active)
	defer releaseActiveCache(active)
	pruneCacheWithLimit(cfg, 10)
	if _, err := os.Stat(active); err != nil {
		t.Fatalf("active cache file was pruned: %v", err)
	}
	if _, err := os.Stat(idle); !os.IsNotExist(err) {
		t.Fatalf("idle cache file should have been pruned, stat err=%v", err)
	}
}
