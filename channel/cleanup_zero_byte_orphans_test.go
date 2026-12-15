package channel

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/teacat/chaturbate-dvr/entity"
	"github.com/teacat/chaturbate-dvr/server"
)

// writeTestFile creates dir/name with size bytes (0 = empty).
func writeTestFile(t *testing.T, dir, name string, size int, modTime time.Time) string {
	t.Helper()
	p := filepath.Join(dir, name)
	var content []byte
	if size > 0 {
		content = make([]byte, size)
	}
	if err := os.WriteFile(p, content, 0o644); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	if err := os.Chtimes(p, modTime, modTime); err != nil {
		t.Fatalf("chtimes %s: %v", name, err)
	}
	return p
}

// TestCleanupOrphanedFilesDeletesZeroByteOrphans pins the 2026-12-15 live
// finding: a recording attempt that dies before writing its first segment
// leaves a 0-byte output file, and channels stuck in the stalled/expired retry
// loop abandoned one every cycle — 50+ per node, listed by /api/orphans
// forever because no upload can ever succeed on an empty file.
//
// cleanupLocked deletes the empty file on a graceful close and the
// stuck-recording watchdog reaps the CURRENT open file; this test pins the
// last gap: 0-byte files a retry cycle already abandoned.  Everything a live
// flow may still touch must be spared (settle window, in-flight markers).
func TestCleanupOrphanedFilesDeletesZeroByteOrphans(t *testing.T) {
	oldConfig := server.Config
	prevManager := server.Manager
	t.Cleanup(func() {
		server.Config = oldConfig
		server.Manager = prevManager
	})
	server.Config = &entity.Config{}
	server.Manager = nil

	dir := t.TempDir()
	server.Config.OutputDir = dir
	t.Cleanup(func() { server.Config.OutputDir = "" })

	old := time.Now().Add(-2 * time.Hour)     // past the settle window
	fresh := time.Now().Add(-1 * time.Minute) // inside the settle window

	zeroOld := writeTestFile(t, dir, "gonegirl_2026-12-15_10-48-51.mp4", 0, old)
	zeroFresh := writeTestFile(t, dir, "fresh_2026-12-15_12-00-00.mp4", 0, fresh)
	zeroInFlight := writeTestFile(t, dir, "inflight_2026-12-15_12-00-00.mp4", 0, old)

	MarkUploadInFlight(zeroInFlight)
	t.Cleanup(func() { MarkUploadDone(zeroInFlight) })

	// NOTE: no non-empty control file here on purpose — the recovery upload
	// path for a real orphan burns its full retry budget against the (always-on)
	// anonymous hosts, which would turn this test into a multi-minute network
	// test and blow the pre-session gate.  The non-empty path is unchanged by
	// this fix and covered by the recovery flow's own behavior.
	CleanupOrphanedFiles()

	if _, err := os.Stat(zeroOld); !os.IsNotExist(err) {
		t.Errorf("zero-byte orphan past the settle window must be deleted (stat err=%v)", err)
	}
	for _, keep := range []struct{ name, why string }{
		{zeroFresh, "a fresh 0-byte file may still be owned by a live attempt (settle guard)"},
		{zeroInFlight, "an in-flight-marked file is owned by the pipeline/watcher"},
	} {
		if _, err := os.Stat(keep.name); err != nil {
			t.Errorf("%s must be KEPT (%s): %v", filepath.Base(keep.name), keep.why, err)
		}
	}
}
