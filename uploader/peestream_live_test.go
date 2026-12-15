package uploader

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPeeStreamLiveUploadRoundTrip runs a REAL upload against the live
// PeeStream API using the operator's key from the environment, verifies the
// embed link shape, then deletes the probe file. Skipped unless
// PEESTREAM_API_KEY is set — unit tests must never depend on live services.
func TestPeeStreamLiveUploadRoundTrip(t *testing.T) {
	key := os.Getenv("PEESTREAM_API_KEY")
	if key == "" {
		t.Skip("PEESTREAM_API_KEY not set — live test skipped")
	}
	t.Setenv("PEESTREAM_API_KEY", key)

	res := ProbePeeStream(key)
	if !res.OK {
		t.Fatalf("probe failed: %+v", res)
	}

	dir := t.TempDir()
	p := filepath.Join(dir, "peestream_probe.mp4")
	// Minimal MP4-ish payload: ftyp box header + padding.
	data := append([]byte{0x00, 0x00, 0x00, 0x20, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm'}, make([]byte, 200000)...)
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}

	u := NewPeeStreamUploader()
	link, err := u.Upload(p)
	if err != nil {
		t.Fatalf("live upload failed: %v", err)
	}
	if !strings.HasPrefix(link, "https://peeplayer.com/e/") {
		t.Errorf("unexpected link shape: %q", link)
	}
	code := strings.TrimPrefix(link, "https://peeplayer.com/e/")
	t.Logf("live upload OK: %s", link)

	// Clean up: delete the probe file so the account stays empty.
	if _, body, err := probeGet(peeStreamAPIBase + "/file/delete?key=" + key + "&file_code=" + code); err != nil {
		t.Logf("cleanup delete failed (manual removal may be needed): %v", err)
	} else if !strings.Contains(string(body), "deleted") {
		t.Logf("cleanup delete response: %s", string(body))
	}
}
