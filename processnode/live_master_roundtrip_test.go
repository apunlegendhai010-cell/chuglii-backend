package processnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/teacat/chaturbate-dvr/uploader"
)

// TestLiveMasterRoundtrip uploads a real test file to every ACTIVE master
// host (Uploadg, Hxfile, FreeDL) with the fleet's actual uploaders, then
// pulls each copy back through DownloadMaster (the processor's production
// download path) and sha256-verifies the round-trip.
//
// Requires:
//
//	LIVE=1
//	TEST_FILE=<path to a >=1 MB file (FreeDL rejects <1 MB)>
//	and UPLOADG_TOKEN / HXFILE_API_KEY / FREEDL_API_KEY in the environment.
//
// Expected outcomes (2026-12-16 state): Uploadg round-trips fully. FreeDL
// and Hxfile upload fine but their free downloads are captcha-gated, so
// DownloadMaster returns the captcha error — the test records that as the
// documented skip, not a surprise failure.
func TestLiveMasterRoundtrip(t *testing.T) {
	if os.Getenv("LIVE") == "" {
		t.Skip("set LIVE=1")
	}
	src := os.Getenv("TEST_FILE")
	if src == "" {
		t.Skip("set TEST_FILE")
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read test file: %v", err)
	}
	if len(data) < 1<<20 {
		t.Fatalf("test file must be >=1 MB for FreeDL, got %d bytes", len(data))
	}
	sum := sha256.Sum256(data)
	wantHash := hex.EncodeToString(sum[:])
	t.Logf("test file %s (%d bytes) sha256=%s", src, len(data), wantHash[:16]+"…")

	dir := t.TempDir()
	local := filepath.Join(dir, "roundtrip.mp4")
	if err := os.WriteFile(local, data, 0o644); err != nil {
		t.Fatal(err)
	}

	hosts := map[string]func(string) (string, error){
		"Uploadg": func(p string) (string, error) {
			return uploader.NewUploadgUploader(os.Getenv("UPLOADG_TOKEN")).Upload(p)
		},
		"Hxfile": func(p string) (string, error) {
			return uploader.NewHxfileUploader().Upload(p)
		},
		"FreeDL": func(p string) (string, error) {
			return uploader.NewFreedlUploader().Upload(p)
		},
	}

	var uploadErrs []string
	for host, up := range hosts {
		link, err := up(local)
		if err != nil {
			uploadErrs = append(uploadErrs, host+": "+err.Error())
			t.Logf("UPLOAD %s FAILED: %v", host, err)
			continue
		}
		t.Logf("UPLOAD %s OK -> %s", host, link)

		// The filename matters: Uploadg's /file-entries endpoint ignores the
		// hash filter and returns the account's entries newest-first, so the
		// downloader matches by recording filename. Passing "" would grab the
		// newest entry in the whole account (a real recording).
		dest := filepath.Join(dir, "dl_"+host+".mp4")
		derr := DownloadMaster(context.Background(), map[string]string{host: link}, dest, filepath.Base(local), wantHash, t.Logf)
		if derr != nil {
			// Captcha-gated free downloads are a documented skip, not a bug.
			if isCaptchaGate(derr) {
				t.Logf("DOWNLOAD %s SKIPPED (captcha-gated, as documented): %v", host, derr)
				continue
			}
			t.Errorf("DOWNLOAD %s FAILED: %v", host, derr)
			continue
		}
		t.Logf("DOWNLOAD %s OK (sha256 verified)", host)
	}
	if len(uploadErrs) > 0 {
		t.Errorf("upload failures: %v", uploadErrs)
	}
}

// isCaptchaGate reports whether the error is the documented
// captcha-gated-free-download skip (Hxfile reCAPTCHA / FreeDL hCaptcha).
func isCaptchaGate(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "not machine-downloadable")
}
