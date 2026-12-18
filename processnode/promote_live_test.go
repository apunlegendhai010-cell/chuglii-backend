package processnode

import (
	"os"
	"testing"

	"github.com/teacat/chaturbate-dvr/uploader"
)

// Live: a MewPocket-only master must be able to move into the permanent
// archive, because that is the gate in front of deleting the transfer copy.
func TestLivePromoteMewPocketMasterToUploadg(t *testing.T) {
	if os.Getenv("PROMOTE_LIVE") != "1" {
		t.Skip("PROMOTE_LIVE not set")
	}
	if !uploader.UploadgTokenConfigured() {
		t.Fatal("UPLOADG_TOKEN missing")
	}
	dir := t.TempDir()
	path := dir + "/promote-check.mp4"
	if err := os.WriteFile(path, append([]byte("promote-check"), make([]byte, 2048)...), 0o644); err != nil {
		t.Fatal(err)
	}
	mu := uploader.NewMewPocketUploader()
	if !mu.Configured() {
		t.Fatal("mewpocket not configured")
	}
	mp, err := mu.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("mewpocket upload: %v", err)
	}
	t.Logf("transfer copy: %s", mp)

	up := uploader.NewUploadgUploader(os.Getenv("UPLOADG_TOKEN"))
	link, err := up.UploadWithProgress(path, nil)
	if err != nil || link == "" {
		t.Fatalf("promotion to Uploadg failed: %v", err)
	}
	t.Logf("promoted to: %s", link)

	if err := uploader.DeleteMasterFile(mp); err != nil {
		t.Fatalf("delete transfer copy: %v", err)
	}
	t.Logf("transfer copy deleted")
}
