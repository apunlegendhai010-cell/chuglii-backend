package processnode

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func shaOf(t *testing.T, p string) string {
	f, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil))
}

func TestLiveDownloadOrigrid(t *testing.T) {
	if os.Getenv("LIVE") == "" {
		t.Skip("set LIVE=1")
	}
	dir := t.TempDir()
	dest := filepath.Join(dir, "o.mp4")
	if _, err := DownloadMaster(context.Background(), map[string]string{"Origrid": "https://origrid.io/d/ApkDv0ZjB"}, dest, "", "d358786a90df7da5d1d66830d280bbeb5b9b3e13b25b3d898c8531a3e3a03f3e", t.Logf); err != nil {
		t.Fatalf("origrid download: %v", err)
	}
	t.Logf("origrid sha=%s", shaOf(t, dest))
}

func TestLiveDownloadUploadg(t *testing.T) {
	if os.Getenv("LIVE") == "" {
		t.Skip("set LIVE=1")
	}
	dir := t.TempDir()
	dest := filepath.Join(dir, "u.mp4")
	if _, err := DownloadMaster(context.Background(), map[string]string{"Uploadg": "https://uploadg.com/drive/s/AZp6PsEEHjyluNN842TC6y05Ch2FeG"}, dest, "", "d358786a90df7da5d1d66830d280bbeb5b9b3e13b25b3d898c8531a3e3a03f3e", t.Logf); err != nil {
		t.Fatalf("uploadg download: %v", err)
	}
	t.Logf("uploadg sha=%s", shaOf(t, dest))
}
