package uploader

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

// Live smoke test against the real host. Skipped unless MEWPOCKET_LIVE=1.
func TestLiveMewPocketUploadAndAlbums(t *testing.T) {
	if os.Getenv("MEWPOCKET_LIVE") != "1" {
		t.Skip("MEWPOCKET_LIVE not set")
	}
	clearTimedDisablesForTest()
	u := NewMewPocketUploader()
	if !u.Configured() {
		t.Fatal("not configured")
	}

	dir := t.TempDir()
	// 1) an "image" asset (small -> Catbox path) with an image album configured
	imgPath := filepath.Join(dir, "thumb.jpg")
	jpg := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00}
	if err := os.WriteFile(imgPath, append(jpg, make([]byte, 300)...), 0o644); err != nil {
		t.Fatal(err)
	}
	imgURL, err := u.UploadWithProgress(imgPath, nil)
	if err != nil {
		t.Fatalf("image upload: %v", err)
	}
	t.Logf("image uploaded: %s", imgURL)

	// 2) a "master" (large -> presigned multipart path) with the video album
	vidPath := filepath.Join(dir, "master.mp4")
	payload := make([]byte, 24<<20)
	for i := range payload {
		payload[i] = byte(i * 7 % 251)
	}
	if err := os.WriteFile(vidPath, payload, 0o644); err != nil {
		t.Fatal(err)
	}
	vidURL, err := u.UploadWithProgress(vidPath, nil)
	if err != nil {
		t.Fatalf("large upload: %v", err)
	}
	t.Logf("master uploaded: %s", vidURL)

	// 3) both albums must now contain the new file
	checkAlbum := func(short, wantName string) {
		resp, err := http.Get(u.base + "/api/albums/" + short)
		if err != nil {
			t.Fatalf("album %s: %v", short, err)
		}
		defer resp.Body.Close()
		var out struct {
			Files []struct {
				Name string `json:"name"`
				Size int64  `json:"size"`
			} `json:"files"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatalf("album %s decode: %v", short, err)
		}
		for _, f := range out.Files {
			if f.Name == wantName {
				t.Logf("album %s contains %s (%d bytes) — total %d files", short, f.Name, f.Size, len(out.Files))
				return
			}
		}
		t.Fatalf("album %s does not contain %s (has %d files)", short, wantName, len(out.Files))
	}
	checkAlbum(os.Getenv("MEWPOCKET_ALBUM_IMAGE"), mewPocketNameFromURL(imgURL))
	checkAlbum(os.Getenv("MEWPOCKET_ALBUM_VIDEO"), mewPocketNameFromURL(vidURL))

	// 4) the large file must serve Range (what the processor needs)
	req, _ := http.NewRequest(http.MethodGet, vidURL, nil)
	req.Header.Set("Range", "bytes=0-99")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("range: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("range status = %d, want 206", resp.StatusCode)
	}
	t.Logf("range: %s %s", resp.Header.Get("Content-Range"), resp.Header.Get("Accept-Ranges"))
}

// Live delete check: the processor frees the transfer copy once the fan-out is
// done, so a deleted link must actually stop resolving.
func TestLiveMewPocketDeleteAfterFanout(t *testing.T) {
	if os.Getenv("MEWPOCKET_LIVE") != "1" {
		t.Skip("MEWPOCKET_LIVE not set")
	}
	clearTimedDisablesForTest()
	u := NewMewPocketUploader()
	if !u.Configured() {
		t.Fatal("not configured")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "cleanup-check.mp4")
	if err := os.WriteFile(path, append([]byte("cleanup-check"), make([]byte, 1024)...), 0o644); err != nil {
		t.Fatal(err)
	}
	link, err := u.UploadWithProgress(path, nil)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	t.Logf("uploaded %s", link)

	resp, err := http.Get(link)
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("fresh upload not reachable: %d", resp.StatusCode)
	}

	if err := DeleteMasterFile(link); err != nil {
		t.Fatalf("delete: %v", err)
	}
	// Verify against the ORIGIN, not the CDN's copy: a URL that was fetched once
	// stays in Cloudflare's edge cache for its TTL even after the file is gone
	// (an uncached URL already 404s a second after the delete — checked live).
	// A cache-busting query reaches the origin, which is what "deleted from
	// MewPocket" actually has to mean.
	code := 0
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err = http.Get(link + "?cb=" + strconv.FormatInt(time.Now().UnixNano(), 10))
		if err != nil {
			t.Fatalf("probe after delete: %v", err)
		}
		code = resp.StatusCode
		resp.Body.Close()
		if code != http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the origin still serves the file after delete (HTTP %d)", code)
		}
		time.Sleep(2 * time.Second)
	}
	t.Logf("after delete (origin, cache-busted): HTTP %d", code)
}
