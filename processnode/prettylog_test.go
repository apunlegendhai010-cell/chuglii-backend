package processnode

import (
	"bytes"
	"strings"
	"testing"
)

func TestFormatPrettyLineStatsAndPaths(t *testing.T) {
	out := formatPrettyLine("10:50:05 INFO processing-stats: filename=demo.mp4 hash=abc123 total_ms=392742 download_ms=80933 remux_ms=7523 thumb_ms=12887 upload_ms=303956 size_mb=2204.7 hosts_ok=9")
	for _, want := range []string{"JOB", "demo.mp4", "2.15 GB", "total 6m32s", "dl 1m20s", "hosts 9"} {
		if !strings.Contains(out, want) {
			t.Errorf("stats line missing %q: %s", want, out)
		}
	}
	scratchLine := `10:50:05 INFO upload: starting Uqload upload for D:\videos\scratch\d52a3110-1c8e-4544-8871-6ed53959a749\processed\demo.mp4`
	if got := formatPrettyLine(scratchLine); strings.Contains(got, "scratch") || strings.Contains(got, "d52a3110") || !strings.Contains(got, "demo.mp4") {
		t.Errorf("scratch path not shortened: %s", got)
	}
	cacheLine := `10:50:05 INFO upload: starting Uqload upload for D:\videos\cache\6c7f8e74094edc939c6921fb4db9700b2a5500c0e15fc047c132f49266ded954.mp4`
	if got := formatPrettyLine(cacheLine); strings.Contains(got, "cached master") || strings.Contains(got, "6c7f8e74094edc") || !strings.Contains(got, "6c7f8e74.mp4") {
		t.Errorf("cache path wrong: %s", got)
	}
	if got := formatPrettyLine("10:50:05 INFO Pixhost response: img_url=\"\""); got != "" {
		t.Errorf("Pixhost debug line should be suppressed, got %q", got)
	}
	claim := formatPrettyLine("10:50:05 INFO [node-6/w2] claimed job demo.mp4 (attempt 2/5)")
	if strings.Count(claim, "2/5") != 1 || !strings.Contains(claim, "[w2]") || !strings.Contains(claim, "demo.mp4") {
		t.Errorf("claim formatting wrong: %s", claim)
	}
	master := formatPrettyLine("10:50:05 INFO processing: demo.mp4 master ready (123 bytes) in 1s")
	if strings.Contains(master, "INFO processing:") || !strings.Contains(master, "MASTER") || !strings.Contains(master, "master ready") {
		t.Errorf("master formatting wrong: %s", master)
	}
	done := formatPrettyLine("10:50:05 INFO [node-6/w1] job demo.mp4 done")
	if !strings.Contains(done, "DONE") || !strings.Contains(done, "[w1]") {
		t.Errorf("done formatting wrong: %s", done)
	}
	queue := formatPrettyLine("11:35:54 INFO [node-6] queue: pending=89 processing=5 failed=13 done=22")
	if strings.Contains(queue, ansiRed) {
		t.Errorf("queue stats should not be red: %q", queue)
	}
	if dup := formatPrettyLine("11:35:34 INFO processing: [LuluStream] uploaded — https://x"); dup != "" {
		t.Errorf("duplicate host done line should be suppressed: %q", dup)
	}
	w := &prettyLogWriter{w: &bytes.Buffer{}}
	if _, err := w.Write([]byte("10:50:05 INFO [node-6/w1] job demo.mp4 done\n")); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(w.w.(*bytes.Buffer).String(), "DONE") {
		t.Errorf("done line not styled: %s", w.w.(*bytes.Buffer).String())
	}
}

func TestFormatMillis(t *testing.T) {
	cases := map[int64]string{0: "0s", 500: "500ms", 5000: "5s", 80000: "1m20s", 303956: "5m03s", 3661000: "1h01m"}
	for in, want := range cases {
		if got := formatMillis(in); got != want {
			t.Errorf("formatMillis(%d)=%q want %q", in, got, want)
		}
	}
}
