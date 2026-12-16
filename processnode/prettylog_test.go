package processnode

import (
	"bytes"
	"strings"
	"testing"
)

func TestFormatPrettyLineStatsAndPaths(t *testing.T) {
	out := formatPrettyLine("11:04:02 INFO processing-stats: filename=demo.mp4 hash=abc123 total_ms=392742 download_ms=80933 remux_ms=7523 thumb_ms=12887 upload_ms=303956 size_mb=2204.7 hosts_ok=9")
	for _, want := range []string{"JOB", "demo.mp4", "2.15 GB", "total 6m32s", "dl 1m20s", "hosts 9"} {
		if !strings.Contains(out, want) {
			t.Errorf("stats line missing %q: %s", want, out)
		}
	}
	scratchLine := `11:04:02 INFO upload: starting Uqload upload for D:\videos\scratch\d52a3110-1c8e-4544-8871-6ed53959a749\processed\demo.mp4`
	if got := formatPrettyLine(scratchLine); strings.Contains(got, "scratch") || strings.Contains(got, "d52a3110") {
		t.Errorf("scratch path not shortened: %s", got)
	}
	if got := formatPrettyLine("11:04:02 INFO Pixhost response: img_url=\"\""); got != "" {
		t.Errorf("Pixhost debug line should be suppressed, got %q", got)
	}
	w := &prettyLogWriter{w: &bytes.Buffer{}}
	if _, err := w.Write([]byte("11:04:02 INFO job demo.mp4 done\n")); err != nil {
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
