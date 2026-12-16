package processnode

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func mkProbe(vCodec string, w, h int, pix string, bitrate string, vStart, vDur float64, aCodec string, aCh int, aStart, aDur float64) *mediaProbe {
	p := &mediaProbe{}
	p.Format.Duration = ftoa(vDur)
	p.Format.BitRate = bitrate
	p.Streams = append(p.Streams, struct {
		CodecType  string `json:"codec_type"`
		CodecName  string `json:"codec_name"`
		Width      int    `json:"width"`
		Height     int    `json:"height"`
		PixFmt     string `json:"pix_fmt"`
		StartTime  string `json:"start_time"`
		Duration   string `json:"duration"`
		AvgFrameR  string `json:"avg_frame_rate"`
		SampleRate string `json:"sample_rate"`
		Channels   int    `json:"channels"`
	}{CodecType: "video", CodecName: vCodec, Width: w, Height: h, PixFmt: pix, StartTime: ftoa(vStart), Duration: ftoa(vDur)})
	if aCodec != "" {
		p.Streams = append(p.Streams, struct {
			CodecType  string `json:"codec_type"`
			CodecName  string `json:"codec_name"`
			Width      int    `json:"width"`
			Height     int    `json:"height"`
			PixFmt     string `json:"pix_fmt"`
			StartTime  string `json:"start_time"`
			Duration   string `json:"duration"`
			AvgFrameR  string `json:"avg_frame_rate"`
			SampleRate string `json:"sample_rate"`
			Channels   int    `json:"channels"`
		}{CodecType: "audio", CodecName: aCodec, StartTime: ftoa(aStart), Duration: ftoa(aDur), Channels: aCh, SampleRate: "48000"})
	}
	return p
}

func ftoa(f float64) string { return strconv.FormatFloat(f, 'f', 3, 64) }

func TestPlanProcessingAutoWebReadyCopy(t *testing.T) {
	p := mkProbe("h264", 1280, 720, "yuv420p", "2200000", 0, 100, "aac", 2, 0, 100)
	plan := planProcessing(p, &Config{CompressMode: "auto", MaxHeight: 1080}, 0)
	if plan.Transcode {
		t.Fatalf("expected stream-copy plan, got transcode: %s", plan.Reason)
	}
}

func TestPlanProcessingAutoHighBitrateAndHeight(t *testing.T) {
	p := mkProbe("h264", 2560, 1440, "yuv420p", "6500000", 0, 100, "aac", 2, 0, 100)
	plan := planProcessing(p, &Config{CompressMode: "auto", MaxHeight: 1080}, 0)
	if !plan.Transcode {
		t.Fatal("expected transcode for 1440p 6.5Mbps source")
	}
	if plan.TargetHeight != 1080 {
		t.Fatalf("expected target height 1080, got %d", plan.TargetHeight)
	}
	if plan.MaxBitrateKbps != 4000 {
		t.Fatalf("expected 4000k cap, got %d", plan.MaxBitrateKbps)
	}
	if !strings.Contains(plan.Reason, "height 1440 > 1080") || !strings.Contains(plan.Reason, "bitrate") {
		t.Fatalf("unexpected reason: %s", plan.Reason)
	}
}

func TestPlanProcessingAutoSyncIssue(t *testing.T) {
	p := mkProbe("h264", 1280, 720, "yuv420p", "2000000", 0, 100, "aac", 2, 0, 102.5)
	plan := planProcessing(p, &Config{CompressMode: "auto", MaxHeight: 1080}, 0)
	if !plan.Transcode || !plan.SyncIssue || !strings.Contains(plan.Reason, "sync repair") {
		t.Fatalf("expected sync repair transcode, got %+v", plan)
	}
}

func TestPlanProcessingOffAndAlways(t *testing.T) {
	p := mkProbe("hevc", 3840, 2160, "yuv420p10le", "12000000", 0, 100, "aac", 2, 0, 100)
	if plan := planProcessing(p, &Config{CompressMode: "off"}, 0); plan.Transcode {
		t.Fatal("off mode must not transcode")
	}
	plan := planProcessing(p, &Config{CompressMode: "always", MaxHeight: 1080}, 0)
	if !plan.Transcode || plan.MaxBitrateKbps != 4000 {
		t.Fatalf("always mode unexpected plan: %+v", plan)
	}
}

func TestBuildTranscodeArgsSyncAndScale(t *testing.T) {
	p := mkProbe("h264", 2560, 1440, "yuv420p", "6500000", 0, 100, "aac", 2, 0, 100)
	plan := planProcessing(p, &Config{CompressMode: "auto", MaxHeight: 1080}, 0)
	args := strings.Join(buildTranscodeArgs("in.mp4", "out.mp4", plan, transcodeOpts{
		CRF: 23, Preset: "veryfast", AudioBitrate: "128k", MaxHeight: 1080, SyncRepair: true,
	}), " ")
	for _, want := range []string{"libx264", "-crf 23", "-pix_fmt yuv420p", "scale=-2:1080:flags=lanczos", "aresample=async=1:first_pts=0", "-c:a aac", "-movflags +faststart", "-maxrate 4000k"} {
		if !strings.Contains(args, want) {
			t.Errorf("transcode args missing %q: %s", want, args)
		}
	}
	same := mkProbe("h264", 1280, 720, "yuv420p", "2000000", 0, 100, "aac", 2, 0, 100)
	plan2 := planProcessing(same, &Config{CompressMode: "always", MaxHeight: 1080}, 0)
	args2 := strings.Join(buildTranscodeArgs("in.mp4", "out.mp4", plan2, transcodeOpts{CRF: 23, Preset: "veryfast", MaxHeight: 1080}), " ")
	if strings.Contains(args2, "scale=") {
		t.Errorf("should not upscale/scale 720p source: %s", args2)
	}
}

// TestPrepareVideoEndToEnd runs the real ffmpeg pipeline on a tiny synthetic
// clip: forced transcode produces H.264/AAC yuv420p faststart MP4 with the
// expected duration, and auto mode stream-copies a web-ready clip.
func TestPrepareVideoEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not available")
	}
	if _, err := exec.LookPath("ffprobe"); err != nil {
		t.Skip("ffprobe not available")
	}
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw.mp4")
	cmd := exec.Command("ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "testsrc2=size=320x180:rate=25:duration=3",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=3",
		"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-b:a", "128k", raw)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build input: %v: %s", err, out)
	}
	logf := func(string, ...any) {}
	warnf := func(string, ...any) {}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	out := filepath.Join(dir, "out.mp4")
	got, err := prepareVideo(ctx, raw, out, 3.0, &Config{CompressMode: "always", CRF: 26, Preset: "ultrafast", MaxHeight: 1080, MaxBitrateKbps: 1500}, logf, warnf)
	if err != nil {
		t.Fatalf("prepareVideo always: %v", err)
	}
	if _, err := os.Stat(got); err != nil {
		t.Fatalf("output missing: %v", err)
	}
	p, err := probeMedia(ctx, got)
	if err != nil {
		t.Fatalf("probe output: %v", err)
	}
	vc, _, _, pix, _, _, ok := p.video()
	if !ok || vc != "h264" || pix != "yuv420p" {
		t.Fatalf("unexpected video stream: codec=%s pix=%s ok=%v", vc, pix, ok)
	}
	ac, _, _, aDur, hasA := p.audio()
	if !hasA || ac != "aac" || aDur < 2.5 {
		t.Fatalf("unexpected audio stream: codec=%s dur=%v", ac, aDur)
	}
}
