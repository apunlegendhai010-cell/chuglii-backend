package processnode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/teacat/chaturbate-dvr/config"
)

// mediaProbe is the subset of ffprobe JSON the processor needs to choose a
// processing strategy: remux vs compress, plus audio/video sync diagnostics.
type mediaProbe struct {
	Format struct {
		Duration string `json:"duration"`
		BitRate  string `json:"bit_rate"`
		Size     string `json:"size"`
	} `json:"format"`
	Streams []struct {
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
	} `json:"streams"`
}

func (p *mediaProbe) video() (codec string, width, height int, pixFmt string, start, dur float64, ok bool) {
	for _, s := range p.Streams {
		if s.CodecType == "video" {
			st, _ := strconv.ParseFloat(s.StartTime, 64)
			d, _ := strconv.ParseFloat(s.Duration, 64)
			return s.CodecName, s.Width, s.Height, s.PixFmt, st, d, true
		}
	}
	return
}

func (p *mediaProbe) audio() (codec string, channels int, start, dur float64, ok bool) {
	for _, s := range p.Streams {
		if s.CodecType == "audio" {
			st, _ := strconv.ParseFloat(s.StartTime, 64)
			d, _ := strconv.ParseFloat(s.Duration, 64)
			return s.CodecName, s.Channels, st, d, true
		}
	}
	return
}

func (p *mediaProbe) formatDuration() float64 {
	d, _ := strconv.ParseFloat(p.Format.Duration, 64)
	return d
}

func (p *mediaProbe) bitRate() int64 {
	if n, err := strconv.ParseInt(p.Format.BitRate, 10, 64); err == nil && n > 0 {
		return n
	}
	if sz, err := strconv.ParseInt(p.Format.Size, 10, 64); err == nil && sz > 0 {
		if d := p.formatDuration(); d > 0 {
			return int64(float64(sz) * 8 / d)
		}
	}
	return 0
}

func probeMedia(ctx context.Context, path string) (*mediaProbe, error) {
	cmd := config.FFprobeCommandContext(ctx,
		"-v", "error",
		"-print_format", "json",
		"-show_format",
		"-show_streams",
		path,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("ffprobe: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var p mediaProbe
	if err := json.Unmarshal(stdout.Bytes(), &p); err != nil {
		return nil, fmt.Errorf("ffprobe json: %w", err)
	}
	return &p, nil
}

// processingPlan describes the chosen media pipeline for one recording.
type processingPlan struct {
	Transcode      bool
	Reason         string
	VideoCodec     string
	Width          int
	Height         int
	PixFmt         string
	Bitrate        int64
	TargetHeight   int
	MaxBitrateKbps int
	SyncIssue      bool
	SyncDetail     string
}

// bitrateCapForHeight returns the bitrate (kbps) above which a source is
// considered wasteful and worth re-encoding. Tuned for web playback: 720p
// streams are typically delivered around 2.5 Mbps, 1080p around 4 Mbps.
func bitrateCapForHeight(height int) int {
	switch {
	case height <= 0:
		return 4000
	case height <= 360:
		return 1000
	case height <= 480:
		return 1500
	case height <= 720:
		return 2500
	case height <= 1080:
		return 4000
	default:
		return 4000
	}
}

// planProcessing decides between lossless faststart remux and a compressed /
// normalized transcode. In "off" mode it never transcodes; in "always" mode it
// always does; in "auto" (default) it transcodes when the source is not web
// H.264 or is oversized, or when audio/video sync issues are detected.
func planProcessing(p *mediaProbe, cfg *Config, fileSize int64) processingPlan {
	plan := processingPlan{}
	vCodec, w, h, pix, vStart, vDur, _ := p.video()
	aCodec, aCh, aStart, aDur, hasAudio := p.audio()
	plan.VideoCodec = vCodec
	plan.Width = w
	plan.Height = h
	plan.PixFmt = pix
	plan.Bitrate = p.bitRate()
	if plan.Bitrate == 0 && fileSize > 0 {
		if d := p.formatDuration(); d > 0 {
			plan.Bitrate = int64(float64(fileSize) * 8 / d)
		}
	}

	mode := "auto"
	maxHeight := 1080
	if cfg != nil {
		if cfg.CompressMode != "" {
			mode = strings.ToLower(strings.TrimSpace(cfg.CompressMode))
		} else if cfg.Compress {
			mode = "always"
		}
		if cfg.MaxHeight > 0 {
			maxHeight = cfg.MaxHeight
		}
	}

	// Sync diagnostics: stream start skew or audio/video duration mismatch.
	// Merged capture segments frequently leave a gap or drift behind.
	if hasAudio {
		skew := math.Abs(vStart - aStart)
		durDiff := math.Abs(vDur - aDur)
		if vDur > 0 && aDur > 0 && durDiff > math.Max(1.5, 0.01*vDur) {
			plan.SyncIssue = true
			plan.SyncDetail = fmt.Sprintf("a/v duration diff %.2fs", durDiff)
		}
		if skew > 0.25 {
			plan.SyncIssue = true
			if plan.SyncDetail != "" {
				plan.SyncDetail += "; "
			}
			plan.SyncDetail += fmt.Sprintf("start skew %.2fs", skew)
		}
	}

	plan.TargetHeight = h
	if h > maxHeight {
		plan.TargetHeight = maxHeight
	}

	switch mode {
	case "off", "false", "0", "no":
		plan.Transcode = false
		plan.Reason = "compress off — stream-copy remux"
		return plan
	case "always", "true", "1", "yes", "on":
		plan.Transcode = true
		plan.MaxBitrateKbps = bitrateCapForHeight(h)
		plan.Reason = "compress always"
	default: // auto
		cap := bitrateCapForHeight(h)
		plan.MaxBitrateKbps = cap
		var reasons []string
		if !strings.EqualFold(vCodec, "h264") {
			reasons = append(reasons, "video codec "+vCodec+" ≠ h264")
		}
		if pix != "" && !strings.EqualFold(pix, "yuv420p") {
			reasons = append(reasons, "pix_fmt "+pix+" ≠ yuv420p")
		}
		if h > maxHeight {
			reasons = append(reasons, fmt.Sprintf("height %d > %d", h, maxHeight))
		}
		if plan.Bitrate > 0 && plan.Bitrate/1000 > int64(cap) {
			reasons = append(reasons, fmt.Sprintf("bitrate %dk > %dk cap", plan.Bitrate/1000, cap))
		}
		if hasAudio && (aCodec != "aac" || aCh > 2) {
			reasons = append(reasons, fmt.Sprintf("audio %s/%dch not aac/stereo", aCodec, aCh))
		}
		if plan.SyncIssue {
			reasons = append(reasons, "sync repair: "+plan.SyncDetail)
		}
		if len(reasons) > 0 {
			plan.Transcode = true
			plan.Reason = strings.Join(reasons, "; ")
		} else {
			plan.Transcode = false
			plan.Reason = "already web H.264/AAC within bitrate cap — stream-copy remux"
		}
	}
	if mode == "auto" && plan.MaxBitrateKbps == 0 {
		plan.MaxBitrateKbps = bitrateCapForHeight(h)
	}
	return plan
}

// prepareVideo turns the raw master into a web-ready MP4. It picks the
// pipeline via planProcessing, runs FFmpeg with audio/video sync repair, and
// validates the result. On a transcode failure it retries once with tolerant
// demux flags; if the encoded output is larger than the source it keeps the
// validated raw file instead.
func prepareVideo(ctx context.Context, rawPath, outPath string, expectedDur float64, cfg *Config, logf, warnf func(string, ...any)) (string, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	probe, probeErr := probeMedia(probeCtx, rawPath)
	cancel()
	if probeErr != nil {
		warnf("processing: ffprobe failed on raw master: %v — falling back to plain remux", probeErr)
		return outPath, ffmpegProcess(ctx, rawPath, outPath, cfg, warnf)
	}
	st0, _ := os.Stat(rawPath)
	var rawSize int64
	if st0 != nil {
		rawSize = st0.Size()
	}
	plan := planProcessing(probe, cfg, rawSize)
	logf("processing: video plan: transcode=%v (%s) [%dx%d %s %.0fkbps]",
		plan.Transcode, plan.Reason, plan.Width, plan.Height, plan.VideoCodec, float64(plan.Bitrate)/1000)

	crf := 23
	preset := "veryfast"
	audioBitrate := "128k"
	loudnorm := false
	maxHeight := 1080
	if cfg != nil {
		if cfg.CRF > 0 {
			crf = cfg.CRF
		}
		if cfg.Preset != "" {
			preset = cfg.Preset
		}
		if cfg.AudioBitrate != "" {
			audioBitrate = cfg.AudioBitrate
		}
		loudnorm = cfg.Loudnorm
		if cfg.MaxHeight > 0 {
			maxHeight = cfg.MaxHeight
		}
	}

	if !plan.Transcode {
		if err := runFFmpeg(ctx, buildRemuxArgs(rawPath, outPath), warnf); err == nil {
			if verr := validateMediaOutput(ctx, outPath, expectedDur); verr == nil {
				return outPath, nil
			} else {
				warnf("processing: remuxed output failed validation: %v", verr)
			}
		} else {
			warnf("processing: stream-copy remux failed: %v — retrying with transcode", err)
		}
		// Escalate a failed copy remux into a transcode (unless explicitly off
		// and the caller still wants the best-effort fallback).
		plan.Transcode = true
		plan.Reason = "remux failed — escalated to transcode"
		if cfg != nil && strings.EqualFold(strings.TrimSpace(cfg.CompressMode), "off") {
			return outPath, fmt.Errorf("stream-copy remux failed and transcode is disabled")
		}
	}

	args := buildTranscodeArgs(rawPath, outPath, plan, transcodeOpts{
		CRF: crf, Preset: preset, AudioBitrate: audioBitrate,
		Loudnorm: loudnorm, MaxHeight: maxHeight,
		SyncRepair: true, // always normalize A/V timeline
		Tolerant:   false,
	})
	if err := runFFmpeg(ctx, args, warnf); err != nil {
		warnf("processing: transcode failed (%v) — retrying with tolerant demux flags", err)
		args = buildTranscodeArgs(rawPath, outPath, plan, transcodeOpts{
			CRF: crf, Preset: preset, AudioBitrate: audioBitrate,
			Loudnorm: loudnorm, MaxHeight: maxHeight,
			SyncRepair: true,
			Tolerant:   true,
		})
		if err2 := runFFmpeg(ctx, args, warnf); err2 != nil {
			return outPath, fmt.Errorf("transcode failed: %w", err2)
		}
	}
	if err := validateMediaOutput(ctx, outPath, expectedDur); err != nil {
		return outPath, fmt.Errorf("transcoded output invalid: %w", err)
	}
	// Never ship a "compressed" file larger than the source.
	if st, err := os.Stat(outPath); err == nil && rawSize > 0 && st.Size() > rawSize {
		warnf("processing: transcoded output (%d bytes) larger than source (%d bytes) — keeping source", st.Size(), rawSize)
		os.Remove(outPath)
		return outPath, fmt.Errorf("transcoded output larger than source")
	}
	if st, err := os.Stat(outPath); err == nil && rawSize > 0 {
		logf("processing: compression: %.1f MB → %.1f MB (%.0f%% smaller)",
			float64(rawSize)/(1<<20), float64(st.Size())/(1<<20),
			100*(1-float64(st.Size())/float64(rawSize)))
	}
	return outPath, nil
}

type transcodeOpts struct {
	CRF          int
	Preset       string
	AudioBitrate string
	Loudnorm     bool
	MaxHeight    int
	SyncRepair   bool
	Tolerant     bool
}

// buildRemuxArgs does the lossless -c copy faststart remux, repairing broken
// timestamps with genpts and avoiding negative start times.
func buildRemuxArgs(in, out string) []string {
	return []string{
		"-y", "-hide_banner", "-loglevel", "error", "-nostats",
		"-fflags", "+genpts",
		"-i", in,
		"-map", "0:v:0",
		"-map", "0:a:0?",
		"-c", "copy",
		"-movflags", "+faststart",
		"-avoid_negative_ts", "make_zero",
		"-max_muxing_queue_size", "4096",
		"-f", "mp4", out,
	}
}

// buildTranscodeArgs builds the compression + normalization command:
//   - H.264 High / yuv420p for universal browser/phone playback
//   - CRF (default 23) bounded by maxrate/bufsize for predictable size
//   - downscale to MaxHeight without upscaling when the source is taller
//   - audio: AAC stereo 48k, aresample async=1 to repair A/V drift/timestamp
//     gaps from merged recording segments (plus optional loudnorm)
//   - faststart + make_zero timestamps
func buildTranscodeArgs(in, out string, plan processingPlan, o transcodeOpts) []string {
	args := []string{"-y", "-hide_banner", "-loglevel", "error", "-nostats"}
	if o.Tolerant {
		args = append(args, "-err_detect", "ignore_err", "-fflags", "+genpts+discardcorrupt")
	} else {
		args = append(args, "-fflags", "+genpts")
	}
	args = append(args, "-i", in, "-map", "0:v:0", "-map", "0:a:0?")

	// Video filters: scale down only when needed, always force yuv420p.
	var vf []string
	if o.MaxHeight > 0 && plan.Height > o.MaxHeight {
		vf = append(vf, fmt.Sprintf("scale=-2:%d:flags=lanczos", o.MaxHeight))
	}
	vf = append(vf, "format=yuv420p")
	args = append(args, "-vf", strings.Join(vf, ","))

	args = append(args,
		"-c:v", "libx264",
		"-preset", o.Preset,
		"-crf", strconv.Itoa(o.CRF),
		"-profile:v", "high",
		"-pix_fmt", "yuv420p",
	)
	if plan.MaxBitrateKbps > 0 {
		args = append(args,
			"-maxrate", fmt.Sprintf("%dk", plan.MaxBitrateKbps),
			"-bufsize", fmt.Sprintf("%dk", plan.MaxBitrateKbps*2),
		)
	}

	// Audio: AAC stereo with async resample to fix timestamp/drift issues.
	var af []string
	if o.SyncRepair {
		af = append(af, "aresample=async=1:first_pts=0")
	}
	if o.Loudnorm {
		af = append(af, "loudnorm=I=-16:TP=-1.5:LRA=11")
	}
	if len(af) > 0 {
		args = append(args, "-af", strings.Join(af, ","))
	}
	audioBitrate := o.AudioBitrate
	if audioBitrate == "" {
		audioBitrate = "128k"
	}
	args = append(args,
		"-c:a", "aac",
		"-b:a", audioBitrate,
		"-ac", "2",
		"-ar", "48000",
		"-movflags", "+faststart",
		"-avoid_negative_ts", "make_zero",
		"-max_muxing_queue_size", "4096",
		"-f", "mp4", out,
	)
	return args
}

func runFFmpeg(ctx context.Context, args []string, warnf func(string, ...any)) error {
	cmd := config.FFmpegCommandContext(ctx, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if len(msg) > 600 {
			msg = msg[len(msg)-600:]
		}
		return fmt.Errorf("ffmpeg: %w: %s", err, msg)
	}
	return nil
}

// validateMediaOutput checks the produced file is playable, has a video
// stream, matches the expected duration and has no gross A/V length mismatch
// after the sync-repair pass.
func validateMediaOutput(ctx context.Context, path string, expectedDur float64) error {
	st, err := os.Stat(path)
	if err != nil {
		return err
	}
	if st.Size() == 0 {
		return fmt.Errorf("output file is empty")
	}
	probeCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	p, err := probeMedia(probeCtx, path)
	if err != nil {
		return err
	}
	_, w, h, _, _, vDur, hasVideo := p.video()
	if !hasVideo || w <= 0 || h <= 0 {
		return fmt.Errorf("output has no valid video stream")
	}
	got := p.formatDuration()
	if got <= 0 {
		got = vDur
	}
	if expectedDur > 0 && got > 0 {
		tol := math.Max(60, 0.35*expectedDur)
		if math.Abs(got-expectedDur) > tol {
			return fmt.Errorf("duration mismatch: got %.0fs want %.0fs (tolerance %.0fs)", got, expectedDur, tol)
		}
	}
	if _, _, _, aDur, hasAudio := p.audio(); hasAudio && vDur > 0 && aDur > 0 {
		if math.Abs(vDur-aDur) > math.Max(2.0, 0.02*vDur) {
			return fmt.Errorf("audio/video duration still mismatched: video %.2fs audio %.2fs", vDur, aDur)
		}
	}
	return nil
}
