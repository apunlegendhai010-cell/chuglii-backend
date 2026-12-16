package processnode

import (
	"fmt"
	"io"
	"log"
	"os"
	"regexp"
	"strings"
	"sync"
)

// Pretty logging for the dedicated processing node.
//
// GitHub Actions renders ANSI colours and `::notice::` / `::warning::`
// workflow commands, so the processor routes the standard `log` package
// through a small formatter that:
//   - aligns coloured level tags (CLAIM / DONE / MASTER / PLAN / UPLOAD ...)
//   - strips long Windows scratch/cache paths down to a short name
//   - removes noisy debug lines (Pixhost raw response, saveJSONSetting, ...)
//   - turns `processing-stats:` into a compact one-line job summary
//   - emits a GitHub notice for the boot card.
//
// EnablePrettyLogging is only called in processor mode; recording nodes keep
// their existing plain logs.

const (
	ansiReset  = "\x1b[0m"
	ansiDim    = "\x1b[90m"
	ansiRed    = "\x1b[31m"
	ansiBold   = "\x1b[1m"
	ansiGreen  = "\x1b[32m"
	ansiYellow = "\x1b[33m"
	ansiCyan   = "\x1b[36m"
	ansiMag    = "\x1b[35m"
	ansiBlue   = "\x1b[34m"
)

func clr(code, s string) string { return code + s + ansiReset }

var (
	plTimeRe      = regexp.MustCompile(`^(?:\d{4}/\d{2}/\d{2} )?(\d{2}:\d{2}:\d{2}) (.*)$`)
	plScratchRe   = regexp.MustCompile(`[A-Za-z]:\\videos\\scratch\\[0-9a-fA-F-]{36}\\(?:processed\\)?`)
	plCacheRe     = regexp.MustCompile(`[A-Za-z]:\\videos\\cache\\([0-9a-fA-F]{8})[0-9a-fA-F]{56}\.mp4`)
	plClaimRe     = regexp.MustCompile(`\[[^\]]*/(w\d+)\] claimed job (.+?) \(attempt (\d+)/(\d+)\)`)
	plDoneRe      = regexp.MustCompile(`\[[^\]]*/(w\d+)\] job (.+?) done$`)
	plHostDoneRe  = regexp.MustCompile(`processing: \[([^\]]+)\] uploaded — (.*)$`)
	plUploadOKRe  = regexp.MustCompile(`upload: (\S+) successful for (\S+): (.*)$`)
	plStartRe     = regexp.MustCompile(`upload: starting (\S+) upload for (.*)$`)
	plThumbDoneRe = regexp.MustCompile(`Thumbnail uploaded to (\S+): (.*)$`)
	plProcessedRe = regexp.MustCompile(`processing: (\S+) processed \(([^)]+)\)$`)
	plSavedRe     = regexp.MustCompile(`processing: (\S+) uploaded to (.+)$`)
	plReleaseRe   = regexp.MustCompile(`session ending mid-job for (\S+)`)
	plFailedRe    = regexp.MustCompile(`job (\S+) failed`)
)

type prettyLogWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (p *prettyLogWriter) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	text := strings.TrimRight(string(b), "\r\n")
	for _, raw := range strings.Split(text, "\n") {
		line := formatPrettyLine(raw)
		if line == "" {
			continue
		}
		if _, err := io.WriteString(p.w, line+"\n"); err != nil {
			return 0, err
		}
	}
	return len(b), nil
}

// EnablePrettyLogging installs the processor log formatter and switches the
// standard logger to time-only timestamps.
func EnablePrettyLogging() {
	log.SetFlags(log.Ltime)
	log.SetPrefix("")
	log.SetOutput(&prettyLogWriter{w: os.Stdout})
}

// LogStartupBanner prints the clean processor startup card and a GitHub
// notice annotation.
func LogStartupBanner(cfg *Config) {
	if cfg == nil {
		return
	}
	mode := cfg.CompressMode
	if mode == "" {
		mode = "auto"
	}
	rule := "+" + strings.Repeat("-", 68) + "+"
	fmt.Println(clr(ansiCyan, rule))
	fmt.Println(clr(ansiCyan, fmt.Sprintf("| %-66s |", fmt.Sprintf("PROCESSOR NODE  %s", cfg.NodeID))))
	fmt.Println(clr(ansiCyan, fmt.Sprintf("| %-66s |", fmt.Sprintf("work dir  %-26s  workers  %d", cfg.WorkDir, cfg.Workers))))
	fmt.Println(clr(ansiCyan, fmt.Sprintf("| %-66s |", fmt.Sprintf("poll  %-8s  job timeout  %-8s  video  %s", cfg.PollInterval, cfg.JobTimeout, mode))))
	fmt.Println(clr(ansiCyan, rule))
	fmt.Printf("::notice title=Processor node online::%s | %d workers | %s | video=%s\n",
		cfg.NodeID, cfg.Workers, cfg.WorkDir, mode)
}

func formatPrettyLine(raw string) string {
	line := strings.TrimSpace(raw)
	if line == "" {
		return ""
	}
	// Noise that never helps at a glance.
	if strings.Contains(line, "Pixhost response:") ||
		strings.Contains(line, "[DEBUG] saveJSONSetting") ||
		strings.Contains(line, "Uploading thumbnail to Pixhost.to:") ||
		plHostDoneRe.MatchString(line) {
		return ""
	}
	ts := ""
	if m := plTimeRe.FindStringSubmatch(line); len(m) == 3 {
		ts, line = m[1], m[2]
	}
	line = plScratchRe.ReplaceAllString(line, "")
	line = plCacheRe.ReplaceAllString(line, "cache/$1.mp4")
	line = strings.ReplaceAll(line, "D:\\videos\\", "videos\\")

	prefix := ""
	if ts != "" {
		prefix = clr(ansiDim, ts) + " "
	}

	// Structured job summary.
	if strings.Contains(line, "processing-stats:") {
		return prefix + formatJobStats(line)
	}

	// Worker lifecycle + host results (matched before generic INFO handling).
	if m := plClaimRe.FindStringSubmatch(line); len(m) == 5 {
		return fmt.Sprintf("%s%s %-4s %s %s", prefix, clr(ansiCyan+ansiBold, "CLAIM"), "["+m[1]+"]", clr(ansiBold, m[2]), clr(ansiDim, "attempt "+m[3]+"/"+m[4]))
	}
	if m := plDoneRe.FindStringSubmatch(line); len(m) == 3 {
		return fmt.Sprintf("%s%s %-4s %s", prefix, clr(ansiGreen+ansiBold, "DONE "), "["+m[1]+"]", clr(ansiBold, m[2]))
	}
	if m := plUploadOKRe.FindStringSubmatch(line); len(m) == 4 {
		return fmt.Sprintf("%s%s %-14s %s  %s", prefix, clr(ansiGreen, "OK"), m[1], clr(ansiDim, m[2]), m[3])
	}
	if m := plStartRe.FindStringSubmatch(line); len(m) == 3 {
		path := m[2]
		if i := strings.LastIndexAny(path, "\\/"); i >= 0 {
			path = path[i+1:]
		}
		return fmt.Sprintf("%s%s %-14s %s", prefix, clr(ansiDim, "start"), m[1], clr(ansiDim, path))
	}
	if m := plThumbDoneRe.FindStringSubmatch(line); len(m) == 3 {
		return fmt.Sprintf("%s%s %-8s %s", prefix, clr(ansiDim, "THUMB"), m[1], clr(ansiDim, m[2]))
	}
	if m := plProcessedRe.FindStringSubmatch(line); len(m) == 3 {
		return fmt.Sprintf("%s%s %s  %s", prefix, clr(ansiCyan, "PACK "), clr(ansiBold, m[1]), clr(ansiDim, m[2]))
	}
	if m := plSavedRe.FindStringSubmatch(line); len(m) == 3 {
		return fmt.Sprintf("%s%s %s  %s", prefix, clr(ansiGreen+ansiBold, "SAVED"), clr(ansiBold, m[1]), clr(ansiGreen, m[2]))
	}
	if m := plReleaseRe.FindStringSubmatch(line); len(m) == 2 {
		return fmt.Sprintf("%s%s %s — released to queue", prefix, clr(ansiYellow, "RELEASE"), clr(ansiBold, m[1]))
	}
	if m := plFailedRe.FindStringSubmatch(line); len(m) == 2 {
		return fmt.Sprintf("%s%s %s", prefix, clr(ansiBold+ansiRed, "FAIL "), clr(ansiRed, line))
	}

	// Processing milestones.
	if strings.Contains(line, "master ready") {
		return prefix + clr(ansiBlue+ansiBold, "MASTER") + " " + cleanProcessing(line)
	}
	if strings.Contains(line, "video plan:") {
		return prefix + clr(ansiCyan+ansiBold, "PLAN  ") + " " + cleanProcessing(line)
	}
	if strings.Contains(line, "download progress") || strings.Contains(line, "downloading master from") {
		return prefix + clr(ansiDim, "DL    ") + " " + cleanProcessing(line)
	}
	if strings.Contains(line, "uploading to ") && strings.Contains(line, "playback hosts") {
		return prefix + clr(ansiBlue+ansiBold, "UPLOAD") + " " + cleanProcessing(line)
	}
	if strings.Contains(line, "[thumb]") {
		return prefix + clr(ansiDim, line)
	}

	// Level handling. Log lines are either "INFO ..." / "WARN ..." /
	// "ERROR ..." or a bare component line; keep the tag aligned at the start.
	upper := strings.ToUpper(line)
	switch {
	case strings.HasPrefix(upper, "ERROR ") || strings.HasPrefix(upper, "ERROR:"):
		return prefix + clr(ansiBold+ansiRed, line)
	case strings.HasPrefix(upper, "WARN ") || strings.HasPrefix(upper, "WARN:"):
		return prefix + clr(ansiYellow, line)
	case strings.HasPrefix(upper, "INFO "):
		msg := cleanProcessing(strings.TrimPrefix(line, "INFO "))
		if failureish(msg) {
			return prefix + clr(ansiRed, "ERROR ") + clr(ansiRed, msg)
		}
		return prefix + clr(ansiCyan, "INFO  ") + msg
	}
	low := strings.ToLower(line)
	switch {
	case failureish(low):
		return prefix + clr(ansiRed, line)
	case strings.Contains(low, "warn"):
		return prefix + clr(ansiYellow, line)
	}
	return prefix + line
}

// cleanProcessing strips the repetitive "processing: " prefix so the styled
// tag carries the context instead.
func cleanProcessing(line string) string {
	line = strings.TrimSpace(line)
	line = strings.TrimPrefix(line, "INFO ")
	line = strings.TrimPrefix(line, "processing: ")
	return line
}

// failureish reports whether a message should be shown in red without
// treating counted stats such as "failed=13" as an error.
func failureish(msg string) bool {
	low := strings.ToLower(strings.TrimSpace(msg))
	if strings.Contains(low, "error") {
		return true
	}
	for _, needle := range []string{" failed ", " failed:", " failed(", " failed", "failure"} {
		if i := strings.Index(low, needle); i >= 0 {
			if needle == " failed" && i+len(needle) < len(low) && low[i+len(needle)] == '=' {
				continue
			}
			return true
		}
	}
	return strings.HasSuffix(low, " failed")
}

// formatJobStats renders the machine-friendly processing-stats line as a
// compact, aligned summary.
func formatJobStats(line string) string {
	fields := strings.Fields(line)
	kv := map[string]string{}
	for _, f := range fields {
		if i := strings.Index(f, "="); i > 0 {
			kv[f[:i]] = f[i+1:]
		}
	}
	name := kv["filename"]
	if name == "" {
		return line
	}
	size := kv["size_mb"]
	if size != "" {
		if f := parseFloat(size); f > 0 {
			if f >= 1024 {
				size = fmt.Sprintf("%.2f GB", f/1024)
			} else {
				size = fmt.Sprintf("%.0f MB", f)
			}
		}
	}
	dur := func(ms string) string { return formatMillis(parseInt64(ms)) }
	parts := []string{
		clr(ansiMag+ansiBold, "JOB  "),
		clr(ansiBold, name),
		clr(ansiDim, "· size "+size),
		clr(ansiDim, "· total "+dur(kv["total_ms"])),
		clr(ansiDim, "· dl "+dur(kv["download_ms"])),
		clr(ansiDim, "· remux "+dur(kv["remux_ms"])),
		clr(ansiDim, "· thumb "+dur(kv["thumb_ms"])),
		clr(ansiDim, "· upload "+dur(kv["upload_ms"])),
		clr(ansiGreen, "· hosts "+kv["hosts_ok"]),
	}
	return strings.Join(parts, " ")
}

func parseInt64(s string) int64 {
	var n int64
	for _, r := range s {
		if r < '0' || r > '9' {
			break
		}
		n = n*10 + int64(r-'0')
	}
	return n
}

func parseFloat(s string) float64 {
	var whole, frac float64
	var div float64 = 1
	dot := false
	for _, r := range s {
		if r == '.' {
			dot = true
			continue
		}
		if r < '0' || r > '9' {
			break
		}
		if dot {
			div *= 10
			frac += float64(r-'0') / div
		} else {
			whole = whole*10 + float64(r-'0')
		}
	}
	return whole + frac
}

func formatMillis(ms int64) string {
	if ms <= 0 {
		return "0s"
	}
	total := ms / 1000
	if total < 60 {
		if total == 0 {
			return fmt.Sprintf("%dms", ms)
		}
		return fmt.Sprintf("%ds", total)
	}
	m := total / 60
	s := total % 60
	if m < 60 {
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm%02ds", m, s)
	}
	h := m / 60
	m = m % 60
	return fmt.Sprintf("%dh%02dm", h, m)
}
