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
//   - aligns coloured level tags (INFO / WARN / ERROR / DONE / PLAN ...)
//   - strips long Windows scratch paths down to the bare filename
//   - collapses noisy debug lines (Pixhost raw response, breaker skips)
//   - turns `processing-stats:` into a readable one-line job summary
//   - emits GitHub annotations for boot and failed jobs.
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
	plTimeRe    = regexp.MustCompile(`^(\d{2}:\d{2}:\d{2}) (.*)$`)
	plScratchRe = regexp.MustCompile(`[A-Za-z]:\\videos\\scratch\\[0-9a-fA-F-]{36}\\(?:processed\\)?`)
	plCacheRe   = regexp.MustCompile(`[A-Za-z]:\\videos\\cache\\[0-9a-fA-F]{64}\.mp4`)
	plPathRe    = regexp.MustCompile(`[A-Za-z]:\\videos\\scratch\\[^\s]+\\`)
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
	// Collapse noise.
	if strings.Contains(line, "Pixhost response:") {
		return ""
	}
	ts := ""
	if m := plTimeRe.FindStringSubmatch(line); len(m) == 3 {
		ts, line = m[1], m[2]
	}
	line = plScratchRe.ReplaceAllString(line, "")
	line = plCacheRe.ReplaceAllString(line, "<'cached master'>")
	line = plPathRe.ReplaceAllString(line, "")
	line = strings.ReplaceAll(line, "D:\\videos\\", "videos\\")

	prefix := ""
	if ts != "" {
		prefix = clr(ansiDim, ts) + " "
	}

	// Structured job summary line.
	if strings.Contains(line, "processing-stats:") {
		return prefix + formatJobStats(line)
	}

	// Job lifecycle lines.
	if strings.Contains(line, "claimed job ") {
		worker := ""
		if i := strings.Index(line, "/w"); i >= 0 {
			if j := strings.Index(line[i:], "]"); j > 0 {
				worker = "[" + line[i+1:i+j] + "]"
			}
		}
		name := afterToken(line, "claimed job ")
		return fmt.Sprintf("%s%s %-6s %s %s", prefix, clr(ansiCyan, "CLAIM"), worker, clr(ansiBold, name), clr(ansiDim, afterToken(line, "(attempt")))
	}
	if m := regexp.MustCompile(`job (\S+) done$`).FindStringSubmatch(line); len(m) == 2 {
		return fmt.Sprintf("%s%s %s", prefix, clr(ansiGreen+ansiBold, "DONE "), clr(ansiBold, m[1]))
	}
	if strings.Contains(line, "master ready") {
		return prefix + clr(ansiBlue, "MASTER ") + strings.TrimPrefix(line, "processing: ")
	}
	if strings.Contains(line, "video plan:") {
		return prefix + clr(ansiCyan, "PLAN  ") + strings.TrimPrefix(line, "processing: video plan: ")
	}
	if strings.Contains(line, "download progress") {
		return prefix + clr(ansiDim, "DL    ") + strings.TrimPrefix(line, "processing: ")
	}
	if strings.Contains(line, "downloading master from") {
		return prefix + clr(ansiCyan, "DL    ") + strings.TrimPrefix(line, "processing: ")
	}
	if strings.Contains(line, "uploading to ") && strings.Contains(line, "playback hosts") {
		return prefix + clr(ansiBlue, "UPLOAD") + " " + strings.TrimPrefix(line, "processing: ")
	}
	if strings.Contains(line, "upload: starting ") {
		line = strings.ReplaceAll(line, "upload: starting ", "")
		line = strings.ReplaceAll(line, " upload for", " ·")
		return prefix + clr(ansiDim, "start ") + line
	}
	if strings.Contains(line, "successful for ") || strings.Contains(line, "uploaded — ") || strings.Contains(line, "uploaded - ") {
		return prefix + clr(ansiGreen, line)
	}
	if strings.HasPrefix(line, "[thumb") || strings.Contains(line, "[thumb]") || strings.Contains(line, "Thumbnail uploaded") {
		return prefix + clr(ansiDim, line)
	}

	// Level tags.
	switch {
	case strings.Contains(line, " ERROR "):
		out := strings.Replace(line, "ERROR", clr(ansiBold+ansiRed, "ERROR"), 1)
		return prefix + clr(ansiRed, out)
	case strings.Contains(line, " WARN "):
		out := strings.Replace(line, "WARN", clr(ansiYellow, "WARN "), 1)
		return prefix + clr(ansiYellow, out)
	case strings.Contains(line, " INFO "):
		out := strings.Replace(line, "INFO", clr(ansiCyan, "INFO "), 1)
		return prefix + out
	case strings.Contains(strings.ToLower(line), "error") || strings.Contains(strings.ToLower(line), "failed"):
		return prefix + clr(ansiRed, line)
	case strings.Contains(strings.ToLower(line), "warn"):
		return prefix + clr(ansiYellow, line)
	}
	return prefix + line
}

func afterToken(line, token string) string {
	if i := strings.Index(line, token); i >= 0 {
		return strings.TrimSpace(line[i+len(token):])
	}
	return line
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
			size = fmt.Sprintf("%.2f GB", f/1024)
		}
	}
	dur := func(ms string) string { return formatMillis(parseInt64(ms)) }
	parts := []string{
		clr(ansiMag+ansiBold, "JOB"),
		clr(ansiBold, name),
		clr(ansiDim, "size "+size),
		clr(ansiDim, "total "+dur(kv["total_ms"])),
		clr(ansiDim, "dl "+dur(kv["download_ms"])),
		clr(ansiDim, "remux "+dur(kv["remux_ms"])),
		clr(ansiDim, "thumb "+dur(kv["thumb_ms"])),
		clr(ansiDim, "upload "+dur(kv["upload_ms"])),
		clr(ansiGreen, "hosts "+kv["hosts_ok"]),
	}
	return strings.Join(parts, "  ·  ")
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
