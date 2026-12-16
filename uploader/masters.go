package uploader

import (
	"fmt"
	"os"
	"strings"
	"sync"
)

// Master-archive tier.
//
// These hosts are ARCHIVE-only: every finished recording gets one durable
// copy here in addition to the playback fan-out. Their links are journaled
// (host names below) but never flow into recordings.links / embed_url —
// they are file-host download pages, not players, and must never appear in
// the site's server switcher. The pipeline enforces that split via
// IsMasterHost.
//
// BuzzHeavier was evaluated and REJECTED for this tier (2026-12-15): free
// accounts get a 4-day base expiry (verified live — even account-keyed
// uploads), machine downloads are blocked by Turnstile, so nothing can keep
// the copies alive. Its €18/TB permanent plan remains an option if the
// tier ever needs a third host.

// MasterHosts lists the ACTIVE archive-tier hosts we upload to:
// Uploadg (999 TB, never expires — verified expires_at=null) is the only one,
// and the only machine-downloadable master (its share-gate flow is the
// processor's primary source).
//
// Retired from the active tier (all moved to LegacyMasterHosts — their
// existing journaled links remain master-only so old archive pages never leak
// into recordings.links / the site player):
//   - Origrid (2026-12-16): free plan caps storage at 50 GB — fleet filled it.
//   - Hxfile (2026-12-16): uploads fine but its free downloads are reCAPTCHA-
//     gated (verified live) and its API direct_link endpoint requires premium
//     ("You dont have premium view point") — upload-only redundancy with no
//     machine download.
//   - FreeDL (2026-12-16, same day as integration): uploads fine but free
//     downloads run a 60 s countdown + hCaptcha + an ad-gate, and its API
//     blocks direct links entirely ("This function not allowed in API").
var MasterHosts = []string{"Uploadg"}

// LegacyMasterHosts are retired archive-tier hosts. Never uploaded to
// anymore, but their existing journal links remain master-only.
var LegacyMasterHosts = []string{"Origrid", "Hxfile", "FreeDL"}

var masterHostSet = func() map[string]bool {
	m := map[string]bool{}
	for _, h := range MasterHosts {
		m[h] = true
	}
	for _, h := range LegacyMasterHosts {
		m[h] = true
	}
	return m
}()

// IsMasterHost reports whether the given host is an archive-tier host whose
// links must be journaled but never shown on the site.
func IsMasterHost(host string) bool { return masterHostSet[host] }

// hxfileMaxFileSize is Hxfile's real free per-file cap. The API rejects
// anything above 2024 MB with "Max filesize limit exceeded! Filesize limit:
// 2024 Mb" (observed live on the nodes 2026-12-16 — the old 5 GB constant
// let oversized files fail instead of being skipped for this host).
const hxfileMaxFileSize = 2024 * 1024 * 1024

// masterFileSizeCaps maps master hosts to their free per-file caps. Files
// larger than the cap are SKIPPED for that host (per-file skip, not a
// failure — the other masters still receive the copy).
var masterFileSizeCaps = map[string]int64{
	"Hxfile": hxfileMaxFileSize,
	"FreeDL": freedlMaxFileSize,
}

// MastersUploader uploads one file to every configured archive host in
// parallel and returns per-host results. Failures are per-host: an archive
// host being down never blocks the recording (the playback fan-out already
// succeeded by the time this runs) and never disables video hosts.
type MastersUploader struct {
	uploadg   *UploadgUploader
	hxfile    *HxfileUploader
	freedl    *FreedlUploader
	available map[string]uploaderFunc
	once      sync.Once
}

// NewMastersUploader builds the archive-tier uploader set from env.
func NewMastersUploader() *MastersUploader {
	return &MastersUploader{
		uploadg: NewUploadgUploader(os.Getenv("UPLOADG_TOKEN")),
		hxfile:  NewHxfileUploader(),
		freedl:  NewFreedlUploader(),
	}
}

// AvailableMasters returns the archive host names that have credentials.
func (m *MastersUploader) AvailableMasters() []string {
	m.once.Do(func() {
		m.available = map[string]uploaderFunc{}
		if m.uploadg.token != "" {
			m.available["Uploadg"] = m.uploadg.UploadWithProgress
		}
		if m.hxfile.keys.count() > 0 {
			m.available["Hxfile"] = m.hxfile.UploadWithProgress
		}
		if m.freedl.keys.count() > 0 {
			m.available["FreeDL"] = m.freedl.UploadWithProgress
		}
	})
	out := make([]string, 0, len(m.available))
	for _, h := range MasterHosts {
		if _, ok := m.available[h]; ok {
			out = append(out, h)
		}
	}
	return out
}

// Upload uploads the file to every available archive host in parallel.
func (m *MastersUploader) Upload(filePath string) []UploadResult {
	return m.UploadTo(filePath, m.AvailableMasters())
}

// UploadTo uploads the file only to the given archive hosts (a subset of
// AvailableMasters) in parallel. Callers pass only the hosts that do NOT
// already have the file per the upload journal, so retries never create
// duplicate archive copies.
func (m *MastersUploader) UploadTo(filePath string, hosts []string) []UploadResult {
	m.AvailableMasters() // ensure m.available is initialised
	results := make([]UploadResult, len(hosts))
	var wg sync.WaitGroup
	for i, host := range hosts {
		fn, ok := m.available[host]
		if !ok {
			results[i] = UploadResult{Host: host, Error: fmt.Errorf("archive host %s not available", host)}
			continue
		}
		wg.Add(1)
		go func(i int, host string, fn uploaderFunc) {
			defer wg.Done()
			// Per-file free caps (Hxfile 2024 MB, FreeDL 10 GB): per-file
			// skip, not a failure — the other masters still receive it.
			if cap, ok := masterFileSizeCaps[host]; ok {
				if fi, err := os.Stat(filePath); err == nil && fi.Size() > cap {
					results[i] = UploadResult{Host: host, Error: fmt.Errorf(
						"skipped: file larger than %s's %d MB free cap (%d bytes)", host, cap/(1024*1024), fi.Size())}
					return
				}
			}
			link, err := fn(filePath, nil)
			if err == nil && strings.TrimSpace(link) == "" {
				// A success with no share URL must never reach the journal:
				// it created "Uploadg success" rows with an empty link that
				// left recordings un-downloadable for the processor (observed
				// 2026-12-16: bunnyclide/delorathecookie stuck on Hxfile only).
				err = fmt.Errorf("%s: upload reported success but returned an empty link", host)
			}
			results[i] = UploadResult{Host: host, DownloadLink: link, Error: err}
		}(i, host, fn)
	}
	wg.Wait()
	return results
}
