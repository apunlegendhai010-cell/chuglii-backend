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
//   - Uploadg (999 TB, never expires — verified expires_at=null) is the
//     primary and the only machine-downloadable master (its share-gate flow
//     is the processor's primary source).
//   - PeeStream (added 2026-12-17) is an upload-only COLD COPY: unlimited
//     storage, 20 GB/file, legal adult allowed, and — their own FAQ —
//     "we never delete videos for inactivity". Its embed page is NOT
//     machine-downloadable on the free tier, so it is deliberately NOT in
//     processnode/download.go's downloadMasterURLs; its copy exists so an
//     Uploadg loss is recoverable (manual via the journal, or automatically
//     if a premium direct-link key is ever added). It needs no master-keeper
//     touching (no inactivity window).
//   - StreamOrigin (added 2026-12-17) is a second upload-only COLD COPY:
//     "videos are kept forever" (their FAQ), unlimited storage
//     (storage_left: -1), 50 GB/file, and the ORIGINAL file is kept exactly
//     as uploaded — no transcode drift, so the archive copy is the recording.
//     Verified live with a real upload 2026-12-17. Same posture as PeeStream:
//     not machine-downloadable free, not in downloadMasterURLs, no
//     master-keeper tick. Unlike PeeStream it has NO playback stage in the
//     fleet, so its journal rows are exclusively master copies and it IS
//     journal-classified (proper dedup, links never leak into upload_links).
//
// IMPORTANT — MasterHosts is the FAN-OUT list only. PeeStream is NOT in
// IsMasterHost/masterHostSet: the upload journal is shared between the
// playback fan-out and the master stage and rows are indistinguishable
// (same host, same peeplayer.com/e/<code> link shape), so PeeStream must
// stay playback-classified everywhere. Otherwise a PeeStream PLAYBACK
// success would suppress the PeeStream master upload (stageUploadMasters'
// LoadCompletedHosts dedup) and the processor's journal-link recovery would
// drop its genuine playback links. A duplicate PeeStream master copy on a
// cross-session retry is the only cost — far cheaper than the confusion.
//
// Retired from the active tier (all moved to LegacyMasterHosts — their
// existing journaled links remain master-only so old archive pages never leak
// into recordings.links / the site player):
//   - Origrid (2026-12-16): free plan caps storage at 50 GB — fleet filled it.
//   - Hxfile (2026-12-16): REMOVED from the codebase (captcha-gated free
//     downloads, premium-only API direct links). Historical journal rows remain
//     recognized as legacy master-only links for data safety.
//   - FreeDL (2026-12-16, same day as integration): uploads fine but free
//     downloads run a 60 s countdown + hCaptcha + an ad-gate, and its API
//     blocks direct links entirely ("This function not allowed in API").
var MasterHosts = []string{"Uploadg", "PeeStream", "StreamOrigin"}

// LegacyMasterHosts are retired archive-tier hosts. Never uploaded to
// anymore, but their existing journal links remain master-only.
var LegacyMasterHosts = []string{"Origrid", "Hxfile", "FreeDL"}

// masterJournalHosts are the fan-out hosts whose journal links must never
// leak into playback upload_links. PeeStream is intentionally absent (shared
// playback/master journal namespace — see the MasterHosts comment);
// StreamOrigin IS here because the fleet has no StreamOrigin playback stage,
// so its journal rows are exclusively master copies.
var masterJournalHosts = []string{"Uploadg", "StreamOrigin"}

var masterHostSet = func() map[string]bool {
	m := map[string]bool{}
	for _, h := range masterJournalHosts {
		m[h] = true
	}
	for _, h := range LegacyMasterHosts {
		m[h] = true
	}
	return m
}()

// IsMasterHost reports whether the given host is an archive-tier host whose
// links must be journaled but never shown on the site (download-page link
// shapes). PeeStream is a fan-out master but NOT journal-classified — its
// links are genuine players in both stages.
func IsMasterHost(host string) bool { return masterHostSet[host] }

// masterFileSizeCaps maps master hosts to their free per-file caps. Files
// larger than the cap are SKIPPED for that host (per-file skip, not a
// failure — the other masters still receive the copy).
var masterFileSizeCaps = map[string]int64{
	"FreeDL": freedlMaxFileSize,
}

// MastersUploader uploads one file to every configured archive host in
// parallel and returns per-host results. Failures are per-host: an archive
// host being down never blocks the recording (the playback fan-out already
// succeeded by the time this runs) and never disables video hosts.
type MastersUploader struct {
	uploadg      *UploadgUploader
	freedl       *FreedlUploader
	peeStream    *PeeStreamUploader
	streamOrigin *StreamOriginUploader
	available    map[string]uploaderFunc
	once         sync.Once
}

// NewMastersUploader builds the archive-tier uploader set from env.
func NewMastersUploader() *MastersUploader {
	return &MastersUploader{
		uploadg:      NewUploadgUploader(os.Getenv("UPLOADG_TOKEN")),
		freedl:       NewFreedlUploader(),
		peeStream:    NewPeeStreamUploader(),
		streamOrigin: NewStreamOriginUploader(),
	}
}

// AvailableMasters returns the archive host names that have credentials.
func (m *MastersUploader) AvailableMasters() []string {
	m.once.Do(func() {
		m.available = map[string]uploaderFunc{}
		if m.uploadg.token != "" {
			m.available["Uploadg"] = m.uploadg.UploadWithProgress
		}
		if m.freedl.keys.count() > 0 {
			m.available["FreeDL"] = m.freedl.UploadWithProgress
		}
		if m.peeStream.keys.count() > 0 {
			m.available["PeeStream"] = m.peeStream.UploadWithProgress
		}
		if m.streamOrigin.keys.count() > 0 {
			m.available["StreamOrigin"] = m.streamOrigin.UploadWithProgress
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
			// Per-file free caps (FreeDL 10 GB): per-file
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
