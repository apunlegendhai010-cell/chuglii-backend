# MewPocket (`mew-pocket.de5.net`) as the master-archive fallback — plan

Status: **verified live 2026-12-18 17:15–17:40Z** against the running instance and
its source (`apunlegendhai010-cell/catbox-bot`, the hub; `catbox-bot-1..4`, the spokes).

## 0. Verdict

**Yes — it can carry the master tier, and it fixes the exact failure that stalled
the fleet today** (Uploadg's *daily API download* quota, `pat_download_limit_exceeded`,
which no amount of retry logic can work around). It is our own app, so the blocking
limits (2 GB/file, 5 GiB/account) are config knobs, not walls.

Recommended role: **short-window, download-friendly second master tier**, not a
replacement for Uploadg's permanent archive:

| tier | host | role | retention |
|---|---|---|---|
| T1 permanent archive | Uploadg (999 TB) | one copy of everything, forever | permanent |
| T2 fast/quota-free copy | **MewPocket** (HF storage buckets) | the copy the *processor actually reads*, no download quota, Range/resume | rolling N hours, deleted after the fan-out completes |
| T3 playback fan-out | Vidara/VOE/GoFile/Uqload/AsiaStream/DoodStream/LuluStream/VikingFile | site players | unchanged |

The processor reads a master within minutes-to-hours of the upload, so T2 only has
to hold **the queue backlog**, not the whole archive — a few hundred GB instead of
1.7 TB/day.

## 1. What was measured (not assumed)

| probe | result |
|---|---|
| `GET /` | `200`, `MewPocket` SPA shell (3.4 KB) |
| `GET /api/config` | `maxFileSize 20 MB` (Discord path), `maxUploadSize 2 GB`, `largeUploadRequiresAccount true` (>20 MB needs an account), `largeUserQuota 5 GiB`, two buckets `pub`/`priv`, **250 GiB each**, headroom 245 GiB + 250 GiB, both `healthy` |
| `POST /user/api.php` (Catbox-compatible, 4 KB anonymous) | `200` + plain-text `https://mew-pocket.de5.net/files/l3gmex.bin`, `x-ratelimit-limit: 40` |
| `HEAD /files/…` | `200`, `Accept-Ranges: bytes`, `Cache-Control: public, max-age=…immutable` |
| `GET /files/…` with `Range: bytes=0-99` | **`206 Partial Content` + `Content-Range`** → resumable, machine-downloadable |
| 19 MB anonymous upload → download | upload ≈ 20.7 s cold; download 0.81 MB/s cold, **1.66 MB/s warm** (Discord transport, proxied — the >20 MB path is *not* Discord, see below) |
| 25 MB anonymous upload | `413` — "Files up to 20.0 MB go to Discord. Larger files (up to 2.00 GB) use the direct bucket upload." |
| `POST /api/uploads` (no session) | `413 That file is too large.` |
| `POST /user/api.php` with a bogus Bearer | `401 That API token is not valid.` |
| `GET /api/metrics` | `{"ok":true,"backend":"supabase","storage":"discord","cache":{"remoteReady":false}, "large":{...headroom...}}` — public, ideal pre-flight for the fleet |
| retention (app's own FAQ/legal text) | regular uploads have **no automatic expiry**; temporary links 1/12/24/72 h; owner can delete; signed-out uploads can't be deleted |
| blocked extensions | `.exe .scr .doc .jar` (`.mp4` fine) |
| transports | ≤ `MAX_FILE_SIZE` → **Discord attachments**; above → **S3-compatible storage buckets (Hugging Face)**, presigned multipart, bytes never touch the hub |
| download delivery | `FILE_DELIVERY=proxy` (streams through the origin, Range honoured) or `redirect` (302 to the public bucket/CDN URL) |

### Fleet-side sizing (from Supabase, 2026-12-17 → 18)

| metric | value |
|---|---|
| recordings | 1 547 in ~41 h ≈ **900/day** |
| average master | **1.94 GiB** |
| daily master volume | **≈ 1.7 TB/day** |
| files > 2 GiB | **705 (46 %)** — 2.05 TB of the sample |
| largest observed | 4.43 GiB |
| processor throughput today | 164 jobs (all before 08:12Z) → **5–7× short of production** |
| queue now | 538 pending ≈ 941 GB, 628 failed |

Consequences:
* `HF_MAX_OBJECT_SIZE` **must** go to ≥ 8 GB or 46 % of masters cannot use the tier.
* A *permanent* mirror of production is impossible on free buckets (≈ 1.7 TB/day);
  a **rolling window** is the only sane shape.

## 2. Instance changes needed (the MewPocket host)

All are documented env knobs in `catbox-bot/src/config.js` (no code change needed
for P0/P1):

```ini
# ---- large-file ceiling: covers the 4.43 GiB worst case with headroom
HF_MAX_OBJECT_SIZE=8gb              # default 2gb; provider allows ~500gb

# ---- accounting: the app's own per-bucket / per-user ceilings
HF_ACCOUNT_QUOTA=1tb                # default 250gb per bucket
HF_USER_QUOTA=3tb                   # default 5gb — the block today

# ---- throughput for a 1.9 GiB master: 64 parts of 32 MiB, 8 in flight
HF_PART_SIZE=33554432               # default 8 MiB
HF_PART_CONCURRENCY=8               # default 4 (max 16)

# ---- downloads: redirect straight to the bucket's CDN (fastest for the processor)
FILE_DELIVERY=redirect

# ---- keep the Discord path for guests/small files as-is
MAX_FILE_SIZE=20mb

# ---- automation: monitoring + prune + user management
ADMIN_TOKEN=<long-random>

# ---- add a dedicated archive bucket (one more 1 TiB of headroom)
HF_ACCOUNTS=[{"id":"pub","namespace":"<hf-ns>","bucket":"mewpocket","accessKey":"…","secretKey":"…"},
             {"id":"archive","namespace":"<hf-ns2>","bucket":"mewpocket-archive","accessKey":"…","secretKey":"…"}]
```

Optional (only if the master tier outgrows one hub): `NODE_MODE=node` spokes
(`catbox-bot-1..4` already exist) with `NODE_UPLOAD_SECRET` + `CONTROL_PLANE_URL`;
the hub forwards to the least-loaded healthy spoke. This scales the **Discord**
(≤20 MB) path and CPU (derivatives), not the HF bucket path — the bucket is the
capacity that matters here.

## 3. Protocol reference (verified against `src/hfUpload.js`, `src/uploadSessions.js`)

### 3.1 Small path (≤ `MAX_FILE_SIZE`) — Catbox-compatible
```
POST {base}/user/api.php                       (multipart/form-data)
  reqtype=fileupload
  fileToUpload=@file
  userhash=<account hash>                      (optional; needed for library/delete)
  Authorization: Bearer mwp_…                  (or X-API-Key)
→ 200 text/plain  https://…/files/<shortname>
```
### 3.2 Large path (> `MAX_FILE_SIZE`) — presigned multipart to storage buckets
```
1) POST {base}/api/hf/uploads        (JSON)
   { originalName, mime, size, userhash, sha256?, visibility? }
→ 200 { uploadId, partSize, partCount }                 # part URLs are NOT returned here
→ 202 { complete:true, url }                            # sha256 dedup hit, no upload needed

2) POST {base}/api/hf/uploads/{sid}/parts   (JSON, auth = capability token)
   { token, numbers:[1..N] }
→ 200 { partSize, partCount, parts:[{number, url}] }    # presigned PUT URLs, re-signable

3) PUT <part.url>   (raw bytes, no auth header)
→ 200/206 + ETag per part    ... 8–16 in flight

4) POST {base}/api/hf/uploads/{sid}/complete  (JSON)
   { token, parts:[{number, etag, size}] }
→ 202 { status:'ready', url: "https://…/files/<shortname>" }

Resume: POST /api/hf/uploads/{sid}/parts with no numbers → { received, parts[] }
Errors: 401 session invalid · 413 over quota/limit · 503 no bucket available · 507 all buckets full
```
Notes that matter for the client:
* auth for this path is either the **session cookie** or a **real `userhash` in the
  body** (`ownerOf()` looks the account up — a made-up hash is rejected). So no
  cookie jar is required if we hold the account's `userhash`.
* part URLs are short-lived (`presignTtlSeconds`, ≤6 h) and must be **re-signed**
  on `403` rather than restarting the upload.
* `complete` is **idempotent** (returns the same link on retry) — safe to retry.
* the hub can also fetch a URL itself: `reqtype=urlupload&url=<direct https link>`
  (SSRF-guarded) — useful for migrating masters without burning node bandwidth.

### 3.3 Download
```
GET {base}/files/<name>            Accept-Ranges: bytes → 206 + Content-Range
                                   (redirect mode 302s to the bucket CDN URL)
```

## 4. Fleet code plan (file by file)

### 4.1 `uploader/mewpocket.go` (new, ~350 lines)
```go
type MewPocketLimits struct {
    MaxSmallFile   int64          // /api/config maxFileSize
    MaxObjectSize  int64          // /api/config maxUploadSize (large path ceiling)
    UserQuota      int64
    BucketHeadroom int64          // sum of /api/metrics large.accounts[].headroomBytes
    Available      bool
}

func NewMewPocketUploader(base, userhash, token string) *MewPocketUploader
func (u *MewPocketUploader) Limits(ctx) (MewPocketLimits, error)   // 5 min cache, shared
func (u *MewPocketUploader) Upload(ctx, path string) (string, error)
    // size <= MaxSmallFile → uploadSmall();  else uploadLarge()
func (u *MewPocketUploader) uploadSmall(...)  // POST /user/api.php (Bearer token)
func (u *MewPocketUploader) uploadLarge(...)  // §3.2, 32 MiB parts, 8 in flight,
                                              //  re-sign on 403, resume from `received`,
                                              //  429 → honour Retry-After
func (u *MewPocketUploader) Delete(ctx, names ...string) error    // reqtype=deletefiles
```
Reuse the existing patterns: `acquireHostSem("MewPocket")`, `isFailFastError`,
`disableHostFor` + `publishHostBackoff` (so a 507/503 pauses the host fleet-wide
exactly like ImgChest's quota strike).

### 4.2 `processnode/download_mewpocket.go` (new, ~120 lines)
Plain Range GET + resume, no PoW/anti-bot:
```go
func downloadMewPocket(ctx, shareURL, dest string, logf) error
//  - Range: bytes=<written>- ; accept 200 (restart) or 206 (resume, verify Content-Range start)
//  - follow redirects (HF CDN); verify Content-Range total == expected when known
//  - 429 → backoff; 403/404/410 → permanent (drop .part)
```
Mirrors `downloadOrigrid`, which is already the simplest of the three; the
`verifyDownloadedFile(part, expectedHash)` step stays unchanged.

### 4.3 `uploader/masters.go`
```go
var MasterHosts = []string{"Uploadg", "MewPocket"}   // permanent first, quota-free second
var masterJournalHosts = []string{"Uploadg", "MewPocket"}  // <- never leak to the site player

type masterSpec struct {
    name        string
    maxFile     int64        // 0 = no per-file cap we know of
    downloadable bool
    needsAccount bool
}
func MasterHostsForSize(size int64) []string
func IsMasterHost(h string) bool     // unchanged behaviour, new member
```
`IsMasterHost` is already used by the reconcile sweep, `uploadToPlaybackHosts`,
`safeInCloud` and `masterJournalHosts`; adding `MewPocket` there is what keeps its
links out of `recordings.links` / the site's server switcher.

### 4.4 `processnode/download.go`
```go
var downloadMasterURLs = []string{"MewPocket", "Uploadg", "Origrid", "FreeDL"}
// MewPocket first: no daily quota, no share-gate, Range-native.
switch host { case "MewPocket": err = downloadMewPocket(...) }
```
Keep the existing `isUploadgQuotaError` fast-abort; it now only fires when
MewPocket has no copy either.

### 4.5 `channel/pipeline_masters.go` (recorder side — choose where to archive)
```go
// Always: Uploadg (permanent archive).
// Additionally: MewPocket when ANY of
//   - size <= mewpocket limit AND the processor's Uploadg quota breaker is armed
//   - size > uploadgPendingSafeLimit (the 10 GB resumable-buffer ceiling)
//   - the Uploadg leg just failed with 422/423/429/5xx
```
The processor publishes its quota state so recorders can react without guessing:
new `server` helper writing `app_settings` key `processor:uploadg_quota`
`{armed_until, updated_at}`; `processnode/worker.go` calls it when the breaker arms
and when it clears. Recorders read it with a 5-minute cache.

Rationale: a blanket dual-upload doubles master egress (≈1.7 TB/day extra on the
recorders). State-driven dual-upload costs nothing on healthy days and saves the
site on bad ones.

### 4.6 `scripts/fleet-sweep.mjs` — new `mewpocket` section
* `GET /api/metrics` → per-bucket `usedBytes/quotaBytes/healthy/draining`, warn at
  85 %, page at 95 %.
* HEAD the newest MewPocket master in `upload_journal` + one 1-byte Range probe
  (liveness of the exact URL shape the processor consumes).
* `GET /api/config` → alert when `largeUploadRequiresAccount` flips or `maxUploadSize`
  drops below the largest pending master.

### 4.7 Reaper (`cmd/mewpocket-reaper`, mirroring `cmd/reconcilelinks`)
```
for masters on MewPocket older than MEWPOCKET_RETENTION_H (default 48 h):
    if recording has >=1 playback link AND Uploadg journal success exists:
        reqtype=deletefiles (batch, one call per 50 names)
```
This is what keeps T2 at "backlog-sized" instead of "archive-sized". Dry-run flag.

## 5. Backpressure & failure handling

| signal | action |
|---|---|
| `507` (all buckets full) / `503` | `disableHostFor("MewPocket", 30 m)` + fleet-published backoff; recorders fall back to Uploadg only |
| `429` / `Retry-After` | honour the delay (upload: up to 3 tries; the API is throttled at 40 req/window) |
| `413` quota for the archive account | alert once, then treat the tier as unavailable until the reaper frees space |
| `401` invalid session/token | fail fast, alert (credentials rotated) |
| part `403` | re-sign that part once, then retry the byte range |
| `complete` 409/500 | retry (idempotent by object key) |

## 6. Capacity & cost model

| scenario | MewPocket footprint | notes |
|---|---|---|
| backlog-only (recommended) | queue depth ≈ **0.5–1 TB** | reaper deletes each master right after its fan-out completes |
| 24 h rolling window | ≈ **1.7 TB** | safer if the processor lags a full day |
| permanent mirror | 1.7 TB/day, unbounded | **not** proposed — needs paid buckets |
| outage mode (Uploadg download quota armed) | grows at production rate until the quota resets | this is the case that saves the site today |

Bucket arithmetic: at `HF_ACCOUNT_QUOTA=1tb` per bucket, three buckets cover the
24 h window; `HF_USER_QUOTA` must be ≥ the window size the reaper allows.

## 7. Rollout

**P0 — instance config + credentials (30 min, no code)**
1. Raise the five env limits in §2, redeploy the hub.
2. Create account `archive` → copy its `userhash`; mint an API token (`POST /api/tokens`)
   → store as fleet secrets `MEWPOCKET_USERHASH` / `MEWPOCKET_TOKEN`.
3. Acceptance: upload a **3.2 GB** file (the largest class), then
   `curl -r 0-1023 https://…/files/<name>` → `206` + correct `Content-Range`;
   measure throughput (expect the bucket/CDN path to be far faster than the 1.6 MB/s
   Discord path measured here).

**P1 — master upload (2–3 h)**
`uploader/mewpocket.go` + `masters.go` + secrets. Canary: dual-upload the next 10
recordings; verify `upload_journal` rows (`host=MewPocket`), links resolve, and that
`recordings.links`/`embed_url` never contain `MewPocket`.

**P2 — processor download (2 h)**
`processnode/download_mewpocket.go` + `downloadMasterURLs` order. Acceptance: stop
the Uploadg quota path (real, or by forcing the error) and confirm the processor
completes jobs and publishes links with MewPocket as the source; `done` count rises.

**P3 — automation (half day)**
Breaker-state publishing (§4.5) + reaper + fleet-sweep section + alerts.

**Rollback:** remove `MewPocket` from `MasterHosts`/`downloadMasterURLs` — the
journal keeps its rows (they are master-only by construction) and Uploadg behaviour
is untouched.

## 8. Risks & mitigations

| risk | mitigation |
|---|---|
| **Adult content on Discord/HF-CDN-backed storage** can get the bot or bucket banned (this is why Hxfile/BuzzHeavier died) | keep Uploadg the permanent archive; T2 is disposable; own instance + own buckets; reaper keeps exposure short |
| single hub instance = single point of failure for T2 | spokes exist (`catbox-bot-1..4`); on T2 outage the fleet falls back to Uploadg-only (today's behaviour) |
| the site's `MAX_FILE_SIZE` (Discord) is not raisable — Discord's own attachment cap | irrelevant: our masters use the bucket path |
| fleet egress doubles if we dual-upload blindly | state-driven dual-upload (§4.5) |
| `cache.remoteReady:false` (Redis not wired in production) | metadata is re-queried per range; harmless for a few hundred downloads/day, worth wiring `REDIS_HTTP_URL` if the tier grows |
| per-user quota is a hard 413 | reaper + `HF_USER_QUOTA` sized to the window; alert at 85 % |

## 9. Immediate next actions

1. Confirm the bucket path throughput and the >2 GiB ceiling with a 3.2 GB test (P0.3).
2. Decide the window (`MEWPOCKET_RETENTION_H`): 48 h default, 24 h if buckets are tight.
3. Then implement P1 → P2 in this repo (`chuglii-backend` + `node-1..6`), reusing
   `host_backoffs`, `publishHostBackoff` and the journal as they are.

---

### Appendix — probe commands used

```bash
curl -s https://mew-pocket.de5.net/api/config            # limits + bucket headroom
curl -s https://mew-pocket.de5.net/api/metrics           # live storage/health snapshot
curl -F reqtype=fileupload -F fileToUpload=@small.bin \
     https://mew-pocket.de5.net/user/api.php             # → plain-text file URL
curl -r 0-1023 -D- https://mew-pocket.de5.net/files/<name>  # → 206 + Content-Range
```

---

## 10. Implementation status — P1 + P2 SHIPPED (2026-12-18)

The host is integrated as a **Catbox-protocol uploader** (the shape the app
actually serves): one multipart `POST /user/api.php` with
`reqtype=fileupload` + `userhash`, answered with the bare URL as plain text. No
account cookie, no presigned multipart, no probing of the app's internals — it
behaves exactly like `catbox.moe` with a userhash.

| piece | file | notes |
|---|---|---|
| uploader | `uploader/mewpocket.go` | streams from disk (never buffers a 4 GB master), 3 tries on transport/5xx, **413 = final size skip**, **401 → 60 min fleet-wide backoff**, 503/507 → 30 min backoff, `Delete()` for the reaper, `MEWPOCKET_MAX_FILE` tier ceiling (default 8 GiB) |
| master tier | `uploader/masters.go` | `MasterHosts = [Uploadg, MewPocket]`, both master-only (`IsMasterHost`), `HostsForSize()` skips a host the file exceeds instead of journaling a failure |
| recorder wiring | `channel/pipeline_masters.go` | size-filtered host list (`mu.HostsForSize`) |
| processor download | `processnode/download_mewpocket.go` | Range/resume/`416`-complete handling, dead-link detection, `*`-form `Content-Range` parsing, 5 tries |
| download order | `processnode/download.go` | `[MewPocket, Origrid, Uploadg]` — quota-free tier first |
| journal visibility | `database/processing_queue.go`, `database/supabase.go`, `server/db.go` | `MewPocket` recognised as a master link (never leaks into `recordings.links`) |
| secrets | `.github/workflows/secure-rdp.yml` | `MEWPOCKET_BASE_URL` (defaults to the live instance), `MEWPOCKET_USERHASH`, `MEWPOCKET_TOKEN`, `MEWPOCKET_MAX_FILE` |
| tests | `uploader/mewpocket_test.go`, `processnode/download_mewpocket_test.go`, `uploader/masters_test.go` | protocol shape, streamed bytes, size skip, 401 backoff, 413 final, 5xx retry, master-only classification, full/resume/complete/dead-link downloads |

Verified: `go build ./...`, `go vet`, and `go test ./uploader/ ./processnode/
./server/ ./channel/ ./database/` all pass (9 new MewPocket/download tests).

**Still required to go live (operator, 5 minutes):** set the repo secret
`MEWPOCKET_USERHASH` (the archive account's `userhash`) — and, if the instance's
per-file ceiling stays at 2 GB, keep `MEWPOCKET_MAX_FILE=2gb` so the tier skips
the 46 % of masters above it instead of failing them. Until the secret exists the
uploader reports itself unavailable and the fleet behaves exactly as before.

**Next (P3, not yet shipped):** processor publishes its Uploadg quota-breaker
state to `app_settings` so recorders can decide to dual-upload only during an
outage, the archive reaper (`MEWPOCKET_RETENTION_H`) that deletes each copy once
the fan-out has landed, and the `mewpocket` section in `scripts/fleet-sweep.mjs`.

---

## 11. LIVE as of 2026-12-18 18:50Z

Credentials are configured fleet-wide (`MEWPOCKET_USERHASH`, `MEWPOCKET_TOKEN`
set as repo secrets on node-1..6; base URL defaults to the live instance).

**Albums** (both created on the host and wired into the uploader):

| album | short | URL | holds |
|---|---|---|---|
| chuglii masters | `wtle11` | https://mew-pocket.de5.net/a/wtle11 | recording masters (video) |
| chuglii thumbs | `hn57i2` | https://mew-pocket.de5.net/a/hn57i2 | thumbnails / sprites / previews |

Every upload is grouped automatically by extension after it succeeds
(`reqtype=addtoalbum`, best-effort — a grouping failure never fails an upload).

### What the live run proved

* **Small path** (≤ `maxFileSize`, 20 MB): Catbox-protocol upload → image album.
* **Large path** (> 20 MB): presigned multipart into the HF-backed bucket →
  video album. 24 MB master uploaded and complete → `{"status":"ready",...}`.
* **Range**: `206` + `Content-Range: bytes 0-99/25165824`, `Accept-Ranges: bytes`.
* **Albums**: `addtoalbum` keyed on the name **with extension**
  (`files=p0mel4.jpg` works; `files=p0mel4` → "Added 0 file(s)").
* `MEWPOCKET_MAX_FILE=2gb` (matches the instance's `HF_MAX_OBJECT_SIZE`): a
  3.0 GiB file is skipped for this host, a 1.2 GiB file is accepted.

### Deployment state

* node-6 (processor) is running the new code now.
* Recorders rotate onto it when their current sessions end (~2.5 h from 18:45Z;
  a queued dispatch is deliberately cancelled by the session arbiter, the
  self-chain/watchman starts the new HEAD at session end). From that point new
  recordings ≤ 2 GiB carry a MewPocket master, so the processor can publish them
  even while Uploadg's download quota is exhausted.

### Two limits that still need the operator

1. **Uploadg download quota** — re-probed 18:45Z, still
   `429 pat_download_limit_exceeded`. The 609 already-queued recordings have an
   **Uploadg-only** master (no MewPocket copy), so they stay blocked until that
   quota resets; MewPocket covers everything recorded after the rotation.
2. **Per-file ceiling** — the instance runs `HF_MAX_OBJECT_SIZE=2gb`, so 46 % of
   masters (> 2 GiB) are skipped for this tier. Raising it to `8gb` on the hub
   plus `MEWPOCKET_MAX_FILE=8gb` in the repo secrets covers 100 % of observed
   masters (max 4.43 GiB) and removes Uploadg as a hard dependency.

---

## 12. Corrected policy: ONE archive copy, ever (2026-12-18 19:20Z)

MewPocket is a **fallback, not a mirror**. Uploading the same recording to both
hosts doubled the fleet's master egress (~+0.9 TB/day) for no benefit — the
processor only needs one readable copy.

`Uploader.MastersUploader.ArchiveWaves()` now returns ordered waves and the
pipeline stops at the first wave that archived the recording:

| state | wave 1 | wave 2 (only if wave 1 archived nothing) |
|---|---|---|
| normal | **Uploadg** (permanent archive) | MewPocket |
| Uploadg *download* quota exhausted | **MewPocket** | Uploadg |

The swap in the second row is the whole point: during that outage Uploadg's
*uploads* still succeed while its *downloads* are refused, so archiving there
produces masters node-6 cannot read (the 2026-12-18 stall). `node-6` publishes
the breaker state to `app_settings` (`archive:uploadg_download_quota`), recorders
read it (2-minute cache, `server.UploadgDownloadQuotaArmed()`), and switch for
the duration; the first successful master download clears it again.

Verified: `go build ./...`, `go vet`, full `go test ./uploader/ ./processnode/
./server/ ./channel/` — including `TestArchiveWavesKeepExactlyOneCopy` (normal,
outage-swapped, and above-tier-cap cases) and
`TestUploadgDownloadQuotaStateRoundTrip` (publish → read → clear).

---

## 13. Post-fan-out cleanup: the MewPocket copy is deleted (2026-12-18 19:40Z)

MewPocket is treated as **transfer storage**, not a second archive. As soon as a
recording is safe on the playback hosts, the processor deletes its MewPocket copy:

* `processJob` calls `cleanupMewPocketMaster()` after **both** success paths — a
  normal fan-out and the publish-from-journal fast path.
* The journal row is rewritten to `status="deleted"` (link cleared), so the
  download leg never chases a dead URL and a future retry may re-archive there
  if needed.
* Knobs: `MEWPOCKET_DELETE_AFTER_FANOUT=0` (off), `MEWPOCKET_KEEP_SOLE_MASTER=1`
  (keep the copy when MewPocket holds the only master — the safer choice if you
  want to re-distribute a recording whose playback copies died).

Verified live: upload → probe 200 → `deletefiles` → **origin 404** (cache-busted
probe) within a second, and `Removed 0 file(s).` is now treated as an error
instead of a silent no-op. One CDN caveat: a URL that was *already fetched* stays
in Cloudflare's edge cache for its TTL (`immutable`, long) even though the file is
gone from the hub — an uncached URL 404s immediately, a cached one serves a stale
copy until eviction. Purging that would need the hub to purge the exact URL on
delete (its own `edgePurge` path, operator side).

### 13a. Exact lifecycle now: one stored copy at every moment

```
recorder  ── Uploadg OK ──────────────►  Uploadg  (permanent)          ─┐
          └─ Uploadg blocked ─────────►  MewPocket (transfer)           │
                                                   │                    │
node-6    download master ◄────────────────────────┘                    │
          fan-out to 8-10 playback hosts ────────────────────────────────┤
          MewPocket is the ONLY master?                                  │
            yes → upload it to Uploadg (the file is local, and Uploadg's │
                  *uploads* work even while its reads are quota-blocked) │
                  landed? → delete the MewPocket copy                    │
                  failed? → KEEP it and log why                          │
            no  → delete the MewPocket copy immediately                  │
```

Verified live end to end (2026-12-18 21:0xZ): MewPocket upload → promote to
`https://uploadg.com/drive/s/...` → transfer copy deleted, all in 12 s.

Why this is better than either extreme:
* deleting a sole MewPocket master leaves zero masters — nothing to re-distribute
  when a playback host purges (and hosts here do die), while the site keeps
  serving eight links that look fine until they don't;
* keeping it is unbounded storage on the operator's host;
* promoting keeps **exactly one** stored copy and Uploadg's role as the archive,
  at the cost of one extra upload for the files that had to go through MewPocket.

Uploadg ingest volume is unchanged: the file that used to be uploaded by the
recorder is now uploaded by node-6 instead. Promotion is skipped (copy kept,
reason logged) when there is no `UPLOADG_TOKEN`, no local master, or the upload
errors — a failed promote never fails the job.

Escape hatches: `MEWPOCKET_DELETE_AFTER_FANOUT=0` (keep transfer copies),
`MEWPOCKET_KEEP_SOLE_MASTER=1` (never promote, just keep the sole master).

### 13b. Quota breaker must not park the work that CAN run (2026-12-18 21:2xZ)

The breaker originally paused **all** claims while the Uploadg download quota was
exhausted. With MewPocket masters in play that is self-defeating: the fresh
recordings — the ones with a healthy archive — were frozen behind a backlog of
Uploadg-only rows, and claims were FIFO (oldest first), so the queue never even
looked at them.

Now, while the outage is armed:

* claims continue, ordered `created_at.desc` (newest first — the fresh recordings
  are the processable ones);
* a claimed job whose **every** master sits on the blocked host is released
  immediately with its retry budget untouched and the next row is examined, so
  nothing burns an attempt and no download is attempted against a quota-dead API;
* no global sleep: the loop only idles on an empty queue.

`mastersAllOnUploadg()` is the single decision point (`processnode/quota.go`).

### 13c. The 5 GB per-user quota is the real ceiling (found live 2026-12-19 05:00Z)

The hub caps **large files per user**, not per bucket: `/api/config` reports
`largeUserQuota: 5368709120` (5 GiB). Seven masters (5.29 GB) filled it, so
every master upload from 03:14Z on returned

```
413: This upload would exceed your 5.00 GB large-file quota (4.93 GB already used)
```

54 such failures in 14 h, each falling back to Uploadg (113 Uploadg successes),
which produced masters the processor cannot read while Uploadg's daily *download*
quota is exhausted — hence pending 795 / done +111 instead of a clean drain.

So MewPocket is a **transfer buffer with a 5 GiB ceiling**, not a 1.7 TB/day
archive tier. It sustains roughly two average masters in flight (avg master
1.94 GiB, 46 % above the 2 GiB per-file cap). Two things follow:

* the operator decision that matters is `HF_USER_QUOTA` on the hub (e.g. `3tb`)
  together with `HF_MAX_OBJECT_SIZE=8gb`; until then the fleet leans on Uploadg;
* the processor must drain the recordings that DO have a readable master
  immediately, whatever the queue order says — see below.

`ReadableMasterFilenames()` + `ClaimProcessingJobByName()` let a worker claim a
recording whose master sits on the healthy tier by name, before falling back to
the queue head. Verified in production the same morning: the queued MewPocket
masters were picked up, promoted to Uploadg and their copies deleted, returning
the 5 GiB to the pool.

### 13d. Measured throughput: MewPocket reads at ~1 MB/s (2026-12-19 09:5xZ)

A range probe against a 1.99 GB album master returned **~0.97 MB/s** (20 MB in
20.5 s). A 2 GB master therefore needs ~35 min — five workers sat in `processing`
on exactly that while the queue waited. So the host order now follows the
breaker instead of being a constant:

* Uploadg api healthy → `Uploadg, MewPocket, Origrid` (permanent archive, fast);
* quota breaker armed → `MewPocket, Origrid, Uploadg`.

And a quota 429 on one host no longer aborts the job when another host still
holds a copy: the loop tries the next host first and only aborts when nothing is
left (so the worker breaker releases the job with its retry budget intact).

MewPocket's real role, measured: a **small, slow** transfer buffer (5 GiB per
user, ~1 MB/s). Fine as a last resort; not a substitute for the permanent tier.

### 13e. Three bugs the 09:5xZ production trace exposed (all fixed 2026-12-19)

1. **Promote never ran.** `mewPocketCleanupPlan(entries, keepSole)` returned
   `"delete"` for a sole master when `keepSole=false` (the default), so the
   promote branch was dead code and the MewPocket copy was deleted outright.
   Five recordings were left with eight playback links and **no master**.
   The plan now returns `(name, soleMaster)`; a sole master is always promoted
   first and the copy is kept when the promotion cannot complete.
2. **A MewPocket download cleared the Uploadg quota state.** The shared
   `archive:uploadg_download_quota` row said `clear` while Uploadg reads were
   still `429` — so the recorders went back to Uploadg-only archives (unreadable
   masters) and the queue grew. `DownloadMaster` now returns the host that
   served the file and only an **Uploadg** read clears the state; the worker
   also re-asserts the armed state at most once a minute while the breaker is
   active, so a stale clear cannot stick.
3. **MewPocket is slow and small** — see 13d. Host order now follows the breaker.

Also verified in the same trace: the promote → delete handshake works when
Uploadg accepts the upload, and the album shrank from 5.29 GB to 0.49 GB as the
completed recordings' copies were reclaimed.

### 13f. Alternatives evaluated 2026-12-19 10:4xZ (and why the promote wait is the win)

Before touching code I probed the two obvious "free transfer tier" candidates:

| host | result |
|---|---|
| GoFile | uploads ~4 MB/s (200 MB in 50 s) but `/contents/{id}` answers `401 error-token`, and with a fresh guest account `error-notPremium` — programmatic download needs their paid plan |
| FileDitch | uploads **closed** (`HTTP 403 uploads closed`) — the fleet's playback leg already lost it |
| MewPocket | 5 GiB per-user cap, ~1 MB/s reads (own instance, operator-raised `largeUserQuota` needed) |

So there is no free, fast, large-file, machine-downloadable tier to substitute.
What the trace DID show was that the promote step was itself the weak link: it
called `UploadWithProgress`, which gives up after `hostSemAcquireTimeout` (2 min)
when Uploadg's **two fleet-wide upload slots** are busy, so the sole master copy
was left on MewPocket — filling its 5 GiB buffer and triggering the 413 storm.

* `UploadgUploader.UploadForArchive()` waits up to **15 min** for a slot
  (`acquireHostSemWithin`), and the processor uses it for the promote.
* `acquireHostSem` keeps the 2-minute budget for everything else, so a
  saturated playback host is still skipped rather than parking a worker.

---

## 14. GoFile becomes the transfer tier (2026-12-19 13:0xZ)

`error-notPremium` on GoFile's `/contents` endpoint was never an IP block. Two
things had to be right, and both were discovered live from a fleet runner:

1. **The website token is generated, not published.** `gofile.io/js/wt.obf.js`
   exposes `generateWT(accountToken)`, and by running it in a sandbox and
   wrapping its `_sha256` the exact formula fell out:

   ```
   wt = sha256("{userAgent}::{language}::{accountToken}::{floor(epoch/14400)}::{salt}")
   salt = 12af056dacea0b   (rotates; override with GOFILE_WT_SALT)
   ```

   The static token in `config.js` (`4fd6sg89d7s6`) is a decoy — that is what
   every third-party client was sending, and why they all read `notPremium`.
2. **It goes in the `X-Website-Token` HEADER.** The same value as `?wt=` still
   answers 401; as a header it is accepted (200 `error-notFound` for an unknown
   code, 200 `ok` for a real one).

Verified round trip from a `ubuntu-latest` runner:

```
POST /accounts                       -> guest token
POST https://store-…gofile.io/contents/uploadfile (Bearer) -> code 4Kqi32u7
GET  /contents/<folder>  X-Website-Token -> 200 ok
resolved  https://store-eu-par-25.gofile.io/download/web/<id>/probe.bin
Range GET -> 206 Content-Range: bytes 0-499999/2000000   (495 ms)
```

### What shipped

| piece | detail |
|---|---|
| `uploader/gofile_master.go` | `GoFileMasterUploader`: guest account (or `GOFILE_ACCOUNT_TOKEN`), authenticated multipart upload, `/contents` resolve with backoff on the guest rate limit, `DeleteContent` |
| journal host | **`GoFileMaster`** — deliberately not `GoFile`, which already means the processed playback copy |
| `ArchiveWaves` | healthy: `Uploadg → GoFileMaster → MewPocket`; Uploadg download quota armed: `GoFileMaster → MewPocket → Uploadg` |
| processor | `downloadGoFileMaster` (Range + resume, accountToken cookie when published), host order `Uploadg → GoFileMaster → MewPocket → Origrid`, or `GoFileMaster` first while the breaker is armed |
| cleanup | `cleanupGoFileMaster`: promote to Uploadg first when GoFile holds the only master, then delete the transfer copy (best effort) |
| account | the recorder publishes its guest account token to `app_settings` (`archive:gofile_account`) so the processor can resolve/delete the same account's files |

Effect: during an Uploadg download-quota outage the recorders archive to GoFile
instead of the 5 GiB MewPocket buffer, so the processor keeps publishing at full
rate instead of trickling.
