# Dedicated processing node (node-6) architecture — 2026-12-16

## Why

Recording nodes previously did the whole post-recording job themselves: ffmpeg
finalize, thumbnail/sprite/preview generation, upload fan-out to all playback
video hosts and the archive uploads. That put the heavy, failure-prone work
(host fan-out, image hosts, thumbnails) on every ephemeral recording runner.

New split:

| | Recording nodes (node-1 … node-5) | Processing node (node-6) |
|---|---|---|
| Channels | assigned + recorded | **never** — `nodes.role='processor'`, skipped by the assignment controller |
| Recording | yes | no |
| Uploads | **master archive hosts only**: Uploadg, Origrid, Hxfile | **all playback video hosts** |
| Thumbnails / sprite / preview | no | yes (FFmpeg via `channel.GenerateThumbnailForFile`) |
| Metadata save | basics (recorded at enqueue) | links + embed + thumbnails via `SaveRecordingWithLinksWithMirrors` |

## Recording-node flow (`channel/pipeline_masters.go`)

1. `stageUploadMasters` — uploads the finished recording to the master hosts
   only (`uploader.MastersUploader`: Uploadg / Origrid / Hxfile), retried, each
   result journaled in `upload_journal` (journal-only; master links never enter
   `recordings.links` / `embed_url`).
2. `stageQueueForProcessing` — upserts the recording metadata via
   `SaveRecordingBasics` and inserts a `processing_queue` row
   (`database.ProcessingJob`, idempotent `on_conflict=filename`).
3. `stageRecordCleanup` — deletes the local file. **The journal is kept** — it
   holds the master links the processing node downloads from.

The orphan-recovery path (`uploadOrphanedFile`) follows the same flow.

## Processing-node flow (`processnode/`, `PROCESSOR_MODE=true`)

Runs the main binary with `--processor-mode` on the `node-6` repo
(`.github/workflows/processor.yml`, dispatched by node-watchman) — no
manager/coordinator/channel code runs. `main.go` → `runProcessorNode` →
`processnode.Run`.

Loop (`processnode/worker.go`):

1. **Claim** the oldest `pending` job from `processing_queue`
   (`database.ClaimNextProcessingJob`: patches `status=processing`, `claimed_by`,
   `claimed_at`, increments `attempts`; stale claims older than 2h and failed
   jobs with retry budget after a 10-min backoff are re-queued). Only one
   claimer wins (`id=eq.X&status=eq.pending` PATCH with `return=representation`).
2. **Download** the master copy (`processnode/download.go`):
   - **Origrid** (preferred): GET `https://origrid.io/d/<id>` → extract
     `token:"…"` → GET `https://origrid.io/dl/<token>` (follows to R2).
   - **Uploadg**: share page (`csrf_token` + cookies) → `/api/v1/share-gate/challenge`
     → solve SHA-256 proof-of-work (`sha256(salt+number) == challenge`) →
     `/share-gate/verify` → `/shareable-links/<hash>/download-ticket` → entry
     hash from `/file-entries?hash=` → `/file-entries/download/<entryHash>?download_ticket=…`.
   - sha256 verified against the journal file hash.
   - Hxfile is not machine-downloadable yet (skipped).
3. **Process** (FFmpeg): `-c copy -movflags +faststart` remux to a streamable
   MP4 (falls back to the original on remux failure), duration via ffprobe.
4. **Thumbnails**: `channel.GenerateThumbnailForFile` → thumb / sprite / preview
   (+ mirrors), saved eagerly via `server.SavePreviewLinks`.
5. **Upload** to every playback video host (`uploader.MultiHostUploader`,
   same host set/keys as before, journal dedup skips completed hosts, per-host
   results journaled).
6. **Save metadata**: `server.SaveRecordingWithLinksWithMirrors` with the
   recording's row metadata (room title, tags, viewers, resolution, framerate,
   gender, end reason) + links + embed URL + thumbnails.
7. **Complete**: `processing_queue.status='done'`; scratch dir removed.

On failure: `processing_queue.status='failed'`, `error` recorded — retried up to
`PROCESSOR_MAX_ATTEMPTS` (default 3) with `PROCESSOR_RETRY_MINUTES` backoff
(default 10). Scratch is always removed.

## Schema (chuglii-supabase migration `022-processing-queue.sql`)

- `processing_queue` (id, filename unique, username, file_hash, filesize,
  duration, status, attempts, error, claimed_by, claimed_at, created_at,
  updated_at) + `(status, created_at)` index.
- `nodes.role text not null default 'recorder'` — processor heartbeats with
  `role='processor'`.

## Wiring

- `node-watchman`: discovers `node-6` like any node repo but watches
  `processor.yml` (only for `node-6`).
- `secure-rdp.yml`: `if: vars.NODE_ID != 'node-6'` so the recording workflow is
  a no-op on node-6 (its repo carries the same codebase).
- `processor.yml`: SESSION_DURATION 330m (clean exit inside the 6h cap),
  installs FFmpeg (choco), builds the binary, writes `.env` from `MINI_ENV`,
  runs `chaturbate-dvr.exe --processor-mode --no-tunnel`.

## Verified 2026-12-16

- Origrid + Uploadg downloaders verified live in Go against real links
  (sha256 match); `processnode/live_download_test.go` (`LIVE=1`).
- End-to-end twice (synthetic recording):
  recording-node stages (master upload → queue → local cleanup) → node-6 claimed
  the job, downloaded from Origrid, remuxed + thumbnails, uploaded to 10
  playback hosts, saved embed/thumbnails, marked `done` (159 s total).

## Edge cases handled (review pass, 2026-12-16)

| Risk | Handling |
|---|---|
| Orphan cleanup deleted queued recording rows (they are thumbnail/embed-less and link-less until node-6 finishes, and the recording node goes offline at session end) | `DeleteOrphanedRecordings` now consults `processing_queue` and skips every queued filename. Tests: `TestDeleteOrphanedRecordingsSkipsQueuedRecordings`. |
| `ReconcileMissingUploadLinks` leaked master-archive links into `upload_links` (archive pages rendered as players) | Journal grouping skips `Uploadg` / `Origrid` / `Hxfile` (`isMasterArchiveHost`). Test: `TestReconcileMissingUploadLinksSkipsMasterArchiveHosts`. |
| Retry after a partial master upload created duplicate archive copies | `MastersUploader.UploadTo(filePath, hosts)` + recording pipeline and orphan path only re-upload hosts not already `success` in the journal. |
| Recording nodes still generated thumbnails for orphaned files (CPU burn, unused) | Orphan paths no longer call `GenerateThumbnailForFile`; dead orphan-metadata helpers that could write master links to `upload_links` deleted. |
| Processor session timeout killed a job and counted it as a failed attempt | `workerLoop` releases the claim (`ReleaseProcessingJob`, attempt restored) when the session context ends; boot-time `RequeueProcessingJobs` recovers rows left in `processing` by a dead runner; stale-claim window 30 min. |
| One slow/broken job blocked the whole queue | Worker pool (`PROCESSOR_WORKERS`, default 3) + per-job timeout (`PROCESSOR_JOB_TIMEOUT_MINUTES`, default 60) + panic recovery + scratch dir cleanup. `PROCESSOR_MAX_ATTEMPTS` default raised to 5. |
| Processor resume after crash lost already-uploaded playback links | Processor now reads links from `LoadJournalByHash` (Supabase-merged, works across runners) instead of the runner-local journal only. |
| Missing recording row failed only after downloading a multi-GB master | Row existence checked before download; fails fast. |
| Master links (journal-only) never touched → Origrid 90d / Hxfile 180d inactivity risk | New worker `workers/master-keeper` touches due `upload_journal` master links and bumps `updated_at` (cron slot limit means node-watchman nudges it every 10 min on the +5 minute offset, separate invocation budget). |

Hardware constraint: recording and processing run on GitHub Windows runners with work dirs on `D:` (`PROCESSOR_WORK_DIR=D:/videos`, scratch per job) to get 150+ GB of free disk.

## Master-archive fixes (live findings, 2026-12-16)

- **Uploadg 413 → TUS.** Every recording upload to Uploadg failed with a Cloudflare
  `413 Payload Too Large` (the `POST /api/v1/uploads` body passes through Cloudflare's
  100 MB proxied-request cap). Uploadg's own web client uses TUS resumable uploads
  (`POST /api/v1/tus/upload` → 32 MB `PATCH` chunks → `POST /api/v1/tus/entries`
  `{uploadKey}` → shareable link). `uploader/uploadg_tus.go` implements this flow and
  `uploadOnce` switches to it for files > 90 MB; verified live with a 100 MB upload.
- **Origrid quota.** Free plan is 50 GB; once full `/upload/create` returns 413
  "Not enough storage left on your plan (50 GB)". The uploader now fails fast with a
  clear "storage quota full — skipped" message instead of retrying 3×. Uploadg
  (unlimited, never-expires) is the primary master, so a full Origrid does not block
  archiving; delete old Origrid files or upgrade if it should resume.
- **Hxfile.** Real per-file API cap is 2024 MB (not 5 GB) — oversized files are now
  skipped per-host instead of failing. Some networks blackhole `hxfile.co` via DNS
  (loopback answer); the uploader now falls back to DNS-over-HTTPS and dials the real
  Cloudflare edge with normal TLS SNI. Verified live from the blocked machine.
- **Dead playback hosts disabled** via `DISABLED_UPLOAD_HOSTS` secret on all node repos:
  `AnonMP4,FileDitch,AsiaStream,Streamain,VOE.sx` (zero journal successes in 24 h; VOE
  keys exhausted since 2026-12-07, AsiaStream/Streamain never succeeded).

## Active master tier (2026-12-16)

- **Active masters: Uploadg + Hxfile** — unlimited storage (Uploadg 999 TB never-expiring;
  Hxfile unlimited storage, 180-day inactivity window, 2024 MB per-file cap).
- **Origrid retired from the active tier** — free plan capped at 50 GB, filled
  immediately. `LegacyMasterHosts = ["Origrid"]` keeps its existing journal links
  master-only (never shown as playback links) and the processor can still download
  legacy Origrid queue entries; new recordings no longer upload there.

## Disabled-host triage (2026-12-16)

- **Streamain — FIXED, re-enabled.** Multi-chunk uploads were rejected ("You cannot
  upload files of this type."): the Dropzone `dzuuid` field was missing, so Streamain
  stored each 10 MiB chunk as its own file instead of grouping them. Added a random
  per-upload `dzuuid`; verified live with a 111 MB video (one assembled file).
- **AsiaStream — FIXED, re-enabled.** Direct uploads >100 MB hit Cloudflare 413;
  chunked uploads failed at finalize with "Missing chunks" because chunks were spread
  across upload nodes (eu2/nl1). Now chunk 0 is sent first to learn the node and all
  remaining chunks + finalize are pinned with `X-Preferred-Worker`; files >90 MB
  automatically use the chunked path. Verified live with a 19 MB 3-chunk upload.
- **VOE.sx** — API now sits behind DDoS-Guard (challenge page); uploader keys are not
  the problem. Needs a browser-challenge proxy to revive; stays disabled.
- **AnonMP4** — origin returns Cloudflare 525 (down since Dec 15); stays disabled.
- **FileDitch** — new.fileditch.com returns 403 "Uploads closed until further notice."
  (site operator closed uploads); stays disabled.

Current `DISABLED_UPLOAD_HOSTS`: `AnonMP4,FileDitch,VOE.sx` — playback fan-out is
back to 10 hosts: GoFile, Vidara, PeeStream, Uqload, DoodStream, LuluStream, Mixdrop,
VikingFile, Streamain, AsiaStream.

## Node-6 log fixes (2026-12-16, run 49748861153)

- **Master download hash mismatch (every real job failed).** `recordings`/queue
  `file_hash` is `internal.FastFileHash` (sha256 of first 64KB + last 64KB + size), but
  `processnode.verifyDownloadedFile` compared the downloaded file's full-file sha256
  against it → always mismatched. Now compares FastFileHash first (full sha256 kept as
  a fallback for callers that pass one).
- **Cookie script errors in processor boot** (`curl_cffi`/`playwright` missing) — the
  processor never uses recording-site cookies; `main.go` now skips `refreshCookies()` in
  processor mode and `processor.yml` sets `REFRESH_COOKIES=false`.
- **VOE.sx re-enabled** with the new key (verified live upload →
  https://voe.sx/fbg5dfj3f9so). Key updated in `backend/.env`, GitHub `VOESX_API_KEY`
  + `MINI_ENV` secrets on all 6 node repos, and the central Supabase
  `upload_host_keys` store (`voesx=[{key}]`).
  `DISABLED_UPLOAD_HOSTS` is now `AnonMP4,FileDitch` (only hosts that are truly dead).

### Uploadg partial-download fix (2026-12-16, run 49750782412)

- Node-6's first real end-to-end recording succeeded (`shannelpink__2026-12-16_07-40-04.mp4`
  → done, embed + thumbnails saved), but other jobs failed with variable hash mismatches.
- Cause: Uploadg's CDN sometimes answers `206 Partial Content` (or a short body);
  `downloadUploadg` accepted any 206 and copied whatever arrived, producing a silently
  truncated master. It now downloads with `Range: bytes=<written>-`, validates
  `Content-Range`/`Content-Length`, resumes until the full byte count is on disk, and
  hash-mismatch errors include the downloaded size.

### Uploadg entry lookup fix (2026-12-16, run 49753988300)

- Root cause of the remaining hash mismatches: `GET /api/v1/file-entries?hash=<shareHash>`
  silently ignores the `hash` filter and returns the account's entries newest-first.
  The downloader took `data[0]`, so while 5 nodes were uploading concurrently it
  downloaded a different, newer recording (sizes matched other jobs exactly).
- Now pages through `/file-entries?per_page=100&page=N` and selects the entry whose
  `name` equals the recording filename (exact match), erroring if not found. The
  account-scoped ticket race is also mitigated by serializing Uploadg downloads.

### Image-host cleanup from the same log (run 49755070364)

- **ImgBB / ImgChest / ImgPile** — the keys in `MINI_ENV` and the central Supabase
  `upload_host_keys` store were corrupted PowerShell fragments (`) { $e...`, same value
  for all three), so every thumbnail asset got 401/400. The three keys were removed from
  `MINI_ENV` (all node repos) and the central store (empty lists; `managed=true` keeps
  env from reseeding them). No valid keys exist for these hosts right now.
- **Catbox** — returns HTTP 412 "Invalid uploader" for every upload (proxy, direct, with
  and without userhash; verified live). Added a 60-minute breaker after that rejection
  so each session stops retrying it per asset; Pixhost remains the working primary.
- **Imgbox** — token endpoint returns HTTP 500 (known multi-week outage); the existing
  circuit breaker opens after 3 asset failures and skips it for 15 minutes.
- Working thumbnail/preview hosts: Pixhost (primary) and the freeimage host path;
  all 10 playback video hosts verified working on completed jobs (including re-enabled
  VOE.sx, Streamain, AsiaStream).

## Processing-node upgrades (items 1–10)

Implemented in the processor worker without changing the recorder/queue contract:

1. **Hxfile downloader** — master download order is now Origrid → Uploadg → Hxfile.
   Hxfile parses the SibSoft download form, POSTs `op=download2`, streams a direct
   media response if given, or extracts a direct link; if the page demands the
   free-tier reCAPTCHA it returns a clear permanent error (file is then tried on the
   next host). Live probe confirmed the captcha gate on a real Hxfile file.
2. **Parallel downloads** — the global Uploadg download mutex is removed (the old
   cross-talk was the unfiltered entry list, now matched by filename), so all worker
   slots can download simultaneously. `PROCESSOR_SERIAL_DOWNLOADS=1` restores the
   old serialized behaviour as an escape hatch.
3. **Persistent download cache / resume** — masters download to
   `D:/videos/cache/<file_hash>.mp4` (`.part` kept on failure/session cancel).
   Uploadg/Origrid/Hxfile all resume with Range requests from the existing bytes;
   a completed cached master skips the download on retry (and for a duplicate
   recording with the same `file_hash`). Cache bounded by `PROCESSOR_CACHE_GB`
   (default 15 GB, oldest evicted; partials cleaned after 14 days).
4. **Overlapped pipeline** — thumbnail/sprite/preview generation + image uploads
   run in parallel with the playback-host video uploads; both must finish before the
   recording metadata is saved.
5. **Auto-recovery of exhausted jobs** — maintenance loop re-opens
   `failed` jobs at `attempts >= MaxAttempts` after `PROCESSOR_RECOVER_MINUTES`
   (default 60), resetting attempts, skipping permanent data errors (missing row /
   missing master link / missing Uploadg entry). Optional Discord/webhook alerts via
   `PROCESSOR_ALERT_WEBHOOK`; backlog alert at `PROCESSOR_BACKLOG_ALERT` pending.
6. **Live progress + metrics** — heartbeat reports active jobs as `current_load`;
   downloads log progress once per minute (MB/%); each successful job logs a
   `processing-stats:` line with download/remux/thumb/upload timings, size and host
   count; maintenance logs queue counts every 15 minutes.
7. **Dedup + clean filenames** — hash-keyed master cache reuses a verified download
   for the same `file_hash`; `upload_journal` per-hash entries already skip hosts
   that succeeded; merged-segment names (`*.mp4.merged.mp4`) are normalized to
   `*.mp4` for the processed file.
8. **Media pipeline — quality-preserving processing** (`processnode/media.go`):
   ffprobe the raw master, then choose the lightest pipeline that keeps full quality:
   - **Lossless stream-copy** (default for every web-ready source): H.264 8-bit 4:2:0
     (yuv420p or stream-capture yuvj420p) + AAC, at ANY resolution/bitrate, is just
     faststart-remuxed with `-c copy -fflags +genpts -avoid_negative_ts make_zero`
     (seconds, zero quality loss). We deliberately do **not** transcode for bitrate,
     resolution or file size in `auto`: a 1h 1080p x264 encode on the 4-vCPU runner
     took 15–40 min and stalled the queue.
   - **Audio-only fix** (fast, video untouched): if audio is not AAC or the probe
     finds A/V sync issues (start skew >0.25s or stream duration mismatch >1.5s/1%),
     video is stream-copied and only audio is re-encoded to AAC 192k with
     `aresample=async=1:first_pts=0` (loudnorm optional via `PROCESSOR_LOUDNORM=true`).
   - **Full transcode** (rare: non-H.264 codec or non-4:2:0/10-bit pixel format that
     browsers can't decode): libx264 High, yuv420p, quality-preserving CRF 18,
     preset `faster`, source resolution kept (no downscale; `PROCESSOR_MAX_HEIGHT`
     is opt-in), no automatic bitrate cap (`PROCESSOR_MAX_BITRATE_KBPS` opt-in),
     audio AAC 192k. A failed encode retries once with
     `-err_detect ignore_err`/`+discardcorrupt`. Only one full transcode runs at a
     time (`PROCESSOR_TRANSCODE_CONCURRENCY=1`) so x264 cannot starve the other
     workers' downloads/uploads.
   - `PROCESSOR_COMPRESS=always` remains an explicit opt-in high-quality CRF 18
     transcode; `off` stream-copies only. Default is `auto`.
   Encoder choices follow community consensus: H.264 + AAC + yuv420p for universal
   playback, faststart always, H.265/AV1 only when devices support them
   (Tdarr/Unmanic/FileFlows pipelines, FFmpeg H.264 encoding guides).
9. **Corrupt-stream guard** — ffprobe validation runs on the produced video (video
   stream present, duration vs queued duration tolerance max(60s, 35%), audio/video
   stream duration within max(2s, 2%)) and on the fallback raw master. If both fail
   validation the job fails instead of uploading a truncated/corrupt video.
10. **Disk guard** — workers check free space on `PROCESSOR_WORK_DIR` before claiming;
    below `PROCESSOR_MIN_FREE_GB` (default 20 GB) they pause claims and log a warning.

### AsiaStream chunked upload speed + memory fix (log review 2026-12-16)

Node-6 logs showed jobs held open 7–10 minutes by AsiaStream: the forced
chunked path (files > 90 MB) used `workers = u.chunks`, which defaults to 1
unless `ASIASTREAM_CHUNKS` is set, so hundreds of 8 MB chunks were sent
sequentially on one connection; it also pre-loaded every chunk into RAM
(2.8 GB video = 2.8 GB RAM per upload; 5 workers risked OOM on the 16 GB
runner). Fixed in `uploader/asiastream.go`:
- default **4 parallel chunk connections** (`ASIASTREAM_CHUNK_WORKERS`, max 4)
- chunks are read lazily with `ReadAt` per worker — memory bounded to
  workers × 8 MB (~32 MB) per upload
- a failed chunk stops the producer, drains in-flight chunks and triggers the
  existing direct-upload fallback
- breaker-skipped image hosts (Catbox 412, Imgbox outage) no longer log as
  failures for every thumbnail asset.

### AsiaStream chunk fallback hang fix (log review 2026-12-16, run e004ea9)

- A chunk hiccup on a >90 MB file used to fall back to `uploadDirect`, which
  streams the entire multi-GB body to Cloudflare (which rejects >100 MB) —
  observed as `queenafina` stuck 10+ minutes in upload with no host result.
  Files above `asiaStreamDirectLimit` now retry the chunked path instead of
  falling back to direct; only files small enough for the direct path use it.
- Per-chunk requests now have a 3-minute context timeout (finalize 5 minutes)
  instead of the 120-minute client timeout.
- Default chunk workers 3 (env `ASIASTREAM_CHUNK_WORKERS` up to 4) and a
  global AsiaStream semaphore of 5 concurrent uploads to avoid WAF-triggering
  connection bursts from 5 worker slots.
