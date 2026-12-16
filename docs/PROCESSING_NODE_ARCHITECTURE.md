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
