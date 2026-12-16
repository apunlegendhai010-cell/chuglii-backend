> **2026-12-16:** the dedicated processing node's job is now the main
> post-recording pipeline — see `docs/PROCESSING_NODE_ARCHITECTURE.md`.
> Recording nodes archive to the master hosts only and enqueue
> `processing_queue`; node-6 downloads the master, ffmpeg-processes it and
> uploads to every playback host. The dormant re-mastering loop below is kept
> for reference.

# node-6 — Dormant Dedicated Processor (Phase 4)

Part of the master-archive plan (see `UPLOAD_HOST_RESEARCH_2026-12-15.md`).
node-6 does **not record**. It is the fleet's dedicated re-mastering box: it
finds recordings whose archive-tier (master) copy is missing and re-creates
one from a surviving playback link.

## Status: DORMANT (by design)

Free machine downloads of playback links are premium- or Turnstile-gated
everywhere we verified (Uqload premium-only, GoFile `error-notPremium`,
1fichier premium, BuzzHeavier Turnstile) and AnonMP4 — the one free
direct-link source — has been down (525) since 2026-12-14. Until a source is
viable, node-6 only:

- heartbeats into the `nodes` table as `node-6` (status online, load 0);
- scans recent recordings vs the master journal and reports queue depth;
- does NOT download, remux, or upload anything.

That is the intended state. Waking it requires no code changes — only a
viable source (see "Waking it up" below).

## Binary

```
go build -o node6processor.exe ./cmd/node6processor
```

## Environment

| Variable | Default | Purpose |
|---|---|---|
| `SUPABASE_URL` / `SUPABASE_SERVICE_ROLE_KEY` | — | required |
| `NODE_ID` | `node-6` | nodes-table identity |
| `PROCESSOR_WORK_DIR` | `D:\videos` | ALL storage: `scratch/` (partials, wiped after every job) + `stage/` (remuxed, pre-upload) |
| `PROCESSOR_SOURCES` | unset = dormant | comma list of enabled sources; `none` forces dormant |
| `PROCESSOR_POLL_MINUTES` | `5` | queue-scan interval |
| `PROCESSOR_BATCH` | `2` | recordings attempted per cycle once awake |
| `PROCESSOR_SCAN_DEPTH` | `500` | recent recordings scanned for missing masters |

## Run (dedicated box)

Run as a scheduled task at boot (no service wrapper needed):

```powershell
schtasks /create /tn node6processor /tr "D:\videos\node6processor.exe" /sc onstart /ru SYSTEM /rl highest
```

## Waking it up

`processor.KnownSources()` lists every candidate source; all currently have
`Extract = nil`. When one becomes viable:

1. Implement its `Extract` (embed/page URL → direct media URL) in
   `processor/processor.go`.
2. Set `PROCESSOR_SOURCES=<name>` on node-6 and restart the task.

The loop then: extract → download to `scratch/<recording-id>/` → ffmpeg
remux (`-c copy`, same semantics as the fleet's `FINALIZE_MODE=remux`) →
sha256 → `uploader.MastersUploader` (Uploadg/Origrid/Hxfile, journal-only —
master links never enter `recordings.links`/`embed_url`, same
`IsMasterHost` contract as the recording pipeline) → journal entry with the
real file hash so dedup works.

Failed jobs journal `status=failed` (file_hash `proc` marker) so the queue
self-heals on the next cycle; scratch is wiped after every job, success or
not.

## Queue semantics

- A recording "needs a master" when its filename has no `upload_journal`
  row with `status=success` and `host in (Uploadg, Origrid, Hxfile)`.
- Work order is oldest-missing-first (`FindMissingMasters`).
- `fleet-sweep.mjs --sections=masters` reports the same gaps from the
  sweep side (dead masters / aging within their retention window); the
  processor's own stats surface via its logs.
