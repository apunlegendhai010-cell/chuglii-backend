# Upload-host research — keyless/anonymous only — 2026-12-15

Constraint from the operator: **no accounts, no API keys** — every host below is
(or was) fully anonymous. Findings from web research + live probes fired from a
residential IP this session. Recordings are multi-hundred-MB → multi-GB MP4s
that must stay linkable long-term, so the bar is: anonymous upload API, ≥1 GB
files, weeks-to-permanent retention, direct links or embeds.

## Verdict up front

The keyless + large-file + long-retention class is **thin and volatile right
now**: FileDitch closed site-wide, AnonMP4's origin is down, Pixeldrain added a
key wall, Bunkr went login-only. The fleet's keyless backbone that still works:
GoFile, VikingFile, Streamain (via the relay Worker), CatBox (via relay, small
files only).

## Ranked findings

### 1. AnonMP4 official API — the best keyless find (currently down)
`POST https://anonmp4api.xyz/upload` — documented REST API: 20 GB, **no auth**,
multipart, JSON response with `watch_url`; separate service docs at
anonmp4.to/api-docs. Files "never expire", HLS streaming, delete tokens.
- **Status**: unreachable today (the 525 origin outage affects their API domain
  too — connection failed from here).
- **When it returns**: the current Go uploader re-implements the browser flow
  (`anonmp4.to/get-upload-node` + chunk POSTs, now 525ing). The documented API
  on a separate domain is a cleaner, more stable path — migrate to it.

### 2. Relay-Worker pattern = the universal keyless unblocker (proven today)
Streamain blocks guests by source address — but a guest chunk POST through the
`streamain-proxy` Cloudflare Worker **succeeded live** (residential IP also
works, runner IP 403s, Cloudflare egress 200 + `file_link`). Any anonymous host
that blocks datacenter IPs can be revived the same way with ~50 lines of
Worker. No account, no key, no proxy vendor.

### 3. Already-integrated keyless hosts (keep, verify they're healthy)
- **GoFile** — unlimited, guest-token API, the workhorse. Healthy.
- **VikingFile** — keyless, has served the fleet. Healthy.
- **Streamain** — anonymous + 2 GB-less chunk flow; now working fleet-wide via
  the relay (`STREAMAIN_PROXY_URL`).
- **FileDitch** — anonymous 150 GB, best-in-class cap — **closed site-wide**
  (re-verified today). Its 6h auto-disable re-probes; it may reopen.

### 4. Inconclusive — need a browser-grade check (anti-bot gates)
- **Racaty** — historically 10 GB anonymous with direct links; today serves a
  JS/cookie challenge to plain HTTP clients. Not dead — just gated. Verify
  from a real browser (the fleet's Chrome tooling can do this later).
- **BowFile** — claims ~10 GB anonymous; homepage is a JS app, no static form
  or API path visible. Same verification needed.
- **Media.cm** — homepage up, `/api` 404 from here; inconclusive.

### 4b. Round 2 — new keyless candidates from the maintained upload-tested
catalogue (mirroruploadx.com, November 2026 — every entry verified by a real
upload by them, not homepage claims)

Filtered for the fleet: ≥2 GB anonymous + retention ≥ ~15 days:

| Host | Free anon size | Retention | Probed today |
|---|---|---|---|
| **FileMirage** | **50 GB** | ~20 d | ✅ alive; page text confirms 50 GB; JS app (upload endpoint behind bundle) |
| **Filester** | 10 GB | **~35 d** | ❌ unreachable from here right now — recheck |
| **Fireload** | 2 GB | **~60 d** | ✅ alive; JS app |
| **Files.fm** | 5 GB | ~30 d | ✅ alive but account-oriented UI; guest cap unclear |
| **MegaUp** | 5 GB | ~30 d | not probed |
| **Ufile** | 5 GB | ~28 d | not probed |
| **ZeroFS** | 5 GB | ~15 d | ✅ alive; JS app |
| **Send.now** | 5 GB | ~15 d | not probed |
| **1fichier** | 5 GB | ~15 d | not probed (guest flow is the web form) |
| **AkiraBox** | 5 GB | ~7 d | short — only as churn filler |

The single most interesting target: **FileMirage (50 GB anonymous)** — the
cap class of FileDitch, which the fleet just lost. Second: **Filester**
(10 GB, 35-day retention) once it answers again.

Caveat for the embed/stream class: most generic lockers hand out download-page
links (wait timers, ads) rather than hotlinkable MP4s. Before integrating any
of these, verify the LINK SHAPE — direct `video/mp4` with range support, or a
clean embed — with a real upload. That check needs the browser tooling (their
upload endpoints live inside JS bundles; plain-curl probes to guessed paths
returned nothing useful today).

### 5. Rejected for this fleet
- **Bunkr** — now "private mode" (login required), 2 GB cap, inactive files
  deleted after 30 days, bans movies/TV, domains rotate constantly.
- **Pixeldrain** — anonymous uploads removed; API key now required (401
  `authentication_required` verified live).
- **Krakenfiles** — anonymous but ~1 GB cap: too small for recordings.
- **Litterbox** (catbox temp) — 72 h max retention. **Uguu / tmpfiles.org /
  0x0.st / filebin / transfer.sh** — too small, too short, or dead.
- **1fichier** — anonymous web uploads exist but retention for anonymous files
  is short and automation needs the web form flow; poor fit.

### 4c. Round 3 — the "never expire" filter (operator requirement)

Keyless + big files + **true no-expiry** is a very short list:

| Host | Size | Expiry | Status |
|---|---|---|---|
| **AnonMP4** | 20 GB | **never** ("stored indefinitely", delete token only) | ⭐ the only keyless big-file permanent host found — but down (525 / API unreachable 2026-12-15) |
| **FileDitch** | 150 GB | effectively permanent **while viewed** (45-day untouched reclaim) | closed site-wide |
| **dbimg.app** | 75 MB (free) | **never** — permanent direct hotlinks, no account | ✅ alive (probed 200) — too small for recordings, **ideal for thumbnails/sprites/previews** (the ImgBB/ImgChest quota classes) |
| **YourImageShare** | 200 MB | permanent by default, direct MP4 link, no account | ✅ alive (probed 200) — same thumbnail-class use |
| **Sendvid** | 3 GB | historically permanent, direct links | ❌ unreachable from this network (connection reset, both www + apex) — dead or geo-gated |
| GoFile / VikingFile / Filester / Fireload / MegaUp / etc. | big | **inactivity-based** (10–60 d) | not "never expire" — but see below |

Two ways to get "never expire" in practice without accounts:

1. **Self-healing links**: the nodes keep local copies (150+ GiB free each)
   and re-upload to a live host when a link dies. Expiry becomes an
   orchestration property of the fleet, not a property of any single host.
2. **Keep-alive pinging**: inactivity-based hosts (GoFile ~10 d, Filester
   ~35 d, Fireload ~60 d) can be held alive by periodically fetching the
   published links — the existing edge workers (thumb-warmer) are a natural
   home. Stream-embed hosts (Streamtape/VOE/Dood/Mixdrop) already self-sustain
   on real viewer traffic from the site.

### 4d. DEEP CHECK — retention fine-print of the fleet's ACTUAL hosts

(first-party sources: official FAQ/ToS pages read this session)

| Host (in use) | Real retention | Source |
|---|---|---|
| **GoFile** | free/guest = ephemeral: **10 days of inactivity**; survives on downloads; after that → cold storage, restoring needs Premium. Guest accounts capped at 10,000 contents | gofile.io/faq + /terms |
| **VikingFile** | **deleted 15 days after last download** | vikingfile.com homepage |
| **VOE.sx** | **60 days without a view** (resets per view; system may extend to 120 d / infinite); 3 TB free storage | voe.sx/faq |
| **Streamtape** | ~**60 days without view/download**, "we only delete when storage is low" (so usually longer) | Streamtape's own forum replies |
| Streamain | not published (JS-only site; nothing extractable) | — |
| FileDitch | activity-based (45 d untouched reclaim) | prior fleet docs |
| AnonMP4 | **never** | anonmp4.to/faq |

**What this means:** "never expire" does not exist today among keyless big-file
hosts that are actually up. AnonMP4 (20 GB, never) is the only one and it is
down. Everything else lives on a **view/download clock** — and the two tightest
clocks (GoFile 10 d, VikingFile 15 d) are the fleet's current anchors. Any
recording nobody downloads for 10–15 days loses its GoFile/VikingFile link.

Permanence without local storage therefore has exactly one shape right now:
**keep the links active from the server side** (viewer traffic already does
this for popular recordings; a scheduled link-checker/keep-alive fetch must
cover the rest, before the 10/15-day windows close). This is not node-local —
it runs on the always-on edge (workers) or any always-on host.

### 4e. Round 3 — NEW VIDEO-EMBED HOSTS (the 2026 earn-per-view scene)

Probed this session; the fleet already speaks the DoodStream/Streamtape API
family, so most of these slot into existing patterns:

| Host | Status probed | Why it matters |
|---|---|---|
| **PeeStream** ⭐ | ✅ alive (200); **API verified live** — `/api/folder/list` + `/api/upload/server` answer in the exact DoodStream JSON shape | **Never deletes videos for inactivity** (their own FAQ), unlimited storage/bandwidth, **legal adult content allowed**, DoodStream/SibSoft-style endpoints ("your scripts work after changing the base URL"), $46/10k US views, USDT payouts, remote URL + clone + Telegram uploads. Fixes BOTH "never expire" and "more video hosts" with one integration |
| **Vidara** (vidara.to) | ✅ alive (200); API refs on page | $20/10k ES-tier rates, VOE-class embed host |
| **StreamCash** (streamcash.to) | ✅ alive (200) | $16.50/10k embed host |
| **StreamHG** (streamhg.com) | ✅ alive (200) | StreamWish-network host, $15/10k — same API family as the StreamWish key the fleet already holds |
| **Playmate** (playmate.to) | ⚠ 525 right now | $45/10k Tier-1 embed host, USDC/BTC/USDT/LTC payouts — recheck when their origin answers |
| **myUpload** (multi-host MPU) | not probed | Premium feature: one upload auto-copied to your DoodStream/Vidara/Playmate/LuluStream/StreamCash accounts — worth watching, not integrating |
| **Vidhold** | ✅ alive (from round 1) | 5 GB, embed + direct links, remote URL upload |
| **FileMoon** | known | 5 GB, pays free-tier users from day one, but Trustpilot 2/5 (delayed payments) — caution |

Content-policy note: the fleet records adult cam streams. PeeStream and the
KawaaS-family hosts (DoodStream/StreamWish/VidHide) explicitly allow legal
adult content; generic file lockers often do not. Any new host must be checked
for this before wiring it into the recorder.

## Bottom line for the fleet
Keyless does not mean hostless: the three keyless hosts already integrated
(GoFile, VikingFile, Streamain-via-relay) carry recordings fine. The priority
queue for browser-grade verification is now:
1. **FileMirage** (50 GB anon) — replacement class for FileDitch
2. **AnonMP4 official API** — when the origin recovers
3. **Filester** (10 GB / 35 d) — when reachable again
4. **Fireload / ZeroFS / Files.fm** — smaller caps but long retention
5. Racaty / BowFile / Media.cm — gated, recheck

---

## Deep sweep #2 — PeeStream-like embed hosts (2026-12-15, evening)

Method: WJunction threads (the webmaster forum where these hosts live/die) + direct
probing of every candidate domain (HTTP liveness, API surface, retention + adult wording).

### Tier 1 — implement candidates (match PeeStream profile)

**Vidara.so** — strongest find of the sweep.
- Official WJunction thread since Jan 2026: 3,678 replies / 476k views, staff active. Social proof in the adult-host thread ("pays good and counting accurate").
- **Adult content: allowed** (stated in thread intro + community use for adult archives).
- **"Files never expire" / "Lifetime file storage"** (thread intro + FAQ: "Do you remove inactive files? No. We do not delete inactive files."). Unlimited storage confirmed by staff in-thread.
- REST API (KawaaS/DoodStream-style, near drop-in for our doodstream integrator):
  - `GET https://api.vidara.so/v1/upload/server?api_key=` → upload node
  - `POST https://s1.vidara.so/upload/NN` multipart (`api_key` + `file`)
  - `GET /v1/upload/url?api_key=&url=` remote ingest; `/v1/upload/thumb`, `/v1/upload/sub`, `/v1/user/info`
- DMCA: complies with valid takedowns (fine — our recordings are our own).
- Payouts daily, $15 min. Not needed for us (storage-only use).
- To verify on signup: per-file size cap (FAQ silent), and DMCA-reaction speed for cam archives.
- Verdict: **best next host to implement** alongside PeeStream; same API family so ~1 day of work.

### Tier 2 — real claims, but caution / not immediately usable

**AsiaStreampro.com** (API: `api.asiastream.net`, Bearer auth, `/api/upload/remote`)
- Claims: "100% Free Lifetime Storage (Guaranteed: NEVER Deleted!)", 18+ adult-friendly,
  offshore privacy vault, private-video mode, REST + remote-URL ingest, HLS player,
  domain-whitelist anti-leech (must register chuglii.in to embed).
- Red flags: brand-new (first WJ thread Nov 2026), zero-reply self-threads, $5-signup-bonus
  marketing, and staff astroturfing in other hosts' non-payment threads. Treat as
  **experimental**: small test upload only, never a primary host, re-evaluate in 2-3 months.

**ZoPlayer (powered by Gupload)** — NSFW-only host
- No DMCA auto-deletion, "No expiry for active files", legal adult + warez allowed,
  unlimited storage, JSON API + remote upload + iframe embeds.
- **Blocker: invite-only for high-traffic partners** — revisit if our fleet's view counts grow.

**Uqload.vc**
- Free tier: video deleted after **60 days with no views** (inactivity). Premium:
  never removed + direct HLS/MP4 via API. Unlimited storage, adult allowed, API + FTP.
- Verdict: viable **paid fallback** ($ premium) if both PeeStream and Vidara degrade.

### Tier 3 — ruled out this sweep

- **xTapes.porn** — advertised "no file expire" on WJunction, but the domain is now
  **expired/parked** (dead). Skip.
- **EarnVids / StreamHG / StreamWish / StreamSB (Vidhide family)** — community reports
  Sep-Nov 2026: unpaid payouts for months, telegram renamed, uploads erroring. Avoid.
- **Kixbit** — self-hosted CDN software, not a host.

### Updated retention table (embed/never-expire class)

| Host | Retention | Adult | API | Status |
|---|---|---|---|---|
| PeeStream | never deletes | yes | DoodStream-style | **live in fleet** |
| **Vidara.so** | never deletes | yes | KawaaS-style (`api.vidara.so/v1`) | **live in fleet** (`VIDARA_API_KEY`; new accounts: 400 files/day, ramps to 800) |
| AsiaStreampro | claims never | yes | SibSoft-style on main domain (`/api/*`, key param; the blog's `api.asiastream.net`+Bearer is stale) | **live in fleet** (`ASIASTREAM_API_KEY`; watch-list host — new, unproven) |
| Uqload.vc | 60d free / never premium | yes (`file_adult=1`) | SibSoft-style (`/api/*`) | **live in fleet** (`UQLOAD_API_KEY`; redundancy only — 60-day inactivity deletion on free) |
| ZoPlayer/GUpload | no expiry for active | NSFW only | JSON (gated) | invite-only |
| AnonMP4 | never (anon, 50 GB!) | legal adult | keyless | origin down (525) |

### Implementation notes (2026-12-15, evening)

All three keys were validated live before implementation:
- **Vidara**: `user/info`, `upload/server` and a real upload all answered; upload
  response carries the finished embed URL directly (`vidara.to/e/<code>`).
- **Uqload**: real 20 s upload OK (`files[].filecode`); embed `uqload.vc/embed-<code>.html`;
  per-file rejections come back as string status "0:0:0:video is too short" (handled
  with a tolerant decoder — the shared doodStreamInt would choke on it).
- **AsiaStream**: real upload via direct POST `/api/upload` OK AND the full chunked
  round-trip (`upload-chunk` × N → `upload-finalize`) OK; embed `streamasia.live/e/<code>`;
  the videoId is client-chosen and becomes the file_code.

Speed findings (uploads): node-3 log evidence shows a 2.31 GB file fanning out to 4
hosts in parallel — VikingFile finished in 18 s (~128 MB/s), the slowest hosts
(LuluStream/Mixdrop/DoodStream) ~110 s (~20 MB/s each). Runner uplink is NOT the
bottleneck (VikingFile proved ≥1 Gbps burst); per-host per-connection ingest is.
AsiaStream's chunked endpoint attacks exactly that: 8 MB chunks, up to 4 parallel
connections (ASIASTREAM_CHUNKS), with automatic fallback to the direct POST —
from this machine aggressive parallel chunks tripped Cloudflare's WAF, so
concurrency is capped at 4 and every chunk failure falls back.


---

## FreeDL (freedl.ink) — implemented as third master host (2026-12-16)

Picked from the "unlimited storage + ≥90d retention + no per-day upload cap" sweep
(mirroruploadx.com catalogue + first-party ToS/FAQ sources). Candidates ruled out:
BigWarp (owner announced shutdown on WJunction Nov 2025), Uqload (ToS contradicts
its earn page on adult content), Vidara (400→800 files/day ramp), Ex-Load (45-day
retention, partner-only uploads), Byse (expiry gated on traffic volume).

**Verified live 2026-12-16** (real account key):
- `/api/upload/server?key=` → status 200, node in full-action-URL shape
  (`https://e3.urleecher.com/cgi-bin/upload.cgi?utype=reg&max_upload_filesize=`) + `sess_id`.
- Real 2 MB multipart POST (key + sess_id + file_public=1) →
  `[{"file_code":"...","file_status":"OK"}]` → link `https://freedl.ink/<code>.html`.
  Smaller than 1 MB is rejected ("We accept minimum file size is 1MB") — irrelevant
  for recordings.
- File page 302s to the `frdl.hk` mirror; the download form lives there.

**Retention** (their ToS): unlimited storage, files kept **180 days even with 0
downloads** — same inactivity clock as Hxfile; master-keeper now touches FreeDL
journal links too.

**Download caveat (verified live):** free downloads run a **60 s countdown +
hCaptcha** — guest flow AND account-cookie flow (tested with the API `sess_id` as
`xfss`). NOT machine-downloadable on the free tier. Same fleet status as Hxfile:
upload-only redundancy master; the processor's `downloadSibSoft` flow detects the
captcha and errors fast so the download order (Origrid → Uploadg → FreeDL →
Hxfile) skips it. Premium ($8.95/30d) advertises "no waiting time" — buying it
would make FreeDL a real machine-download fallback.

**Code:** `uploader/freedl.go` (SibSoft API flow, `FREEDL_API_KEY`, key rotation
supported), wired into `MasterHosts` + `masterFileSizeCaps` (10 GB/file) +
journal host lists (processing_queue, supabase, server/db, processor) +
`downloadMasterURLs`. Secrets set on node-1…node-6 + chuglii-backend.

---

## Round 4 — deep sweep for TRUE-unlimited masters (2026-12-17)

Question: which host provides **true unlimited storage + uploads + downloads** to
pair with Uploadg (the only active master since Origrid/Hxfile/FreeDL retirement)?
Bar: machine-downloadable (the processor pulls masters back), no inactivity
deletion, GB-scale files, free (or explicitly noted as paid).

### ⭐ The find: Telegram as the storage layer (MTProto user API)

The only free service on the internet that meets every master-tier requirement:

| Requirement | Telegram |
|---|---|
| Total storage | **No cap — officially unlimited** (Telegram Premium FAQ) |
| Per-file | 2 GB free / 4 GB premium (merged recordings >1.9 GB need split+reassemble) |
| Expiry | **Never** — messages/files persist until deleted; no inactivity deletion of media |
| Uploads | unlimited count; ~45 MiB/s measured |
| Downloads | ✅ machine-downloadable via MTProto client API (Bot API is capped at 50 MB up / 20 MB down — MUST use a user session) |
| Speed | **40–52 MiB/s down / 41–54 MiB/s up** through media-only DC addresses (gotd v0.167+, production-measured Dec 2026) |
| Cost | $0 |
| Adult content | legal adult allowed in private channels |
| Catch 1 | account self-destruct after ~6–18 months of zero API activity → a weekly keep-alive ping (edge worker or processor tick) makes this moot |
| Catch 2 | needs a dedicated account + api_id/api_hash + persisted session string (secret) |
| Catch 3 | FLOOD_WAIT handling — gotd handles reconnects/waits; uploads must keep ~1 MiB in flight per connection (its default since #2012) |

Go integration path: **gotd/td** (pure-Go MTProto 2.0, actively maintained —
merges #2012/#2021 landed 2026-12-03/04 adding `Client.Uploader()` and
media-only upload addresses). Upload = document message to a private archive
channel; journal stores channel id + message id (+ part count for splits);
download = `client.Download(location)` via FileDC pool with resume, then
reassemble split parts, then the existing sha256 verify.

Proven pattern (deep sources): dev.to "TG-S3" (S3-compatible over Telegram,
three-tier cache), tel-archive + TGWebDrive + Telegrab (split/encrypt/parallel
upload tools), limitlesscloud.org limits table (verified 2026-11-26: no total
cap, 2 GB/4 GB, bot API caps).

### WJunction deep sweep — the rest of the "no expiry" scene (probed/checked 2026-12-17)

| Host | Claim | Class | Verdict for master tier |
|---|---|---|---|
| StreamCash.to (May 2026 host, 503-reply thread) | "No File Expiry & unlimited storage (unless abused)" | embed | upload-only cold copy candidate; no free direct download |
| FlyFile.app (May 2026) | adult OK, REST API v1, remote/rclone ingest, 20 GB premium | embed | retention unpublished — watch-list |
| Streamflash.sx | "keep all your videos for life" | embed | **$0.02/GB one-time** for inactive videos — cheap paid cold copy, not free |
| LuluStream | unlimited storage | embed | 60d free deletion / never on premium — paid only |
| AsiaStreampro | "zero inactivity deletion, unlimited, permanent" | embed | already live in fleet as watch-list host; claims unproven (new, astroturf flags) |
| VidSonic (beta) | unlimited storage | embed | self-declared 90-day policy "for now" — beta risk |
| Zoplayer/Gupload | unlimited, no expiry, NSFW | embed | invite-only for high-traffic partners — unchanged |

### Rejected on policy/capability (checked this round)

- **Internet Archive** — unlimited + permanent + machine-download + free, BUT
  ToS prohibits pornographic material; cam archives would risk item/account
  removal. Hard no.
- **Pixeldrain free** — Jan 2026 change: 10 GB/file max, 60-day inactivity
  expiry (was 120), and hotlinking/direct download requires Pro (€4/mo) or
  Prepaid (€4/TB/mo storage, then genuinely no expiry). The prepaid tier is a
  real paid endgame option, not a free one.
- **Object-storage free tiers** (Backblaze B2, Cloudflare R2, Storj, iDrive e2)
  — all ≤10-25 GB free. Too small for an archive tier growing GBs/hour.
- **AnonMP4** — still hard-down (timeout + 525 re-verified 2026-12-17; offline
  since Dec 6 per XMRList). Remains the best keyless "full equal" when it
  returns.

### Bottom line (Round 4)

True-unlimited + machine-downloadable + free has exactly one answer today:
**Telegram via gotd** (Uploadg remains primary; Telegram becomes the second
full downloadable master). Free upload-only cold-copy redundancy meanwhile:
PeeStream / Vidara (live integrators exist) and StreamCash (new integrator
needed). Everything else is clocked, capped, captcha'd, invite-only, or paid.

### Decision (2026-12-17, after Round 4): Telegram rejected by operator, PeeStream added

Operator declined the Telegram/gotd path (bot-API limits + session plumbing too
complex). Chosen instead: the best ALREADY-SETUP host — **PeeStream joined the
master fan-out** (commit 87a5929):

- `uploader.MasterHosts` = Uploadg + PeeStream (fan-out only).
- PeeStream is deliberately NOT journal-classified (IsMasterHost etc.): the
  upload journal is shared between playback and master stages with identical
  link shapes, so classification would let a playback success suppress the
  master upload (stageUploadMasters dedup) and break processor link recovery.
- Not machine-downloadable free → not in downloadMasterURLs; no master-keeper
  tick needed (never deletes).
- Backfill path on node-6 got PEESTREAM_API_KEY pass-through.

Effect: every finished recording is now archived on Uploadg (primary,
downloadable) AND PeeStream (cold copy, never deleted). An Uploadg loss is
recoverable from PeeStream via the journal. Next full-unlimited downloadable
candidate remains AnonMP4 (watch its origin) or a paid tier (FreeDL/Uqload
premium, Pixeldrain prepaid).

---

## Round 5 — "find more" sweep (2026-12-17, after PeeStream was wired)

Method: WJunction threads (first-party staff statements), mirroruploadx
upload-tested catalogue (refreshed 2026-11-18), direct domain + API probes
from this machine.

### New candidates worth real accounts

**1. Stream Origin — streamorigin.cc (+ .com both answer 200)**
FAQ is explicit and first-party: "Do videos expire? No. Videos are kept
forever." Unlimited storage, **up to 50 GB per file**, and — unique in the
whole scene — **the original file is kept exactly as uploaded, no re-encode**,
so the archive copy IS the recording (no transcode drift). Chunked resumable
uploads + remote URL + FTP/SFTP + clone + signed playback + API. Video-only.
Caveat: brand-new (API listed in mirroruploadx changelog 2026-11-12) — treat
as a cold copy with a reliability watch, exactly like AsiaStream.
Verdict: **best next cold-copy master** pending an account + API key.

**2. StreamCash.to — probed 200 today**
Staff claim (WJunction thread, 503 replies, staff active daily): "No File
Expiry & unlimited storage (unless abused)". API confirmed by staff
("Yes, we do"), DMCA-compliant (fine — our recordings are ours), adult
content in active community use. Premium launched Jul 2026 ($9.90/mo XMR).
Red flags: encoding queue slowness reported repeatedly (FTP clogged by
"thousands of large files daily"), one payout-suspension complaint. Young
host (May 2026).
Verdict: solid third cold copy; needs account + key.

**3. BigWarp.pro — probed today, API LIVE**
`GET /api/account/info` and `/api/upload/server` answer proper SibSoft-style
JSON (`server_time 2026-12-17`, "Invalid key" for fakes). Premium page:
free **20 GB/file** (50 GB premium), **100 TB storage**, file expiry **365
days no downloads**, remote URL upload, full multipart API with a
`file_adult` flag. Upload-tested alive by mirroruploadx as of 2026-11-18.
Big caveat: the same operation shut bigwarp.io down in Nov 2025 ("this
service wasn't profitable") and relaunched; the lineage is bigwarp.io →
VidNest.io → bigwarp.pro. Treat as churn-tier redundancy only — never a
primary.

### Checked and ruled out this round

- **Videro.im** (Aug 2026, adult-friendly, API): free files auto-deleted after
  60 days with 0 views. Clocked.
- **Vidhold**: "deleted after a long time without views" (own 404 page);
  5 GB cap. Clocked + small.
- **StreamRuby**: 60-day inactivity (mirroruploadx-measured).
- **StreamSB/Ninjastream "never delete" lore (2021 threads)**: lineage is the
  VidHide/EarnVids family with 2026 non-payment reports. Avoid.
- **AnonMP4**: STILL down (re-probed: timeout + 525, offline since Dec 6).

### Already-setup host that could join without any signup

- **Vidara** — staff-confirmed never-expire + unlimited storage, integrator
  live, key provisioned. Adding it as a second cold copy needs zero user
  action BUT the account is young (created ~2026-12-15) and on the 400
  files/day ramp (→800); fleet playback already pushes ~180 files/day, master
  copies would roughly double that. Recommend asking Vidara staff in-thread
  to confirm/raise the cap before wiring, or wire and watch for rejections.

### Paid one-liners (if a downloadable second master is ever wanted)

- Streamflash.sx: $0.02/GB **one-time** for inactive videos kept for life.
- StreamCash premium: $9.90/mo (XMR).
- FreeDL premium: $8.95/30d — unlocks machine downloads on the already-
  integrated FreeDL (180-day retention).
- Pixeldrain Prepaid: €4/TB/mo storage, no expiry, hotlink — real object
  storage; ~€4-8/mo at fleet scale.

### Round 5 bottom line

Cold-copy bench after PeeStream: **Stream Origin (forever + 50 GB + original
quality) > StreamCash (forever, slower queues) > BigWarp.pro (365d, flaky
lineage) > Vidara (zero-effort, cap caveat)**. Downloadable-master bench is
still paid-only until AnonMP4 recovers.

### Round 5 implementation — StreamOrigin wired (2026-12-17, commit 708b96f)

Both provided keys were validated live before any code:

- **StreamOrigin** (key provisioned): account/info OK (storage_left: -1,
  unlimited), upload/server OK (Bearer auth; returns a ONE-USE upload URL
  valid ~1 h), **real multipart upload OK** (files[].filecode), file/info OK
  (embed https://embedorigin.cc/e/<code>, encode_status pending→ready,
  file_sizes lists the original "o" quality — kept exactly as uploaded).
  Integrator: uploader/streamorigin.go (STREAMORIGIN_API_KEY, ring rotation,
  documented error classes: 403 Wrong auth/suspended, 429 rate limit,
  400 "Daily upload limit reached", upload endpoint's real-HTTP { message }
  failures). Wired into MasterHosts fan-out AND journal classification (no
  fleet playback stage → rows are exclusively master copies → proper dedup).
  Secrets set on node-1..6 + chuglii-backend; pass-through added to
  secure-rdp.yml + processor.yml. Offline tests pin flow + error classes.
- **StreamCash** (key stored on chuglii-backend as STREAMCASH_API_KEY for
  later): account/info + upload/server answer, but the node upload endpoint
  (up.streamcash.to/api/upload/) rejected every auth shape tried (api_key /
  key field, query param, Bearer, X-API-Key, 7 field-name variants) — the
  upload API is evidently not public yet (staff told a user "not supported
  yet" for remote upload; z-o-o-m added the host 2026-06-26 so a flow exists
  behind their closed plugins). Also learned in-thread: 10 GB/video cap
  (staff), re-encodes to HLS (cdn.streamcash.to/videos/<id>/index.m3u8 per
  cloudstream extractor) — so archive copies would drift from the original.
  Status: PARKED — ask staff for the upload API before spending more time.
- **BigWarp.pro**: key not provided; API verified live with a fake key
  (proper SibSoft JSON). Needs an account if wanted (365-day expiry tier).

Archive tier now: Uploadg (downloadable primary) + PeeStream (never deletes)
+ StreamOrigin (forever, original quality). Both cold copies verified against
their own FAQ guarantees; neither needs master-keeper touching.

---

## Round 6 — download tests + master-tier policy enforced (2026-12-17, commits 57a43f6+39adeda)

User policy set explicitly: **a master host must be machine-downloadable.**
Test downloads properly; if a host can't be downloaded, remove it from master
upload completely and throw it to the after-process (playback) upload hosts.

### Download test results (real uploads, every documented path)

| Host | Upload | Download paths tried | Verdict |
|---|---|---|---|
| PeeStream | ✅ real 1.4 MB upload (`LJgKthzRH9oK`) | `/dl/<code>` → 303 to interactive LOGIN; `/api/file/direct_link` → 404; `/d/` pages → 404; embed = JS shell | **NOT downloadable** → demoted |
| StreamOrigin | ✅ real upload (`ahybzmnjba81`) | API reference has NO download endpoint ("download" = remote-ingest only); embed = signed HLS | **NOT downloadable** → demoted |
| Uploadg | (baseline, processor pulls daily) | share-gate PoW + ticket | downloadable — stays primary |

Actions taken (57a43f6 + 39adeda):
- Master fan-out + journal classification back to **Uploadg only**.
- PeeStream: already a playback host — nothing to move.
- **StreamOrigin registered in the PLAYBACK fan-out** (MultiHostUploader +
  embedURLFromLink pass-through): "kept forever", unlimited, 50 GB/file,
  original quality — now redundancy for viewers instead of the archive.
- Both keep their uploaders + workflow secrets (still used for playback).

### Origrid restore investigation (the natural second master — blocked)

- Operator API confirmed live with the fleet key: `GET /api/v1/files` lists 40
  files, **49.99 / 50 GiB — the account is FULL**.
- sha256 match vs upload_journal fails (journal uses FastFileHash, not full
  sha256); filename match: only 5 files (0.62 GiB) provably have an Uploadg
  primary. **The other 35 files (49.4 GiB) are Origrid-ONLY masters** —
  recordings from the 12-16 04:55-08:03 window when the Uploadg 422 storm
  killed most primaries. Deleting them = irreversible archive loss; NOT done.
- Restore path (documented in uploader/masters.go): free the 50 GB (paid Plus,
  or let unprotected copies lapse) → re-add Origrid to MasterHosts (its
  download flow + master-keeper 10-day touching never left) → then the
  AUTOMATIC Contributor tier (≤25 GB stored, 30 days, clean record) gives
  100 GB + never-expiring links.

### New-downloadable-master bench (what "find new" can actually deliver)

| Candidate | Retention | Download | Blocker |
|---|---|---|---|
| **BigWarp.pro** | 365 d no-download, 20 GB/file, 100 TB | SibSoft-style page; fleet's downloadSibSoft exists — viability untested (needs account key) | user must sign up (bigwarp.pro/?op=register) |
| Streamtape | ~60 d no-view ("usually longer") | community scrapers extract direct MP4; API blocked from this machine, local .env creds stale (runners hold fresh ones) | runner-side test needed |
| Origrid | 90 d touched / never (Contributor) | ✅ flow implemented | quota full (above) |
| FreeDL premium | 180 d | ✅ with premium ($8.95/30d) | paid |
| Uqload premium | never | ✅ direct HLS/MP4 via API | paid |
| Pixeldrain Prepaid | never | ✅ hotlink | €4/TB/mo |

Bottom line: free + downloadable + long-retention is still Uploadg alone.
Cheapest real second master: **BigWarp account** (free, 365 d) — test the
download flow the moment a key exists. Fleet already earns from embed-host
views, which can fund a paid tier if wanted.

---

## Round 7 — machine-downloadable master hunt, continued (2026-12-17)

After the PeeStream/StreamOrigin demotion, the bar is: machine-downloadable +
long retention + GB-scale files. Method: WJunction official-support forum scan
(late-2026 launches), the fshy.ajam.dev measured-evidence catalogue, debrid
provider success tables (a host that needs a debrid to download = NOT
machine-downloadable for us), and first-party FAQ pages.

### Ruled out with measured evidence this round

- **UsersDrive** — fshy measured: free download button issues NO link without
  a Cloudflare Turnstile token (sitekey captured); a bare HTTP client gets the
  same page back. Retention 15 d free. Double out.
- **Seen.ST** (launched 2026-12-09) — first-party FAQ: "A video with no views
  for 60 days gets a notice and is deleted after a 7-day grace period."
  Clocked. (Nice repackaging host otherwise.)
- **Videro.im** — free = 60-day auto-cleanup (already ruled out Round 5).
- **Hexupload** — community reports (late 2026): captchas now forced on free
  downloads. Historically clean; now unreliable for machines.
- **myUpload.us** (Sep 2026, ex-French-host team) — interesting all-in-one
  (video + PPD direct download + shortener, API with scopes) but its direct
  download module caps at **1 GB/file** (auto-zipped). Too small for
  recordings. Watch-list for thumbnails/small assets.

### New candidates needing accounts (signup links, prioritized)

**1. BigWarp.pro — still the strongest free downloadable candidate**
20 GB/file, 100 TB storage, 365-day no-download expiry, operator API verified
live (Round 5). SibSoft-style file pages — the fleet's `downloadSibSoft` flow
tests it the moment a key exists. Signup: `https://bigwarp.pro/?op=register`.

**2. 1fichier — the JDownloader gold standard for machine downloads**
First-party FAQ: **300 GB per file**; anonymous 15 d, free account "30 days
after upload or 90 days after last download"; Premium kept for the whole
subscription period. No captcha on downloads (community consensus), REST API
with Bearer tokens (upload + `file/get_url`). Free retention is weaker than
BigWarp's 365 d but master-keeper touching may hold it; **premium is ~€3/mo
and would be the best value downloadable master on the market** (300 GB/file,
clean API, no captcha, mature company). Signup: `https://1fichier.com/register`.

**3. FileQ.net — 110 GB per file (!), API, very active official thread**
(808 replies, staff responsive, free-premium-for-webmasters program). Homepage
says anon files die in 3 days, "sign up to store longer" — free-account
retention unpublished. Needs an account to probe (API page is a JS shell).
Signup: `https://fileq.net/`.

### Rechecked, still out

- Uploadg remains the only free machine-downloadable active master. Origrid
  restore still blocked by the full 50 GB account holding 49.4 GiB of
  Origrid-only masters (decision pending).
- Gofile (10-day clock), SaveFiles (2 TB finite), Mediafire (20 GB account cap),
  Sendspace (300 MB/file) — all out on caps/clocks.

### Round 7 bottom line

Send-me-a-key list, in order: **BigWarp** (free, 365 d) → **1fichier** (free
30/90 d; premium ~€3/mo is the best paid value) → **FileQ** (110 GB/file,
retention unknown). All three speak API families the codebase already has
(SibSoft for BigWarp; 1fichier's REST is new but simple; FileQ unknown).
