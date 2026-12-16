# Recovery completion — 2026-12-16 05:10 UTC

Follow-up to `RECOVERY_2026-12-15.md`. All pending recovery items were executed.

## Root cause of the 530 (supabase.chuglii.in down)

The last supabase-host session ended 2026-12-16 00:45 UTC (run 49619910931,
5h54m, success). The next session is dispatched by the `node-watchman` Worker,
which still had `GITHUB_OWNER = "iamoxyg3nnn-cloud"` (suspended account) and a
GITHUB_TOKEN from that account. Every API call 404/403'd, so no successor run
was ever queued → Cloudflare Tunnel had no origin → HTTP 530 for ~4 h.

## What was fixed

1. **node-watchman redeployed** — `GITHUB_OWNER = "apunlegendhai010-cell"`,
   `KEEPER_URL` moved into `wrangler.toml` so a deploy no longer drops the
   phase-3 link-keeper tick, and the `GITHUB_TOKEN` secret rotated to a token
   with `repo` + `workflow` scopes on the new account.
   A new supabase session was dispatched within a minute (run 49719238285) and
   `supabase.chuglii.in/rest/v1/` answered 401 (no key) → stack live again.
2. **Owner repointed** in `workflow-watchman/src/index.js` and
   `scripts/fleet-sweep.mjs` default org. Committed as `8b707e1`
   ("fix(recovery): repoint owner to apunlegendhai010-cell…"), pushed to
   `apunlegendhai010-cell/chuglii-backend`.
3. **Repos recreated on the new account** and local clones pushed (main):
   - `chuglii-backend` (HEAD 8b707e1)
   - `chuglii-frontend` (HEAD 7d67833)
   - `chuglii-scraper`
   - `node-1` … `node-5` (backend main, secure-rdp.yml)
   Local remotes of the three working clones were repointed to the new owner.
4. **Secrets/variables restored**
   - node-1..5: MINI_ENV (32 keys incl. Uploadg/Hxfile/Origrid/Vidara/Uqload/
     AsiaStream/Uqload + PeeStream + Streamain relay), 18 workflow secrets,
     vars NODE_ID / CHANNEL_POOL_MODE=pooled; ci.yml disabled on each.
   - chuglii-scraper: SUPABASE_URL, SUPABASE_API_KEY, SUPABASE_ANON_KEY,
     SUPABASE_SERVICE_ROLE_KEY, var SCRAPER_ENABLED=true.
   - chuglii-frontend: CF_ACCOUNT_ID, CLOUDFLARE_API_TOKEN,
     VITE_SUPABASE_URL, VITE_SUPABASE_ANON_KEY, var PUBLIC_SITE_URL.
5. **Fleet restarted** — node-1..4 registered online with load ~230 (all pool
   channels claimed) and are recording; chuglii-scraper session in progress.
   node-5's first run never registered and was cancelled + re-dispatched at
   05:06 UTC (run 49723614675) — re-verify it heartbeats.

## Still missing (values not present in any local env file)

These workflow secrets were left unset on the new node repos:
`TAILSCALE_AUTH_KEY` (RDP/Tailscale remote access only — not needed to record),
`SESSION_DURATION` (defaults to continuous), `VIDHIDE_API_KEY`,
`STREAMWISH_API_KEY`, `UPNSHARE_KEY` (dead/legacy hosts),
`DISABLED_UPLOAD_HOSTS` (no deadlist active).

## Not done / still open

- **node-6 processor** is still dormant by design (no viable download source;
  no `D:\videos` box provisioned on this machine, scheduled task not created).
- **Phase 3 keeper validation** — needs a full ~4-5 day cycle.
- `backend/.env` `GITHUB_ACCESS_TOKEN` is a stale token (rate-limited 60/h,
  user id 227003036, not the new account) — no code reads it; replace if a
  script starts using it.
- Hxfile adult-policy confirm via t.me/hxfilesupport still open.
- Old repos `destiny-bot`, `mercy-discord-bot`, `discord-vanity-sniper` were not
  recreated (no local clones; unrelated to the fleet).
