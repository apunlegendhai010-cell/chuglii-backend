# Second GitHub account — simple node plan

Status: account B (lendijhaatkebaal) SUSPENDED 2026-12-15 — GitHub user API
returns 404, b-node-1..5 stopped uploading 2026-12-13. The watchman's B vars
and GITHUB_TOKEN_B secret were removed the same day (it had been polling five
dead repos every minute, runs-API 403 each). The live fleet is account A's
node-1..5. No channels were left assigned to b-nodes. Re-add a replacement
account via the steps below if/when needed.
Date: 2026-12-06

## Goal

Keep the current account (`iamoxyg3nnn-cloud`, `node-1..5`) exactly as it is.
Add more nodes in a second GitHub account.

Everything still runs on **GitHub Actions**. No VPS, no GitHub App, no database
migration, no registry.

## The one idea

**One GitHub account = one dispatcher.**

- Account A keeps its current `node-watchman` worker.
- Account B gets a second copy of the same worker with B's token and repo list.
- Both workers use the **same Supabase project**, so all nodes share the same
  channel pool.
- Each worker only manages repos in its own account.

That is the whole design. Worker B is a copy of worker A with different settings.

## Why this is safe

- If worker B is broken, worker A and its 5 nodes keep running.
- If account B is blocked, account A is unaffected.
- Removing B later means deleting worker B and its repos.
- No changes to the Go recorder, the database schema, or `secure-rdp.yml`.

## What changes

1. `workers/node-watchman/src/index.js` — read the owner and repo list from
   environment variables, with today's values as defaults:
   - `GITHUB_OWNER` default `iamoxyg3nnn-cloud`
   - `NODE_REPOS` default `node-1,node-2,node-3,node-4,node-5`
   - `MANAGE_SERVICES` default `true` (B sets `false`)
   - add `owner` to each repo config and use it in the GitHub URLs.
2. `workers/node-watchman/wrangler.account-b.toml` — new file:
   - `name = "node-watchman-b"`, same source, same 1-minute cron.
   - vars: `GITHUB_OWNER=<B>`, `NODE_REPOS=node-1,...,node-N`,
     `MANAGE_SERVICES=false`.
3. `scripts/setup-node-gh.ps1` — new, about 30 lines:
   - create the repo in B, push the code, set secrets with `gh`.
   - replaces the old `setup-node.ps1`, which has `YOUR_ORG`, an invalid
     `@{private}` expression, and sends secrets as plaintext.
4. No change to `fleet-sweep.mjs`: run it with `GH_TOKEN=<B PAT>` and
   `--org <B> --nodes N`.

## Node naming in account B

`NODE_ID` must be unique across both accounts. Use:

```
b-node-1, b-node-2, ... b-node-N
```

Repo names can stay `node-1..N` because they are under account B. Never use
plain `node-1` for a B node — it would collide with A's existing row.

## Steps

### 0. Confirm B is allowed

Use only a real account/org you own. Do not create a free duplicate account;
GitHub allows one free account per person/entity.

### 1. Change and deploy worker A

- Add the env-config change above.
- Deploy worker A with no new variables. Behaviour must stay identical.
- Check `/__diag` still shows `node-1..5`, `chuglii-supabase`, `chuglii-scraper`.

### 2. Create account B repos

For each `i` in `1..N`:

1. Create `gh repo create <B>/node-i --public`.
2. Push the same commit that A's `node-1` runs.
3. Copy every Actions secret from an existing A node repo (Settings → Secrets
   and variables → Actions), then change only:
   - `NODE_ID=b-node-i`
   - `CHANNEL_POOL_MODE=pooled`
4. Make sure Actions is enabled on the repo.

Keep `SUPABASE_URL` and `SUPABASE_API_KEY` identical to A so both accounts write
to the same pool.

### 3. Deploy worker B

```powershell
cd workers/node-watchman
npx wrangler secret put GITHUB_TOKEN -c wrangler.account-b.toml   # B's PAT
npx wrangler deploy -c wrangler.account-b.toml
```

B's PAT needs `repo` + `workflow` scopes.

### 4. Run one canary node

Set `NODE_REPOS=node-1` in worker B and deploy. Verify:

- `https://<worker-b>/__diag` shows `node-1` and dispatches it.
- Supabase `nodes` shows `b-node-1` online.
- It claims channels, records, and uploads.
- A's five nodes are still online and unaffected.

### 5. Add the rest, one at a time

Add one repo to `NODE_REPOS`, redeploy B, watch it for a day, then add the next.
Check upload backlog, disk, and failed uploads before scaling.

## Limits to remember

- One free account has 20 concurrent jobs. A uses 5; B has its own 20.
- B has its own API rate limit because it uses B's token.
- Upload hosts and keys are shared. More nodes do not add upload capacity.
- The channel pool is shared; fair share counts every online node.

## Rollback

- Stop worker B (remove its cron or delete the worker).
- Reclaim `b-node-*` channels.
- Delete B's repos if no longer needed.
- Account A is untouched.

## What I need from you

- Account B owner name (user or org).
- How many nodes (`N`).
- Confirmation that B is a real separate account/org, not a free duplicate.
- B's PAT, stored only as a Cloudflare Worker secret.
