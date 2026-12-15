/**
 * link-keeper — Phase 3 of the master-archive plan.
 *
 * Touches the public page of every link hosted on an activity-windowed host
 * so its inactivity-expiry clock resets, and records the result in Supabase
 * (upload_links.last_touched_at / last_touch_status).
 *
 * Host policy (windows are "days of inactivity before deletion"):
 *   GoFile 10, VikingFile 15, Uqload 60, BuzzHeavier 60  -> touch at window/3
 *   Origrid 90, Hxfile 180 (archive tier)                -> touch at window/3
 *   Vidara, PeeStream, Uploadg, Streamain (never expire) -> monthly health only
 *   AnonMP4, Fileditch (dead hosts)                      -> skip (deadlist)
 *
 * Budget: free plan = 50 subrequests/invocation. Cron every 10 min:
 *   1 select + up to 45 page GETs + 1 batched upsert = 47.
 *   144 invocations/day x 45 = ~6,480 touches/day (GoFile's 25.7k links
 *   cycle in ~4 days, well inside its 10-day window).
 *
 * Secrets: SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY, KEEPER_TOKEN (stats/touch).
 * NOTE: no KV — the free account's 1,000 KV writes/day are consumed fleet-wide
 * (this is what killed the Supabase KV backup mirror too). Rate-limiting lives
 * in node-watchman (minute % 10 gate); state lives in upload_links columns.
 */

const HOST_POLICY = {
  GoFile: { window: 10 },
  VikingFile: { window: 15 },
  Uqload: { window: 60 },
  BuzzHeavier: { window: 60 },
  Origrid: { window: 90 },
  Hxfile: { window: 180 },
};
const NEVER_EXPIRE = ["Vidara", "PeeStream", "Uploadg", "Streamain", "AsiaStream"];
const DEAD_HOSTS = ["AnonMP4", "FileDitch"];
const MONTHLY_MS = 30 * 864e5;
// Budget (free plan: 50 subrequests/invocation):
// 1 due-select + MAX_TOUCHES GETs + <=4 result PATCHes + 1 health-select
// + HEALTH_SAMPLE GETs + 1 health PATCH = must stay <= 48.
const MAX_TOUCHES = 38;
const HEALTH_SAMPLE = 3;
const FETCH_TIMEOUT_MS = 9000;

// Hosts whose pages are known to challenge/block datacenter IPs get a HEAD-ish
// light touch (GET but we accept 403/525 as "page served by edge, clock likely
// still reset" — recorded distinctly so the sweep can validate empirically).
const CHALLENGE_HOSTS = new Set(["BuzzHeavier", "Uqload"]);

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function classify(status) {
  // 3xx counts as alive: we fetch with redirect:"manual" because every
  // followed redirect burns a subrequest from the 50-request free cap.
  if (status >= 300 && status < 400) return "ok";
  if (status >= 200 && status < 300) return "ok";
  if (status === 403 || status === 429) return "blocked";
  if (status === 404 || status === 410) return "dead";
  if (status >= 500) return "host_down";
  return "other_" + status;
}

async function sbFetch(path, init = {}, env = null) {
  const base = env.SUPABASE_URL.replace(/\/$/, "") + "/rest/v1";
  const key = env.SUPABASE_SERVICE_ROLE_KEY;
  const r = await fetch(base + path, {
    ...init,
    headers: {
      apikey: key,
      Authorization: "Bearer " + key,
      "User-Agent": "Mozilla/5.0 (compatible; link-keeper/1.0)",
      ...(init.headers || {}),
    },
  });
  if (!r.ok) throw new Error(`supabase ${r.status} @ ${path.slice(0, 80)}: ${(await r.text()).slice(0, 250)}`);
  return r;
}

/** Links due for a touch. Single query using the tightest threshold
 *  (GoFile 10d window / 3): eligible = uploaded more than THRESH days ago AND
 *  (never touched OR touched more than THRESH days ago). Stricter-window hosts
 *  simply get touched more often than strictly needed — budget allows. */
async function pickDueLinks(env, now) {
  const THRESH = new Date(now - (10 / 3) * 864e5).toISOString();
  const hostFilter = Object.keys(HOST_POLICY)
    .map((h) => `"${h}"`)
    .join(",");
  const hostIn = encodeURIComponent(`(${hostFilter})`);
  const cond = encodeURIComponent(
    `(last_touched_at.is.null,last_touched_at.lt."${THRESH}")`
  );
  const r = await sbFetch(
    `/upload_links?select=id,host,url,last_touched_at,uploaded_at` +
      `&host=in.${hostIn}` +
      `&uploaded_at=lt.${encodeURIComponent(THRESH)}` +
      `&or=${cond}` +
      `&order=last_touched_at.asc.nullsfirst,uploaded_at.desc` +
      `&limit=${MAX_TOUCHES}`,
    {},
    env
  );
  return r.json();
}

/** Never-expire hosts: monthly health sample only (cheap, keeps sweep fed).
 *  The monthly gate uses the freshest health touch: if any never-expire-host
 *  link was touched in the last 30 days, skip. */
async function pickHealthSample(env, now) {
  const hosts = NEVER_EXPIRE.map((h) => `"${h}"`).join(",");
  const hostIn = encodeURIComponent(`(${hosts})`);
  const since = new Date(now - MONTHLY_MS).toISOString();
  const rc = await sbFetch(
    `/upload_links?select=id&host=in.${hostIn}&last_touched_at=gte.${encodeURIComponent(since)}&limit=1`,
    {},
    env
  );
  if ((await rc.json()).length) return [];
  const r = await sbFetch(
    `/upload_links?select=id,host,url&host=in.${hostIn}&order=uploaded_at.desc&limit=${HEALTH_SAMPLE}`,
    {},
    env
  );
  return r.json();
}

async function touchOne(link) {
  let status = "error";
  try {
    const r = await fetch(link.url, {
      method: "GET",
      redirect: "manual",
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
      headers: {
        "User-Agent":
          "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36",
        "Cache-Control": "no-cache",
      },
      cf: { cacheTtl: 0 },
    });
    status = classify(r.status);
    // Drain a little of the body so counters see a full page view, then abort.
    try {
      await r.body?.cancel();
    } catch {}
  } catch (e) {
    status = String(e && e.message || e).includes("abort") || String(e).includes("timeout")
      ? "timeout"
      : "network_error";
  }
  return status;
}

async function recordResults(env, results, now) {
  if (!results.length) return;
  const stamp = new Date(now).toISOString();
  // Group by status -> one PATCH per distinct status (subrequest budget).
  // (An upsert would null out NOT NULL columns not present in the payload.)
  const byStatus = new Map();
  for (const r of results) {
    if (!byStatus.has(r.status)) byStatus.set(r.status, []);
    byStatus.get(r.status).push(r.id);
  }
  for (const [status, ids] of byStatus) {
    const idList = encodeURIComponent(`(${ids.join(",")})`);
    await sbFetch(
      `/upload_links?id=in.${idList}`,
      {
        method: "PATCH",
        headers: { "Content-Type": "application/json", Prefer: "return=minimal" },
        body: JSON.stringify({ last_touched_at: stamp, last_touch_status: status }),
      },
      env
    );
  }
}

/** One tick: touch due links + monthly health sample. Shared by cron and /tick. */
async function runKeeperTick(env, force = false) {
  try {
    return await tickInner(env, force);
  } catch (e) {
    console.log("keeper FATAL:", e && e.stack || e);
    return { fatal: String(e && e.stack || e).slice(0, 500) };
  }
}

async function tickInner(env, force = false) {
  const now = Date.now();
  // Rate limit without KV: if any link was touched in the last 9.5 minutes,
  // a recent tick already ran (the watchman gates on minute % 10 anyway).
  if (!force) {
    const recent = new Date(now - 9.5 * 60000).toISOString();
    const rr = await sbFetch(
      `/upload_links?select=id&last_touched_at=gte.${encodeURIComponent(recent)}&limit=1`,
      {},
      env
    );
    if ((await rr.json()).length) return { skipped: true };
  }
  let touched = 0;
  const tally = {};

  try {
    const due = await pickDueLinks(env, now);
    const results = [];
    for (const link of due) {
      if (results.length >= MAX_TOUCHES) break;
      const status = await touchOne(link);
      results.push({ id: link.id, status });
      tally[status] = (tally[status] || 0) + 1;
    }
    touched = results.length;
    await recordResults(env, results, now);
  } catch (e) {
    tally.tickError = String(e && e.message || e).slice(0, 300);
    console.log("keeper tick error:", tally.tickError);
  }

  // Never-expire monthly sample
  try {
    const sample = await pickHealthSample(env, now);
    if (sample.length) {
      const health = [];
      for (const link of sample) {
        if (touched >= MAX_TOUCHES) break;
        const status = await touchOne(link);
        health.push({ id: link.id, status: "health:" + status });
        tally["health:" + status] = (tally["health:" + status] || 0) + 1;
      }
      touched += health.length;
      await recordResults(env, health, now);
    }
  } catch (e) {
    tally.healthError = String(e && e.message || e).slice(0, 300);
    console.log("health sample error:", tally.healthError);
  }

  return { touched, tally };
}

export default {
  async scheduled(controller, env, ctx) {
    await runKeeperTick(env);
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") return json({ ok: true, ts: new Date().toISOString() });

    const token = url.searchParams.get("token") || request.headers.get("x-keeper-token");
    if (token !== env.KEEPER_TOKEN) return json({ error: "unauthorized" }, 401);

    if (url.pathname === "/tick") {
      // Called by node-watchman every minute (cron triggers are exhausted on
      // the free plan); runKeeperTick rate-limits itself via KV.
      const result = await runKeeperTick(env, url.searchParams.get("force") === "1");
      return json({ ok: true, ...result });
    }

    if (url.pathname === "/stats") {
      // All state lives in upload_links; aggregate from there.
      const day = new Date(Date.now() - 864e5).toISOString();
      const statuses = ["ok", "blocked", "dead", "host_down", "timeout", "network_error"];
      const stats = { last24h: {} };
      for (const s of statuses) {
        const c = await sbFetch(
          `/upload_links?select=id&last_touch_status=eq.${s}&last_touched_at=gte.${encodeURIComponent(day)}&limit=1`,
          { headers: { Prefer: "count=exact" } },
          env
        );
        const rng = c.headers.get("content-range") || "0-0/0";
        stats.last24h[s] = parseInt(rng.split("/")[1] || "0", 10);
      }
      return json(stats);
    }

    if (url.pathname === "/touch" && request.method === "POST") {
      // Manual touch of a specific link id (for sweep-driven verification).
      const { id } = await request.json();
      const r = await sbFetch(`/upload_links?select=id,host,url&id=eq.${encodeURIComponent(id)}`, {}, env);
      const [link] = await r.json();
      if (!link) return json({ error: "not found" }, 404);
      const status = await touchOne(link);
      await recordResults(env, [{ id, status }], Date.now());
      return json({ id, status });
    }

    return json({ ok: true, endpoints: ["/health", "/tick", "/stats?token=", "POST /touch {id}"] });
  },
};
