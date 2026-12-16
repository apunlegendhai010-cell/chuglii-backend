/**
 * master-keeper — touches the archive-tier (master) links that live ONLY in
 * upload_journal so activity-windowed archive hosts never expire them.
 *
 * Why a separate worker: link-keeper only sees upload_links (playback links)
 * and already runs at its 50-subrequest free-plan budget. Master links are
 * journal-only by design (Uploadg / Origrid / Hxfile never appear in
 * recordings.links or upload_links), so their clocks must be reset here.
 *
 * Host policy (archive tier):
 *   Origrid 90 days inactivity -> touch every 10 days  (window/3 = 30d, this
 *                                                       touches much sooner)
 *   Hxfile  180 days           -> same schedule
 *   FreeDL  180 days (0 downloads) -> same schedule (added 2026-12-16)
 *   Uploadg never expires      -> not touched
 *
 * State: upload_journal.updated_at is used as the "last touched" stamp (the
 * row is PATCHed when a link is touched). created_at is never modified.
 *
 * Budget: 1 rate-limit select + 1 due select + <=30 page GETs + 1 PATCH = 33
 * subrequests per invocation, safely under the 50/invocation free-plan cap.
 * Cron every 10 min -> up to 4,320 touches/day.
 */

const MASTER_HOST_POLICY = {
  Origrid: { windowDays: 90 },
  Hxfile: { windowDays: 180 },
  FreeDL: { windowDays: 180 },
};
const MAX_TOUCHES = 30;
const FETCH_TIMEOUT_MS = 9000;
const THRESH_DAYS = 10; // touch anything untouched for 10 days (well inside every window/3)

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "content-type": "application/json" },
  });
}

function classify(status) {
  if (status >= 200 && status < 400) return "ok";
  if (status === 403 || status === 429) return "blocked";
  if (status === 404 || status === 410) return "dead";
  if (status >= 500) return "host_down";
  return "other_" + status;
}

async function sbFetch(path, init = {}, env) {
  const base = env.SUPABASE_URL.replace(/\/$/, "") + "/rest/v1";
  const key = env.SUPABASE_SERVICE_ROLE_KEY;
  const r = await fetch(base + path, {
    ...init,
    headers: {
      apikey: key,
      Authorization: "Bearer " + key,
      "User-Agent": "Mozilla/5.0 (compatible; master-keeper/1.0)",
      ...(init.headers || {}),
    },
  });
  if (!r.ok) throw new Error(`supabase ${r.status} @ ${path.slice(0, 80)}: ${(await r.text()).slice(0, 250)}`);
  return r;
}

async function pickDueMasterLinks(env, now) {
  const thresh = new Date(now - THRESH_DAYS * 864e5).toISOString();
  const hostIn = encodeURIComponent(
    `(${Object.keys(MASTER_HOST_POLICY).map((h) => `"${h}"`).join(",")})`
  );
  const r = await sbFetch(
    `/upload_journal?select=id,host,link,updated_at,created_at` +
      `&status=eq.success&host=in.${hostIn}` +
      `&updated_at=lt.${encodeURIComponent(thresh)}` +
      `&order=updated_at.asc&limit=${MAX_TOUCHES}`,
    {},
    env
  );
  return r.json();
}

async function touchOne(link) {
  let status = "error";
  try {
    const r = await fetch(link, {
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

async function runTick(env, force = false) {
  try {
    const now = Date.now();
    if (!force) {
      const recent = new Date(now - 9.5 * 60000).toISOString();
      const rr = await sbFetch(
        `/upload_journal?select=id&host=in.${encodeURIComponent('("Origrid","Hxfile")')}` +
          `&updated_at=gte.${encodeURIComponent(recent)}&limit=1`,
        {},
        env
      );
      if ((await rr.json()).length) return { skipped: true };
    }

    const due = await pickDueMasterLinks(env, now);
    if (!due.length) return { touched: 0, tally: {} };

    const touchedIDs = [];
    const tally = {};
    for (const row of due) {
      if (touchedIDs.length >= MAX_TOUCHES) break;
      if (!row.link) continue;
      const status = await touchOne(row.link);
      touchedIDs.push(row.id);
      tally[`${row.host}:${status}`] = (tally[`${row.host}:${status}`] || 0) + 1;
    }
    if (touchedIDs.length) {
      const stamp = new Date(now).toISOString();
      const idList = encodeURIComponent(`(${touchedIDs.join(",")})`);
      await sbFetch(
        `/upload_journal?id=in.${idList}`,
        {
          method: "PATCH",
          headers: { "Content-Type": "application/json", Prefer: "return=minimal" },
          body: JSON.stringify({ updated_at: stamp }),
        },
        env
      );
    }
    return { touched: touchedIDs.length, tally };
  } catch (e) {
    console.log("master-keeper FATAL:", e && e.stack || e);
    return { fatal: String(e && e.stack || e).slice(0, 500) };
  }
}

export default {
  async scheduled(controller, env, ctx) {
    const r = await runTick(env);
    console.log("master-keeper cron:", JSON.stringify(r));
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/health") return json({ ok: true, ts: new Date().toISOString() });

    const token = url.searchParams.get("token") || request.headers.get("x-keeper-token");
    if (token !== env.KEEPER_TOKEN) return json({ error: "unauthorized" }, 401);

    if (url.pathname === "/tick") {
      const result = await runTick(env, url.searchParams.get("force") === "1");
      return json({ ok: true, ...result });
    }

    return json({ ok: true, endpoints: ["/health", "/tick?token="] });
  },
};
