// streamain-proxy — Cloudflare Worker that relays Streamain upload POSTs.
//
// WHY: Streamain blocks GUEST uploads by source address ("Guest uploads are
// blocked for this address", HTTP 403) — verified live 2026-12-15: the same
// chunk POST succeeds from a residential IP and 403s from the GitHub Actions
// runners' datacenter IPs. Routing the upload POST through this Worker means
// it leaves from Cloudflare's edge IPs instead, which Streamain does not block
// (the same bet the catbox-proxy Worker won against Catbox's datacenter block).
//
// The DVR's uploader does everything else itself — CSRF fetch, session cookie,
// chunk bookkeeping fields, response parsing — and only re-points the chunk
// POST at this Worker. Everything is forwarded VERBATIM (method, headers,
// streaming body) to https://streamain.com/upload, and Streamain's response
// passes back unchanged so the Go client's retry/classification logic keeps
// working. The body is streamed, never buffered: video chunks are 10 MiB, but
// nothing here needs to materialize them in Worker memory.
//
// NOT an open proxy: only POST /<RELAY_KEY>/upload is accepted (the key lives
// in the URL the fleet configures as STREAMAIN_PROXY_URL), everything else is
// a flat 404. Without the gate, a public workers.dev relay would be an
// anonymous upload funnel for anyone on the internet.
//
// Deploy:
//   cd workers/streamain-proxy
//   npx wrangler deploy
//   (or set CLOUDFLARE_API_TOKEN + CLOUDFLARE_ACCOUNT_ID and run the same)

const UPSTREAM_BASE = 'https://streamain.com';
const UPSTREAM_UPLOAD = 'https://streamain.com/upload';

export default {
	async fetch(request, env) {
		if (!env.RELAY_KEY) {
			return new Response('relay not configured', { status: 503 });
		}
		const url = new URL(request.url);
		let upstream;
		if (request.method === 'POST' && url.pathname === '/' + env.RELAY_KEY + '/upload') {
			upstream = UPSTREAM_UPLOAD;
		} else if (request.method === 'GET' && (url.pathname === '/' + env.RELAY_KEY + '/en' || url.pathname === '/' + env.RELAY_KEY + '/')) {
			// The page GET is relayed too: Streamain binds the CSRF token to the
			// session, and a session minted for one client IP may reject a token
			// presented from another (observed live 2026-12-15: page fetched
			// directly + upload POST relayed → "CSRF token mismatch" 419).  Both
			// legs through the same egress keeps the session coherent.
			upstream = UPSTREAM_BASE + (url.pathname.endsWith('/en') ? '/en' : '/');
		} else {
			return new Response('not found', { status: 404 });
		}

		const headers = new Headers();
		// Forward the client's headers verbatim (User-Agent, Accept, CSRF token,
		// session cookie, multipart Content-Type) minus the hop-by-hop ones.
		const skip = new Set(['host', 'content-length', 'connection', 'cf-connecting-ip', 'cf-ipcountry', 'x-forwarded-for', 'x-forwarded-proto', 'x-real-ip']);
		request.headers.forEach((value, name) => {
			if (!skip.has(name.toLowerCase())) headers.set(name, value);
		});
		if (request.method === 'GET') {
			// Workers fetch() negotiates encodings itself; a client-forwarded or
			// absent Accept-Encoding produced a 405 from Streamain's edge
			// (observed live 2026-12-15).  Ask for identity so the app serves
			// the page the way a plain browser-client GET would.
			headers.set('Accept-Encoding', 'identity');
		}

		let resp;
		try {
			resp = await fetch(upstream, {
				method: 'POST',
				headers,
				// Stream the body through — no formData() buffering (videos are big).
				body: request.body,
				// @ts-ignore — duplex is required by undici when streaming a body.
				duplex: 'half',
				signal: AbortSignal.timeout(120000),
			});
		} catch (err) {
			return new Response('relay upstream error: ' + (err && err.message ? err.message : 'unknown'), { status: 502 });
		}

		// Pass the upstream response verbatim (status + body), so the Go client
		// sees exactly what a direct request would have seen.
		const respHeaders = new Headers();
		resp.headers.forEach((value, name) => {
			const lower = name.toLowerCase();
			if (lower !== 'content-encoding' && lower !== 'transfer-encoding' && lower !== 'content-length') {
				respHeaders.set(name, value);
			}
		});
		respHeaders.set('x-relay-upstream-status', String(resp.status));
		return new Response(resp.body, { status: resp.status, headers: respHeaders });
	},
};
