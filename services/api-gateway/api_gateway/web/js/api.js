// Every request to the gateway goes through here: auth header, errors, and the "under the hood" log.

const KEY = "twitter-session";
const listeners = new Set();
export const log = [];

export const session = {
  data: read(),
  set(data) {
    this.data = data;
    try { data ? localStorage.setItem(KEY, JSON.stringify(data)) : localStorage.removeItem(KEY); } catch { /* private mode */ }
  },
  get id() { return this.data?.user_id; },
  get username() { return this.data?.username; },
};

function read() {
  try { return JSON.parse(localStorage.getItem(KEY)); } catch { return null; }
}

export class ApiError extends Error {
  constructor(status, message, body) { super(message); this.status = status; this.body = body; }
}

export function onLog(fn) { listeners.add(fn); }

function message(status, body) {
  if (status === 429) return "Too many requests. Wait a second and try again.";
  const d = body?.detail;
  if (Array.isArray(d)) return d.map((e) => `${e.loc?.at(-1)}: ${e.msg}`).join(". ");
  if (typeof d === "string" && status < 500) return d[0].toUpperCase() + d.slice(1) + (d.endsWith(".") ? "" : ".");
  return "A service is not responding. Try again in a moment.";
}

/** fetch() with the session token, timed and logged with the service that answered. */
export async function send(method, path, { body, headers = {}, signal } = {}) {
  const auth = session.data ? { authorization: `Bearer ${session.data.access_token}` } : {};
  const started = performance.now();
  let res;
  try {
    res = await fetch(path, { method, body, signal, headers: { ...auth, ...headers } });
  } catch (err) {
    if (err.name === "AbortError") throw err;
    throw new ApiError(0, "The server cannot be reached. Is the stack running?");
  }
  log.unshift({ method, path: path.split("?")[0], status: res.status, ms: Math.round(performance.now() - started),
                service: res.headers.get("x-upstream") ?? "gateway" });
  log.length = Math.min(log.length, 30);
  listeners.forEach((fn) => fn());
  return res;
}

export async function api(method, path, json) {
  const sentAs = session.data?.access_token;
  const res = await send(method, `/api${path}`, json === undefined ? {} :
    { body: JSON.stringify(json), headers: { "content-type": "application/json" } });
  const body = res.status === 204 ? null : await res.json().catch(() => null);
  if (res.ok) return body;
  // The token expired, or the stack restarted with new signing keys.
  if (res.status === 401 && sentAs && sentAs === session.data?.access_token) {
    session.set(null);
    window.dispatchEvent(new Event("signed-out"));
  }
  throw new ApiError(res.status, message(res.status, body), body);
}

export const get = (path) => api("GET", path);
export const post = (path, json) => api("POST", path, json);
export const del = (path) => api("DELETE", path);

const wait = (ms) => new Promise((r) => setTimeout(r, ms));

/** Likes reach engagement-service through an event, so a brand-new tweet can be unknown there for a moment. */
export async function engage(tweetId, action, on) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await api(on ? "POST" : "DELETE", `/v1/tweets/${tweetId}/${action}`);
    } catch (err) {
      if (err.status !== 404 || attempt === 3) throw err;
      await wait(300);
    }
  }
}

/** Server-Sent Events over fetch, so the token travels in a header and never in the URL. Returns a stop function. */
export function liveNotifications(onItem) {
  const ctrl = new AbortController();
  (async () => {
    while (!ctrl.signal.aborted) {
      try {
        const res = await send("GET", "/api/v1/notifications/stream", { signal: ctrl.signal });
        if (res.status === 401) return;
        if (res.ok) await readEvents(res.body, onItem);
      } catch { /* dropped connection: reconnect below */ }
      await wait(3000);
    }
  })();
  return () => ctrl.abort();
}

async function readEvents(stream, onItem) {
  const reader = stream.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) return;
    buffer += value;
    const events = buffer.split("\n\n");
    buffer = events.pop();
    for (const event of events) {
      const data = event.split("\n").find((l) => l.startsWith("data: "));
      if (data) onItem(JSON.parse(data.slice(6)));
    }
  }
}
