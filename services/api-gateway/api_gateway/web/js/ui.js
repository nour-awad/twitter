// Small DOM helpers. Text always goes in as text nodes, so user content can never become HTML.

const SVG = "http://www.w3.org/2000/svg";

function build(el, props, children) {
  for (const [key, value] of Object.entries(props ?? {})) {
    if (value === undefined || value === null || value === false) continue;
    if (key.startsWith("on")) el.addEventListener(key.slice(2), value);
    else if (key === "value") el.value = value;
    else el.setAttribute(key, value === true ? "" : value);
  }
  el.append(...children.flat(Infinity).filter((c) => c !== null && c !== undefined && c !== false));
  return el;
}

export const h = (tag, props, ...children) => build(document.createElement(tag), props, children);
export const s = (tag, props, ...children) => build(document.createElementNS(SVG, tag), props, children);

const ICONS = {
  home: "M4 11 12 4l8 7M6.5 9.5V20h11V9.5",
  search: "M10.5 17a6.5 6.5 0 1 0 0-13 6.5 6.5 0 0 0 0 13ZM15.5 15.5 20 20",
  bell: "M6 16.5V11a6 6 0 0 1 12 0v5.5l1.5 1.5h-15L6 16.5ZM10 21h4",
  user: "M12 11.5a4 4 0 1 0 0-8 4 4 0 0 0 0 8ZM4.5 20.5a7.5 7.5 0 0 1 15 0",
  flow: "M3 8h6v8H3zM15 8h6v8h-6zM9 12h6",
  bus: "M3 12h18M7 12V5M12 12v7M17 12V5M5.5 5h3M15.5 5h3M10.5 19h3",
  heart: "M12 20S4 15.2 4 9.4A4.4 4.4 0 0 1 12 7a4.4 4.4 0 0 1 8 2.4C20 15.2 12 20 12 20Z",
  loop: "M5 11V9.5A2.5 2.5 0 0 1 7.5 7H18M15 4l3 3-3 3M19 13v1.5a2.5 2.5 0 0 1-2.5 2.5H6M9 20l-3-3 3-3",
  reply: "M20 11.5c0 4-3.6 7-8 7-1.2 0-2.4-.2-3.4-.6L4 19l1.3-3.6A6.6 6.6 0 0 1 4 11.5c0-4 3.6-7 8-7s8 3 8 7Z",
  trash: "M5 7h14M10 4h4M7 7l.8 13h8.4L17 7M10.5 11v5M13.5 11v5",
};

export const icon = (name) => s("svg", { viewBox: "0 0 24 24", class: "icon", "aria-hidden": "true" },
  s("path", { d: ICONS[name] }));

/** Services may send UTC times without a zone; the browser would read those as local time. */
export const date = (value) => new Date(/Z|[+-]\d\d:\d\d$/.test(value) ? value : `${value}Z`);

export function ago(value) {
  const d = date(value);
  const sec = Math.max(0, (Date.now() - d) / 1000);
  const label = sec < 60 ? "now" : sec < 3600 ? `${Math.floor(sec / 60)}m` : sec < 86400 ? `${Math.floor(sec / 3600)}h`
    : d.toLocaleDateString(undefined, { day: "numeric", month: "short" });
  return h("time", { datetime: d.toISOString(), title: d.toLocaleString() }, label);
}

export function avatar(user, size = "") {
  const name = user.display_name || user.username;
  const hue = [...user.username].reduce((n, c) => (n * 31 + c.codePointAt(0)) % 360, 7);
  const el = h("span", { class: `avatar ${size}`, "aria-hidden": "true" }, [...name][0].toUpperCase());
  el.style.setProperty("--hue", hue);
  return el;
}

/** Tweet text with #hashtags and @mentions as links. */
export function richText(text) {
  return text.split(/([#@][\p{L}\p{N}\p{M}_]+)/u).map((part, i) => {
    if (i % 2 === 0) return part;
    return h("a", { href: part[0] === "#" ? `#/explore?q=${encodeURIComponent(part)}` : `#/u/${part.slice(1)}` }, part);
  });
}

let timer;
export function toast(text, link) {
  const box = document.getElementById("toast");
  box.replaceChildren(h("span", {}, text), link ? h("a", { href: link.href }, link.label) : "");
  box.classList.add("show");
  clearTimeout(timer);
  timer = setTimeout(() => box.classList.remove("show"), 5000);
}

/** Run an async action from a button: no double clicks, and errors are shown instead of lost. */
export const busy = (fn) => async (event) => {
  event.preventDefault();
  const btn = event.submitter ?? event.currentTarget;
  if (btn.disabled) return;
  btn.disabled = true;
  try { await fn(event); } catch (err) { if (err.status !== 401) toast(err.message); } finally { btn.disabled = false; }
};

/** Destructive buttons ask once more, in place. */
export function confirmButton(label, confirmLabel, action, props = {}) {
  const run = busy(action);
  const btn = h("button", { type: "button", ...props, onclick: (e) => {
    if (btn.dataset.armed) return run(e);
    btn.dataset.armed = "1";
    btn.replaceChildren(confirmLabel);
    setTimeout(() => { delete btn.dataset.armed; btn.replaceChildren(label); }, 4000);
  } }, label);
  return btn;
}

export const empty = (title, text, ...extra) => h("div", { class: "empty" }, h("h2", {}, title), h("p", {}, text), extra);
export const heading = (title, sub) => h("header", { class: "head" }, h("h1", { tabindex: "-1" }, title), sub ? h("p", {}, sub) : null);
