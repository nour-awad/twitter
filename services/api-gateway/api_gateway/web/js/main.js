// Starts the app: sign-in screen, navigation, and one screen per URL hash.

import { get, liveNotifications, log, onLog, post, session } from "./api.js";
import { exploreScreen, homeScreen, notificationsScreen, profileScreen, suggestions, trends, tweetScreen } from "./social.js";
import { processScreen, soaScreen } from "./system.js";
import { avatar, empty, h, heading, icon, toast } from "./ui.js";

const app = document.getElementById("app");
const SCREENS = { "": homeScreen, t: tweetScreen, u: profileScreen, explore: exploreScreen, notifications: notificationsScreen, process: processScreen, soa: soaScreen };
let visit = 0;
let stopLive = null;
let main, nav, rail;

const brand = () => h("span", { class: "brand" }, h("img", { src: "/static/icon.svg", alt: "", width: 34, height: 34 }), "Twitter Clone");

// ------------------------------------------------------------------ signed out
function signIn(creating = false) {
  stopLive?.();
  stopLive = null;
  visit++;
  document.title = "Twitter Clone";
  const error = h("p", { class: "error", role: "alert" });
  const field = (label, props, hint) => h("label", {}, label, h("input", { required: true, ...props }), hint ? h("small", {}, hint) : null);
  const form = h("form", { onsubmit: async (e) => {
    e.preventDefault();
    const btn = form.querySelector(".primary");
    const { username, password, email, display_name } = Object.fromEntries(new FormData(form));
    error.textContent = "";
    btn.disabled = true;
    try {
      const created = creating ? await post("/v1/register", { username, password, email, display_name: display_name.trim() || null }) : null;
      const login = await post("/v1/auth/login", { username, password });
      session.set(login);
      const user = await get(`/v1/users/${login.user_id}`).catch(() => null);
      session.set({ ...login, display_name: user?.display_name ?? username });
      start();
      if (created) toast("Account created in 4 steps.", { label: "See the process", href: `#/process/${created.saga.saga_id}` });
    } catch (err) {
      error.textContent = err.message;
      btn.disabled = false;
    }
  } }, h("h2", {}, creating ? "Create your account" : "Sign in"),
  field("Username", { name: "username", autocomplete: "username", autocapitalize: "none", minlength: 3, maxlength: 32, pattern: "[A-Za-z0-9_]+", title: "Letters, numbers and _ only" }, creating ? "3 to 32 letters, numbers or _" : null),
  creating ? field("Name", { name: "display_name", autocomplete: "name", maxlength: 64, required: false, dir: "auto" }) : null,
  creating ? field("Email", { name: "email", type: "email", autocomplete: "email" }) : null,
  field("Password", { name: "password", type: "password", minlength: creating ? 8 : 1, autocomplete: creating ? "new-password" : "current-password" }, creating ? "At least 8 characters" : null),
  error, h("button", { class: "primary" }, creating ? "Create account" : "Sign in"),
  h("p", {}, creating ? "Already have an account? " : "New here? ", h("button", { type: "button", class: "link", onclick: () => signIn(!creating) }, creating ? "Sign in" : "Create an account")));
  app.replaceChildren(h("main", { class: "signin" }, h("section", {}, brand(), h("h1", {}, "Short posts, many small services."),
    h("p", {}, "Every tweet, like and follow here travels through independent services that talk over REST, gRPC and events."),
    h("p", {}, h("a", { href: "/docs" }, "API documentation"), h("a", { href: "/graphql" }, "GraphQL explorer"))), form));
  form.querySelector("input").focus();
}

// ------------------------------------------------------------------ signed in
const notes = {
  unread: 0,
  onItem: null,
  badge: h("span", { class: "dot", hidden: true }),
  draw() {
    this.badge.hidden = !this.unread;
    this.badge.textContent = this.unread > 99 ? "99+" : this.unread;
    this.badge.setAttribute("aria-label", `${this.unread} unread`);
  },
  reset() { this.unread = 0; this.draw(); },
};

function start() {
  const link = (href, name, label, extra) => h("a", { href }, icon(name), h("span", {}, label), extra);
  nav = h("nav", { "aria-label": "Main" }, link("#/", "home", "Home"), link("#/explore", "search", "Explore"),
    link("#/notifications", "bell", "Notifications", notes.badge), link(`#/u/${session.username}`, "user", "Profile"),
    link("#/process", "flow", "Process"), link("#/soa", "bus", "Classic SOA"));
  main = h("main", { id: "main" });
  const topics = h("div", {}), people = h("div", {}), calls = h("ol", { class: "calls" });
  rail = h("aside", {}, h("section", { class: "block" }, h("h2", {}, "Trending"), topics), h("section", { class: "block" }, h("h2", {}, "Who to follow"), people),
    h("details", { class: "block", open: true }, h("summary", {}, "Under the hood"), h("p", { class: "muted" }, "Requests this page made, and who answered."), calls));
  app.replaceChildren(h("a", { class: "skip", href: "#main", onclick: (e) => { e.preventDefault(); main.querySelector("h1")?.focus(); } }, "Skip to content"),
    h("div", { class: "shell" }, h("header", { class: "side" }, h("a", { href: "#/", class: "home" }, brand()), nav,
      h("div", { class: "me" }, avatar({ username: session.username, display_name: session.data.display_name }, "small"), h("span", {}, `@${session.username}`),
        h("button", { type: "button", class: "link", onclick: () => { session.set(null); location.hash = "#/"; signIn(); } }, "Sign out"))), main, rail));

  drawCalls = () => calls.replaceChildren(...log.slice(0, 10).map((c) => h("li", { class: c.status >= 400 ? "failed" : "" },
    h("b", {}, c.service), h("span", {}, `${c.method} ${c.path.replace(/[0-9a-f-]{36}/g, "…")}`), h("small", {}, `${c.ms} ms`))));
  const fill = (box, load, none) => load().then((rows) => box.replaceChildren(...(rows.length ? rows : [h("p", { class: "muted" }, none)])),
    () => box.replaceChildren(h("p", { class: "muted" }, "Not available right now.")));
  fill(topics, trends, "No hashtags yet.");
  fill(people, suggestions, "You follow everyone here.");

  stopLive?.();
  notes.reset();
  get("/v1/notifications?unread_only=true&limit=100").then((n) => { notes.unread = n.length; notes.draw(); }, () => {});
  stopLive = liveNotifications((n) => {
    notes.unread++;
    notes.draw();
    if (location.hash.startsWith("#/notifications")) notes.onItem?.(n);
    else toast(n.message, { label: "Open", href: "#/notifications" });
  });
  route();
}

let drawCalls = () => {};
onLog(() => drawCalls());

async function route() {
  if (!session.data) return;
  const id = ++visit;
  const [path, search] = location.hash.replace(/^#\/?/, "").split("?");
  const [name, arg] = path.split("/").map(decodeURIComponent);
  const root = h("div", { class: "screen", "aria-busy": "true" });
  main.replaceChildren(root);
  window.scrollTo(0, 0);
  const tip = document.getElementById("toast");
  if (tip.querySelector("a")?.hash === location.hash) tip.classList.remove("show");
  for (const a of nav.children) {
    const here = a.hash === location.hash || a.hash === `#/${name}` || (a.hash === "#/" && !name);
    here ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current");
  }
  main.classList.toggle("wide", name === "process" || name === "soa");
  rail.hidden = name === "process" || name === "soa";
  const screen = SCREENS[name] ?? ((el) => el.append(heading("Not found"), empty("This page does not exist", "Check the address, or go back home.")));
  try {
    await screen(root, { arg, query: new URLSearchParams(search), alive: () => id === visit, reload: route, notes });
  } catch (err) {
    if (err.status === 401 || id !== visit) return;
    if (!(err.status >= 0)) console.error(err);
    const gone = err.status === 404;
    root.replaceChildren(heading(gone ? "Not found" : "Could not load this page"),
      empty(gone ? "Nothing here" : "Something went wrong", gone ? "It may have been deleted." : err.message, gone ? null : h("button", { type: "button", onclick: route }, "Try again")));
  }
  if (id !== visit) return;
  root.removeAttribute("aria-busy");
  const title = root.querySelector("h1");
  document.title = `${title.textContent} · Twitter Clone`;
  if (id > 1 && !root.contains(document.activeElement)) title.focus({ preventScroll: true });
}

window.addEventListener("hashchange", route);
window.addEventListener("signed-out", () => { if (!document.querySelector(".signin")) signIn(); });
session.data ? start() : signIn();
