// The product screens: home, tweet, explore, notifications, profile.

import { api, del, engage, get, post, session } from "./api.js";
import { ago, avatar, busy, confirmButton, date, empty, h, heading, icon, richText, toast } from "./ui.js";

const MAX = 280;
const length = (text) => [...text].length;
const me = () => ({ id: session.id, username: session.username, display_name: session.data.display_name || session.username });

// ------------------------------------------------------------------ tweets
function toggle(tweet, { action, flag, count, name, label, active }) {
  const n = h("span", {});
  const btn = h("button", { type: "button", class: `act ${name}` }, icon(name), n);
  const draw = () => {
    n.textContent = tweet[count] || "";
    btn.setAttribute("aria-pressed", tweet[flag]);
    btn.setAttribute("aria-label", `${tweet[flag] ? active : label}, ${tweet[count]}`);
  };
  const flip = () => { tweet[flag] = !tweet[flag]; tweet[count] += tweet[flag] ? 1 : -1; draw(); };
  btn.addEventListener("click", busy(async () => {
    flip(); // show it at once, take it back if the service says no
    try {
      const now = await engage(tweet.id, action, tweet[flag]);
      tweet[count] = now[count];
      draw();
    } catch (err) { flip(); throw err; }
  }));
  draw();
  return btn;
}

export function tweetCard(tweet, { big = false, onDelete } = {}) {
  const card = h("article", { class: big ? "tweet big" : "tweet", "data-id": tweet.id },
    h("a", { href: `#/u/${tweet.author.username}`, tabindex: "-1", "aria-hidden": "true" }, avatar(tweet.author)),
    h("div", { class: "body" },
      h("div", { class: "by" },
        h("a", { href: `#/u/${tweet.author.username}`, class: "name" }, h("bdi", {}, tweet.author.display_name)),
        h("span", { class: "handle" }, `@${tweet.author.username}`),
        h("a", { href: `#/t/${tweet.id}`, class: "when" }, ago(tweet.created_at))),
      tweet.reply_to && !big ? h("a", { class: "replying", href: `#/t/${tweet.reply_to}` }, "In reply to a tweet") : null,
      h("p", { class: "text", dir: "auto" }, richText(tweet.text)),
      h("div", { class: "acts" },
        h("a", { class: "act reply", href: `#/t/${tweet.id}`, "aria-label": "Reply" }, icon("reply")),
        toggle(tweet, { action: "retweet", flag: "retweeted", count: "retweet_count", name: "loop", label: "Retweet", active: "Undo retweet" }),
        toggle(tweet, { action: "like", flag: "liked", count: "like_count", name: "heart", label: "Like", active: "Unlike" }),
        tweet.author.id === session.id ? confirmButton(icon("trash"), "Delete?", async () => {
          await del(`/v1/tweets/${tweet.id}`);
          toast("Tweet deleted.");
          onDelete ? onDelete() : card.remove();
        }, { class: "act trash", "aria-label": "Delete tweet" }) : null)));
  return card;
}

/** A tweet just returned by tweet-service, in the shape of a BFF card. */
const fresh = (t) => ({ id: t.id, text: t.text, created_at: t.created_at, reply_to: t.reply_to, author: me(),
                        like_count: 0, retweet_count: 0, liked: false, retweeted: false });

function composer({ placeholder, button, replyTo = null, onPosted }) {
  const count = h("span", { class: "count" });
  const btn = h("button", { class: "primary" }, button);
  const box = h("textarea", { rows: 2, dir: "auto", placeholder, "aria-label": placeholder });
  const draw = () => {
    const left = MAX - length(box.value.trim());
    count.textContent = left < 60 ? left : "";
    count.classList.toggle("over", left < 0);
    btn.disabled = left < 0 || left === MAX;
    box.style.height = "auto";
    box.style.height = `${box.scrollHeight}px`;
  };
  box.addEventListener("input", draw);
  const form = h("form", { class: "composer", onsubmit: async (e) => {
    e.preventDefault();
    if (btn.disabled) return;
    btn.disabled = true;
    try {
      const t = await post("/v1/tweets", { text: box.value.trim(), reply_to: replyTo });
      box.value = "";
      onPosted(fresh(t));
    } catch (err) { toast(err.message); }
    draw();
  } }, avatar(me()), h("div", { class: "body" }, box, h("div", { class: "row" }, count, btn)));
  box.addEventListener("keydown", (e) => { if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) form.requestSubmit(); });
  queueMicrotask(draw);
  return form;
}

// ------------------------------------------------------------------ people
function followButton(user, following, onChange) {
  const btn = h("button", { type: "button" });
  const draw = () => {
    btn.textContent = following ? "Following" : "Follow";
    btn.className = following ? "" : "primary";
    btn.setAttribute("aria-label", `${following ? "Unfollow" : "Follow"} @${user.username}`);
  };
  btn.addEventListener("click", busy(async () => {
    await api(following ? "DELETE" : "POST", `/v1/users/${user.id}/follow`);
    following = !following;
    draw();
    onChange?.(following);
    window.dispatchEvent(new Event("follows-changed"));
  }));
  draw();
  return btn;
}

const personRow = (user, button) => h("div", { class: "person" }, avatar(user, "small"),
  h("a", { href: `#/u/${user.username}` }, h("bdi", { class: "name" }, user.display_name), h("span", { class: "handle" }, `@${user.username}`)),
  button);

export async function suggestions() {
  const users = await get("/v1/bff/suggestions?limit=4");
  return users.map((u) => personRow(u, followButton(u, false)));
}

export async function trends() {
  return (await get("/v1/trends?limit=6")).map((t) => h("a", { class: "trend", href: `#/explore?q=${encodeURIComponent(t.hashtag)}` },
    h("bdi", {}, t.hashtag), h("span", {}, t.tweets === 1 ? "1 tweet" : `${t.tweets} tweets`)));
}

// ------------------------------------------------------------------ screens
export async function homeScreen(root, { alive }) {
  const list = h("div", { class: "feed" });
  const pill = h("button", { type: "button", class: "pill", hidden: true });
  const more = h("button", { type: "button", class: "more", hidden: true }, "Load older tweets");
  const shown = new Set();
  let next = null;
  const none = empty("Your timeline is empty", "Follow people to see their tweets here, or write the first one yourself.",
    h("a", { class: "button", href: "#/explore" }, "Find people"));

  const add = (tweets, where) => {
    const unseen = tweets.filter((t) => !shown.has(t.id));
    unseen.forEach((t) => shown.add(t.id));
    const cards = unseen.map((t) => tweetCard(t));
    where === "top" ? list.prepend(...cards) : list.append(...cards);
    none.remove();
    if (!shown.size) list.after(none);
  };
  root.append(heading("Home"),
    composer({ placeholder: "What is happening?", button: "Tweet", onPosted: (t) => add([t], "top") }), pill, list, more);

  const page = await get("/v1/bff/home");
  add(page.tweets, "end");
  next = page.next;
  more.hidden = !next;
  more.addEventListener("click", busy(async () => {
    const older = await get(`/v1/bff/home?before=${encodeURIComponent(next)}`);
    add(older.tweets, "end");
    next = older.next;
    more.hidden = !next;
  }));

  // Following someone copies their tweets into this timeline (an event, so give it a moment).
  const refresh = async () => {
    if (!alive()) return window.removeEventListener("follows-changed", refresh);
    await new Promise((r) => setTimeout(r, 600));
    const now = await get("/v1/bff/home").catch(() => null);
    if (!now || !alive()) return;
    shown.clear();
    list.replaceChildren();
    add(now.tweets, "end");
    next = now.next;
    more.hidden = !next;
  };
  window.addEventListener("follows-changed", refresh);

  let waiting = [];
  pill.addEventListener("click", () => { add(waiting, "top"); pill.hidden = true; });
  const poll = setInterval(async () => {
    if (!alive()) return clearInterval(poll);
    if (document.hidden) return;
    const latest = await get("/v1/bff/home").catch(() => null);
    if (!latest) return;
    waiting = latest.tweets.filter((t) => !shown.has(t.id) && (!page.tweets[0] || date(t.created_at) > date(page.tweets[0].created_at)));
    pill.hidden = !waiting.length;
    pill.textContent = waiting.length === 1 ? "Show 1 new tweet" : `Show ${waiting.length} new tweets`;
  }, 15000);
}

export async function tweetScreen(root, { arg }) {
  const { parent, tweet, replies } = await get(`/v1/bff/threads/${encodeURIComponent(arg)}`);
  const list = h("div", { class: "feed" }, replies.map((t) => tweetCard(t)));
  root.append(heading("Tweet"), h("div", { class: "feed" }, parent ? tweetCard(parent) : null,
    tweetCard(tweet, { big: true, onDelete: () => { location.hash = "#/"; } })),
    composer({ placeholder: `Reply to @${tweet.author.username}`, button: "Reply", replyTo: tweet.id,
               onPosted: (t) => list.append(tweetCard(t)) }), list);
}

export async function exploreScreen(root, { query }) {
  const q = query.get("q") ?? "";
  const input = h("input", { type: "search", name: "q", value: q, dir: "auto", placeholder: "Search tweets and people", "aria-label": "Search tweets and people" });
  root.append(heading("Explore"), h("form", { class: "search", role: "search", onsubmit: (e) => {
    e.preventDefault();
    location.hash = input.value.trim() ? `#/explore?q=${encodeURIComponent(input.value.trim())}` : "#/explore";
  } }, input, h("button", { class: "primary" }, "Search")));
  if (!q) {
    const [topics, people] = await Promise.all([trends(), get("/v1/bff/suggestions?limit=12")]);
    root.append(h("section", { class: "block" }, h("h2", {}, "Trending"), topics.length ? topics : h("p", { class: "muted" }, "No hashtags in the last 24 hours.")),
      h("section", { class: "block" }, h("h2", {}, "New people"), people.length ? people.map((u) => personRow(u, followButton(u, false))) : h("p", { class: "muted" }, "You follow everyone here.")));
    return;
  }
  const found = await get(`/v1/bff/search?q=${encodeURIComponent(q)}`);
  if (!found.people.length && !found.tweets.length) root.append(empty("Nothing found", `No tweets or people match “${q}”.`));
  if (found.people.length) root.append(h("section", { class: "block" }, h("h2", {}, "People"), found.people.map((u) => personRow(u))));
  if (found.tweets.length) root.append(h("h2", { class: "section" }, "Tweets"), h("div", { class: "feed" }, found.tweets.map((t) => tweetCard(t))));
}

const noteIcon = { like: "heart", retweet: "loop", follow: "user", mention: "reply" };

function noteRow(n) {
  const who = n.kind === "follow" && /^@(\w+)/.exec(n.message)?.[1];
  const href = n.tweet_id ? `#/t/${n.tweet_id}` : who ? `#/u/${who}` : null;
  return h(href ? "a" : "div", { class: `note ${n.kind}${n.read ? "" : " unread"}`, href }, icon(noteIcon[n.kind] ?? "bell"),
    h("span", { dir: "auto" }, n.message), ago(n.created_at));
}

export async function notificationsScreen(root, { alive, notes }) {
  const list = h("div", { class: "feed" });
  root.append(heading("Notifications", "New ones appear here live."), list);
  const items = await get("/v1/notifications");
  list.append(...items.map(noteRow));
  if (!items.length) list.append(empty("Nothing yet", "Likes, retweets, mentions and new followers show up here."));
  const clear = async () => { await post("/v1/notifications/read-all"); notes.reset(); };
  await clear();
  notes.onItem = (n) => {
    if (!alive()) return;
    list.querySelector(".empty")?.remove();
    list.prepend(noteRow(n));
    clear().catch(() => {});
  };
}

export async function profileScreen(root, { arg, reload }) {
  const { user, is_me, is_following, tweets } = await get(`/v1/bff/profiles/${encodeURIComponent(arg)}`);
  const followers = h("b", {}, user.followers_count);
  root.append(heading("Profile"), h("section", { class: "profile" }, avatar(user, "large"),
    is_me ? h("button", { type: "button", onclick: () => editProfile(user, reload) }, "Edit profile")
      : followButton(user, is_following, (on) => { followers.textContent = user.followers_count += on ? 1 : -1; }),
    h("h2", {}, h("bdi", {}, user.display_name)), h("p", { class: "handle" }, `@${user.username}`),
    user.bio ? h("p", { class: "text", dir: "auto" }, richText(user.bio)) : null,
    h("p", { class: "stats" }, h("span", {}, h("b", {}, user.following_count), " following"), h("span", {}, followers, " followers"),
      h("span", {}, `Joined ${date(user.created_at).toLocaleDateString(undefined, { month: "long", year: "numeric" })}`))),
  tweets.length ? h("div", { class: "feed" }, tweets.map((t) => tweetCard(t)))
    : empty("No tweets yet", is_me ? "Your tweets will be listed here." : `@${user.username} has not tweeted.`));
}

function editProfile(user, reload) {
  const name = h("input", { name: "name", value: user.display_name, maxlength: 64, required: true, dir: "auto" });
  const bio = h("textarea", { name: "bio", maxlength: 280, rows: 3, dir: "auto", value: user.bio });
  const dialog = h("dialog", { "aria-label": "Edit profile", onclose: () => dialog.remove() }, h("form", { onsubmit: busy(async () => {
    const saved = await api("PATCH", "/v1/users/me", { display_name: name.value.trim(), bio: bio.value.trim() });
    session.set({ ...session.data, display_name: saved.display_name });
    dialog.close();
    reload();
  }) }, h("h2", {}, "Edit profile"), h("label", {}, "Name", name), h("label", {}, "Bio", bio),
  h("div", { class: "row" }, confirmButton("Delete account", "Delete for good?", async () => {
    await del("/v1/users/me");
    dialog.close();
    session.set(null);
    toast("Account deleted. Each service is removing its part of your data.");
    window.dispatchEvent(new Event("signed-out"));
  }, { class: "danger" }), h("span", { class: "grow" }), h("button", { type: "button", onclick: () => dialog.close() }, "Cancel"),
  h("button", { class: "primary" }, "Save"))));
  document.body.append(dialog);
  dialog.showModal();
}
