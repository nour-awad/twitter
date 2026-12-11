// The "how it works" screens: the BPMN process monitor and the SOAP / service bus page.

import { get, send, session } from "./api.js";
import { ago, busy, empty, h, heading, s } from "./ui.js";

// ------------------------------------------------------------------ BPMN processes
const STATUS = {
  COMPLETED: ["Completed", "ok"], COMPENSATED: ["Rejected", "undone"], FAILED: ["Needs attention", "failed"],
  RUNNING: ["Running", "running"], COMPENSATING: ["Rolling back", "running"],
};
const badge = (status) => h("span", { class: `badge ${STATUS[status][1]}` }, STATUS[status][0]);

function wrap(text, width) {
  const lines = [""];
  for (const word of text.split(" ")) {
    if (lines.at(-1) && `${lines.at(-1)} ${word}`.length > width) lines.push(word);
    else lines[lines.length - 1] = `${lines.at(-1)} ${word}`.trim();
  }
  return lines;
}

const label = (text, x, y, width, cls) => s("text", { x, y, class: cls, "text-anchor": "middle" },
  wrap(text, width).map((line, i) => s("tspan", { x, dy: i ? 14 : 0 }, line)));

/** What happened to each element of the model in one instance: node id -> ok | failed | undone. */
function trace(model, saga) {
  const state = { start: "ok" };
  if (!saga) return {};
  for (const step of saga.steps) {
    const node = model.nodes.find((n) => n.id === step.step);
    if (step.phase === "execute") state[step.step] = step.status;
    else {
      state[node.undo] = step.status;
      if (step.status === "ok") state[step.step] = "undone";
    }
  }
  for (const n of model.nodes) if (n.trigger === "error" && n.attached_to && state[n.attached_to] === "failed") state[n.id] = "failed";
  if (saga.status === "COMPLETED") state.registered = "ok";
  if (saga.status === "COMPENSATED") state.undo = state.rejected = "undone";
  return state;
}

function diagram(model, saga) {
  const state = trace(model, saga);
  const line = (e) => s("path", { class: `flow ${e.type}`, d: `M${e.points.map((p) => p.join(" ")).join("L")}`,
    "marker-end": e.type === "sequenceFlow" ? "url(#arrow)" : null });
  const shape = (n) => {
    const { x, y, width, height, label: at } = n.bounds;
    const cx = x + width / 2, cy = y + height / 2, cls = `node ${n.type} ${state[n.id] ?? ""}`;
    if (n.type === "serviceTask") {
      const lines = wrap(n.name, 14);
      return s("g", { class: cls }, s("title", {}, `${n.call.method} ${n.call.path}`), s("rect", { x, y, width, height, rx: 10 }),
        label(n.name, cx, cy - lines.length * 7 + 5, 14, "title"), s("text", { x: cx, y: cy + lines.length * 7 + 5, class: "service", "text-anchor": "middle" }, `${n.call.service}-service`));
    }
    return s("g", { class: cls }, s("circle", { cx, cy, r: 18 }),
      n.type === "boundaryEvent" || n.type === "intermediateThrowEvent" ? s("circle", { cx, cy, r: 14, class: "inner" }) : null,
      n.trigger === "error" ? s("path", { class: "mark", d: `M${cx - 7} ${cy + 7}l4-13 5 8 5-10-4 14-5-8z` }) : null,
      n.trigger === "compensate" ? s("path", { class: "mark", d: `M${cx} ${cy - 6}v12l-8-6zM${cx + 8} ${cy - 6}v12l-8-6z` }) : null,
      n.name ? label(n.name, at ? at.x + at.width / 2 : cx, at ? at.y + 11 : cy + 34, 14, "caption") : null);
  };
  const boundary = (n) => n.type === "boundaryEvent";
  return s("svg", { viewBox: "20 20 970 385", class: "bpmn", role: "img", "aria-label": `BPMN diagram: ${model.name}` },
    s("defs", {}, s("marker", { id: "arrow", viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto" },
      s("path", { d: "M0 0 10 5 0 10z" }))),
    model.edges.map(line), model.nodes.filter((n) => !boundary(n)).map(shape), model.nodes.filter(boundary).map(shape));
}

function stepList(model, saga) {
  const name = (id) => model.nodes.find((n) => n.id === id)?.name ?? id;
  return h("ol", { class: "steps" }, saga.steps.map((st) => {
    const undo = st.phase === "compensate";
    const title = undo ? name(model.nodes.find((n) => n.id === st.step).undo) : name(st.step);
    return h("li", { class: st.status === "failed" ? "failed" : undo ? "undone" : "ok" }, h("b", {}, title),
      h("span", {}, st.status === "failed" ? "failed" : undo ? "undone" : "done"), st.detail ? h("p", {}, st.detail) : null);
  }));
}

export async function processScreen(root, { arg }) {
  const [model, stats, sagas] = await Promise.all([get("/v1/processes/registration"), get("/v1/processes"), get("/v1/sagas?limit=20")]);
  const picture = h("div", { class: "scroll" });
  const detail = h("section", { class: "block" });
  const counts = stats.find((p) => p.id === model.id).instances;
  const rows = sagas.map((saga) => {
    const row = h("button", { type: "button", class: "instance" }, h("b", {}, `@${saga.context.username}`), badge(saga.status), ago(saga.created_at));
    row.addEventListener("click", () => select(saga, row));
    return row;
  });
  const select = (saga, row) => {
    rows.forEach((r) => r.setAttribute("aria-pressed", r === row));
    picture.replaceChildren(diagram(model, saga));
    detail.replaceChildren(h("h2", {}, `Steps for @${saga.context.username}`), stepList(model, saga));
  };
  root.append(heading("Sign-up process", "Every sign-up runs this BPMN 2.0 model. If a step fails, the finished steps are undone, newest first."),
    h("div", { class: "toolbar" }, h("span", {}, Object.entries(counts).map(([st, n]) => h("span", { class: "tally" }, badge(st), ` ${n}`))),
      h("a", { class: "button", href: "/api/v1/processes/registration/bpmn", download: "registration.bpmn" }, "Download BPMN file")),
    picture, h("div", { class: "split" }, h("section", { class: "block" }, h("h2", {}, "Latest sign-ups"), rows), detail));
  const first = Math.max(0, sagas.findIndex((x) => x.saga_id === arg));
  if (sagas.length) select(sagas[first], rows[first]);
  else { picture.append(diagram(model)); detail.append(empty("No sign-ups yet", "Create an account to see an instance here.")); }
}

// ------------------------------------------------------------------ classic SOA
const esc = (text) => text.replace(/[<>&]/g, (c) => ({ "<": "&lt;", ">": "&gt;", "&": "&amp;" })[c]);
const WSSE = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd";

function envelope(operation, fields, login) {
  const body = Object.entries(fields).map(([k, v]) => `      <tw:${k}>${esc(v)}</tw:${k}>`).join("\n");
  const header = login ? `
  <soap:Header>
    <wsse:Security xmlns:wsse="${WSSE}">
      <wsse:UsernameToken>
        <wsse:Username>${esc(login)}</wsse:Username>
        <wsse:Password>your-password</wsse:Password>
      </wsse:UsernameToken>
    </wsse:Security>
  </soap:Header>` : "";
  return `<soap:Envelope xmlns:soap="http://www.w3.org/2003/05/soap-envelope"
               xmlns:tw="urn:twitter:soa:v1">${header}
  <soap:Body>
    <tw:${operation}>
${body}
    </tw:${operation}>
  </soap:Body>
</soap:Envelope>`;
}

function prettyXml(xml) {
  const doc = new DOMParser().parseFromString(xml, "application/xml");
  if (doc.querySelector("parsererror")) return xml;
  const print = (el, pad) => {
    const attrs = [...el.attributes].map((a) => `\n${pad}    ${a.name}="${esc(a.value)}"`).join("");
    if (!el.children.length) return `${pad}<${el.nodeName}${attrs}>${esc(el.textContent)}</${el.nodeName}>`;
    return `${pad}<${el.nodeName}${attrs}>\n${[...el.children].map((c) => print(c, `${pad}  `)).join("\n")}\n${pad}</${el.nodeName}>`;
  };
  return print(doc.documentElement, "");
}

const bytes = (text) => new TextEncoder().encode(text).length;

async function timed(path, body, type) {
  const started = performance.now();
  const res = await send(body ? "POST" : "GET", path, body ? { body, headers: { "content-type": type } } : {});
  const text = await res.text();
  const graphqlError = path === "/graphql" && JSON.parse(text).errors; // GraphQL reports errors with status 200
  return { ok: res.ok && !graphqlError, text, ms: Math.round(performance.now() - started), sent: bytes(body ?? ""), received: bytes(text), id: res.headers.get("x-esb-message-id") };
}

const soap = (xml) => timed("/soap/TwitterService", xml, "application/soap+xml; charset=utf-8");

async function busSteps(id) {
  const record = await get(`/v1/esb/messages/${id}`);
  return h("ol", { class: "steps" }, record.steps.map((st) => h("li", { class: `${st.ok ? "ok" : "failed"} ${st.kind}` },
    h("b", {}, st.kind), h("span", {}, st.detail), h("small", {}, `${st.ms} ms`))));
}

function comparison(tweetId) {
  const query = `query {
  tweet(id: "${tweetId}") {
    id text createdAt
    author { id username displayName bio followersCount followingCount }
    engagement { likeCount retweetCount }
  }
}`;
  const json = (text) => JSON.stringify(JSON.parse(text), null, 2);
  const ways = [
    { name: "SOAP through the bus", where: "The bus calls three services, one after the other, and converts JSON to XML.",
      request: envelope("GetTweetDetails", { tweetId }), run() { return soap(this.request); }, show: prettyXml },
    { name: "REST (BFF)", where: "The gateway gets the tweet, then everything else in parallel.",
      request: `GET /api/v1/bff/tweets/${tweetId}`, run: () => timed(`/api/v1/bff/tweets/${tweetId}`), show: json },
    { name: "GraphQL", where: "The client picks the fields. The gateway fetches only those.",
      request: query, run: () => timed("/graphql", JSON.stringify({ query }), "application/json"), show: json },
  ];
  const out = h("div", {});
  return [h("p", {}, "Fetch one tweet with its author and counts in three ways."),
    h("button", { type: "button", class: "primary", onclick: busy(async () => {
      const results = [];
      for (const way of ways) results.push({ ...way, ...(await way.run()) });
      out.replaceChildren(h("div", { class: "scroll" }, h("table", {}, h("thead", {}, h("tr", {}, ["Style", "Sent", "Received", "Time"].map((t) => h("th", { scope: "col" }, t)))),
        h("tbody", {}, results.map((r) => h("tr", {}, h("th", { scope: "row" }, r.name, h("small", {}, r.where)),
          h("td", {}, `${r.sent} B`), h("td", {}, `${r.received} B`), h("td", {}, r.ok ? `${r.ms} ms` : "Failed")))))),
      h("p", { class: "muted" }, "Sizes are message bodies. Times are from a single run, so they vary."),
      ...results.map((r) => h("details", {}, h("summary", {}, `${r.name}: messages`), h("pre", { tabindex: 0 }, r.request), h("pre", { tabindex: 0 }, r.ok ? r.show(r.text) : r.text))));
    }) }, "Run all three"), out];
}

export async function soaScreen(root) {
  const [registry, home] = await Promise.all([get("/v1/esb/registry"), get("/v1/bff/home?limit=1")]);
  const tweetId = home.tweets[0]?.id;
  const samples = {
    GetUserProfile: () => envelope("GetUserProfile", { username: session.username }),
    GetTweetDetails: () => envelope("GetTweetDetails", { tweetId: tweetId ?? "paste-a-tweet-id" }),
    PostTweet: () => envelope("PostTweet", { text: "Hello from SOAP #soa" }, session.username),
    RegisterUser: () => envelope("RegisterUser", { username: "soap_user", email: "soap@example.com", password: "choose-a-password" }),
  };
  const about = h("p", { class: "muted" });
  const box = h("textarea", { class: "code", rows: 14, spellcheck: "false", "aria-label": "SOAP message" });
  const pick = h("select", { "aria-label": "Operation", onchange: () => fill() }, registry.operations.map((op) => h("option", {}, op.name)));
  const fill = () => {
    box.value = samples[pick.value]();
    about.textContent = registry.operations.find((op) => op.name === pick.value).description
      + (pick.value === "PostTweet" ? " Replace your-password before sending." : "");
  };
  const out = h("div", { "aria-live": "polite" });
  pick.value = "GetUserProfile";
  fill();
  root.append(heading("Classic SOA", "The same services, reached the 2005 way: a SOAP message, a WSDL contract and an Enterprise Service Bus."),
    h("section", { class: "block" }, h("h2", {}, "One question, three styles"),
      tweetId ? comparison(tweetId) : h("p", { class: "muted" }, "Write a tweet first, then come back to compare.")),
    h("section", { class: "block" }, h("h2", {}, "Send a SOAP message"), h("div", { class: "toolbar" }, pick, h("a", { class: "button", href: "/soap/TwitterService?wsdl", target: "_blank" }, "Open WSDL")),
      about, box, h("button", { type: "button", class: "primary", onclick: busy(async () => {
        const r = await soap(box.value);
        out.replaceChildren(h("h3", {}, r.ok ? "Response" : "SOAP fault"), h("pre", { tabindex: 0 }, prettyXml(r.text)),
          r.id ? h("h3", {}, "What the bus did") : "", r.id ? await busSteps(r.id) : "");
      }) }, "Send message"), out));
}
