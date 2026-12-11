"""Record a narrated video of the web app: ./run.sh video

Expects a fresh, empty copy of the app (run.sh starts one). It drives headless Chrome with a new
profile, adds a caption bar and a pointer, and saves the screen recording as a .webm file.

    GATEWAY=http://localhost:18000 CHAOS_URL=http://localhost:18004 python scripts/record_video.py out.webm
"""

import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

import httpx
from playwright.sync_api import sync_playwright

B = os.getenv("GATEWAY", "http://localhost:8000")
CHAOS = os.getenv("CHAOS_URL", "http://localhost:8004") + "/internal/chaos"  # timeline-service
TARGET = Path(sys.argv[1] if len(sys.argv) > 1 else "demo-video.webm").resolve()
OUT = tempfile.mkdtemp()
api = httpx.Client(base_url=B, timeout=20)
for _ in range(80):
    try:
        if api.get("/health/ready").status_code == 200:
            break
    except httpx.HTTPError:
        pass
    time.sleep(0.25)
time.sleep(1.5)

PW = "demo-pass-1"


def user(name, display):
    api.post(
        "/api/v1/register",
        json={"username": name, "email": f"{name}@example.com", "password": PW, "display_name": display},
    )
    t = api.post("/api/v1/auth/login", json={"username": name, "password": PW}).json()
    return {"authorization": "Bearer " + t["access_token"]}


mariam = user("mariam", "Mariam Adel")
omar = user("omar_k", "Omar Khaled")
for h, text in [
    (mariam, "Reading about sagas today. Undoing work in the right order is harder than doing it. #sose"),
    (omar, "Event sourcing means never having to ask who deleted that. #sose #eventsourcing"),
    (mariam, "gRPC between services, REST for people. @omar_k agrees. #sose #grpc"),
    (omar, "النهارده خلصنا مشروع الـ microservices 🎉 #sose"),
]:
    api.post("/api/v1/tweets", headers=h, json={"text": text})
time.sleep(1)

CAPTION = """(t) => { let c = document.getElementById('demo-cap');
  if (!c) { c = document.createElement('div'); c.id = 'demo-cap'; document.body.appendChild(c);
    const s = c.style; for (const [k, v] of Object.entries({
      position:'fixed', left:'0', right:'0', top:'0', height:'52px', display:'flex',
      'align-items':'center', 'justify-content':'center', background:'#0a6b4e', color:'#fff',
      'font':'600 21px system-ui, sans-serif',
      'z-index':'99999', 'pointer-events':'none', 'box-shadow':'0 2px 10px rgba(0,0,0,.25)'})) s.setProperty(k, v);
    document.body.style.setProperty('padding-top', '52px'); }
  c.textContent = t; }"""
POINTER = """([x, y]) => { let d = document.getElementById('demo-ptr');
  if (!d) { d = document.createElement('div'); d.id = 'demo-ptr'; document.body.appendChild(d);
    const s = d.style; for (const [k, v] of Object.entries({
      position:'fixed', width:'26px', height:'26px', 'border-radius':'50%',
      background:'rgba(255,213,74,.85)', border:'3px solid #17211c', 'z-index':'100000', 'pointer-events':'none',
      left:'640px', top:'400px', transition:'left .55s ease, top .55s ease, transform .15s'})) s.setProperty(k, v); }
  d.style.setProperty('left', (x - 13) + 'px'); d.style.setProperty('top', (y - 13) + 'px'); }"""
TAP = """() => { const d = document.getElementById('demo-ptr'); d.style.setProperty('transform', 'scale(.7)');
  setTimeout(() => d.style.setProperty('transform', 'none'), 160); }"""

with sync_playwright() as p:
    try:
        browser = p.chromium.launch(channel="chrome", headless=True)
    except Exception:  # no Google Chrome: use Playwright's own Chromium
        browser = p.chromium.launch(headless=True)
    ctx = browser.new_context(
        viewport={"width": 1280, "height": 720},
        record_video_dir=OUT,
        record_video_size={"width": 1280, "height": 720},
        color_scheme="light",
    )
    page = ctx.new_page()
    wait = page.wait_for_timeout

    def say(text, ms=1800):
        page.evaluate(CAPTION, text)
        wait(ms)

    def point(loc):
        loc.scroll_into_view_if_needed()
        b = loc.bounding_box()
        page.evaluate(POINTER, [b["x"] + b["width"] / 2, b["y"] + b["height"] / 2])
        wait(700)

    def click(loc, after=600):
        point(loc)
        page.evaluate(TAP)
        loc.click()
        wait(after)

    def typein(loc, text):
        click(loc, 200)
        loc.press_sequentially(text, delay=45)
        wait(300)

    def go(hash_):
        click(page.locator(f'nav a[href="{hash_}"]'), 1500)

    page.goto(B)
    wait(800)
    say("A Twitter clone made of 13 services. Let's sign up.", 2200)
    click(page.get_by_role("button", name="Create an account"))
    typein(page.locator("input[name=username]"), "salma")
    typein(page.locator("input[name=display_name]"), "Salma")
    typein(page.locator("input[name=email]"), "salma@example.com")
    typein(page.locator("input[name=password]"), "demo-pass-1")
    say("Sign-up runs a BPMN process across 4 services", 900)
    click(page.get_by_role("button", name="Create account"), 2200)
    say("Signed in. Follow people from “Who to follow”", 1200)
    click(page.get_by_role("button", name="Follow @mariam"), 500)
    click(page.get_by_role("button", name="Follow @omar_k"), 2200)
    say("Their tweets arrive through Kafka events. Arabic works too.", 2600)
    say("Post a tweet", 600)
    typein(page.get_by_placeholder("What is happening?"), "Live demo for my #sose presentation! Hi @mariam")
    click(page.locator(".composer .primary").first, 1600)
    say("Like and retweet: stored as events (event sourcing)", 600)
    card = page.locator(".tweet", has_text="gRPC between services")
    click(card.locator(".act.heart"))
    click(card.locator(".act.loop"), 1200)
    say("“Under the hood” lists every request and the service that answered", 3200)

    say("Meanwhile, Omar likes Salma's tweet and mentions her…", 1200)
    salma_tweet = api.get("/api/v1/bff/profiles/salma", headers=omar).json()["tweets"][0]["id"]
    api.post(f"/api/v1/tweets/{salma_tweet}/like", headers=omar)
    wait(1800)
    api.post(
        "/api/v1/tweets",
        headers=omar,
        json={"text": "@salma great demo, good luck with the presentation!", "reply_to": salma_tweet},
    )
    say("…and the notifications arrive live, with no refresh (SSE)", 3000)
    go("#/notifications")
    wait(1500)

    say("Search by hashtag or name", 400)
    go("#/explore")
    typein(page.get_by_placeholder("Search tweets and people"), "sose")
    click(page.get_by_role("button", name="Search"), 2400)

    say("Now break the timeline service on purpose, and sign up ‘unlucky’…", 1200)
    httpx.put(CHAOS, json={"error_rate": 1.0})
    api.post("/api/v1/register", json={"username": "unlucky", "email": "unlucky@example.com", "password": PW})
    httpx.put(CHAOS, json={"error_rate": 0})
    go("#/process")
    say("The Process page draws the BPMN model the engine runs", 2400)
    click(page.locator(".instance", has_text="@unlucky"), 1400)
    say("Step 3 failed, so steps 2 and 1 were undone, newest first", 2600)
    page.mouse.wheel(0, 420)
    wait(2400)

    go("#/soa")
    say("Classic SOA: the same question over SOAP, REST and GraphQL", 900)
    click(page.get_by_role("button", name="Run all three"), 2600)
    page.mouse.wheel(0, 300)
    wait(2200)
    say("Send a real SOAP message through the service bus (ESB)", 600)
    click(page.get_by_role("button", name="Send message"), 1600)
    page.locator("text=What the bus did").scroll_into_view_if_needed()
    wait(800)
    say("The bus validated, routed, called the service and converted JSON to XML", 3400)

    go("#/")
    say("github.com/nour-awad/twitter · ./run.sh", 3000)
    video = page.video
    ctx.close()
    browser.close()
    shutil.move(video.path(), TARGET)
    shutil.rmtree(OUT, ignore_errors=True)
print("saved", TARGET)
