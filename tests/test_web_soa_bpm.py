"""The web app's API, the classic SOA facade (SOAP + ESB) and the BPMN process engine."""

from __future__ import annotations

import asyncio
import json
import re
import uuid
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape

import httpx
import pytest

import demo
from conftest import ROOT, port
from test_e2e import register

pytestmark = pytest.mark.asyncio(loop_scope="session")
PASSWORD = "s3cret-pass"  # what register() uses


# ================================================================= web app
async def test_web_app_is_served_with_all_its_files(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack) as c:
        page = await c.get("/")
        assert page.status_code == 200 and "text/html" in page.headers["content-type"]
        assert "default-src 'self'" in page.headers["content-security-policy"]
        todo, seen = re.findall(r'(?:src|href)="(/static/[^"]+)"', page.text), set()
        while todo:  # follow the ES module imports too
            path = todo.pop()
            if path in seen:
                continue
            seen.add(path)
            res = await c.get(path)
            assert res.status_code == 200, path
            if path.endswith(".js"):
                todo += [f"/static/js/{name}" for name in re.findall(r'from "\./([\w.]+)"', res.text)]
        assert {"/static/css/app.css", "/static/js/main.js", "/static/js/social.js", "/static/js/system.js"} <= seen


async def test_screens_join_tweets_authors_and_my_likes(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack) as c:
        author_id, author = await register(c)
        _, reader = await register(c)
        await c.post(f"/api/v1/users/{author_id}/follow", headers=reader)
        tweet = (await c.post("/api/v1/tweets", headers=author, json={"text": "screen test"})).json()
        reply = (await c.post("/api/v1/tweets", headers=author,
                              json={"text": "a reply", "reply_to": tweet["id"]})).json()

        async def like():  # type: ignore[no-untyped-def]
            return (await c.post(f"/api/v1/tweets/{tweet['id']}/like", headers=reader)).status_code == 200

        assert await demo.eventually(like)

        async def on_home():  # type: ignore[no-untyped-def]
            page = (await c.get("/api/v1/bff/home", headers=reader)).json()
            return next((t for t in page["tweets"] if t["id"] == tweet["id"]), None)

        card = await demo.eventually(on_home)
        assert (card["like_count"], card["liked"], card["retweeted"]) == (1, True, False)
        assert card["author"]["id"] == author_id

        profile = (await c.get(f"/api/v1/bff/profiles/{tweet['author_username']}", headers=reader)).json()
        assert profile["is_following"] and not profile["is_me"] and len(profile["tweets"]) == 2
        thread = (await c.get(f"/api/v1/bff/threads/{reply['id']}", headers=author)).json()
        assert thread["parent"]["id"] == tweet["id"] and not thread["parent"]["liked"]  # `liked` is per viewer
        assert (await c.get(f"/api/v1/bff/threads/{uuid.uuid4()}")).status_code == 404
        suggested = (await c.get("/api/v1/bff/suggestions?limit=20", headers=reader)).json()
        assert author_id not in {u["id"] for u in suggested}


async def test_graphql_returns_created_at(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack) as c:
        _, h = await register(c)
        tweet = (await c.post("/api/v1/tweets", headers=h, json={"text": "when?"})).json()
        r = (await c.post("/graphql", json={"query": f'{{ tweet(id: "{tweet["id"]}") {{ createdAt }} }}'})).json()
        assert "errors" not in r and r["data"]["tweet"]["createdAt"].startswith("20")


async def test_live_notifications_and_one_per_like(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack, timeout=10) as c:
        assert (await c.get("/api/v1/notifications/stream")).status_code == 401
        _, author = await register(c)
        _, fan = await register(c)
        tweet = (await c.post("/api/v1/tweets", headers=author, json={"text": "like me"})).json()
        url = f"/api/v1/tweets/{tweet['id']}/like"
        async with c.stream("GET", "/api/v1/notifications/stream", headers=author) as stream:
            lines = stream.aiter_lines()
            assert (await anext(lines)).startswith("retry")

            async def like():  # type: ignore[no-untyped-def]
                return (await c.post(url, headers=fan)).status_code == 200

            assert await demo.eventually(like)

            async def next_item() -> dict:
                async for line in lines:
                    if line.startswith("data: "):
                        return json.loads(line[6:])
                raise AssertionError("stream ended")

            assert (await asyncio.wait_for(next_item(), 5))["kind"] == "like"
        await c.delete(url, headers=fan)
        await c.post(url, headers=fan)
        await c.post(f"/api/v1/tweets/{tweet['id']}/retweet", headers=fan)  # arrives after the second like

        async def kinds():  # type: ignore[no-untyped-def]
            found = [n["kind"] for n in (await c.get("/api/v1/notifications", headers=author)).json()]
            return found if "retweet" in found else None

        assert (await demo.eventually(kinds)).count("like") == 1


# ================================================================= classic SOA
SOAP = "{http://www.w3.org/2003/05/soap-envelope}"
TW = "{urn:twitter:soa:v1}"
WSSE = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"


async def soap(c: httpx.AsyncClient, operation: str, login: tuple[str, str] | None = None,
               **fields: str) -> tuple[httpx.Response, ET.Element]:
    body = "".join(f"<{k}>{escape(v)}</{k}>" for k, v in fields.items())
    header = (f'<s:Header><Security xmlns="{WSSE}"><UsernameToken><Username>{login[0]}</Username>'
              f"<Password>{login[1]}</Password></UsernameToken></Security></s:Header>") if login else ""
    r = await c.post("/soap/TwitterService", headers={"content-type": "application/soap+xml"}, content=(
        f'<s:Envelope xmlns:s="{SOAP[1:-1]}">{header}<s:Body><{operation} xmlns="{TW[1:-1]}">{body}</{operation}>'
        "</s:Body></s:Envelope>").encode())
    return r, ET.fromstring(r.content).find(f"{SOAP}Body")[0]  # type: ignore[index, return-value]


async def test_soap_journey_through_the_bus(stack: str) -> None:
    name = "soap_" + uuid.uuid4().hex[:6]
    async with httpx.AsyncClient(base_url=stack) as c:
        r, reg = await soap(c, "RegisterUser", username=name, email=f"{name}@x.io", password=PASSWORD)
        assert r.status_code == 200 and "application/soap+xml" in r.headers["content-type"]
        # the bus started the same BPMN process that the web app uses
        saga = (await c.get(f"/api/v1/sagas/{reg.findtext(f'{TW}processId')}")).json()
        assert saga["status"] == "COMPLETED"

        text = 'SOAP & XML <works> "fine" مرحبا'
        r, posted = await soap(c, "PostTweet", login=(name, PASSWORD), text=text)
        assert r.status_code == 200, r.text
        r, details = await soap(c, "GetTweetDetails", tweetId=posted.findtext(f"{TW}tweetId"))
        assert details.findtext(f"{TW}text") == text
        assert details.findtext(f"{TW}author/{TW}username") == name
        assert details.findtext(f"{TW}createdAt").endswith("+00:00")

        trace = (await c.get(f"/api/v1/esb/messages/{r.headers['x-esb-message-id']}")).json()
        assert [s["detail"].split(":")[0] for s in trace["steps"] if s["kind"] == "invoke"] == [
            "tweet-service", "user-service", "engagement-service"]
        assert PASSWORD not in (await c.get("/api/v1/esb/messages")).text


async def test_soap_faults(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack) as c:
        async def fault(operation: str, **kw) -> str:  # type: ignore[no-untyped-def]
            r, el = await soap(c, operation, **kw)
            assert r.status_code == 400 and el.findtext(f"{SOAP}Code/{SOAP}Value") == "soap:Sender"
            return el.findtext(f"{SOAP}Reason/{SOAP}Text") or ""

        assert "expected element 'username'" in await fault("GetUserProfile")
        assert "not a valid Username" in await fault("GetUserProfile", username="../admin")
        assert "unexpected element 'extra'" in await fault("GetUserProfile", username="abc", extra="1")
        assert "not a valid TweetText" in await fault("PostTweet", text="x" * 281)
        assert "unknown operation" in await fault("DropDatabase")
        assert "requires a WS-Security" in await fault("PostTweet", text="hi")
        assert "invalid username or password" in await fault("PostTweet", login=("nobody", "wrong-pass"), text="hi")
        assert "user not found" in await fault("GetUserProfile", username="no_such_user")
        bomb = b'<!DOCTYPE x [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;">]><x>&b;</x>'
        r = await c.post("/soap/TwitterService", content=bomb)
        assert r.status_code == 400 and "DOCTYPE" in r.text


async def test_wsdl_names_the_public_address_and_every_flow(stack: str) -> None:
    from esb_service.main import CONTRACT, FLOWS

    assert set(CONTRACT.operations) == set(FLOWS)
    async with httpx.AsyncClient(base_url=stack) as c:
        wsdl = await c.get("/soap/TwitterService?wsdl")
        assert wsdl.status_code == 200
        address = ET.fromstring(wsdl.content).find(".//{http://schemas.xmlsoap.org/wsdl/soap12/}address")
        assert address.attrib["location"] == f"http://localhost:{stack.rsplit(':', 1)[1]}/soap/TwitterService"


# ================================================================= BPMN engine
MODEL = ROOT / "services/saga-orchestrator/saga_orchestrator/processes/registration.bpmn"


async def test_process_model_is_published(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack) as c:
        assert (await c.get("/api/v1/processes/registration/bpmn")).text == MODEL.read_text(encoding="utf-8")
        model = (await c.get("/api/v1/processes/registration")).json()
        assert all(n["bounds"] for n in model["nodes"]) and all(len(e["points"]) > 1 for e in model["edges"])
        assert (await c.get("/api/v1/processes/nope")).status_code == 404


async def test_the_bpmn_file_decides_what_runs(stack: str) -> None:
    """Edit only the model (timeline before profile) and the engine follows it."""
    import saga_orchestrator.main as so
    from saga_orchestrator.bpmn import parse

    xml = MODEL.read_text(encoding="utf-8")
    for flow, old, new in [("to_create_profile", 'targetRef="create_profile"', 'targetRef="init_timeline"'),
                           ("to_init_timeline", 'sourceRef="create_profile" targetRef="init_timeline"',
                            'sourceRef="init_timeline" targetRef="create_profile"'),
                           ("to_send_welcome", 'sourceRef="init_timeline"', 'sourceRef="create_profile"')]:
        line = next(x for x in xml.splitlines() if f'<bpmn:sequenceFlow id="{flow}"' in x)
        xml = xml.replace(line, line.replace(old, new))
    name = "bpmn_" + uuid.uuid4().hex[:6]
    saga_id, failure = await so.start_process(parse(xml), {
        "user_id": str(uuid.uuid4()), "username": name, "email": f"{name}@x.io", "password": PASSWORD,
        "display_name": name})
    assert failure is None
    saga = await so.describe(saga_id)
    assert [s["step"] for s in saga.steps] == ["create_credentials", "init_timeline", "create_profile", "send_welcome"]
    assert saga.context["email"] == f"{name[0]}***@x.io" and "password" not in saga.context


async def test_unsupported_models_are_rejected() -> None:
    from saga_orchestrator.bpmn import InvalidProcess, parse

    xml = MODEL.read_text(encoding="utf-8")
    with pytest.raises(InvalidProcess, match="exclusiveGateway"):
        parse(xml.replace("</bpmn:process>", '<bpmn:exclusiveGateway id="g" /></bpmn:process>'))
    with pytest.raises(InvalidProcess, match="loop"):
        parse(xml.replace('sourceRef="undo" targetRef="rejected"', 'sourceRef="undo" targetRef="create_credentials"'))


async def test_welcome_failure_does_not_undo_the_account(stack: str) -> None:
    async with httpx.AsyncClient(base_url=stack) as c:
        await c.put(f"{port(6)}/internal/chaos", json={"error_rate": 1.0})  # notification-service down
        try:
            name = "quiet_" + uuid.uuid4().hex[:6]
            r = await c.post("/api/v1/register", json={"username": name, "email": f"{name}@x.io", "password": PASSWORD})
        finally:
            await c.put(f"{port(6)}/internal/chaos", json={"error_rate": 0.0})
        assert r.status_code == 201
        saga = r.json()["saga"]
        assert saga["status"] == "COMPLETED"
        assert [s["status"] for s in saga["steps"] if s["step"] == "send_welcome"] == ["failed"] * 3


@pytest.mark.parametrize(("done", "status"), [
    (["create_credentials", "create_profile"], "COMPENSATED"),  # crashed half-way: roll back
    (["create_credentials", "create_profile", "init_timeline"], "COMPLETED"),  # only the welcome is left: finish
])
async def test_recovery_after_a_crash(stack: str, done: list[str], status: str) -> None:
    import saga_orchestrator.main as so

    process = so.PROCESSES["registration"]
    saga_id, name = str(uuid.uuid4()), "crash_" + uuid.uuid4().hex[:6]
    ctx = {"user_id": str(uuid.uuid4()), "username": name, "email": f"{name}@x.io", "display_name": name}
    async with so.Session() as s, s.begin():
        s.add(so.SagaInstance(id=saga_id, saga_type="registration", status="RUNNING", context=json.dumps(ctx)))
    for step in done:
        await so._run_task(saga_id, process.nodes[step], ctx | {"password": PASSWORD})
    await so.recover_incomplete_sagas()
    assert (await so.describe(saga_id)).status == status
    async with httpx.AsyncClient(base_url=stack) as c:
        login = await c.post("/api/v1/auth/login", json={"username": name, "password": PASSWORD})
        assert login.status_code == (200 if status == "COMPLETED" else 401)
