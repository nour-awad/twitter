"""esb-service: the same product the *classic SOA* way (Week 1).

Around 2005 clients did not call services. They sent a SOAP message to an
Enterprise Service Bus, and the bus did the rest:

  SOAP request -> validate (WSDL) -> authenticate (WS-Security) -> route by content
               -> transform -> call one or more services -> transform -> SOAP response

Everything goes through one component that knows every service, every data
format and the order of the calls. That is what made SOA reusable, and also
what made the ESB a bottleneck. Compare GetTweetDetails below with
api_gateway/bff.py and with the GraphQL query: same answer, very different
place for the logic.

The bus also works as a *strangler facade*: old SOAP clients keep working
while the system behind it is already made of microservices.
"""

from __future__ import annotations

import time
from collections import deque
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable
from uuid import uuid4

import httpx
from fastapi import HTTPException, Request
from fastapi.responses import Response

from esb_service.soap import CONTENT_TYPE, Contract, SoapFault, build_envelope, build_fault, parse_envelope
from twitter_common import config
from twitter_common.resilience import DependencyUnavailable, ResilientClient
from twitter_common.service import create_service_app

SERVICE = "esb-service"
MAX_MESSAGE_BYTES = 64 * 1024
PUBLIC_URL = config.env("PUBLIC_URL", "http://localhost:8000")
CONTRACT = Contract((Path(__file__).parent / "contracts" / "TwitterService.wsdl").read_text(encoding="utf-8"))

# The service registry: in classic SOA this was a UDDI directory that the bus looked services up in.
REGISTRY: dict[str, Callable[[], str]] = {
    "auth-service": config.AUTH_URL,
    "user-service": config.USER_URL,
    "tweet-service": config.TWEET_URL,
    "engagement-service": config.ENGAGEMENT_URL,
    "saga-orchestrator": config.SAGA_URL,
}
providers: dict[str, ResilientClient] = {}
message_log: deque[dict] = deque(maxlen=50)  # what happened to each message; never its content


@dataclass
class Exchange:
    """One message travelling through the bus, with a record of every mediation step."""

    fields: dict[str, str] = field(default_factory=dict)
    token: str | None = None
    steps: list[dict] = field(default_factory=list)

    @contextmanager
    def step(self, kind: str, detail: str):  # type: ignore[no-untyped-def]
        start = time.perf_counter()
        entry = {"kind": kind, "detail": detail, "ok": False}
        self.steps.append(entry)
        try:
            yield
            entry["ok"] = True
        finally:
            entry["ms"] = round((time.perf_counter() - start) * 1000, 1)

    async def call(self, provider: str, method: str, path: str, json: dict | None = None, **params: str) -> Any:
        """Invoke a provider. Its HTTP errors are translated to SOAP faults."""
        with self.step("invoke", f"{provider}: {method} {path}"):
            headers = {"authorization": f"Bearer {self.token}"} if self.token else {}
            try:
                resp = await providers[provider].request(method, path.format(**params), json=json, headers=headers)
            except (DependencyUnavailable, httpx.HTTPError) as exc:
                raise SoapFault("Receiver", f"{provider} is unavailable") from exc
            if resp.status_code >= 500:
                raise SoapFault("Receiver", f"{provider} failed ({resp.status_code})")
            if resp.status_code >= 400:
                raise SoapFault("Sender", str(resp.json().get("detail", "request rejected")))
            return resp.json()


# ======================================================== mediation flows
def utc(value: str) -> str:
    """Canonical timestamp: services may omit the zone, xs:dateTime clients need it."""
    parsed = datetime.fromisoformat(value)
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).isoformat()


def profile(u: dict) -> dict:
    """user-service JSON -> the bus's canonical UserProfile."""
    return {"userId": u["id"], "username": u["username"], "displayName": u["display_name"], "bio": u["bio"],
            "followers": u["followers_count"], "following": u["following_count"]}


async def register_user(x: Exchange) -> dict:
    f = x.fields
    r = await x.call("saga-orchestrator", "POST", "/v1/sagas/registration",
                     {"username": f["username"], "email": f["email"], "password": f["password"],
                      "display_name": f.get("displayName")})
    return {"userId": r["user_id"], "processId": r["saga"]["saga_id"]}


async def get_user_profile(x: Exchange) -> dict:
    return {"user": profile(await x.call("user-service", "GET", "/v1/users/by-username/{username}",
                                         username=x.fields["username"]))}


async def post_tweet(x: Exchange) -> dict:
    t = await x.call("tweet-service", "POST", "/v1/tweets", {"text": x.fields["text"]})
    return {"tweetId": t["id"], "text": t["text"]}


async def get_tweet_details(x: Exchange) -> dict:
    """Orchestration *inside the bus*: three services, one after the other, one answer."""
    tweet_id = x.fields["tweetId"]
    t = await x.call("tweet-service", "GET", "/v2/tweets/{tweet_id}", tweet_id=tweet_id)
    u = await x.call("user-service", "GET", "/v1/users/{user_id}", user_id=t["author"]["id"])
    e = await x.call("engagement-service", "GET", "/v1/tweets/{tweet_id}/engagement", tweet_id=tweet_id)
    return {"tweetId": t["id"], "text": t["text"], "createdAt": utc(t["created_at"]), "author": profile(u),
            "likes": e["like_count"], "retweets": e["retweet_count"]}


@dataclass(frozen=True)
class Flow:
    handler: Callable[[Exchange], Awaitable[dict]]
    login: bool = False


# Content-based routing: the name of the element in the SOAP Body selects the flow.
FLOWS = {
    "RegisterUser": Flow(register_user),
    "GetUserProfile": Flow(get_user_profile),
    "PostTweet": Flow(post_tweet, login=True),
    "GetTweetDetails": Flow(get_tweet_details),
}


async def mediate(raw: bytes, x: Exchange, record: dict) -> bytes:
    with x.step("validate", "SOAP envelope and WSDL schema"):
        if len(raw) > MAX_MESSAGE_BYTES:
            raise SoapFault("Sender", f"message is larger than {MAX_MESSAGE_BYTES} bytes")
        env = parse_envelope(raw)
        x.fields = CONTRACT.read(env.payload)
        record["operation"] = env.operation  # known to the contract from here on
    flow = FLOWS[env.operation]
    if flow.login:
        with x.step("authenticate", "WS-Security UsernameToken to JWT"):
            if not env.username or not env.password:
                raise SoapFault("Sender", f"{env.operation} requires a WS-Security UsernameToken")
            session = await x.call("auth-service", "POST", "/v1/auth/login",
                                   {"username": env.username, "password": env.password})
            x.token = session["access_token"]
    with x.step("route", f"{env.operation} flow"):
        result = await flow.handler(x)
    with x.step("transform", f"JSON to {env.operation}Response"):
        return build_envelope(CONTRACT.write(f"{env.operation}Response", result))


# ======================================================== service
@asynccontextmanager
async def lifespan(app):  # type: ignore[no-untyped-def]
    for name, url in REGISTRY.items():
        providers[name] = ResilientClient(name, url(), service=SERVICE, timeout=10.0)
    yield
    await app.state.runner.stop()
    for p in providers.values():
        await p.aclose()


app = create_service_app(
    name=SERVICE,
    title="ESB (classic SOA)",
    description="SOAP 1.2 + WSDL facade with a small Enterprise Service Bus in front of the microservices.",
    lifespan=lifespan,
)


@app.get("/soap/TwitterService", tags=["soap"], response_class=Response)
async def wsdl(request: Request) -> Response:
    """The service contract: GET /soap/TwitterService?wsdl"""
    if "wsdl" not in {k.lower() for k in request.query_params}:
        raise HTTPException(405, "send a SOAP 1.2 message with POST, or add ?wsdl to read the contract",
                            headers={"Allow": "POST"})
    return Response(CONTRACT.wsdl.replace("http://localhost:8000/soap/", f"{PUBLIC_URL}/soap/"),
                    media_type="text/xml; charset=utf-8")


@app.post("/soap/TwitterService", tags=["soap"], response_class=Response)
async def soap_endpoint(request: Request) -> Response:
    """One URL for every operation: the message, not the path, says what to do."""
    x = Exchange()
    record: dict = {"id": str(uuid4()), "at": datetime.now(timezone.utc).isoformat(), "operation": None,
                    "fault": None, "steps": x.steps}
    start = time.perf_counter()
    try:
        body, status_code = await mediate(await request.body(), x, record), 200
    except SoapFault as fault:
        body, status_code = build_fault(fault), fault.http_status
        record["fault"] = {"code": fault.code, "reason": fault.reason}
    record["ms"] = round((time.perf_counter() - start) * 1000, 1)
    message_log.appendleft(record)
    return Response(body, status_code=status_code, media_type=CONTENT_TYPE, headers={"x-esb-message-id": record["id"]})


@app.get("/v1/esb/registry", tags=["esb"])
async def registry() -> dict:
    """What the bus knows: the providers behind it and the operations it offers."""
    return {"wsdl": f"{PUBLIC_URL}/soap/TwitterService?wsdl", "providers": sorted(REGISTRY),
            "operations": [{"name": name, "description": CONTRACT.operations[name], "login": flow.login}
                           for name, flow in FLOWS.items()]}


@app.get("/v1/esb/messages", tags=["esb"])
async def messages() -> list[dict]:
    """The latest messages with the steps the bus took (no message content is stored)."""
    return list(message_log)


@app.get("/v1/esb/messages/{message_id}", tags=["esb"])
async def message(message_id: str) -> dict:
    for record in message_log:
        if record["id"] == message_id:
            return record
    raise HTTPException(404, "message not found (the bus keeps the latest 50)")
