"""Backend-for-Frontend (Week 2): one request per screen of the web app.

The browser asks for a screen; the gateway collects the pieces from the
owning services in parallel and joins them. Only the main piece is required.
Optional pieces (counts, display names) degrade to defaults if their service
is down, and are skipped when the adaptive controller is in brownout.

There are no business rules here, only fetching and joining.
"""

from __future__ import annotations

import asyncio
from typing import Any, Awaitable, Callable

from fastapi import APIRouter, HTTPException, Query, Request

from api_gateway.adaptation import AdaptiveController
from api_gateway.upstreams import Upstream, UpstreamError
from twitter_common.clients.user_grpc import UserGrpcClient
from twitter_common.resilience import DependencyUnavailable
from twitter_common.security import AUD_PUBLIC, get_verifier


def bearer(request: Request) -> str | None:
    auth = request.headers.get("authorization", "")
    return auth[7:] if auth.lower().startswith("bearer ") else None


async def viewer_id(request: Request) -> str | None:
    token = bearer(request)  # an invalid token was already rejected at the edge
    return (await get_verifier().verify(token, AUD_PUBLIC)).sub if token else None


async def required(call: Awaitable[Any]) -> Any:
    try:
        return await call
    except UpstreamError as e:
        raise HTTPException(e.status if e.status < 500 else 503, e.detail) from e


def build_bff_router(up: dict[str, Upstream], users_grpc: Callable[[], UserGrpcClient],
                     controller: AdaptiveController) -> APIRouter:
    router = APIRouter(prefix="/api/v1/bff", tags=["bff"])

    async def optional(call: Awaitable[Any], warnings: list[str]) -> Any:
        try:
            return await call
        except (UpstreamError, DependencyUnavailable) as exc:
            warnings.append(str(exc))
            return None

    async def cards(tweets: list[dict], token: str | None, warnings: list[str]) -> list[dict]:
        """Tweets from any service (timeline, search, tweet) -> the one shape the web app renders."""
        counts: dict = {}
        authors: dict = {}
        if tweets and controller.enrichment_enabled:
            ids = ",".join(t.get("id") or t["tweet_id"] for t in tweets)
            counts, authors = await asyncio.gather(
                optional(up["engagement"].json("GET", "/v1/engagement", token, params={"ids": ids}), warnings),
                optional(users_grpc().batch_get_users([t["author_id"] for t in tweets]), warnings))
        elif tweets:
            warnings.append(f"brownout: enrichment disabled in {controller.mode} mode")
        out = []
        for t in tweets:
            tweet_id = t.get("id") or t["tweet_id"]
            count = (counts or {}).get(tweet_id, {})
            author = (authors or {}).get(t["author_id"], {})
            out.append({
                "id": tweet_id, "text": t["text"], "created_at": t["created_at"], "reply_to": t.get("reply_to"),
                "author": {"id": t["author_id"], "username": author.get("username", t["author_username"]),
                           "display_name": author.get("display_name") or t["author_username"]},
                "like_count": count.get("like_count", t.get("like_count", t.get("likes", 0))),
                "retweet_count": count.get("retweet_count", t.get("retweet_count", t.get("retweets", 0))),
                "liked": count.get("liked", False), "retweeted": count.get("retweeted", False),
            })
        return out

    @router.get("/home")
    async def home(request: Request, before: str | None = None, limit: int = Query(20, ge=1, le=50)) -> dict:
        """Home screen: the CQRS timeline joined with fresh counts and author names."""
        token, warnings = bearer(request), []
        params = {"limit": limit} | ({"before": before} if before else {})
        page = await required(up["timeline"].json("GET", "/v1/timelines/home", token, params=params))
        return {"tweets": await cards(page["items"], token, warnings), "next": page["next_cursor"],
                "warnings": warnings}

    @router.get("/threads/{tweet_id}")
    async def thread(tweet_id: str, request: Request) -> dict:
        """Tweet screen: the tweet, what it replies to, and its replies."""
        token, warnings = bearer(request), []
        found = await required(up["tweet"].json("GET", "/v1/tweets", params={"ids": tweet_id}))
        if not found:
            raise HTTPException(404, "tweet not found")
        tweet = found[0]
        replies = await optional(up["tweet"].json("GET", f"/v1/tweets/{tweet['id']}/replies"), warnings) or []
        parents = await optional(up["tweet"].json("GET", "/v1/tweets", params={"ids": tweet["reply_to"]}),
                                 warnings) if tweet["reply_to"] else []
        joined = await cards([*(parents or []), tweet, *replies], token, warnings)
        at = len(parents or [])
        return {"parent": joined[0] if at else None, "tweet": joined[at], "replies": joined[at + 1:],
                "warnings": warnings}

    @router.get("/profiles/{username}")
    async def profile(username: str, request: Request) -> dict:
        """Profile screen: the user, their tweets, and whether I follow them."""
        token, me, warnings = bearer(request), await viewer_id(request), []
        user = await required(up["user"].json("GET", f"/v1/users/by-username/{username}"))
        tweets, following = await asyncio.gather(
            optional(up["tweet"].json("GET", f"/v1/users/{user['id']}/tweets", params={"limit": 50}), warnings),
            optional(users_grpc().is_following(me, user["id"]), warnings) if me else asyncio.sleep(0, False))
        return {"user": user, "is_me": me == user["id"], "is_following": bool(following),
                "tweets": await cards(tweets or [], token, warnings), "warnings": warnings}

    @router.get("/search")
    async def search(request: Request, q: str = Query(..., min_length=1, max_length=200)) -> dict:
        token, warnings = bearer(request), []
        tweets, people = await asyncio.gather(
            required(up["search"].json("GET", "/v1/search/tweets", params={"q": q, "limit": 30})),
            optional(up["user"].json("GET", "/v1/users", params={"q": q.lstrip("@"), "limit": 10}), warnings))
        return {"tweets": await cards(tweets, token, warnings), "people": people or [], "warnings": warnings}

    @router.get("/suggestions")
    async def suggestions(request: Request, limit: int = Query(4, ge=1, le=20)) -> list[dict]:
        """Newest accounts that I do not follow yet."""
        me = await viewer_id(request)
        newest = await required(up["user"].json("GET", "/v1/users", params={"limit": 50}))
        mine = await optional(up["user"].json("GET", f"/v1/users/{me}/following", params={"limit": 200}), []) \
            if me else []
        skip = {me} | {u["id"] for u in mine or []}
        return [u for u in newest if u["id"] not in skip][:limit]

    @router.get("/tweets/{tweet_id}")
    async def tweet_details(tweet_id: str, request: Request) -> dict:
        """Tweet + author + engagement + replies in ONE round-trip, each in its service's own format."""
        token, warnings = bearer(request), []
        tweet = await required(up["tweet"].json("GET", f"/v2/tweets/{tweet_id}", token))
        engagement = replies = authors = None
        if controller.enrichment_enabled:
            engagement, replies, authors = await asyncio.gather(
                optional(up["engagement"].json("GET", f"/v1/tweets/{tweet_id}/engagement"), warnings),
                optional(up["tweet"].json("GET", f"/v1/tweets/{tweet_id}/replies"), warnings),
                optional(users_grpc().batch_get_users([tweet["author"]["id"]]), warnings))
        else:
            warnings.append(f"brownout: enrichment disabled in {controller.mode} mode")
        return {"tweet": tweet, "author": (authors or {}).get(tweet["author"]["id"]), "engagement": engagement,
                "replies": replies, "warnings": warnings}

    return router
