"""saga-orchestrator: runs *orchestrated* business processes (Weeks 5-7).

Registering a user touches four services, each with its own database, so a
single ACID transaction is impossible. The Saga pattern replaces it with a
sequence of local transactions + compensating actions.

The process itself is a BPMN 2.0 model, processes/registration.bpmn. This
module is the engine: it walks the model, calls the service each task names,
and records every step.

    task                 call                              undo task
    -------------------  --------------------------------  -------------------
    create_credentials   auth  POST /internal/credentials  delete_credentials
    create_profile       user  POST /internal/users        delete_profile
    init_timeline        timeline POST /internal/timelines drop_timeline
    send_welcome         notification POST welcome         (3 attempts, then skipped)

If a task fails, the completed ones are undone, newest first. The step log is
persisted, so after a crash the orchestrator *recovers* on start-up
(self-healing, Week 10).

Contrast with account deletion, which is choreographed via user.deleted
events (no central coordinator) -- see docs/course-map.md, Week 7.
"""

from __future__ import annotations

import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import httpx
from fastapi import HTTPException, Query, status
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field
from sqlalchemy import DateTime, Integer, String, Text, func, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from saga_orchestrator.bpmn import Node, Process, load_processes
from twitter_common.config import AUTH_URL, NOTIFICATION_URL, TIMELINE_URL, USER_URL, database_url
from twitter_common.db import create_schema, db_ready_check, make_engine, make_session_factory, utcnow
from twitter_common.observability import SAGAS
from twitter_common.resilience import DependencyUnavailable, ResilientClient
from twitter_common.security import ServiceTokenProvider
from twitter_common.service import create_service_app

log = logging.getLogger(__name__)
SERVICE = "saga-orchestrator"


class Base(DeclarativeBase):
    pass


class SagaInstance(Base):
    __tablename__ = "saga_instances"
    id: Mapped[str] = mapped_column(String(36), primary_key=True)
    saga_type: Mapped[str] = mapped_column(String(64))  # id of the BPMN process
    status: Mapped[str] = mapped_column(String(16), index=True)  # RUNNING|COMPLETED|COMPENSATING|COMPENSATED|FAILED
    context: Mapped[str] = mapped_column(Text)  # never contains secrets
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class SagaStep(Base):
    __tablename__ = "saga_steps"
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    saga_id: Mapped[str] = mapped_column(String(36), index=True)
    step: Mapped[str] = mapped_column(String(64))  # id of the BPMN serviceTask
    phase: Mapped[str] = mapped_column(String(16))  # execute|compensate
    status: Mapped[str] = mapped_column(String(16))  # ok|failed
    detail: Mapped[str | None] = mapped_column(Text, nullable=True)
    at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


engine = make_engine(database_url("saga"))
Session = make_session_factory(engine)
tokens = ServiceTokenProvider(SERVICE)
clients: dict[str, ResilientClient] = {}
PROCESSES = load_processes(Path(__file__).parent / "processes")


class StepFailed(Exception):
    def __init__(self, step: str, status_code: int, detail: str) -> None:
        super().__init__(f"{step} failed ({status_code}): {detail}")
        self.step, self.status_code, self.detail = step, status_code, detail


async def _invoke(task: Node, ctx: dict) -> None:
    """Perform the HTTP call that a BPMN serviceTask declares."""
    call = task.call
    assert call is not None
    body = {f: ctx[f] for f in call.fields} if call.fields else None
    try:
        resp = await clients[call.service].request(call.method, call.path.format(**ctx), json=body)
    except (DependencyUnavailable, httpx.HTTPError) as exc:
        raise StepFailed(task.id, 503, str(exc)) from exc
    if resp.status_code >= 400:
        try:
            detail = resp.json().get("detail", resp.text)
        except ValueError:
            detail = resp.text
        raise StepFailed(task.id, resp.status_code, str(detail))


async def _log(saga_id: str, step: str, phase: str, status_: str, detail: str | None = None) -> None:
    async with Session() as s, s.begin():
        s.add(SagaStep(saga_id=saga_id, step=step, phase=phase, status=status_, detail=detail))


async def _set_status(saga_id: str, status_: str, error: str | None = None) -> None:
    async with Session() as s, s.begin():
        saga = await s.get(SagaInstance, saga_id)
        saga.status = status_
        if error:
            saga.error = error


async def _finish(process: Process, saga_id: str, status_: str, error: str | None = None) -> None:
    await _set_status(saga_id, status_, error)
    SAGAS.labels(process.id, status_.lower()).inc()


# ============================================================ process engine
async def _run_task(saga_id: str, task: Node, ctx: dict) -> StepFailed | None:
    assert task.call is not None
    failure: StepFailed | None = None
    for _ in range(task.call.attempts):
        try:
            await _invoke(task, ctx)
            await _log(saga_id, task.id, "execute", "ok")
            return None
        except StepFailed as exc:
            failure = exc
            await _log(saga_id, task.id, "execute", "failed", str(exc))
    return failure


async def compensate(process: Process, saga_id: str, ctx: dict, completed: list[str]) -> bool:
    """Run the undo task of every completed task, newest first. False if one of them failed."""
    await _set_status(saga_id, "COMPENSATING")
    for task_id in reversed(completed):
        undo = process.nodes[task_id].undo
        if undo is None:
            continue
        try:
            await _invoke(process.nodes[undo], ctx)
            await _log(saga_id, task_id, "compensate", "ok")
        except StepFailed as exc:
            # A failed compensation needs a human (or a retry job): mark FAILED.
            await _log(saga_id, task_id, "compensate", "failed", str(exc))
            await _finish(process, saga_id, "FAILED", f"undoing {task_id} failed: {exc}")
            return False
    return True


async def run_process(process: Process, saga_id: str, ctx: dict, at: str, completed: list[str]) -> StepFailed | None:
    """Move one instance through the BPMN model, from node `at` to an end event."""
    failure: StepFailed | None = None
    compensated = False
    node = process.nodes[at]
    while node.type != "endEvent":
        target = node.next
        if node.type == "serviceTask":
            error = await _run_task(saga_id, node, ctx)
            if error is None:
                completed.append(node.id)
            elif node.on_error is None:  # the model does not say what to do: stop and flag it
                await _finish(process, saga_id, "FAILED", str(error))
                return error
            else:
                failure, target = error, node.on_error
        elif node.type == "intermediateThrowEvent":
            if not await compensate(process, saga_id, ctx, completed):
                return failure
            compensated = True
        assert target is not None  # guaranteed by bpmn.parse
        node = process.nodes[target]
    if compensated:
        await _finish(process, saga_id, "COMPENSATED", str(failure))
        return failure
    await _finish(process, saga_id, "COMPLETED")
    return None


async def start_process(process: Process, ctx: dict) -> tuple[str, StepFailed | None]:
    saga_id = str(uuid4())
    public_ctx = {k: v for k, v in ctx.items() if k != "password"}  # never persist secrets
    async with Session() as s, s.begin():
        s.add(SagaInstance(id=saga_id, saga_type=process.id, status="RUNNING", context=json.dumps(public_ctx)))
    return saga_id, await run_process(process, saga_id, ctx, process.start, [])


async def recover_incomplete_sagas() -> int:
    """On start-up: anything still RUNNING/COMPENSATING was interrupted by a crash.

    Past the last undoable task the instance is finished forwards; before it, it is rolled back.
    """
    async with Session() as s:
        stuck = (await s.execute(select(SagaInstance).where(
            SagaInstance.status.in_(["RUNNING", "COMPENSATING"])))).scalars().all()
    for saga in stuck:
        process, ctx = PROCESSES[saga.saga_type], json.loads(saga.context)
        async with Session() as s:
            steps = (await s.execute(select(SagaStep).where(SagaStep.saga_id == saga.id)
                                     .order_by(SagaStep.id))).scalars().all()
        done = [st.step for st in steps if st.phase == "execute" and st.status == "ok"]
        undone = {st.step for st in steps if st.phase == "compensate" and st.status == "ok"}
        log.warning("recovering saga %s (%s); completed steps: %s", saga.id, saga.status, done)
        if saga.status == "RUNNING" and done and process.undoable <= set(done):
            await run_process(process, saga.id, ctx, process.nodes[done[-1]].next or process.start, done)
        elif await compensate(process, saga.id, ctx, [d for d in done if d not in undone]):
            await _finish(process, saga.id, "COMPENSATED", "interrupted by a restart")
    return len(stuck)


@asynccontextmanager
async def lifespan(app):  # type: ignore[no-untyped-def]
    await create_schema(engine, Base)
    for name, url in {"auth": AUTH_URL(), "user": USER_URL(), "timeline": TIMELINE_URL(),
                      "notification": NOTIFICATION_URL()}.items():
        clients[name] = ResilientClient(name, url, service=SERVICE, timeout=5.0, token_provider=tokens)
    app.state.recovered = 0

    async def recover() -> None:
        app.state.recovered = await recover_incomplete_sagas()

    app.state.runner.spawn("saga-recovery", recover)
    yield
    await app.state.runner.stop()
    for c in clients.values():
        await c.aclose()
    await engine.dispose()


app = create_service_app(
    name=SERVICE,
    title="Saga Orchestrator",
    description="Runs BPMN 2.0 processes as sagas: persisted step log, compensation and crash recovery.",
    lifespan=lifespan,
    ready_checks={"database": db_ready_check(engine)},
)


class RegistrationRequest(BaseModel):
    username: str = Field(min_length=3, max_length=32, pattern=r"^[A-Za-z0-9_]+$")
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
    password: str = Field(min_length=8)
    display_name: str | None = Field(default=None, max_length=64)


class SagaOut(BaseModel):
    saga_id: str
    saga_type: str
    status: str
    context: dict
    error: str | None
    steps: list[dict] = []
    created_at: datetime


def mask_email(ctx: dict) -> dict:
    """The process monitor is readable without logging in, so it must not expose email addresses."""
    if "email" not in ctx:
        return ctx
    name, _, domain = ctx["email"].partition("@")
    return ctx | {"email": f"{name[:1]}***@{domain}"}


async def describe(saga_id: str) -> SagaOut:
    async with Session() as s:
        saga = await s.get(SagaInstance, saga_id)
        if saga is None:
            raise HTTPException(status.HTTP_404_NOT_FOUND, "saga not found")
        steps = (await s.execute(select(SagaStep).where(SagaStep.saga_id == saga_id)
                                 .order_by(SagaStep.id))).scalars().all()
    return SagaOut(saga_id=saga.id, saga_type=saga.saga_type, status=saga.status,
                   context=mask_email(json.loads(saga.context)), error=saga.error, created_at=saga.created_at,
                   steps=[{"step": st.step, "phase": st.phase, "status": st.status, "detail": st.detail,
                           "at": st.at.isoformat()} for st in steps])


@app.post("/v1/sagas/registration", status_code=201, tags=["sagas"])
async def register(body: RegistrationRequest):  # type: ignore[no-untyped-def]
    ctx = {"user_id": str(uuid4()), "username": body.username, "email": str(body.email),
           "password": body.password, "display_name": body.display_name or body.username}
    saga_id, failure = await start_process(PROCESSES["registration"], ctx)
    result = (await describe(saga_id)).model_dump(mode="json")
    if failure is None:
        return {"user_id": ctx["user_id"], "username": body.username, "saga": result}
    code = failure.status_code if failure.status_code in (409, 422) else 503
    return JSONResponse({"error": failure.detail, "detail": failure.detail, "saga": result}, status_code=code)


@app.get("/v1/sagas/{saga_id}", response_model=SagaOut, tags=["sagas"])
async def get_saga(saga_id: str) -> SagaOut:
    return await describe(saga_id)


@app.get("/v1/sagas", response_model=list[SagaOut], tags=["sagas"])
async def list_sagas(status_filter: str | None = Query(None, alias="status"),
                     limit: int = Query(20, le=100)) -> list[SagaOut]:
    async with Session() as s:
        q = select(SagaInstance.id).order_by(SagaInstance.created_at.desc()).limit(limit)
        if status_filter:
            q = q.where(SagaInstance.status == status_filter.upper())
        ids = (await s.execute(q)).scalars().all()
    return [await describe(i) for i in ids]


# ---- process models (BPM) ---------------------------------------------------
def _process(process_id: str) -> Process:
    if process_id not in PROCESSES:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "process not found")
    return PROCESSES[process_id]


@app.get("/v1/processes", tags=["processes"])
async def list_processes() -> list[dict]:
    """Deployed process models, with how many instances ended in each state."""
    async with Session() as s:
        rows = (await s.execute(select(SagaInstance.saga_type, SagaInstance.status, func.count())
                                .group_by(SagaInstance.saga_type, SagaInstance.status))).all()
    return [{"id": p.id, "name": p.name, "instances": {st: n for kind, st, n in rows if kind == p.id}}
            for p in PROCESSES.values()]


@app.get("/v1/processes/{process_id}", tags=["processes"])
async def get_process(process_id: str) -> dict:
    """The model as a graph with its diagram layout, so a UI can draw it without a BPMN library."""
    p = _process(process_id)
    return {"id": p.id, "name": p.name, "edges": p.edges,
            "nodes": [{"id": n.id, "name": n.name, "type": n.type, "trigger": n.trigger, "undo": n.undo,
                       "attached_to": n.attached_to, "bounds": p.shapes.get(n.id),
                       "call": {"service": n.call.service, "method": n.call.method, "path": n.call.path}
                       if n.call else None} for n in p.nodes.values()]}


@app.get("/v1/processes/{process_id}/bpmn", tags=["processes"], response_class=Response)
async def get_bpmn(process_id: str) -> Response:
    """The BPMN 2.0 XML that is being executed (opens in Camunda Modeler or bpmn.io)."""
    return Response(_process(process_id).xml, media_type="application/xml",
                    headers={"content-disposition": f'attachment; filename="{process_id}.bpmn"'})
