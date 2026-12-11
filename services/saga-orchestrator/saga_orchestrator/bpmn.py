"""Loader for executable BPMN 2.0 process models (Week 7: BPM).

Turns a .bpmn file into a small graph that saga_orchestrator.main can walk.
Supported elements (anything else is rejected at start-up, never ignored):

  startEvent, endEvent, serviceTask, sequenceFlow
  boundaryEvent + errorEventDefinition        where to go when a task fails
  boundaryEvent + compensateEventDefinition   which task undoes this task (via association)
  intermediateThrowEvent + compensateEventDefinition   "undo everything completed so far"

What a serviceTask does is declared inside the model with one extension element:

  <tw:call service="auth" method="POST" path="/internal/credentials" fields="user_id username" attempts="3"/>
"""

from __future__ import annotations

import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path

NS = {
    "bpmn": "http://www.omg.org/spec/BPMN/20100524/MODEL",
    "bpmndi": "http://www.omg.org/spec/BPMN/20100524/DI",
    "dc": "http://www.omg.org/spec/DD/20100524/DC",
    "di": "http://www.omg.org/spec/DD/20100524/DI",
    "tw": "urn:twitter:bpmn",
}
NODE_TYPES = {"startEvent", "endEvent", "serviceTask", "boundaryEvent", "intermediateThrowEvent"}
OTHER_TYPES = {"sequenceFlow", "association", "documentation"}


class InvalidProcess(ValueError):
    pass


@dataclass(frozen=True)
class Call:
    service: str
    method: str
    path: str
    fields: tuple[str, ...] = ()
    attempts: int = 1


@dataclass
class Node:
    id: str
    name: str
    type: str
    call: Call | None = None
    next: str | None = None  # normal outgoing sequence flow
    on_error: str | None = None  # where the error boundary event leads
    undo: str | None = None  # id of the compensation task
    attached_to: str | None = None
    trigger: str | None = None  # "error" | "compensate" for events


@dataclass
class Process:
    id: str
    name: str
    xml: str
    start: str
    nodes: dict[str, Node]
    shapes: dict[str, dict] = field(default_factory=dict)
    edges: list[dict] = field(default_factory=list)

    @property
    def undoable(self) -> set[str]:
        return {n.id for n in self.nodes.values() if n.undo}


def _tag(el: ET.Element) -> str:
    return el.tag.rsplit("}", 1)[-1]


def _trigger(el: ET.Element) -> str | None:
    if el.find("bpmn:errorEventDefinition", NS) is not None:
        return "error"
    if el.find("bpmn:compensateEventDefinition", NS) is not None:
        return "compensate"
    return None


def _call(el: ET.Element) -> Call:
    call = el.find("bpmn:extensionElements/tw:call", NS)
    if call is None:
        raise InvalidProcess(f"serviceTask '{el.get('id')}' has no <tw:call>")
    return Call(call.attrib["service"], call.attrib["method"], call.attrib["path"],
                tuple(call.get("fields", "").split()), int(call.get("attempts", "1")))


def parse(xml: str) -> Process:
    root = ET.fromstring(xml)
    proc = root.find("bpmn:process", NS)
    if proc is None or proc.get("isExecutable") != "true":
        raise InvalidProcess("no executable <process> found")

    nodes: dict[str, Node] = {}
    flows: dict[str, tuple[str, str, str]] = {}
    for el in proc:
        tag = _tag(el)
        if tag in NODE_TYPES:
            nodes[el.attrib["id"]] = Node(
                id=el.attrib["id"], name=el.get("name", ""), type=tag, attached_to=el.get("attachedToRef"),
                trigger=_trigger(el), call=_call(el) if tag == "serviceTask" else None)
        elif tag in ("sequenceFlow", "association"):
            flows[el.attrib["id"]] = (tag, el.attrib["sourceRef"], el.attrib["targetRef"])
        elif tag not in OTHER_TYPES:
            raise InvalidProcess(f"unsupported BPMN element <{tag}>")

    for flow_id, (tag, source, target) in flows.items():
        if source not in nodes or target not in nodes:
            raise InvalidProcess(f"'{flow_id}' points to an unknown element")
        src = nodes[source]
        if tag == "association" and src.trigger == "compensate" and src.attached_to:
            nodes[src.attached_to].undo = target
        elif tag == "sequenceFlow":
            if src.next is not None:
                raise InvalidProcess(f"'{source}' has more than one outgoing flow (gateways are not supported)")
            src.next = target
            if src.type == "boundaryEvent" and src.trigger == "error" and src.attached_to:
                nodes[src.attached_to].on_error = target

    starts = [n.id for n in nodes.values() if n.type == "startEvent"]
    if len(starts) != 1:
        raise InvalidProcess("a process needs exactly one start event")
    _check_paths(nodes, starts[0])
    shapes, edges = _diagram(root, flows)
    return Process(proc.attrib["id"], proc.get("name", proc.attrib["id"]), xml, starts[0], nodes, shapes, edges)


def _check_paths(nodes: dict[str, Node], start: str) -> None:
    """Every path must reach an end event without looping, so an instance always terminates."""

    def walk(node_id: str, path: tuple[str, ...]) -> None:
        node = nodes[node_id]
        if node_id in path:
            raise InvalidProcess(f"loop through '{node_id}' is not supported")
        if node.type == "endEvent":
            return
        if node.type == "intermediateThrowEvent" and node.trigger != "compensate":
            raise InvalidProcess(f"throw event '{node_id}' must be a compensation event")
        if node.next is None:
            raise InvalidProcess(f"'{node_id}' leads nowhere")
        for target in filter(None, (node.next, node.on_error)):
            walk(target, (*path, node_id))

    walk(start, ())


def _bounds(el: ET.Element) -> dict:
    return {k: float(el.attrib[k]) for k in ("x", "y", "width", "height")}


def _diagram(root: ET.Element, flows: dict[str, tuple[str, str, str]]) -> tuple[dict[str, dict], list[dict]]:
    shapes: dict[str, dict] = {}
    for shape in root.iterfind(".//bpmndi:BPMNShape", NS):
        shapes[shape.attrib["bpmnElement"]] = _bounds(shape.find("dc:Bounds", NS))  # type: ignore[arg-type]
        label = shape.find("bpmndi:BPMNLabel/dc:Bounds", NS)
        if label is not None:
            shapes[shape.attrib["bpmnElement"]]["label"] = _bounds(label)
    edges = []
    for edge in root.iterfind(".//bpmndi:BPMNEdge", NS):
        tag, source, target = flows[edge.attrib["bpmnElement"]]
        edges.append({"id": edge.attrib["bpmnElement"], "type": tag, "source": source, "target": target,
                      "points": [[float(p.attrib["x"]), float(p.attrib["y"])]
                                 for p in edge.iterfind("di:waypoint", NS)]})
    return shapes, edges


def load_processes(folder: Path) -> dict[str, Process]:
    processes = [parse(p.read_text(encoding="utf-8")) for p in sorted(folder.glob("*.bpmn"))]
    return {p.id: p for p in processes}
