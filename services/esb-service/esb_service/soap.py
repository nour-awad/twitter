"""SOAP 1.2 envelopes and schema handling, driven by the WSDL (Weeks 1 & 3: contract-first).

Only the parts of XML Schema that TwitterService.wsdl uses are implemented:
named simple types (pattern, minLength, maxLength), xs:int, xs:string,
xs:dateTime, and complex types that are a sequence of elements.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from typing import Any

ENV = "http://www.w3.org/2003/05/soap-envelope"
TNS = "urn:twitter:soa:v1"
XS = "http://www.w3.org/2001/XMLSchema"
WSDL = "http://schemas.xmlsoap.org/wsdl/"
WSSE = "http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd"
CONTENT_TYPE = "application/soap+xml; charset=utf-8"

ET.register_namespace("soap", ENV)
ET.register_namespace("tw", TNS)

# Characters that XML 1.0 cannot represent, even escaped.
ILLEGAL_XML = re.compile("[^\t\n\r -퟿-�\U00010000-\U0010ffff]")


class SoapFault(Exception):
    """`Receiver` = our side failed (HTTP 500); every other code means the request is wrong (HTTP 400).

    Keeping 5xx for real failures matters: the gateway's circuit breaker counts them.
    """

    def __init__(self, code: str, reason: str) -> None:
        super().__init__(reason)
        self.code, self.reason = code, reason

    @property
    def http_status(self) -> int:
        return 500 if self.code == "Receiver" else 400


class _NoDoctype(ET.TreeBuilder):
    """SOAP forbids DTDs. Refusing them also rules out entity-expansion and external-entity attacks."""

    def doctype(self, name: str, pubid: str | None, system: str | None) -> None:
        raise SoapFault("Sender", "a SOAP message must not contain a DOCTYPE")


@dataclass
class Envelope:
    operation: str
    payload: ET.Element
    username: str | None = None
    password: str | None = None


def parse_envelope(raw: bytes) -> Envelope:
    try:
        root = ET.fromstring(raw, parser=ET.XMLParser(target=_NoDoctype()))
    except ET.ParseError as exc:
        raise SoapFault("Sender", f"not well-formed XML: {exc}") from exc
    if root.tag != f"{{{ENV}}}Envelope":
        raise SoapFault("VersionMismatch", "expected a SOAP 1.2 Envelope")
    body = root.find(f"{{{ENV}}}Body")
    if body is None or len(body) != 1:
        raise SoapFault("Sender", "the SOAP Body must contain exactly one element")
    namespace, _, name = body[0].tag.rpartition("}")
    if namespace != f"{{{TNS}":
        raise SoapFault("Sender", f"the request element must be in the namespace {TNS}")

    env = Envelope(operation=name, payload=body[0])
    header = root.find(f"{{{ENV}}}Header")
    for block in header if header is not None else ():
        if block.tag == f"{{{WSSE}}}Security":
            env.username = block.findtext(f"{{{WSSE}}}UsernameToken/{{{WSSE}}}Username")
            env.password = block.findtext(f"{{{WSSE}}}UsernameToken/{{{WSSE}}}Password")
        elif block.get(f"{{{ENV}}}mustUnderstand") in ("1", "true"):
            raise SoapFault("MustUnderstand", f"header {block.tag} is not supported")
    return env


def _to_xml(root: ET.Element) -> bytes:
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def build_envelope(payload: ET.Element) -> bytes:
    root = ET.Element(f"{{{ENV}}}Envelope")
    ET.SubElement(root, f"{{{ENV}}}Body").append(payload)
    return _to_xml(root)


def build_fault(fault: SoapFault) -> bytes:
    el = ET.Element(f"{{{ENV}}}Fault")
    ET.SubElement(ET.SubElement(el, f"{{{ENV}}}Code"), f"{{{ENV}}}Value").text = f"soap:{fault.code}"
    text = ET.SubElement(ET.SubElement(el, f"{{{ENV}}}Reason"), f"{{{ENV}}}Text")
    text.set("{http://www.w3.org/XML/1998/namespace}lang", "en")
    text.text = ILLEGAL_XML.sub("", fault.reason)
    return build_envelope(el)


class Contract:
    """The WSDL, readable as: which operations exist, and what their messages look like."""

    def __init__(self, wsdl: str) -> None:
        self.wsdl = wsdl
        root = ET.fromstring(wsdl)
        schema = root.find(f".//{{{XS}}}schema")
        assert schema is not None
        self._simple = {t.attrib["name"]: t for t in schema.findall(f"{{{XS}}}simpleType")}
        self._complex = {t.attrib["name"]: t for t in schema.findall(f"{{{XS}}}complexType")}
        self._elements = {e.attrib["name"]: e for e in schema.findall(f"{{{XS}}}element")}
        self.operations = {op.attrib["name"]: op.findtext(f"{{{WSDL}}}documentation", "")
                           for op in root.findall(f"{{{WSDL}}}portType/{{{WSDL}}}operation")}

    @staticmethod
    def _sequence(type_: ET.Element) -> list[ET.Element]:
        return type_.findall(f"{{{XS}}}sequence/{{{XS}}}element")

    def _message(self, name: str) -> list[ET.Element]:
        return self._sequence(self._elements[name].find(f"{{{XS}}}complexType"))  # type: ignore[arg-type]

    # ---- XML -> dict, validating
    def read(self, payload: ET.Element) -> dict[str, str]:
        """Validate a request and return its fields. Requests in this contract are flat."""
        operation = payload.tag.rpartition("}")[2]
        if operation not in self.operations:
            raise SoapFault("Sender", f"unknown operation '{operation}'")
        children = list(payload)
        out: dict[str, str] = {}
        for field in self._message(operation):
            name = field.attrib["name"]
            if children and children[0].tag == f"{{{TNS}}}{name}":
                out[name] = self._check(name, field.attrib["type"], children.pop(0).text or "")
            elif field.get("minOccurs") != "0":
                raise SoapFault("Sender", f"{operation}: expected element '{name}'")
        if children:
            raise SoapFault("Sender", f"{operation}: unexpected element '{children[0].tag.rpartition('}')[2]}'")
        return out

    def _check(self, name: str, type_: str, value: str) -> str:
        restriction = self._simple[type_.removeprefix("tns:")].find(f"{{{XS}}}restriction")
        assert restriction is not None
        for facet in restriction:
            kind, limit = facet.tag.rpartition("}")[2], facet.attrib["value"]
            if (kind == "pattern" and not re.fullmatch(limit, value)
                    or kind == "minLength" and len(value) < int(limit)
                    or kind == "maxLength" and len(value) > int(limit)):
                raise SoapFault("Sender", f"'{name}' is not a valid {type_.removeprefix('tns:')} ({kind} {limit})")
        return value

    # ---- dict -> XML
    def write(self, message: str, data: dict[str, Any]) -> ET.Element:
        el = ET.Element(f"{{{TNS}}}{message}")
        self._fill(el, self._message(message), data)
        return el

    def _fill(self, parent: ET.Element, fields: list[ET.Element], data: dict[str, Any]) -> None:
        for field in fields:
            child = ET.SubElement(parent, f"{{{TNS}}}{field.attrib['name']}")
            value = data[field.attrib["name"]]
            complex_type = self._complex.get(field.attrib["type"].removeprefix("tns:"))
            if complex_type is not None:
                self._fill(child, self._sequence(complex_type), value)
            else:
                child.text = ILLEGAL_XML.sub("", str(value))
