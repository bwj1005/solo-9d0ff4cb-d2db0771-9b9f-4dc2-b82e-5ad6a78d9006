"""极简 SIP(RFC 3261)消息解析/构造,仅满足本演练所需(UDP、无 SDP 正文)。"""
from __future__ import annotations

from dataclasses import dataclass, field

REASONS = {
    100: "Trying",
    180: "Ringing",
    200: "OK",
    487: "Request Terminated",
    481: "Call/Transaction Does Not Exist",
    501: "Not Implemented",
}


def tag_of(header_value: str) -> str | None:
    """从 From/To 头域中取出 tag 参数。"""
    for part in header_value.split(";"):
        part = part.strip()
        if part.lower().startswith("tag="):
            return part.split("=", 1)[1]
    return None


@dataclass
class SipMessage:
    is_request: bool
    method: str | None = None
    uri: str | None = None
    code: int | None = None
    reason: str | None = None
    headers: dict[str, str] = field(default_factory=dict)  # 键为小写,重名只留首个

    def h(self, name: str, default: str | None = None) -> str | None:
        return self.headers.get(name.lower(), default)

    @property
    def start_line(self) -> str:
        if self.is_request:
            return f"{self.method} {self.uri} SIP/2.0"
        return f"SIP/2.0 {self.code} {self.reason}"

    @property
    def cseq(self) -> tuple[int, str]:
        num, _, meth = (self.h("cseq") or "0 ").partition(" ")
        return int(num), meth.strip().upper()

    @property
    def via_branch(self) -> str | None:
        via = self.h("via") or ""
        for part in via.split(";"):
            part = part.strip()
            if part.lower().startswith("branch="):
                return part.split("=", 1)[1]
        return None

    @property
    def to_tag(self) -> str | None:
        return tag_of(self.h("to") or "")

    @property
    def from_tag(self) -> str | None:
        return tag_of(self.h("from") or "")


def parse(data: bytes) -> SipMessage:
    text = data.decode("utf-8", "replace")
    head, _, _body = text.partition("\r\n\r\n")
    lines = head.split("\r\n")
    start = lines[0]
    headers: dict[str, str] = {}
    for line in lines[1:]:
        name, sep, value = line.partition(":")
        if sep:
            headers.setdefault(name.strip().lower(), value.strip())
    if start.startswith("SIP/2.0"):
        _, _, rest = start.partition(" ")
        code_s, _, reason = rest.partition(" ")
        return SipMessage(False, code=int(code_s), reason=reason, headers=headers)
    method, _, rest = start.partition(" ")
    uri, _, _ = rest.rpartition(" ")
    return SipMessage(True, method=method.upper(), uri=uri, headers=headers)


def build_request(
    method: str,
    uri: str,
    *,
    via: str,
    from_h: str,
    to_h: str,
    call_id: str,
    cseq: str,
    contact: str | None = None,
) -> bytes:
    lines = [
        f"{method} {uri} SIP/2.0",
        f"Via: {via}",
        "Max-Forwards: 70",
        f"From: {from_h}",
        f"To: {to_h}",
        f"Call-ID: {call_id}",
        f"CSeq: {cseq}",
    ]
    if contact:
        lines.append(f"Contact: {contact}")
    lines.append("Content-Length: 0")
    return ("\r\n".join(lines) + "\r\n\r\n").encode()


def build_response(
    code: int,
    req: SipMessage,
    *,
    to_tag: str | None = None,
    contact: str | None = None,
) -> bytes:
    """按 RFC 3261 §8.2.6 回显 Via/From/To/Call-ID/CSeq;可追加 To tag 与 Contact。"""
    reason = REASONS[code]
    to_h = req.h("to") or ""
    if to_tag and "tag=" not in to_h.lower():
        to_h = f"{to_h};tag={to_tag}"
    lines = [
        f"SIP/2.0 {code} {reason}",
        f"Via: {req.h('via')}",
        f"From: {req.h('from')}",
        f"To: {to_h}",
        f"Call-ID: {req.h('call-id')}",
        f"CSeq: {req.h('cseq')}",
    ]
    if contact:
        lines.append(f"Contact: {contact}")
    lines.append("Content-Length: 0")
    return ("\r\n".join(lines) + "\r\n\r\n").encode()
