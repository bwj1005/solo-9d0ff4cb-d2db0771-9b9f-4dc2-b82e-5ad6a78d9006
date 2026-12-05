"""值班电话演练控制器(SIP UAC + HTTP API)。

呼叫规则(对应演练要求):
1. 可同时呼叫两部分机,也可用 stagger_ms 错开呼叫。
2. 任一分支先收到 200 OK 即选中该路:回 ACK,保留通话;另一路若仍在响铃,发 CANCEL。
3. 落选分支若仍对 INVITE 回了 200 OK(包括与 CANCEL 交叉的迟到 200 OK):
   先回 ACK,再发 BYE 拆线。
4. 重发的 200 OK 照常回 ACK(事务层要求),但不重复 BYE。
5. 同一落选分支只发起一次 BYE。
POST /calls 返回接通分机与各分支处理结果(含完整事件时间线)。
"""
from __future__ import annotations

import asyncio
import os
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .sip import SipMessage, build_request, parse

SIP_BIND = os.getenv("SIP_BIND", "0.0.0.0")
SIP_PORT = int(os.getenv("SIP_PORT", "5060"))
SIP_ADVERTISE = os.getenv("SIP_ADVERTISE", f"127.0.0.1:{SIP_PORT}")
SIP_DOMAIN = SIP_ADVERTISE.split(":")[0]

EXTENSIONS = {
    "ext-a": {
        "sip": os.getenv("EXT_A_SIP", "127.0.0.1:5061"),
        "http": os.getenv("EXT_A_HTTP", "http://127.0.0.1:8001"),
        "user": os.getenv("EXT_A_USER", "1001"),
    },
    "ext-b": {
        "sip": os.getenv("EXT_B_SIP", "127.0.0.1:5062"),
        "http": os.getenv("EXT_B_HTTP", "http://127.0.0.1:8002"),
        "user": os.getenv("EXT_B_USER", "1001"),
    },
}


def split_hostport(s: str) -> tuple[str, int]:
    host, _, port = s.rpartition(":")
    return host, int(port)


def contact_uri_of(header_value: str | None) -> str | None:
    if not header_value:
        return None
    value = header_value.strip()
    if value.startswith("<") and ">" in value:
        return value[1 : value.index(">")]
    return value.split(";")[0].strip()


# ---------------- SIP 呼叫状态 ----------------


@dataclass
class Branch:
    name: str
    uri: str            # Request-URI
    addr: tuple         # (host, port)
    to_h: str           # To 头域(不含对端 tag)
    invite_branch_id: str
    state: str = "idle"  # idle -> invited -> ringing -> established | cancelled | bye-sent -> terminated
    role: str = "pending"  # pending | winner | loser
    to_tag: str | None = None
    contact: str | None = None
    invite_200_count: int = 0   # 收到的 INVITE 事务 200 OK 个数(含重发)
    ack_count: int = 0          # 发出的 ACK 个数(含对重发 200 OK 的 ACK)
    cancel_sent: bool = False
    cancel_200_ok: bool = False
    got_487: bool = False
    bye_count: int = 0          # 发出的 BYE 个数(规则:落选分支至多 1 次)
    bye_branch_id: str | None = None
    bye_200_ok: bool = False

    @property
    def invite_via(self) -> str:
        return f"SIP/2.0/UDP {SIP_ADVERTISE};branch={self.invite_branch_id}"

    def to_with_tag(self) -> str:
        return f"{self.to_h};tag={self.to_tag}" if self.to_tag else self.to_h


class Call:
    def __init__(self, number: int, note: str = "") -> None:
        self.number = number
        self.id = f"call-{number:03d}"
        self.note = note
        uid = uuid.uuid4().hex
        self.sip_call_id = f"{uid[:16]}@{SIP_DOMAIN}"
        self.from_h = f'"duty" <sip:duty@{SIP_ADVERTISE}>;tag={uid[:8]}'
        self.branches: dict[str, Branch] = {}
        for name, ext in EXTENSIONS.items():
            hostport = ext["sip"]
            self.branches[name] = Branch(
                name=name,
                uri=f"sip:{ext['user']}@{hostport}",
                addr=split_hostport(hostport),
                to_h=f"<sip:{ext['user']}@{hostport}>",
                invite_branch_id=f"z9hG4bK-{uuid.uuid4().hex[:12]}",
            )
        self.winner: str | None = None
        self.timed_out = False
        self.events: list[dict] = []
        self.resolved = asyncio.Event()
        self.t0 = time.monotonic()

    # ---- 工具 ----

    def elapsed(self) -> int:
        return int((time.monotonic() - self.t0) * 1000)

    def log(self, branch: str, event: str) -> None:
        self.events.append({"t_ms": self.elapsed(), "branch": branch, "event": event})

    def other(self, branch: Branch) -> Branch:
        return next(b for b in self.branches.values() if b.name != branch.name)

    def branch_by_invite_branch(self, branch_id: str | None) -> Branch | None:
        return next((b for b in self.branches.values() if b.invite_branch_id == branch_id), None)

    def branch_by_bye_branch(self, branch_id: str | None) -> Branch | None:
        return next((b for b in self.branches.values() if b.bye_branch_id == branch_id), None)

    # ---- 发送 ----

    def send_invite(self, branch: Branch) -> None:
        payload = build_request(
            "INVITE",
            branch.uri,
            via=branch.invite_via,
            from_h=self.from_h,
            to_h=branch.to_h,
            call_id=self.sip_call_id,
            cseq="1 INVITE",
            contact=f"<sip:duty@{SIP_ADVERTISE}>",
        )
        branch.state = "invited"
        SIP.send(payload, branch.addr)
        self.log(branch.name, f"→ INVITE {branch.uri}")

    def send_cancel(self, branch: Branch, reason: str = "另一路已接通,本路仍在响铃") -> None:
        # CANCEL 与被取消的 INVITE 使用完全相同的 Via/To/Call-ID/CSeq 序号(RFC 3261 §9.1)
        payload = build_request(
            "CANCEL",
            branch.uri,
            via=branch.invite_via,
            from_h=self.from_h,
            to_h=branch.to_h,
            call_id=self.sip_call_id,
            cseq="1 CANCEL",
        )
        branch.cancel_sent = True
        SIP.send(payload, branch.addr)
        self.log(branch.name, f"→ CANCEL({reason})")

    def send_ack_2xx(self, branch: Branch) -> None:
        # 对 2xx 的 ACK 是新事务:新 Via branch,Request-URI 取对端 Contact
        via = f"SIP/2.0/UDP {SIP_ADVERTISE};branch=z9hG4bK-{uuid.uuid4().hex[:12]}"
        payload = build_request(
            "ACK",
            branch.contact or branch.uri,
            via=via,
            from_h=self.from_h,
            to_h=branch.to_with_tag(),
            call_id=self.sip_call_id,
            cseq="1 ACK",
        )
        branch.ack_count += 1
        SIP.send(payload, branch.addr)

    def send_ack_487(self, branch: Branch) -> None:
        # 对非 2xx 最终响应的 ACK 属于 INVITE 原事务:沿用 INVITE 的 Via branch
        payload = build_request(
            "ACK",
            branch.uri,
            via=branch.invite_via,
            from_h=self.from_h,
            to_h=branch.to_with_tag(),
            call_id=self.sip_call_id,
            cseq="1 ACK",
        )
        branch.ack_count += 1
        SIP.send(payload, branch.addr)

    def send_bye_once(self, branch: Branch) -> None:
        if branch.bye_count >= 1:
            self.log(branch.name, "BYE 已发过,按规则不再重复发送")
            return
        branch.bye_count += 1
        branch.bye_branch_id = f"z9hG4bK-{uuid.uuid4().hex[:12]}"
        via = f"SIP/2.0/UDP {SIP_ADVERTISE};branch={branch.bye_branch_id}"
        payload = build_request(
            "BYE",
            branch.contact or branch.uri,
            via=via,
            from_h=self.from_h,
            to_h=branch.to_with_tag(),
            call_id=self.sip_call_id,
            cseq="2 BYE",
        )
        branch.state = "bye-sent"
        SIP.send(payload, branch.addr)
        self.log(branch.name, "→ BYE(落选分支拆线,仅发一次)")

    # ---- 响应处理 ----

    def on_provisional(self, branch: Branch, msg: SipMessage) -> None:
        if msg.code == 180 and branch.state == "invited":
            branch.state = "ringing"
        self.log(branch.name, f"← {msg.code} {msg.reason}")

    def on_invite_200(self, branch: Branch, msg: SipMessage) -> None:
        branch.to_tag = msg.to_tag or branch.to_tag
        branch.contact = contact_uri_of(msg.h("contact")) or branch.contact
        branch.invite_200_count += 1
        self.send_ack_2xx(branch)
        if branch.invite_200_count > 1:
            # 规则:重发的 200 OK 照常回 ACK;不再触发选路,也不再 BYE
            self.log(
                branch.name,
                f"← 200 OK (INVITE) 重发 #{branch.invite_200_count - 1} → 照常回 ACK(不重复 BYE)",
            )
            return
        crossed = branch.cancel_sent
        suffix = "(与已发出的 CANCEL 交叉)" if crossed else ""
        self.log(branch.name, f"← 200 OK (INVITE){suffix} → 回 ACK")
        if self.winner is None:
            self.winner = branch.name
            branch.role = "winner"
            branch.state = "established"
            self.log(branch.name, "★ 选中本路,保留通话")
            other = self.other(branch)
            other.role = "loser"
            if (
                other.invite_200_count == 0
                and not other.cancel_sent
                and other.state in ("invited", "ringing")
            ):
                self.send_cancel(other)
        else:
            branch.role = "loser"
            branch.state = "answered"
            self.log(branch.name, "本路落选:200 OK 已确认,按规则发 BYE 拆线")
            self.send_bye_once(branch)

    def on_invite_487(self, branch: Branch, msg: SipMessage) -> None:
        branch.to_tag = msg.to_tag or branch.to_tag
        branch.got_487 = True
        branch.state = "cancelled"
        self.send_ack_487(branch)
        self.log(branch.name, "← 487 Request Terminated → 回 ACK,分支结束")

    def check_resolved(self) -> None:
        if self.resolved.is_set() or self.winner is None:
            return
        winner = self.branches[self.winner]
        loser = self.other(winner)
        if winner.state != "established":
            return
        if loser.got_487 or (loser.bye_count >= 1 and loser.bye_200_ok):
            self.resolved.set()

    # ---- 结果 ----

    def to_result(self) -> dict:
        return {
            "call_id": self.id,
            "sip_call_id": self.sip_call_id,
            "note": self.note,
            "winner": self.winner,
            "kept_dialog": self.winner,
            "timed_out": self.timed_out,
            "duration_ms": self.elapsed(),
            "branches": {name: branch_result(b) for name, b in self.branches.items()},
            "events": self.events,
        }


def branch_result(b: Branch) -> dict:
    return {
        "role": b.role,
        "state": b.state,
        "invite_200_ok_received": b.invite_200_count,
        "ack_sent": b.ack_count,
        "cancel_sent": b.cancel_sent,
        "cancel_200_ok": b.cancel_200_ok,
        "final_response_487": b.got_487,
        "bye_sent": b.bye_count,
        "bye_200_ok": b.bye_200_ok,
        "handling": handling_summary(b),
    }


def handling_summary(b: Branch) -> str:
    parts: list[str] = []
    if b.role == "winner":
        parts.append("最先应答 → 回 ACK → 作为唯一保留的通话")
    elif b.role == "loser":
        if b.cancel_sent and b.invite_200_count:
            parts.append("响铃中被发 CANCEL,但 200 OK 交叉迟到 → 仍回 ACK → BYE 拆线")
        elif b.invite_200_count:
            parts.append("应答晚于另一路 → 回 ACK → BYE 拆线")
        elif b.cancel_sent and b.got_487:
            parts.append("另一路接通时仍在响铃 → CANCEL → 487 → 回 ACK")
        elif b.cancel_sent:
            parts.append("已发 CANCEL")
    elif b.cancel_sent and b.got_487:
        parts.append("未接通(超时/未选中)→ CANCEL → 487 → 回 ACK")
    elif b.cancel_sent:
        parts.append("未接通,已发 CANCEL")
    if b.invite_200_count > 1:
        parts.append(f"{b.invite_200_count - 1} 份重发 200 OK 均照常回 ACK")
    if b.bye_count:
        parts.append(f"BYE 发送 {b.bye_count} 次(规则上限 1 次)")
    return ";".join(parts) or "无处理"


# ---------------- SIP 协议接入 ----------------

CALLS: dict[str, Call] = {}
CALLS_BY_SIP_ID: dict[str, Call] = {}
ORPHANS: list[dict] = []
CALL_LOCK = asyncio.Lock()
CALL_COUNTER = {"n": 0}


class ControllerSIP(asyncio.DatagramProtocol):
    transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport) -> None:
        self.transport = transport

    def send(self, payload: bytes, addr) -> None:
        self.transport.sendto(payload, addr)

    def datagram_received(self, data: bytes, addr) -> None:
        try:
            msg = parse(data)
        except Exception:  # noqa: BLE001
            return
        if msg.is_request:
            return  # 分机不会主动发请求
        call = CALLS_BY_SIP_ID.get(msg.h("call-id") or "")
        if call is None:
            ORPHANS.append({"t": time.time(), "start_line": msg.start_line})
            del ORPHANS[:-50]
            return
        cseq_num, cseq_method = msg.cseq
        if cseq_method == "INVITE":
            branch = call.branch_by_invite_branch(msg.via_branch)
            if branch is None:
                return
            if msg.code is not None and msg.code < 200:
                call.on_provisional(branch, msg)
            elif msg.code == 200:
                call.on_invite_200(branch, msg)
            elif msg.code == 487:
                call.on_invite_487(branch, msg)
            else:
                call.log(branch.name, f"← {msg.code} {msg.reason} (INVITE)")
        elif cseq_method == "CANCEL":
            branch = call.branch_by_invite_branch(msg.via_branch)
            if branch is not None and msg.code == 200:
                branch.cancel_200_ok = True
                call.log(branch.name, "← 200 OK (CANCEL)")
        elif cseq_method == "BYE":
            branch = call.branch_by_bye_branch(msg.via_branch)
            if branch is not None and msg.code == 200:
                branch.bye_200_ok = True
                branch.state = "terminated"
                call.log(branch.name, "← 200 OK (BYE) → 分支结束")
        call.check_resolved()


SIP = ControllerSIP()


# ---------------- HTTP API ----------------


class CallRequest(BaseModel):
    stagger_ms: int = Field(0, ge=0, le=30000, description="第二部分机 INVITE 的错开延迟(毫秒),0 表示同时呼叫")
    timeout_ms: int = Field(10000, ge=500, le=60000, description="等待两路分支出结果的超时(毫秒)")
    settle_ms: int = Field(1200, ge=0, le=30000, description="出结果后再等待的窗口,用于收集重发的 200 OK")
    note: str = Field("", description="备注,原样写入结果")


class ExtConfig(BaseModel):
    answer_delay_ms: int | None = Field(default=None, ge=0, le=60000, description="接听延迟(毫秒)")
    ok_retransmits: int | None = Field(default=None, ge=0, le=5, description="200 OK 无条件补发份数")
    ok_retransmit_interval_ms: int | None = Field(default=None, ge=10, le=10000, description="补发间隔(毫秒)")
    cancel_race_window_ms: int | None = Field(
        default=None, ge=0, le=60000,
        description="竞态窗口:CANCEL 到达时若距计划接听不足该值,分机仍发 200 OK(模拟摘机交叉)",
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda: SIP, local_addr=(SIP_BIND, SIP_PORT))
    yield


app = FastAPI(
    title="机房值班电话 SIP 抢线演练控制器",
    version="1.0.0",
    lifespan=lifespan,
    description=(
        "同时/错开呼叫两部 UDP 样例分机,只保留一路通话。"
        "演示路径:POST /extensions/{name}/config 调整接听延迟 → POST /calls 发起呼叫 → "
        "查看返回的接通分机与各分支处理结果。"
    ),
)


@app.get("/")
def info() -> dict:
    return {
        "service": "duty-phone SIP forking drill controller",
        "docs": "/docs",
        "sip": f"udp:{SIP_ADVERTISE}",
        "extensions": EXTENSIONS,
    }


async def proxy(name: str, method: str, path: str, body: dict | None = None):
    if name not in EXTENSIONS:
        raise HTTPException(404, f"未知分机 {name},可选: {list(EXTENSIONS)}")
    base = EXTENSIONS[name]["http"]
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.request(method, f"{base}{path}", json=body)
        return resp.json()
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(502, f"分机 {name} 不可达({base}): {exc}") from exc


@app.get("/extensions")
async def list_extensions() -> dict:
    """查看两部分机的实时配置与对话状态(代理自分机)。"""
    return {name: await proxy(name, "GET", "/") for name in EXTENSIONS}


@app.post("/extensions/{name}/config")
async def set_extension_config(name: str, cfg: ExtConfig):
    """调整某部分机的接听延迟 / 200 OK 重发参数。"""
    return await proxy(name, "POST", "/config", cfg.model_dump(exclude_none=True))


@app.post("/reset")
async def reset_all() -> dict:
    """清空控制器呼叫记录,并复位两部分机。"""
    if CALL_LOCK.locked():
        raise HTTPException(409, "呼叫进行中,稍后再复位")
    CALLS.clear()
    CALLS_BY_SIP_ID.clear()
    ORPHANS.clear()
    results = {}
    for name in EXTENSIONS:
        try:
            results[name] = await proxy(name, "POST", "/reset")
        except HTTPException as exc:
            results[name] = {"error": exc.detail}
    return {"controller": "reset", "extensions": results}


@app.post("/calls")
async def start_call(req: CallRequest) -> dict:
    """发起一次演练呼叫,等待两路分支出结果后返回接通分机与各分支处理结果。"""
    if CALL_LOCK.locked():
        raise HTTPException(409, "已有演练呼叫进行中,请先等待结束或 POST /reset")
    async with CALL_LOCK:
        CALL_COUNTER["n"] += 1
        call = Call(CALL_COUNTER["n"], note=req.note)
        CALLS[call.id] = call
        CALLS_BY_SIP_ID[call.sip_call_id] = call
        call.send_invite(call.branches["ext-a"])
        if req.stagger_ms:
            await asyncio.sleep(req.stagger_ms / 1000)
        call.send_invite(call.branches["ext-b"])
        try:
            await asyncio.wait_for(call.resolved.wait(), timeout=req.timeout_ms / 1000)
        except (asyncio.TimeoutError, TimeoutError):
            call.timed_out = True
            call.log("-", "等待超时:对未决分支发 CANCEL / 收尾")
            for b in call.branches.values():
                if b.invite_200_count == 0 and not b.cancel_sent and b.state in ("invited", "ringing"):
                    call.send_cancel(b, "等待超时,无人应答")
                elif b.invite_200_count > 0 and b.role != "winner" and b.bye_count == 0:
                    call.send_bye_once(b)
            await asyncio.sleep(0.6)
        await asyncio.sleep(req.settle_ms / 1000)  # 收集重发的 200 OK
        return call.to_result()


@app.get("/calls")
def list_calls() -> list[dict]:
    return [
        {
            "call_id": c.id,
            "note": c.note,
            "winner": c.winner,
            "timed_out": c.timed_out,
            "branches": {n: b.state for n, b in c.branches.items()},
        }
        for c in CALLS.values()
    ]


@app.get("/calls/{call_id}")
def get_call(call_id: str) -> dict:
    call = CALLS.get(call_id)
    if call is None:
        raise HTTPException(404, f"未知呼叫 {call_id}")
    return call.to_result()
