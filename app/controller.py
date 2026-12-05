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
import copy
import os
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from .media import (
    DIR_C2E,
    DIR_E2C,
    DIRECTION_LABELS,
    MediaHub,
    send_burst,
)
from .sip import SipMessage, build_request, parse

SIP_BIND = os.getenv("SIP_BIND", "0.0.0.0")
SIP_PORT = int(os.getenv("SIP_PORT", "5060"))
SIP_ADVERTISE = os.getenv("SIP_ADVERTISE", f"127.0.0.1:{SIP_PORT}")
SIP_DOMAIN = SIP_ADVERTISE.split(":")[0]

# 控制器固定媒体端口:探测时从该端口主动发 c2e 编号组,并在该端口收 e2c 组。
MEDIA_BIND = os.getenv("MEDIA_BIND", "0.0.0.0")
MEDIA_PORT = int(os.getenv("MEDIA_PORT", "5004"))
MEDIA_ADVERTISE = os.getenv("MEDIA_ADVERTISE", f"127.0.0.1:{MEDIA_PORT}")

EXTENSIONS = {
    "ext-a": {
        "sip": os.getenv("EXT_A_SIP", "127.0.0.1:5061"),
        "http": os.getenv("EXT_A_HTTP", "http://127.0.0.1:8001"),
        "media": os.getenv("EXT_A_MEDIA", "127.0.0.1:5064"),
        "user": os.getenv("EXT_A_USER", "1001"),
    },
    "ext-b": {
        "sip": os.getenv("EXT_B_SIP", "127.0.0.1:5062"),
        "http": os.getenv("EXT_B_HTTP", "http://127.0.0.1:8002"),
        "media": os.getenv("EXT_B_MEDIA", "127.0.0.1:5065"),
        "user": os.getenv("EXT_B_USER", "1001"),
    },
}

# 控制器媒体台账(收 e2c;c2e 实发记录在探测流程内生成)。
MEDIA_HUB = MediaHub(name="controller")


def split_hostport(s: str) -> tuple[str, int]:
    host, _, port = s.rpartition(":")
    return host, int(port)


def peer_error_desc(exc: Exception) -> str:
    """把分机媒体面调用异常压缩成值班可见的简短原因(供 unknown 方向说明)。"""
    if isinstance(exc, httpx.HTTPStatusError):
        detail = ""
        try:
            payload = exc.response.json()
            detail = payload.get("detail") if isinstance(payload, dict) else str(payload)
        except Exception:  # noqa: BLE001
            detail = exc.response.text[:120]
        suffix = f"({detail})" if detail else ""
        return f"分机媒体面返回 HTTP {exc.response.status_code} {exc.response.reason_phrase}{suffix}"
    if isinstance(exc, httpx.RequestError):
        return f"无法连接分机媒体面 {exc.request.url.host}: {type(exc).__name__}"
    return f"{type(exc).__name__}: {exc}"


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
    model_config = ConfigDict(extra="allow")  # 媒体旋钮等新字段原样转发给分机

    answer_delay_ms: int | None = Field(default=None, ge=0, le=60000, description="接听延迟(毫秒)")
    ok_retransmits: int | None = Field(default=None, ge=0, le=5, description="200 OK 无条件补发份数")
    ok_retransmit_interval_ms: int | None = Field(default=None, ge=10, le=10000, description="补发间隔(毫秒)")
    cancel_race_window_ms: int | None = Field(
        default=None, ge=0, le=60000,
        description="竞态窗口:CANCEL 到达时若距计划接听不足该值,分机仍发 200 OK(模拟摘机交叉)",
    )
    media_loss_c2e_pct: int | None = Field(default=None, ge=0, le=100, description="媒体 c2e 方向丢包百分比(100=全丢)")
    media_loss_e2c_pct: int | None = Field(default=None, ge=0, le=100, description="媒体 e2c 方向丢包百分比(100=全丢)")
    media_delay_c2e_ms: int | None = Field(default=None, ge=0, le=10000, description="媒体 c2e 方向延迟(毫秒,复现晚到)")
    media_delay_e2c_ms: int | None = Field(default=None, ge=0, le=10000, description="媒体 e2c 方向发送延迟(毫秒,复现晚到)")
    media_probe_enabled: bool | None = Field(default=None, description="分机媒体探测开关;false 时该方向记录取不到→未知")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda: SIP, local_addr=(SIP_BIND, SIP_PORT))
    await loop.create_datagram_endpoint(lambda: MEDIA_HUB, local_addr=(MEDIA_BIND, MEDIA_PORT))
    yield


app = FastAPI(
    title="机房值班电话 SIP 抢线演练控制器",
    version="1.1.0",
    lifespan=lifespan,
    description=(
        "同时/错开呼叫两部 UDP 样例分机,只保留一路通话;接通后可按呼叫编号发起 "
        "UDP 媒体路径探测(POST /calls/{call_id}/media-probe):控制器与接通分机各从固定媒体端口 "
        "主动发一组编号包,按方向列出实发包与各自时限内收到的包(重复只计一次);"
        "单向全丢不影响另一向实测;记录取不到的方向标 unknown;轮次号全局唯一,跨轮晚到隔离。"
        "演示路径:POST /reset → POST /extensions/{name}/config(含媒体丢包/延迟旋钮)→ "
        "POST /calls 接通 → POST /calls/{call_id}/media-probe。"
    ),
)


@app.get("/")
def info() -> dict:
    return {
        "service": "duty-phone SIP forking drill controller",
        "docs": "/docs",
        "sip": f"udp:{SIP_ADVERTISE}",
        "media": f"udp:{MEDIA_ADVERTISE}",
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
    """清空控制器呼叫/探测记录,复位媒体台账,并复位两部分机。"""
    if CALL_LOCK.locked():
        raise HTTPException(409, "呼叫进行中,稍后再复位")
    CALLS.clear()
    CALLS_BY_SIP_ID.clear()
    ORPHANS.clear()
    PROBES.clear()
    MEDIA_HUB.reset()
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


# ---------------- UDP 媒体路径探测(按呼叫编号) ----------------


class MediaProbeRequest(BaseModel):
    packets: int = Field(12, ge=1, le=100, description="每个方向主动发送的编号测试包数量(双向同数)")
    interval_ms: int = Field(20, ge=1, le=1000, description="同一组内相邻包发送间隔(毫秒)")
    window_ms: int = Field(1000, ge=50, le=10000, description="每个方向各自的接收时限(毫秒),超时即冻结该向结果")
    settle_ms: int = Field(300, ge=0, le=5000, description="时限结束后额外等待(毫秒),确保分机台账定稿再取回")
    note: str = Field("", description="备注,原样写入探测结果")


class MediaProbeCreate(MediaProbeRequest):
    call_id: str = Field(..., description="呼叫编号,如 call-001(POST /calls 的返回)")


PROBES: dict[str, dict] = {}
MP_COUNTER = {"n": 0}


def _measured_block(
    code: str,
    peer: str,
    sent_entries: list[dict],
    rx_snap: dict,
    *,
    sent_source: str,
    rx_source: str,
    window_ms: int,
) -> dict:
    """组装一个"收发记录均取到"的方向结果(即使该向全丢也照常出实测)。"""
    n = len(sent_entries)
    seqs = [int(e["seq"]) for e in sent_entries]
    k = int(rx_snap["received_unique_count"])
    recv_seqs = [int(s) for s in rx_snap["received_seqs"]]
    dup = int(rx_snap["duplicate_count"])
    missing = [int(s) for s in rx_snap["missing_seqs"]]
    lost = max(n - k, 0)
    ratio = round(lost / n, 4) if n else 0.0
    if k == 0:
        verdict = "all_lost"
    elif k >= n:
        verdict = "delivered"
    else:
        verdict = "partial_loss"
    label = DIRECTION_LABELS[code]
    if verdict == "all_lost":
        summary = (
            f"{label}(对端 {peer}):固定媒体端口主动实发 {n} 个编号包;"
            f"在各自时限 {window_ms}ms 内收到 0 个包 → 该方向全部丢包;"
            f"实发与接收记录均完整,本向实测结果成立(不影响另一向出结果)"
        )
    elif verdict == "partial_loss":
        summary = (
            f"{label}(对端 {peer}):实发 {n} 包,时限内收到 {k} 个不同编号包"
            f"(重复 {dup} 次只计一次),缺失 {lost} 个 seq={missing};"
            f"丢包率 {ratio:.0%}"
        )
    else:
        summary = (
            f"{label}(对端 {peer}):实发 {n} 包,时限 {window_ms}ms 内收到 {k} 个不同编号包"
            f"(重复 {dup} 次只计一次),无丢失"
        )
    return {
        "code": code,
        "label": label,
        "peer": peer,
        "status": "measured",  # measured=收发记录齐全(含全丢);unknown=记录取不到
        "verdict": verdict,  # delivered | partial_loss | all_lost
        "sent": {
            "available": True,
            "count": n,
            "seqs": seqs,
            "packets": sent_entries,
            "source": sent_source,
        },
        "received": {
            "available": True,
            "unique_count": k,
            "seqs": recv_seqs,
            "duplicate_count": dup,
            "missing_seqs": missing,
            "window_ms": window_ms,
            "source": rx_source,
        },
        "loss": {"lost_count": lost, "loss_ratio": ratio, "missing_seqs": missing},
        "summary": summary,
        "unknown_reason": None,
    }


def _unknown_block(
    code: str,
    peer: str,
    missing_records: list[str],
    reason: str,
    partial: dict | None = None,
) -> dict:
    """收发记录任一取不到:该方向整体标未知(保留已拿到的碎片备查)。"""
    return {
        "code": code,
        "label": DIRECTION_LABELS[code],
        "peer": peer,
        "status": "unknown",
        "verdict": None,
        "sent": None,
        "received": None,
        "loss": None,
        "missing_records": missing_records,
        "partial": partial,
        "summary": (
            f"{DIRECTION_LABELS[code]}(对端 {peer}):{'、'.join(missing_records)}取不到,"
            f"按规则将该方向标为未知。原因:{reason}"
        ),
        "unknown_reason": reason,
    }


async def execute_media_probe(call: Call, req: MediaProbeRequest) -> dict:
    """一轮媒体探测的完整编排:协调分机 → 双向各发一组 → 时限收集 → 取回台账 → 组装。"""
    t0 = time.monotonic()
    events: list[dict] = []

    def log(event: str) -> None:
        events.append({"t_ms": int((time.monotonic() - t0) * 1000), "event": event})

    MP_COUNTER["n"] += 1
    # round_id 全局唯一且进每个媒体包:轮次隔离的根本保证。
    round_id = f"mp{call.number:03d}-{MP_COUNTER['n']:04d}-{uuid.uuid4().hex[:8]}"
    ext_name = call.winner or ""
    ext = EXTENSIONS[ext_name]
    peer_media = ext["media"]
    try:
        c2e_addr = split_hostport(peer_media)
    except ValueError:
        c2e_addr = None

    params = {
        "packets": req.packets,
        "interval_ms": req.interval_ms,
        "window_ms": req.window_ms,
        "settle_ms": req.settle_ms,
    }
    log(
        f"轮次 {round_id} 开始:按呼叫 {call.id} 对接通分机 {ext_name}({peer_media})"
        f"双向各发 {req.packets} 个编号包,接收时限 {req.window_ms}ms"
    )

    # 1) 控制器侧 e2c 接收台账先武装(含时限自动冻结)。
    MEDIA_HUB.arm(round_id, DIR_E2C, req.window_ms, req.packets)

    # 2) HTTP 协调分机:武装其 c2e 接收,并由分机从固定媒体端口主动发 e2c 组。
    ext_rec: dict | None = None
    start_error: str | None = None
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            resp = await client.post(
                f"{ext['http']}/media/probe",
                json={
                    "round_id": round_id,
                    "packets": req.packets,
                    "interval_ms": req.interval_ms,
                    "window_ms": req.window_ms,
                    "controller_media": MEDIA_ADVERTISE,
                },
            )
        resp.raise_for_status()
        ext_start = resp.json()
        log(f"分机 {ext_name} 接受本轮探测(其固定媒体端口 {ext_start.get('media_port')},e2c 组已发出)")
    except Exception as exc:  # noqa: BLE001 - 记录取不到走 unknown 分支
        start_error = peer_error_desc(exc)
        log(f"分机 {ext_name} 媒体探测启动失败,其侧收发记录将取不到 → 相关方向标未知:{start_error}")

    # 3) 控制器从自己的固定媒体端口主动发 c2e 组。
    c2e_entries: list[dict] = []
    c2e_task: asyncio.Task | None = None
    burst_error: str | None = None
    if MEDIA_HUB.transport is None or c2e_addr is None:
        burst_error = f"控制器媒体 UDP 端点未就绪或分机媒体地址非法({peer_media})"
        log(burst_error)
    else:
        c2e_task = asyncio.create_task(
            send_burst(
                transport=MEDIA_HUB.transport,
                addr=c2e_addr,
                round_id=round_id,
                direction=DIR_C2E,
                packets=req.packets,
                interval_ms=req.interval_ms,
                recorder=c2e_entries,
                hub=MEDIA_HUB,
            )
        )
        log(
            f"控制器从固定媒体端口 udp:{MEDIA_ADVERTISE} → {peer_media} 发出 c2e 编号组"
            f"({req.packets} 包,间隔 {req.interval_ms}ms)"
        )

    # 4) 等待各自接收时限,并等本地发送组收尾。
    await asyncio.sleep(req.window_ms / 1000)
    if c2e_task is not None:
        try:
            await asyncio.wait_for(
                c2e_task,
                timeout=max(2.0, req.packets * req.interval_ms / 1000 + 2.0),
            )
        except (asyncio.TimeoutError, TimeoutError):
            burst_error = "c2e 发送组在等待上限内未完成"
        except Exception as exc:  # noqa: BLE001
            burst_error = f"c2e 发送组异常: {type(exc).__name__}: {exc}"
    await asyncio.sleep(req.settle_ms / 1000)

    # 5) 定稿控制器 e2c 接收快照(之后到达的同轮包只进 late 审计)。
    e2c_rx = MEDIA_HUB.snapshot(round_id, DIR_E2C)
    if e2c_rx is not None:
        log(
            f"控制器 e2c 时限到并冻结:收到 {e2c_rx['received_unique_count']}/"
            f"{e2c_rx['expected_total']} 个不同编号包,重复 {e2c_rx['duplicate_count']} 次"
        )

    # 6) 取回分机侧台账(e2c 实发记录 + c2e 时限内接收快照)。
    fetch_error: str | None = None
    if start_error is None:
        try:
            async with httpx.AsyncClient(timeout=3.0) as client:
                resp = await client.get(f"{ext['http']}/media/probes/{round_id}")
            resp.raise_for_status()
            ext_rec = resp.json()
            log("已取回分机侧记录(e2c 实发组 + c2e 时限内接收去重台账)")
        except Exception as exc:  # noqa: BLE001
            fetch_error = peer_error_desc(exc)
            log(f"取回分机侧记录失败 → 相关方向标未知:{fetch_error}")

    duration_ms = int((time.monotonic() - t0) * 1000)
    remote_receive = ext_rec.get("receive") if ext_rec else None
    remote_send = ext_rec.get("send") if ext_rec else None
    remote_send_entries = remote_send.get("packets") if isinstance(remote_send, dict) else None

    # 7a) c2e:实发=控制器本地台账;接收=分机台账。任一取不到 → unknown。
    c2e_send_ok = bool(c2e_entries) and burst_error is None and MEDIA_HUB.transport is not None
    c2e_rx_ok = isinstance(remote_receive, dict)
    if c2e_send_ok and c2e_rx_ok:
        c2e_block = _measured_block(
            DIR_C2E,
            peer_media,
            c2e_entries,
            remote_receive,
            sent_source=f"controller fixed media udp:{MEDIA_ADVERTISE}",
            rx_source=f"extension {ext_name} media ledger(HTTP)",
            window_ms=req.window_ms,
        )
    else:
        missing: list[str] = []
        if not c2e_send_ok:
            missing.append("控制器 c2e 实发记录")
        if not c2e_rx_ok:
            missing.append(f"分机 {ext_name} c2e 时限内接收记录")
        reason = "; ".join(x for x in (burst_error, start_error, fetch_error) if x) or "记录缺失"
        partial = {"controller_sent": {"count": len(c2e_entries), "seqs": [e["seq"] for e in c2e_entries]}} if c2e_entries else None
        c2e_block = _unknown_block(DIR_C2E, peer_media, missing, reason, partial=partial)

    # 7b) e2c:实发=分机台账;接收=控制器本地台账。任一取不到 → unknown。
    e2c_send_ok = isinstance(remote_send_entries, list) and len(remote_send_entries) > 0
    e2c_rx_ok = e2c_rx is not None
    if e2c_send_ok and e2c_rx_ok:
        e2c_block = _measured_block(
            DIR_E2C,
            f"{ext_name} fixed media udp:{peer_media}",
            remote_send_entries,
            e2c_rx,
            sent_source=f"extension {ext_name} fixed media port(HTTP ledger)",
            rx_source=f"controller fixed media udp:{MEDIA_ADVERTISE}",
            window_ms=req.window_ms,
        )
    else:
        missing = []
        if not e2c_send_ok:
            missing.append(f"分机 {ext_name} e2c 实发记录")
        if not e2c_rx_ok:
            missing.append("控制器 e2c 时限内接收台账")
        reason = "; ".join(x for x in (start_error, fetch_error) if x) or "记录缺失"
        partial = (
            {
                "controller_received": {
                    "unique_count": e2c_rx["received_unique_count"],
                    "seqs": e2c_rx["received_seqs"],
                }
            }
            if e2c_rx is not None
            else None
        )
        e2c_block = _unknown_block(
            DIR_E2C, f"{ext_name}({peer_media})", missing, reason, partial=partial
        )

    unknown_dirs = [b["code"] for b in (c2e_block, e2c_block) if b["status"] == "unknown"]
    all_lost_dirs = [b["code"] for b in (c2e_block, e2c_block) if b.get("verdict") == "all_lost"]
    if unknown_dirs:
        conclusion = (
            f"轮次 {round_id}:{len(unknown_dirs)} 个方向收发记录取不到,已标 unknown"
            f"({','.join(unknown_dirs)});另一方向仍按实测给出结果。"
        )
    elif all_lost_dirs:
        conclusion = (
            f"轮次 {round_id}:{','.join(all_lost_dirs)} 方向在各自时限内全部丢包"
            f"(收发记录完整,实测成立);另一方向仍给出实测结果。"
        )
    else:
        conclusion = f"轮次 {round_id}:两个方向收发记录齐全,编号包在各自时限内均送达(重复包已去重)。"

    result = {
        "probe_id": round_id,
        "round_id": round_id,
        "call_id": call.id,
        "call_number": call.number,
        "note": req.note,
        "winner": ext_name,
        "extension": ext_name,
        "controller_media": f"udp:{MEDIA_ADVERTISE}",
        "extension_media": f"udp:{peer_media}",
        "params": params,
        "duration_ms": duration_ms,
        "directions": {
            "controller_to_extension": c2e_block,
            "extension_to_controller": e2c_block,
        },
        # 晚到审计:结果快照冻结后到达的旧轮包只在这里可见,不进 directions 的 received。
        "late_audit": MEDIA_HUB.late_audit(round_id),
        "extension_late_audit": (ext_rec or {}).get("late_audit"),
        "conclusion": conclusion,
        "events": events,
    }
    PROBES[round_id] = result
    log(f"探测完成,耗时 {duration_ms}ms;结论:{conclusion}")
    return result


@app.post(
    "/calls/{call_id}/media-probe",
    tags=["媒体路径探测"],
    summary="按呼叫编号发起 UDP 媒体路径探测(值班员在 /docs 的主入口)",
)
async def probe_call_media(call_id: str, req: MediaProbeRequest) -> dict:
    """电话接通后,按呼叫编号检查**接通分机(winner)**的双向 UDP 媒体路径。"""
    call = CALLS.get(call_id)
    if call is None:
        raise HTTPException(404, f"未知呼叫 {call_id};请先 POST /calls 接通,或用 GET /calls 查呼叫编号")
    if call.winner is None:
        raise HTTPException(409, f"呼叫 {call_id} 尚未接通(winner=null);媒体探测须在电话接通后按呼叫编号发起")
    return await execute_media_probe(call, req)


@app.post(
    "/media-probes",
    tags=["媒体路径探测"],
    summary="按呼叫编号发起 UDP 媒体路径探测(请求体带 call_id 的等价入口)",
)
async def create_media_probe(body: MediaProbeCreate) -> dict:
    call = CALLS.get(body.call_id)
    if call is None:
        raise HTTPException(404, f"未知呼叫 {body.call_id};请先 POST /calls 接通,或用 GET /calls 查呼叫编号")
    if call.winner is None:
        raise HTTPException(409, f"呼叫 {body.call_id} 尚未接通(winner=null);媒体探测须在电话接通后发起")
    req = MediaProbeRequest(**body.model_dump(exclude={"call_id"}))
    return await execute_media_probe(call, req)


@app.get("/media-probes", tags=["媒体路径探测"], summary="列出全部媒体探测轮次摘要")
def list_media_probes() -> list[dict]:
    return [
        {
            "probe_id": p["probe_id"],
            "call_id": p["call_id"],
            "winner": p["winner"],
            "duration_ms": p["duration_ms"],
            "directions": {k: v["status"] for k, v in p["directions"].items()},
            "verdicts": {k: v.get("verdict") for k, v in p["directions"].items()},
        }
        for p in PROBES.values()
    ]


@app.get("/media-probes/{probe_id}", tags=["媒体路径探测"], summary="回看某轮探测的完整结果")
def get_media_probe(probe_id: str) -> dict:
    p = PROBES.get(probe_id)
    if p is None:
        raise HTTPException(404, f"未知探测轮次 {probe_id}")
    out = copy.deepcopy(p)
    # 仅刷新晚到审计;directions 内的已出结果快照保持冻结不变。
    out["late_audit"] = MEDIA_HUB.late_audit(probe_id)
    return out


@app.get(
    "/calls/{call_id}/media-probes",
    tags=["媒体路径探测"],
    summary="列出某呼叫编号下的全部媒体探测轮次",
)
def list_call_media_probes(call_id: str) -> dict:
    call = CALLS.get(call_id)
    if call is None:
        raise HTTPException(404, f"未知呼叫 {call_id}")
    items = [p for p in PROBES.values() if p["call_id"] == call_id]
    return {
        "call_id": call_id,
        "count": len(items),
        "probes": [
            {
                "probe_id": p["probe_id"],
                "duration_ms": p["duration_ms"],
                "directions": {k: v["status"] for k, v in p["directions"].items()},
                "verdicts": {k: v.get("verdict") for k, v in p["directions"].items()},
            }
            for p in items
        ],
    }


@app.get("/media/status", tags=["媒体路径探测"], summary="控制器媒体端点与轮次台账状态(调试用)")
def media_status() -> dict:
    return {
        "media": f"udp:{MEDIA_ADVERTISE}",
        "bind": f"{MEDIA_BIND}:{MEDIA_PORT}",
        "bound": MEDIA_HUB.transport is not None,
        "rounds": [
            {
                "round_id": rx.round_id,
                "direction": rx.direction,
                "finalized": rx.finalized,
                "received_unique": len(rx.seen),
                "duplicates": rx.dup_count,
                "late": rx.late_count,
            }
            for rx in MEDIA_HUB.rx.values()
        ],
        "stray_count": len(MEDIA_HUB.stray),
        "malformed_count": MEDIA_HUB.malformed_count,
        "recent_events": MEDIA_HUB.events[-50:],
    }
