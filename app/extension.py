"""UDP 样例分机(SIP UAS):接听延迟、200 OK 重发次数/间隔均可在线调整。

演练要点:
- 收到 INVITE 后立即回 100 Trying + 180 Ringing,answer_delay_ms 后回 200 OK。
- ok_retransmits 是演练旋钮:200 OK 发出后,无论是否收到 ACK/BYE,
  都会按 ok_retransmit_interval_ms 间隔再补发 N 份拷贝,模拟"重发/在途重复"。
- CANCEL 先于 200 OK 到达:回 200 OK(CANCEL)+ 487(INVITE);若 200 OK 已发出
  (与 CANCEL 交叉),只回 200 OK(CANCEL),不发 487。
"""
from __future__ import annotations

import asyncio
import os
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI
from pydantic import BaseModel, Field

from .sip import SipMessage, build_response, parse

EXT_NAME = os.getenv("EXT_NAME", "ext-a")
EXT_USER = os.getenv("EXT_USER", "1001")
SIP_BIND = os.getenv("SIP_BIND", "0.0.0.0")
SIP_PORT = int(os.getenv("SIP_PORT", "5061"))
SIP_ADVERTISE = os.getenv("SIP_ADVERTISE", f"127.0.0.1:{SIP_PORT}")

CONFIG: dict = {
    "answer_delay_ms": int(os.getenv("ANSWER_DELAY_MS", "1000")),
    "ok_retransmits": int(os.getenv("OK_RETRANSMITS", "1")),
    "ok_retransmit_interval_ms": int(os.getenv("OK_RETRANSMIT_INTERVAL_MS", "400")),
    "cancel_race_window_ms": int(os.getenv("CANCEL_RACE_WINDOW_MS", "0")),
}

EVENTS: list[dict] = []
T0 = time.monotonic()


def now_ms() -> int:
    return int((time.monotonic() - T0) * 1000)


def log(direction: str, event: str, call_id: str | None = None) -> None:
    EVENTS.append({"t_ms": now_ms(), "dir": direction, "event": event, "call_id": call_id})


def contact() -> str:
    return f"<sip:{EXT_USER}@{SIP_ADVERTISE}>"


class Dialog:
    """分机侧按 Call-ID 维护的对话状态。"""

    def __init__(self, invite: SipMessage, addr) -> None:
        self.invite = invite
        self.addr = addr
        self.call_id = invite.h("call-id") or "?"
        self.to_tag = uuid.uuid4().hex[:8]
        self.state = "proceeding"  # proceeding -> answered -> established | cancelled -> terminated
        self.ok_sent = False
        self.answer_due_at: float | None = None  # 计划接听时刻(monotonic 秒)
        self.tasks: list[asyncio.Task] = []

    def cancel_tasks(self) -> None:
        for t in self.tasks:
            t.cancel()
        self.tasks.clear()

    def to_dict(self) -> dict:
        return {
            "call_id": self.call_id,
            "state": self.state,
            "to_tag": self.to_tag,
            "ok_sent": self.ok_sent,
        }


DIALOGS: dict[str, Dialog] = {}


class ExtensionSIP(asyncio.DatagramProtocol):
    transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr) -> None:
        try:
            msg = parse(data)
        except Exception as exc:  # noqa: BLE001 - 演练程序,容错即可
            log("rx", f"无法解析的报文 from {addr}: {exc}")
            return
        if not msg.is_request:
            log("rx", f"忽略意外的响应 {msg.code} {msg.reason}")
            return
        handler = {
            "INVITE": on_invite,
            "CANCEL": on_cancel,
            "ACK": on_ack,
            "BYE": on_bye,
        }.get(msg.method or "")
        if handler is None:
            self.reply(build_response(501, msg), addr)
            return
        handler(msg, addr)

    def reply(self, payload: bytes, addr) -> None:
        self.transport.sendto(payload, addr)


SIP = ExtensionSIP()


def ok_bytes(d: Dialog) -> bytes:
    return build_response(200, d.invite, to_tag=d.to_tag, contact=contact())


def send_ok(d: Dialog) -> None:
    d.ok_sent = True
    d.state = "answered"
    SIP.reply(ok_bytes(d), d.addr)
    log("tx", "200 OK (INVITE)", d.call_id)
    # 演练旋钮:无条件补发 N 份 200 OK(模拟重发/在途重复),即使之后收到 ACK/BYE
    n = CONFIG["ok_retransmits"]
    interval = CONFIG["ok_retransmit_interval_ms"]
    for i in range(1, n + 1):
        d.tasks.append(asyncio.get_running_loop().create_task(resend_ok_later(d, i, interval)))


async def answer_later(d: Dialog, delay_ms: int) -> None:
    try:
        await asyncio.sleep(delay_ms / 1000)
    except asyncio.CancelledError:
        return
    send_ok(d)


async def resend_ok_later(d: Dialog, i: int, interval_ms: int) -> None:
    try:
        await asyncio.sleep(interval_ms * i / 1000)
    except asyncio.CancelledError:
        return
    SIP.reply(ok_bytes(d), d.addr)
    log("tx", f"200 OK 重发 #{i}(演练旋钮,无条件补发)", d.call_id)


def on_invite(msg: SipMessage, addr) -> None:
    call_id = msg.h("call-id") or "?"
    old = DIALOGS.get(call_id)
    if old is not None and old.state != "terminated":
        log("rx", f"INVITE 重发? branch={msg.via_branch} -> 忽略", call_id)
        return
    d = Dialog(msg, addr)
    DIALOGS[call_id] = d
    log("rx", f"INVITE branch={msg.via_branch}", call_id)
    SIP.reply(build_response(100, msg), addr)
    SIP.reply(build_response(180, msg, to_tag=d.to_tag, contact=contact()), addr)
    log("tx", f"100 Trying / 180 Ringing,{CONFIG['answer_delay_ms']} ms 后接听", call_id)
    delay_ms = CONFIG["answer_delay_ms"]
    d.answer_due_at = time.monotonic() + delay_ms / 1000
    d.tasks.append(asyncio.get_running_loop().create_task(answer_later(d, delay_ms)))


def on_cancel(msg: SipMessage, addr) -> None:
    call_id = msg.h("call-id") or "?"
    d = DIALOGS.get(call_id)
    log("rx", "CANCEL", call_id)
    SIP.reply(build_response(200, msg), addr)
    log("tx", "200 OK (CANCEL)", call_id)
    if d is None:
        return
    if not d.ok_sent:
        remaining_ms = (
            (d.answer_due_at - time.monotonic()) * 1000 if d.answer_due_at is not None else float("inf")
        )
        if remaining_ms <= CONFIG["cancel_race_window_ms"]:
            # 演练旋钮:摘机已在进行(接听时刻落在竞态窗口内)——照常发 200 OK,
            # 与 CANCEL 交叉,不回 487。用于确定性复现"迟到的 200 OK"。
            d.cancel_tasks()
            log("--", f"CANCEL 到达时距接听仅剩 {remaining_ms:.0f} ms(竞态窗口内)-> 仍发 200 OK", call_id)
            send_ok(d)
            return
        d.cancel_tasks()
        d.state = "cancelled"
        SIP.reply(build_response(487, d.invite, to_tag=d.to_tag), addr)
        log("tx", "487 Request Terminated (INVITE)", call_id)
    else:
        log("--", "CANCEL 与已发出的 200 OK 交叉 -> 不回 487", call_id)


def on_ack(msg: SipMessage, addr) -> None:
    call_id = msg.h("call-id") or "?"
    d = DIALOGS.get(call_id)
    if d is None:
        log("rx", "ACK(未知对话)", call_id)
        return
    if d.state == "answered":
        d.state = "established"
        log("rx", "ACK -> 对话建立", call_id)
    elif d.state == "established":
        log("rx", "ACK(针对重发的 200 OK)-> 照常吸收", call_id)
    elif d.state == "cancelled":
        d.state = "terminated"
        log("rx", "ACK(针对 487)-> 对话结束", call_id)
    else:
        log("rx", f"ACK(状态 {d.state})", call_id)


def on_bye(msg: SipMessage, addr) -> None:
    call_id = msg.h("call-id") or "?"
    d = DIALOGS.get(call_id)
    log("rx", "BYE", call_id)
    SIP.reply(build_response(200, msg), addr)
    log("tx", "200 OK (BYE)", call_id)
    if d is not None:
        d.state = "terminated"


# ---------------- HTTP 管理面 ----------------


class ExtConfig(BaseModel):
    answer_delay_ms: int | None = Field(default=None, ge=0, le=60000, description="接听延迟(毫秒)")
    ok_retransmits: int | None = Field(default=None, ge=0, le=5, description="200 OK 无条件补发份数")
    ok_retransmit_interval_ms: int | None = Field(default=None, ge=10, le=10000, description="补发间隔(毫秒)")
    cancel_race_window_ms: int | None = Field(
        default=None, ge=0, le=60000,
        description="竞态窗口:CANCEL 到达时若距计划接听不足该值,仍发 200 OK(模拟摘机交叉),不回 487",
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda: SIP, local_addr=(SIP_BIND, SIP_PORT))
    log("--", f"SIP/UDP 监听 {SIP_BIND}:{SIP_PORT}")
    yield


app = FastAPI(
    title=f"SIP 样例分机 {EXT_NAME}",
    version="1.0.0",
    lifespan=lifespan,
    description="UDP 样例分机(UAS)。POST /config 可在线调整接听延迟与 200 OK 重发参数。",
)


@app.get("/")
def info() -> dict:
    return {
        "name": EXT_NAME,
        "user": EXT_USER,
        "sip": f"udp:{SIP_ADVERTISE}",
        "config": CONFIG,
        "dialogs": [d.to_dict() for d in DIALOGS.values()],
    }


@app.get("/config")
def get_config() -> dict:
    return CONFIG


@app.post("/config")
def set_config(cfg: ExtConfig) -> dict:
    for key, value in cfg.model_dump(exclude_none=True).items():
        CONFIG[key] = value
    log("--", f"配置更新: {cfg.model_dump(exclude_none=True)}")
    return CONFIG


@app.get("/events")
def get_events() -> list[dict]:
    return EVENTS


@app.post("/reset")
def reset() -> dict:
    global T0
    for d in DIALOGS.values():
        d.cancel_tasks()
    DIALOGS.clear()
    EVENTS.clear()
    T0 = time.monotonic()
    log("--", "已复位")
    return {"reset": True, "name": EXT_NAME}
