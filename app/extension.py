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

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, ConfigDict, Field

from .media import DIR_C2E, DIR_E2C, MediaHub, send_burst, sim_drop
from .sip import SipMessage, build_response, parse

EXT_NAME = os.getenv("EXT_NAME", "ext-a")
EXT_USER = os.getenv("EXT_USER", "1001")
SIP_BIND = os.getenv("SIP_BIND", "0.0.0.0")
SIP_PORT = int(os.getenv("SIP_PORT", "5061"))
SIP_ADVERTISE = os.getenv("SIP_ADVERTISE", f"127.0.0.1:{SIP_PORT}")

# 固定媒体端口:探测时本分支从该端口主动发 e2c 编号包,并在该端口收 c2e 包。
MEDIA_BIND = os.getenv("MEDIA_BIND", "0.0.0.0")
MEDIA_PORT = int(os.getenv("MEDIA_PORT", "5004"))

CONFIG: dict = {
    "answer_delay_ms": int(os.getenv("ANSWER_DELAY_MS", "1000")),
    "ok_retransmits": int(os.getenv("OK_RETRANSMITS", "1")),
    "ok_retransmit_interval_ms": int(os.getenv("OK_RETRANSMIT_INTERVAL_MS", "400")),
    "cancel_race_window_ms": int(os.getenv("CANCEL_RACE_WINDOW_MS", "0")),
    # 媒体路径演练旋钮(可在线改):按方向确定性丢包百分比 / 延迟毫秒 / 探测总开关。
    "media_loss_c2e_pct": int(os.getenv("MEDIA_LOSS_C2E_PCT", "0")),
    "media_loss_e2c_pct": int(os.getenv("MEDIA_LOSS_E2C_PCT", "0")),
    "media_delay_c2e_ms": int(os.getenv("MEDIA_DELAY_C2E_MS", "0")),
    "media_delay_e2c_ms": int(os.getenv("MEDIA_DELAY_E2C_MS", "0")),
    "media_probe_enabled": os.getenv("MEDIA_PROBE_ENABLED", "1") not in ("0", "false", "False"),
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


def _media_rx_shim(packet) -> tuple[bool, int]:
    """c2e(控制器→本分机)接收方向的丢包/延迟模拟旋钮。"""
    drop = sim_drop(packet.seq, int(CONFIG.get("media_loss_c2e_pct", 0) or 0))
    delay = int(CONFIG.get("media_delay_c2e_ms", 0) or 0)
    return drop, delay


MEDIA_HUB = MediaHub(name=EXT_NAME, rx_shim=_media_rx_shim)

# 本轮媒体探测在分机侧的会话记录:round_id -> {params, send_entries, burst_done, ...}
MEDIA_SESSIONS: dict[str, dict] = {}
MEDIA_TASKS: set[asyncio.Task] = set()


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
    model_config = ConfigDict(extra="allow")  # 允许未知演练旋钮原样落 CONFIG

    answer_delay_ms: int | None = Field(default=None, ge=0, le=60000, description="接听延迟(毫秒)")
    ok_retransmits: int | None = Field(default=None, ge=0, le=5, description="200 OK 无条件补发份数")
    ok_retransmit_interval_ms: int | None = Field(default=None, ge=10, le=10000, description="补发间隔(毫秒)")
    cancel_race_window_ms: int | None = Field(
        default=None, ge=0, le=60000,
        description="竞态窗口:CANCEL 到达时若距计划接听不足该值,仍发 200 OK(模拟摘机交叉),不回 487",
    )
    media_loss_c2e_pct: int | None = Field(
        default=None, ge=0, le=100,
        description="媒体 c2e(控制器→本分机)方向确定性丢包百分比;100=该向全丢(作用于媒体接收)",
    )
    media_loss_e2c_pct: int | None = Field(
        default=None, ge=0, le=100,
        description="媒体 e2c(本分机→控制器)方向确定性丢包百分比;100=该向全丢(作用于媒体发送)",
    )
    media_delay_c2e_ms: int | None = Field(
        default=None, ge=0, le=10000,
        description="媒体 c2e 方向延迟(毫秒),延迟受理编号包,用于复现跨轮晚到",
    )
    media_delay_e2c_ms: int | None = Field(
        default=None, ge=0, le=10000,
        description="媒体 e2c 方向发送延迟(毫秒),延迟上线编号包,用于复现跨轮晚到",
    )
    media_probe_enabled: bool | None = Field(
        default=None, description="媒体探测总开关;false 时 POST /media/probe 返回 503(演练记录取不到→未知)"
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda: SIP, local_addr=(SIP_BIND, SIP_PORT))
    await loop.create_datagram_endpoint(lambda: MEDIA_HUB, local_addr=(MEDIA_BIND, MEDIA_PORT))
    log("--", f"SIP/UDP 监听 {SIP_BIND}:{SIP_PORT};媒体/UDP 固定端口 {MEDIA_BIND}:{MEDIA_PORT}")
    yield


app = FastAPI(
    title=f"SIP 样例分机 {EXT_NAME}",
    version="1.1.0",
    lifespan=lifespan,
    description=(
        "UDP 样例分机(UAS)+ UDP 媒体路径探测端点。"
        "POST /config 可在线调整接听延迟、200 OK 重发与媒体按方向丢包/延迟旋钮;"
        "控制器在接通后 POST /media/probe 协调本轮探测,GET /media/probes/{round_id} 取收发台账。"
    ),
)


@app.get("/")
def info() -> dict:
    return {
        "name": EXT_NAME,
        "user": EXT_USER,
        "sip": f"udp:{SIP_ADVERTISE}",
        "media": f"udp:{MEDIA_BIND}:{MEDIA_PORT}",
        "config": CONFIG,
        "dialogs": [d.to_dict() for d in DIALOGS.values()],
        "media_rounds": [
            {"round_id": rx.round_id, "direction": rx.direction, "finalized": rx.finalized,
             "received": len(rx.seen), "late": rx.late_count}
            for rx in MEDIA_HUB.rx.values()
        ],
    }


@app.get("/config")
def get_config() -> dict:
    return CONFIG


@app.post("/config")
def set_config(cfg: ExtConfig) -> dict:
    updates = cfg.model_dump(exclude_none=True)
    for key, value in updates.items():
        CONFIG[key] = value
    log("--", f"配置更新: {updates}")
    return CONFIG


@app.get("/events")
def get_events() -> list[dict]:
    return EVENTS


# ---------------- UDP 媒体路径探测(分机侧) ----------------


class MediaProbeStart(BaseModel):
    round_id: str = Field(min_length=1, max_length=160, description="控制器生成的全局唯一轮次号")
    packets: int = Field(12, ge=1, le=100, description="每组编号测试包数量(双向同数)")
    interval_ms: int = Field(20, ge=1, le=1000, description="组内发送间隔(毫秒)")
    window_ms: int = Field(1000, ge=50, le=10000, description="本侧接收时限(毫秒)")
    controller_media: str = Field(description="控制器固定媒体端口 host:port,e2c 组发往这里")


async def _run_ext_e2c_burst(sess: dict, body: MediaProbeStart) -> None:
    """分机从固定媒体端口主动发 e2c 编号组;丢包/延迟旋钮在 send_burst 内生效。"""
    try:
        await send_burst(
            transport=MEDIA_HUB.transport,
            addr=sess["controller_addr"],
            round_id=body.round_id,
            direction=DIR_E2C,
            packets=body.packets,
            interval_ms=body.interval_ms,
            loss_pct=int(CONFIG.get("media_loss_e2c_pct", 0) or 0),
            delay_ms=int(CONFIG.get("media_delay_e2c_ms", 0) or 0),
            recorder=sess["send_entries"],
            hub=MEDIA_HUB,
        )
    except Exception as exc:  # noqa: BLE001 - 记录异常,让控制器能取到台账并判未知
        log("media", f"e2c 发送组异常: {type(exc).__name__}: {exc}", body.round_id)
    finally:
        sess["burst_done"] = True


@app.post("/media/probe", tags=["媒体探测"])
async def media_probe_start(body: MediaProbeStart) -> dict:
    """接受控制器协调的一轮探测:武装 c2e 接收台账,并立即主动发 e2c 编号组。"""
    if not CONFIG.get("media_probe_enabled", True):
        # 演练故障注入:模拟分机媒体面记录取不到,控制器据此把方向标未知。
        raise HTTPException(
            status_code=503,
            detail=f"分机 {EXT_NAME} 媒体探测已被 media_probe_enabled=false 关闭",
        )
    host, _, port_s = body.controller_media.rpartition(":")
    if not host or not port_s.isdigit():
        raise HTTPException(400, f"controller_media 必须是 host:port,收到 {body.controller_media!r}")
    addr = (host, int(port_s))
    MEDIA_HUB.arm(body.round_id, DIR_C2E, body.window_ms, body.packets)
    sess = {
        "round_id": body.round_id,
        "params": {
            "packets": body.packets,
            "interval_ms": body.interval_ms,
            "window_ms": body.window_ms,
        },
        "controller_media": body.controller_media,
        "controller_addr": addr,
        "send_entries": [],
        "burst_done": False,
        "started_at_ms": now_ms(),
    }
    MEDIA_SESSIONS[body.round_id] = sess
    task = asyncio.get_running_loop().create_task(_run_ext_e2c_burst(sess, body))
    MEDIA_TASKS.add(task)
    task.add_done_callback(MEDIA_TASKS.discard)
    log(
        "media",
        f"接受探测 {body.round_id}:c2e 接收时限 {body.window_ms}ms 武装;"
        f"e2c 主动发 {body.packets} 个编号包 → {body.controller_media}"
        f"(loss_e2c={CONFIG.get('media_loss_e2c_pct')}%, delay_e2c={CONFIG.get('media_delay_e2c_ms')}ms)",
        body.round_id,
    )
    return {
        "accepted": True,
        "round_id": body.round_id,
        "extension": EXT_NAME,
        "media_port": MEDIA_PORT,
        "c2e_rx_armed": True,
    }


@app.get("/media/probes/{round_id}", tags=["媒体探测"])
def media_probe_record(round_id: str) -> dict:
    """取本轮分机侧台账:e2c 实发记录 + c2e 时限内接收快照(去重) + 晚到审计。"""
    sess = MEDIA_SESSIONS.get(round_id)
    if sess is None:
        raise HTTPException(404, f"分机 {EXT_NAME} 没有轮次 {round_id} 的媒体记录(可能已 /reset)")
    rx = MEDIA_HUB.rx.get((round_id, DIR_C2E))
    if rx is not None and rx.finalized:
        receive = rx.freeze()
    elif rx is not None:
        receive = rx.live_dict()
    else:
        receive = None
    return {
        "round_id": round_id,
        "extension": EXT_NAME,
        "media_port": MEDIA_PORT,
        "params": sess["params"],
        "send": {
            "direction": DIR_E2C,
            "count": len(sess["send_entries"]),
            "done": sess["burst_done"],
            "packets": list(sess["send_entries"]),
        },
        "receive": receive,
        "late_audit": MEDIA_HUB.late_audit(round_id),
        "knobs": {
            k: CONFIG.get(k)
            for k in (
                "media_loss_c2e_pct",
                "media_loss_e2c_pct",
                "media_delay_c2e_ms",
                "media_delay_e2c_ms",
                "media_probe_enabled",
            )
        },
    }


@app.get("/media/events", tags=["媒体探测"])
def media_events() -> list[dict]:
    """媒体端点事件台账(武装/去重/晚到/模拟丢包/流浪包)。"""
    return MEDIA_HUB.events[-500:]


@app.post("/reset")
async def reset() -> dict:
    global T0
    for d in DIALOGS.values():
        d.cancel_tasks()
    DIALOGS.clear()
    EVENTS.clear()
    T0 = time.monotonic()
    for t in list(MEDIA_TASKS):
        t.cancel()
    MEDIA_TASKS.clear()
    MEDIA_SESSIONS.clear()
    MEDIA_HUB.reset()
    log("--", "已复位(含 SIP 对话与媒体轮次台账)")
    return {"reset": True, "name": EXT_NAME}
