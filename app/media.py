"""值班电话 UDP 媒体路径探测:编号测试包协议、收发统计、去重与轮次隔离。

协议(明文一行,单个 UDP 载荷,以 ``\\n`` 结尾)::

    DMP1|<round_id>|<direction>|<seq>|<total>|<tx_ms>

- 控制器与每部分机各自绑定一个**固定媒体端口**,探测时从该端口主动发出一组
  带编号(seq=0..total-1)的测试包;``direction`` 取 ``c2e``(控制器→分机)
  或 ``e2c``(分机→控制器),方向以控制器视角命名。
- 接收方按 ``(round_id, direction)`` 维护"各自时限内"的统计:重复 seq 只计一次
  (``dup_count``);时限到达即 ``freeze()`` 快照,快照之后到达的同轮包只计入
  ``late_count/late_seqs`` 审计,**绝不回写已出结果**。
- 每轮 ``round_id`` 全局唯一(呼叫编号 + 轮次序号 + 随机串),因此上一轮晚到的包
  即使在新一轮探测期间到达,也只会落到旧轮次的定稿记录里,物理上不可能进入
  新一轮的接收集合。
- 丢包/延迟模拟为确定性 shim(无随机):``sim_drop(seq, pct)`` 用稳定散列决定
  单个编号包是否被丢;``pct=100`` 即单向全丢。
"""
from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field

MAGIC = "DMP1"
DIR_C2E = "c2e"  # controller -> extension(控制器发、分机收)
DIR_E2C = "e2c"  # extension -> controller(分机发、控制器收)
DIRECTIONS: tuple[str, ...] = (DIR_C2E, DIR_E2C)

DIRECTION_LABELS: dict[str, str] = {
    DIR_C2E: "控制器 → 接通分机",
    DIR_E2C: "接通分机 → 控制器",
}


@dataclass(frozen=True)
class MediaPacket:
    """一个编号媒体测试包。"""

    round_id: str
    direction: str
    seq: int
    total: int
    tx_ms: int  # 发送方组内相对毫秒(仅诊断用,双方时钟不互比)

    def encode(self) -> bytes:
        return (
            f"{MAGIC}|{self.round_id}|{self.direction}|{self.seq}|{self.total}|{self.tx_ms}\n"
        ).encode("utf-8")


def parse_media(data: bytes) -> MediaPacket | None:
    """解析媒体包;任何不符协议的报文返回 None(调用方计 malformed)。"""
    try:
        text = data.decode("utf-8", "replace").strip()
        parts = text.split("|")
        if len(parts) != 6 or parts[0] != MAGIC:
            return None
        round_id, direction, seq_s, total_s, tx_s = parts[1:]
        if direction not in DIRECTIONS or not round_id:
            return None
        seq, total, tx_ms = int(seq_s), int(total_s), int(tx_s)
        if seq < 0 or total < 1 or seq >= total or tx_ms < 0:
            return None
        return MediaPacket(round_id, direction, seq, total, tx_ms)
    except (ValueError, UnicodeDecodeError):
        return None


def sim_drop(seq: int, loss_pct: int) -> bool:
    """确定性按方向丢包判定。

    ``loss_pct=0`` 不丢;``>=100`` 全丢(单向全丢场景);其余百分比用
    ``(seq*37+13) % 100`` 稳定散列,同一编号每次结果一致、可复现。
    """
    if loss_pct <= 0:
        return False
    if loss_pct >= 100:
        return True
    return (seq * 37 + 13) % 100 < loss_pct


@dataclass
class RxRound:
    """单个轮次、单个方向在接收方的时限统计。"""

    round_id: str
    direction: str
    total: int
    window_ms: int
    t0: float = field(default_factory=time.monotonic)
    seen: dict[int, int] = field(default_factory=dict)  # seq -> 首次到达相对 t0 的毫秒
    dup_count: int = 0
    finalized: bool = False
    late_count: int = 0
    late_seqs: list[int] = field(default_factory=list)
    final_snapshot: dict | None = None

    def ingest(self, p: MediaPacket) -> str:
        """登记一个收到的包,返回 new / dup / late。"""
        if self.finalized:
            # 已出结果:晚到包只进审计,不动 seen / 快照。
            self.late_count += 1
            if len(self.late_seqs) < 128:
                self.late_seqs.append(p.seq)
            return "late"
        if p.seq in self.seen:
            # 重复包只算一次。
            self.dup_count += 1
            return "dup"
        self.seen[p.seq] = int((time.monotonic() - self.t0) * 1000)
        return "new"

    def _base(self) -> dict:
        seqs = sorted(self.seen)
        return {
            "round_id": self.round_id,
            "direction": self.direction,
            "window_ms": self.window_ms,
            "expected_total": self.total,
            "received_seqs": seqs,
            "received_unique_count": len(seqs),
            "duplicate_count": self.dup_count,
            "missing_seqs": [s for s in range(self.total) if s not in self.seen],
            "closed_offset_ms": int((time.monotonic() - self.t0) * 1000),
            "finalized": self.finalized,
        }

    def live_dict(self) -> dict:
        """时限未到的实时统计(不冻结)。"""
        return self._base()

    def freeze(self) -> dict:
        """时限到:生成并缓存不可变快照(重复调用返回同一快照的拷贝)。"""
        if self.final_snapshot is None:
            self.finalized = True
            self.final_snapshot = self._base()
        snap = self.final_snapshot
        return {
            **snap,
            "received_seqs": list(snap["received_seqs"]),
            "missing_seqs": list(snap["missing_seqs"]),
        }


class MediaHub(asyncio.DatagramProtocol):
    """固定媒体端口上的 UDP 协议 + 按轮次收发台账(控制器/分机共用)。"""

    def __init__(self, name: str = "media", rx_shim=None, max_events: int = 500) -> None:
        self.name = name
        self.transport: asyncio.DatagramTransport | None = None
        # key = (round_id, direction)
        self.rx: dict[tuple[str, str], RxRound] = {}
        self.stray: list[dict] = []  # 到达但没有武装轮次的包(诊断)
        self.events: list[dict] = []
        self.malformed_count = 0
        # rx_shim(packet) -> (drop: bool, delay_ms: int):分机按方向丢包/延迟旋钮
        self.rx_shim = rx_shim
        self._timers: set[asyncio.TimerHandle] = set()
        self._max_events = max_events

    # ---- 日志 ----

    def log(self, kind: str, detail: str, round_id: str | None = None) -> None:
        self.events.append(
            {
                "t_ms": int(time.monotonic() * 1000),
                "hub": self.name,
                "kind": kind,
                "detail": detail,
                "round_id": round_id,
            }
        )
        if len(self.events) > self._max_events:
            del self.events[: len(self.events) - self._max_events]

    # ---- UDP 协议 ----

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:  # type: ignore[override]
        self.transport = transport
        self.log("socket-up", f"媒体 UDP 端点就绪({self.name})")

    def datagram_received(self, data: bytes, addr) -> None:  # type: ignore[override]
        p = parse_media(data)
        if p is None:
            self.malformed_count += 1
            return
        drop, delay_ms = False, 0
        if self.rx_shim is not None:
            try:
                drop, delay_ms = self.rx_shim(p)
            except Exception:  # noqa: BLE001 - 演练台账不能被旋钮异常打断
                drop, delay_ms = False, 0
        if drop:
            self.log(
                "sim-drop-rx",
                f"{p.direction} seq={p.seq} 被按方向丢包旋钮丢弃",
                p.round_id,
            )
            return
        if delay_ms > 0:
            loop = asyncio.get_running_loop()

            def fire() -> None:
                self._timers.discard(h)
                self._ingest(p, addr)

            h = loop.call_later(delay_ms / 1000, fire)
            self._timers.add(h)
            return
        self._ingest(p, addr)

    def _ingest(self, p: MediaPacket, addr) -> None:
        rx = self.rx.get((p.round_id, p.direction))
        if rx is None:
            self.stray.append(
                {
                    "t_ms": int(time.monotonic() * 1000),
                    "round_id": p.round_id,
                    "direction": p.direction,
                    "seq": p.seq,
                    "from": f"{addr[0]}:{addr[1]}",
                }
            )
            if len(self.stray) > 100:
                del self.stray[:-100]
            self.log(
                "stray",
                f"{p.direction} {p.round_id} seq={p.seq} 无对应轮次接收台账",
                p.round_id,
            )
            return
        outcome = rx.ingest(p)
        if outcome == "late":
            self.log(
                "late-after-close",
                f"{p.direction} seq={p.seq} 在时限冻结后到达:只记 late 审计,不改已出结果",
                p.round_id,
            )
        elif outcome == "dup":
            self.log(
                "dup",
                f"{p.direction} seq={p.seq} 重复包:去重,只计一次",
                p.round_id,
            )

    # ---- 轮次台账 ----

    def arm(self, round_id: str, direction: str, window_ms: int, total: int) -> RxRound:
        """为即将到来的某方向接收武装一个轮次,并安排时限到自动冻结。"""
        rx = RxRound(round_id=round_id, direction=direction, total=total, window_ms=window_ms)
        self.rx[(round_id, direction)] = rx
        loop = asyncio.get_running_loop()
        h = loop.call_later(window_ms / 1000, self._finalize_timer, round_id, direction)
        self._timers.add(h)
        self.log(
            "arm-rx",
            f"{direction} 接收时限 {window_ms}ms,期望 {total} 个编号包",
            round_id,
        )
        return rx

    def _finalize_timer(self, round_id: str, direction: str) -> None:
        rx = self.rx.get((round_id, direction))
        if rx is not None:
            rx.freeze()
            self.log("window-close", f"{direction} 时限到,结果快照冻结", round_id)

    def snapshot(self, round_id: str, direction: str) -> dict | None:
        """取(并确保已冻结)某方向的结果快照。"""
        rx = self.rx.get((round_id, direction))
        if rx is None:
            return None
        return rx.freeze()

    def late_audit(self, round_id: str) -> dict[str, dict]:
        """某轮次两个方向在冻结后收到的晚到包审计(独立于已冻结结果)。"""
        audit: dict[str, dict] = {}
        for (rid, direction), rx in self.rx.items():
            if rid == round_id:
                audit[direction] = {
                    "finalized": rx.finalized,
                    "late_count": rx.late_count,
                    "late_seqs": list(rx.late_seqs),
                }
        return audit

    def reset(self) -> None:
        """清场:取消所有待定定时器(延迟受理/延迟发送/冻结)并清空台账。"""
        for h in list(self._timers):
            h.cancel()
        self._timers.clear()
        self.rx.clear()
        self.stray.clear()
        self.events.clear()
        self.malformed_count = 0


async def send_burst(
    *,
    transport: asyncio.DatagramTransport | None,
    addr: tuple[str, int],
    round_id: str,
    direction: str,
    packets: int,
    interval_ms: int,
    loss_pct: int = 0,
    delay_ms: int = 0,
    recorder: list[dict] | None = None,
    hub: MediaHub | None = None,
) -> list[dict]:
    """从固定媒体端口主动发出一组编号测试包。

    ``recorder`` 逐条记录"实发组"台账:``seq/t_ms/path``。
    模拟旋钮:``loss_pct`` 确定性丢包(被丢包 ``path=sim_dropped``,不上线);
    ``delay_ms`` 把每个包的实际上线时刻延后(模拟链路延迟/晚到)。
    """
    entries: list[dict] = recorder if recorder is not None else []
    start = time.monotonic()
    loop = asyncio.get_running_loop()
    for seq in range(packets):
        t_ms = int((time.monotonic() - start) * 1000)
        pkt = MediaPacket(round_id, direction, seq, packets, t_ms)
        payload = pkt.encode()
        if sim_drop(seq, loss_pct):
            entries.append({"seq": seq, "t_ms": t_ms, "path": "sim_dropped"})
            if hub is not None:
                hub.log(
                    "sim-tx-drop",
                    f"{direction} seq={seq} 被发送方向丢包旋钮丢弃(模拟丢包)",
                    round_id,
                )
        elif delay_ms > 0 and transport is not None:
            def send_later(payload: bytes = payload) -> None:
                if hub is not None:
                    hub._timers.discard(h)  # type: ignore[name-defined]
                transport.sendto(payload, addr)

            h = loop.call_later(delay_ms / 1000, send_later)
            if hub is not None:
                hub._timers.add(h)
            entries.append({"seq": seq, "t_ms": t_ms, "path": f"delayed_{delay_ms}ms"})
        elif transport is not None:
            transport.sendto(payload, addr)
            entries.append({"seq": seq, "t_ms": t_ms, "path": "sent"})
        else:
            entries.append({"seq": seq, "t_ms": t_ms, "path": "no_transport"})
        if interval_ms > 0 and seq < packets - 1:
            await asyncio.sleep(interval_ms / 1000)
    return entries
