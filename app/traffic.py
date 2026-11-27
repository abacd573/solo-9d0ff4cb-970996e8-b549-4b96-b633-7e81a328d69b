"""上联口排队发包演练的核心领域逻辑（不依赖 FastAPI，可独立单测）。

模型
----
- 每条报文 :class:`Packet` 入队时按所属连接的 *固化出口* 进入对应上联口的
  FIFO 队列，成功入队才分配全局单调递增的报文编号；
- 每个上联口 :class:`PortState` 维护独立的缓冲与发送进度：
  - 待发和发了一半的报文都按 **整包大小** 占用缓冲，整包发完或被丢弃时
    才一次性释放整包缓冲；
  - ``advance(duration_ms)`` 按口上配置的固定速率（字节/毫秒）算出本次
    发送额度，严格按入队顺序从队头发送；队头报文可以只发一部分，剩余
    字节留待下次推进；队列空了以后本次剩余额度直接作废；
- 结束连接时，按“连接号 + 接入代号（generation）”识别本连接尚未发送
  （``sent_bytes == 0``）的报文并丢弃；已经发出部分字节的报文保留在
  原口队列里，由后续推进沿原口发完；同号重接会拿到新的代号，新报文与
  旧连接的在途报文互不影响。

并发约定
--------
每个口一把独立的 :class:`threading.RLock`，推进只拿本口锁，因此推进一个
口不会阻塞其他口的入队/推进。需要同时触碰连接表与口队列的操作
（入队、结束连接、重置）由 :class:`~app.ecmp.SwitchState` 外层的全局锁
串行化，且锁顺序固定为“全局锁 → 口锁”，不存在反向获取，故无死锁路径。
报文编号由独立的编号锁分配，避免跨口入队在编号上互相阻塞。
"""

from __future__ import annotations

import os
import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

# 每个口保留的已发/丢弃历史上限，防止长时间演练时列表无限增长。
HISTORY_LIMIT = 200

# 启动默认值：每个上联口 4096 字节缓冲、10 字节/毫秒（=10 KB/s）固定速率。
DEFAULT_BUFFER_CAPACITY = 4096
DEFAULT_RATE_BYTES_PER_MS = 10.0

# 环境变量名（compose.yaml 可直接覆盖）：
#   ECMP_BUFFER_CAPACITIES="4096,4096,4096"
#   ECMP_EGRESS_RATES_BPS="10000,10000,10000"  （字节/秒）
ENV_BUFFER_CAPACITIES = "ECMP_BUFFER_CAPACITIES"
ENV_EGRESS_RATES_BPS = "ECMP_EGRESS_RATES_BPS"


# --------------------------------------------------------------------------- #
# 错误类型
# --------------------------------------------------------------------------- #
class TrafficError(Exception):
    """发包演练领域错误基类，``code`` 用于映射 HTTP 状态码。"""

    code = "traffic_error"
    http_status = 400

    def __init__(self, message: str = "") -> None:
        super().__init__(message or self.code)
        self.message = message or self.code


class InvalidPacketSize(TrafficError):
    code = "invalid_packet_size"
    http_status = 422


class InvalidPortConfig(TrafficError):
    code = "invalid_port_config"
    http_status = 422


class PacketNotFound(TrafficError):
    code = "packet_not_found"
    http_status = 404


# --------------------------------------------------------------------------- #
# 报文与口状态
# --------------------------------------------------------------------------- #
@dataclass
class Packet:
    """一条入队报文。``sent_bytes`` 是可变的发送进度，其余字段不变。"""

    packet_id: int
    connection_id: str
    generation: int
    port: int
    size: int
    sent_bytes: int = 0

    @property
    def remaining_bytes(self) -> int:
        return self.size - self.sent_bytes

    @property
    def is_complete(self) -> bool:
        return self.sent_bytes >= self.size

    def status(self) -> str:
        """队列内报文状态：完全没发过为 ``queued``，发了一部分为 ``sending``。"""
        return "sending" if self.sent_bytes > 0 else "queued"

    def to_dict(self) -> dict:
        return {
            "packet_id": self.packet_id,
            "id": self.packet_id,
            "connection_id": self.connection_id,
            "connection": self.connection_id,
            "generation": self.generation,
            "port": self.port,
            "egress_port": self.port,
            "bytes": self.size,
            "size": self.size,
            "sent_bytes": self.sent_bytes,
            "remaining_bytes": self.remaining_bytes,
            "status": "sent" if self.is_complete else self.status(),
        }


@dataclass
class PortState:
    """单个上联口的缓冲、队列与发送进度。"""

    port: int
    buffer_capacity: int
    rate_bytes_per_ms: float
    queue: deque[Packet] = field(default_factory=deque)
    sent_packets: deque[Packet] = field(default_factory=deque)
    dropped_packets: deque[dict] = field(default_factory=deque)
    buffer_used: int = 0
    total_sent_count: int = 0
    total_dropped_count: int = 0
    lock: threading.RLock = field(default_factory=threading.RLock)

    def available_buffer(self) -> int:
        return self.buffer_capacity - self.buffer_used

    def buffer_view(self) -> dict:
        return {
            "port": self.port,
            "capacity": self.buffer_capacity,
            "buffer_capacity_bytes": self.buffer_capacity,
            "used": self.buffer_used,
            "buffer_used_bytes": self.buffer_used,
            "available": self.available_buffer(),
            "available_buffer_bytes": self.available_buffer(),
        }

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "port": self.port,
                "name": f"uplink-{self.port}",
                "rate_bytes_per_ms": self.rate_bytes_per_ms,
                "rate": self.rate_bytes_per_ms,
                **self.buffer_view(),
                "buffer": self.buffer_view(),
                "queue_depth": len(self.queue),
                "queued_packets": [p.to_dict() for p in self.queue],
                "queued_packet_ids": [p.packet_id for p in self.queue],
                "sent_packet_ids": [p.packet_id for p in self.sent_packets],
                "sent_packets": [p.to_dict() for p in self.sent_packets],
                "sent_count": self.total_sent_count,
                "dropped_packets": list(self.dropped_packets),
                "dropped_count": self.total_dropped_count,
            }


# --------------------------------------------------------------------------- #
# 流量管理器：所有口的集合 + 全局报文编号
# --------------------------------------------------------------------------- #
class TrafficManager:
    def __init__(
        self,
        buffer_capacities: list[int],
        rates_bytes_per_ms: list[float],
        history_limit: int = HISTORY_LIMIT,
    ) -> None:
        if len(buffer_capacities) != len(rates_bytes_per_ms):
            raise InvalidPortConfig(
                "buffer_capacities and rates must have the same length"
            )
        self._ports: list[PortState] = []
        for port, (capacity, rate) in enumerate(
            zip(buffer_capacities, rates_bytes_per_ms)
        ):
            if not isinstance(capacity, int) or capacity < 1:
                raise InvalidPortConfig(
                    f"buffer capacity for port {port} must be a positive integer"
                )
            if rate <= 0:
                raise InvalidPortConfig(
                    f"egress rate for port {port} must be positive"
                )
            self._ports.append(
                PortState(
                    port=port,
                    buffer_capacity=int(capacity),
                    rate_bytes_per_ms=float(rate),
                )
            )
        self._id_lock = threading.Lock()
        self._next_packet_id = 1
        self.history_limit = history_limit

    # ----- 配置读取 -----
    @property
    def port_count(self) -> int:
        return len(self._ports)

    def port(self, port: int) -> PortState:
        return self._ports[port]

    def port_lock(self, port: int) -> threading.RLock:
        """暴露口锁供测试验证“口间不互相阻塞”，业务代码不应直接持有。"""
        return self._ports[port].lock

    def capacities(self) -> list[int]:
        return [ps.buffer_capacity for ps in self._ports]

    def rates(self) -> list[float]:
        return [ps.rate_bytes_per_ms for ps in self._ports]

    def _allocate_packet_id(self) -> int:
        with self._id_lock:
            packet_id = self._next_packet_id
            self._next_packet_id += 1
            return packet_id

    # ----- 入队 -----
    def enqueue(
        self, connection_id: str, generation: int, port: int, size: int
    ) -> dict:
        """报文按连接固化出口入队；整包装不下时返回丢包结果（不占编号）。"""
        if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
            raise InvalidPacketSize(
                f"packet size must be a positive integer, got {size!r}"
            )
        ps = self._ports[port]
        with ps.lock:
            buffer_view = ps.buffer_view()
            if size > ps.available_buffer():
                result = {
                    "status": "dropped",
                    "queued": False,
                    "dropped": True,
                    "packet_id": None,
                    "id": None,
                    "connection_id": connection_id,
                    "connection": connection_id,
                    "generation": generation,
                    "port": port,
                    "egress_port": port,
                    "bytes": size,
                    "size": size,
                    "reason": "buffer_full",
                    "message": (
                        f"port {port} buffer cannot fit a {size}-byte packet: "
                        f"only {ps.available_buffer()} bytes available"
                    ),
                    "buffer": buffer_view,
                }
                drop_record = {k: result[k] for k in (
                    "packet_id", "connection_id", "generation", "port",
                    "bytes", "reason",
                )}
                drop_record["packet_id"] = None
                ps.dropped_packets.append(drop_record)
                if len(ps.dropped_packets) > self.history_limit:
                    ps.dropped_packets.popleft()
                ps.total_dropped_count += 1
                return result

            packet = Packet(
                packet_id=self._allocate_packet_id(),
                connection_id=connection_id,
                generation=generation,
                port=port,
                size=size,
            )
            ps.queue.append(packet)
            ps.buffer_used += size
            return {
                "status": "queued",
                "queued": True,
                "dropped": False,
                "packet_id": packet.packet_id,
                "id": packet.packet_id,
                "connection_id": connection_id,
                "connection": connection_id,
                "generation": generation,
                "port": port,
                "egress_port": port,
                "bytes": size,
                "size": size,
                "sent_bytes": 0,
                "buffer": ps.buffer_view(),
            }

    # ----- 推进发送 -----
    def advance(self, port: int, duration_ms: float) -> dict:
        """推进某口若干毫秒，按固定速率、依入队顺序发送。

        发送额度 = ``rate_bytes_per_ms * duration_ms``，按整字节计数；
        队头报文可分多次发送，发完才释放整包缓冲并返回其编号；
        队列排空后剩余额度作废（不结转到下次推进）。
        """
        if duration_ms < 0:
            raise TrafficError("duration_ms must be non-negative")
        ps = self._ports[port]
        with ps.lock:
            budget = ps.rate_bytes_per_ms * float(duration_ms)
            initial_budget = budget
            completed: list[Packet] = []

            while ps.queue and budget >= 1.0:
                head = ps.queue[0]
                chunk = min(head.remaining_bytes, int(budget))
                if chunk <= 0:
                    break
                head.sent_bytes += chunk
                budget -= chunk
                if head.is_complete:
                    ps.queue.popleft()
                    ps.buffer_used -= head.size
                    ps.sent_packets.append(head)
                    if len(ps.sent_packets) > self.history_limit:
                        ps.sent_packets.popleft()
                    ps.total_sent_count += 1
                    completed.append(head)
                else:
                    # 额度已不足以发完队头，本次推进结束。
                    break

            head_in_flight = (
                ps.queue[0].to_dict() if ps.queue and ps.queue[0].sent_bytes > 0
                else None
            )
            # “额度作废”仅指队列已排空但本次仍有剩余发送额度；
            # 队列非空时的零头是取整/不足以发完队头导致，不算作废。
            budget_discarded = (not ps.queue) and budget > 0
            return {
                "port": port,
                "duration_ms": float(duration_ms),
                "rate_bytes_per_ms": ps.rate_bytes_per_ms,
                "send_budget_bytes": initial_budget,
                "sent_bytes_this_call": initial_budget - budget,
                "unused_budget_bytes": budget,
                "budget_discarded": budget_discarded,
                "completed_count": len(completed),
                "sent_packet_ids": [p.packet_id for p in completed],
                "sent_packets": [p.to_dict() for p in completed],
                "in_flight_packet": head_in_flight,
                "queue_depth": len(ps.queue),
                "queued_packet_ids": [p.packet_id for p in ps.queue],
                "buffer": ps.buffer_view(),
            }

    # ----- 结束连接：丢弃本连接未发送报文，保留半发包 -----
    def end_connection(
        self, connection_id: str, generation: int, port: int
    ) -> dict:
        ps = self._ports[port]
        with ps.lock:
            discarded: list[Packet] = []
            retained: deque[Packet] = deque()
            for pkt in ps.queue:
                belongs = (
                    pkt.connection_id == connection_id
                    and pkt.generation == generation
                )
                if belongs and pkt.sent_bytes == 0:
                    # 本次接入尚未发送的报文：丢弃并释放整包缓冲。
                    ps.buffer_used -= pkt.size
                    discarded.append(pkt)
                    record = {
                        "packet_id": pkt.packet_id,
                        "connection_id": pkt.connection_id,
                        "generation": pkt.generation,
                        "port": pkt.port,
                        "bytes": pkt.size,
                        "reason": "connection_ended",
                    }
                    ps.dropped_packets.append(record)
                    if len(ps.dropped_packets) > self.history_limit:
                        ps.dropped_packets.popleft()
                    ps.total_dropped_count += 1
                else:
                    # 已发部分字节的本连接报文、以及旧代号在途报文都保留。
                    retained.append(pkt)
            ps.queue = retained
            partial = [
                p.to_dict()
                for p in retained
                if p.connection_id == connection_id
                and p.generation == generation
                and p.sent_bytes > 0
            ]
            return {
                "port": port,
                "discarded_packet_ids": [p.packet_id for p in discarded],
                "discarded_packets": [p.to_dict() for p in discarded],
                "discarded_bytes": sum(p.size for p in discarded),
                "retained_partial_packets": partial,
                "buffer": ps.buffer_view(),
            }

    # ----- 查询 -----
    def snapshot(self) -> list[dict]:
        return [ps.snapshot() for ps in self._ports]

    def get_packet(self, packet_id: int) -> dict:
        """跨口查找报文：先查在队报文，再查已发历史。"""
        for ps in self._ports:
            with ps.lock:
                for pkt in ps.queue:
                    if pkt.packet_id == packet_id:
                        data = pkt.to_dict()
                        data["location"] = "queue"
                        return data
                for pkt in ps.sent_packets:
                    if pkt.packet_id == packet_id:
                        data = pkt.to_dict()
                        data["location"] = "sent"
                        return data
                for record in ps.dropped_packets:
                    if record.get("packet_id") == packet_id:
                        data = dict(record)
                        data["location"] = "dropped"
                        return data
        raise PacketNotFound(f"packet {packet_id} not found")

    # ----- 重置 -----
    def reset(self) -> None:
        """清空所有口的队列、缓冲占用与发送进度，报文编号归 1。"""
        for ps in self._ports:
            with ps.lock:
                ps.queue.clear()
                ps.sent_packets.clear()
                ps.dropped_packets.clear()
                ps.buffer_used = 0
                ps.total_sent_count = 0
                ps.total_dropped_count = 0
        with self._id_lock:
            self._next_packet_id = 1


# --------------------------------------------------------------------------- #
# 启动配置解析
# --------------------------------------------------------------------------- #
def _parse_int_list(raw: str, name: str, port_count: int) -> list[int]:
    parts = [p.strip() for p in str(raw).split(",") if p.strip()]
    if len(parts) != port_count:
        raise InvalidPortConfig(
            f"{name} must contain exactly {port_count} entries, got {raw!r}"
        )
    values: list[int] = []
    for part in parts:
        try:
            values.append(int(part))
        except ValueError as exc:
            raise InvalidPortConfig(f"{name} contains non-integer value: {part!r}") from exc
    return values


def _parse_float_list(raw: str, name: str, port_count: int) -> list[float]:
    parts = [p.strip() for p in str(raw).split(",") if p.strip()]
    if len(parts) != port_count:
        raise InvalidPortConfig(
            f"{name} must contain exactly {port_count} entries, got {raw!r}"
        )
    values: list[float] = []
    for part in parts:
        try:
            values.append(float(part))
        except ValueError as exc:
            raise InvalidPortConfig(f"{name} contains non-numeric value: {part!r}") from exc
    return values


def load_port_config(
    port_count: int,
    buffer_capacities: Optional[list[int]] = None,
    rates_bytes_per_ms: Optional[list[float]] = None,
    environ: Optional[dict] = None,
) -> tuple[list[int], list[float]]:
    """解析各口缓冲上限与固定速率。

    显式参数优先，其次读环境变量，最后用默认值。速率环境变量
    :data:`ENV_EGRESS_RATES_BPS` 以 *字节/秒* 为单位，内部换算成
    字节/毫秒（除以 1000）。
    """
    env = os.environ if environ is None else environ

    if buffer_capacities is None:
        raw = env.get(ENV_BUFFER_CAPACITIES)
        if raw:
            buffer_capacities = _parse_int_list(
                raw, ENV_BUFFER_CAPACITIES, port_count
            )
        else:
            buffer_capacities = [DEFAULT_BUFFER_CAPACITY] * port_count

    if rates_bytes_per_ms is None:
        raw = env.get(ENV_EGRESS_RATES_BPS)
        if raw:
            rates_bytes_per_ms = [
                v / 1000.0
                for v in _parse_float_list(raw, ENV_EGRESS_RATES_BPS, port_count)
            ]
        else:
            rates_bytes_per_ms = [DEFAULT_RATE_BYTES_PER_MS] * port_count

    if len(buffer_capacities) != port_count or len(rates_bytes_per_ms) != port_count:
        raise InvalidPortConfig(
            f"per-port config must have exactly {port_count} entries"
        )
    return [int(c) for c in buffer_capacities], [float(r) for r in rates_bytes_per_ms]
