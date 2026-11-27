"""排队发包引擎单元测试：入队、缓冲、分次发送、结束/重接、重置、并发。

直接驱动 :class:`~app.ecmp.SwitchState` 与 :class:`~app.traffic.TrafficManager`，
不经过 HTTP，便于精确验证字节级语义。
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.ecmp import PORT_COUNT, SwitchState, UnknownConnection
from app.traffic import (
    DEFAULT_BUFFER_CAPACITY,
    InvalidPacketSize,
    InvalidPortConfig,
    PacketNotFound,
    TrafficManager,
    load_port_config,
)


@pytest.fixture()
def state():
    # 小缓冲 + 整数速率，断言更直观：每口 1000 字节、10 字节/毫秒。
    return SwitchState(
        buffer_capacities=[1000, 1000, 1000],
        rates_bytes_per_ms=[10, 10, 10],
    )


def attach(state, cid="c1", bucket=3):
    # 默认表 bucket3 -> port0
    conn, created = state.attach(cid, bucket)
    return conn


# --------------------------------------------------------------------------- #
# 1) 入队与缓冲占用
# --------------------------------------------------------------------------- #
def test_enqueue_returns_monotonic_ids_and_pins_to_egress(state):
    conn = attach(state, "c1", 3)  # port0
    assert conn.egress_port == 0
    r1 = state.enqueue_packet("c1", 200)
    r2 = state.enqueue_packet("c1", 300)
    assert r1["status"] == "queued" and r2["status"] == "queued"
    assert r1["packet_id"] == 1 and r2["packet_id"] == 2
    assert r1["port"] == 0 and r2["port"] == 0

    ps = state.traffic.port(0)
    assert ps.buffer_used == 500  # 整包占用
    assert [p.packet_id for p in ps.queue] == [1, 2]
    # 别的口不受影响
    assert state.traffic.port(1).buffer_used == 0


def test_enqueue_unknown_connection_rejected(state):
    with pytest.raises(UnknownConnection):
        state.enqueue_packet("ghost", 10)


def test_invalid_packet_size_rejected(state):
    attach(state)
    for bad in (0, -1, "abc", None, True, False):
        with pytest.raises(InvalidPacketSize):
            state.enqueue_packet("c1", bad)


def test_packet_to_full_buffer_is_dropped_and_not_id(state):
    attach(state, "c1", 3)  # port0, capacity 1000
    ok = state.enqueue_packet("c1", 600)
    assert ok["status"] == "queued"
    ok2 = state.enqueue_packet("c1", 400)
    assert ok2["status"] == "queued"  # 恰好装满
    assert state.traffic.port(0).available_buffer() == 0

    drop = state.enqueue_packet("c1", 1)
    assert drop["status"] == "dropped"
    assert drop["packet_id"] is None and drop["reason"] == "buffer_full"
    # 丢包不分配编号、不占缓冲
    assert state.traffic.port(0).buffer_used == 1000
    later = state.enqueue_packet("c1", 1)  # 仍然装不下
    assert later["status"] == "dropped"

    # 发走一个包腾出缓冲后，新包编号紧接上次成功的编号
    state.advance_port(0, 60)  # 600 字节，恰好发完第一个包
    fit = state.enqueue_packet("c1", 100)
    assert fit["status"] == "queued"
    assert fit["packet_id"] == 3


def test_buffer_charged_whole_packet_until_fully_sent(state):
    attach(state)
    state.enqueue_packet("c1", 250)
    # 推进 10ms = 100 字节：包没发完，缓冲仍按整包 250 占用
    out = state.advance_port(0, 10)
    assert out["sent_packet_ids"] == []
    assert state.traffic.port(0).buffer_used == 250
    assert out["in_flight_packet"]["sent_bytes"] == 100
    # 再推进 20ms = 200 字节额度，只需 150 发完，剩余额度作废
    out = state.advance_port(0, 20)
    assert out["sent_packet_ids"] == [1]
    assert state.traffic.port(0).buffer_used == 0
    assert out["buffer"]["available_buffer_bytes"] == 1000
    assert out["unused_budget_bytes"] == 50
    assert out["budget_discarded"] is True


# --------------------------------------------------------------------------- #
# 2) 分次发送 / FIFO / 额度作废
# --------------------------------------------------------------------------- #
def test_advance_fifo_and_partial_resume(state):
    attach(state)
    state.enqueue_packet("c1", 100)  # id1
    state.enqueue_packet("c1", 100)  # id2
    state.enqueue_packet("c1", 100)  # id3

    out = state.advance_port(0, 25)  # 250 字节额度：id1、id2 发完，id3 发 50
    assert out["sent_packet_ids"] == [1, 2]
    assert out["in_flight_packet"]["packet_id"] == 3
    assert out["in_flight_packet"]["sent_bytes"] == 50
    assert state.traffic.port(0).buffer_used == 100  # 只剩 id3 整包占用

    out = state.advance_port(0, 10)  # 100 额度：id3 还差 50，发完后 50 额度作废
    assert out["sent_packet_ids"] == [3]
    assert out["unused_budget_bytes"] == 50
    assert out["queue_depth"] == 0


def test_advance_empty_queue_discards_budget(state):
    out = state.advance_port(0, 30)
    assert out["sent_packet_ids"] == []
    assert out["unused_budget_bytes"] == 300
    assert out["budget_discarded"] is True
    # 额度不结转：下次推进仍然只有当次额度
    attach(state)
    state.enqueue_packet("c1", 100)
    out = state.advance_port(0, 5)
    assert out["sent_packet_ids"] == []
    assert out["in_flight_packet"]["sent_bytes"] == 50


def test_advance_other_ports_independent(state):
    # bucket3->p0, bucket1->p1, bucket2->p2
    attach(state, "a", 3)
    attach(state, "b", 1)
    attach(state, "d", 2)
    state.enqueue_packet("a", 100)
    state.enqueue_packet("b", 100)
    state.enqueue_packet("d", 100)

    out = state.advance_port(1, 5)  # 只推进 port1，50 字节，包发一半
    assert out["sent_packet_ids"] == []
    assert out["in_flight_packet"]["connection_id"] == "b"
    assert out["in_flight_packet"]["sent_bytes"] == 50
    assert state.traffic.port(0).queue[0].sent_bytes == 0
    assert state.traffic.port(2).queue[0].sent_bytes == 0


def test_zero_duration_is_noop(state):
    attach(state)
    state.enqueue_packet("c1", 100)
    out = state.advance_port(0, 0)
    assert out["sent_bytes_this_call"] == 0
    assert out["queue_depth"] == 1


def test_fractional_rate_budget_floors_to_whole_bytes():
    # 速率 0.5 字节/毫秒：推进 3ms 只有 1.5 字节额度，按整字节发 1 字节
    st = SwitchState(
        buffer_capacities=[1000, 1000, 1000],
        rates_bytes_per_ms=[0.5, 0.5, 0.5],
    )
    attach(st, "c1", 3)
    st.enqueue_packet("c1", 10)
    out = st.advance_port(0, 3)
    assert out["sent_bytes_this_call"] == 1
    assert out["in_flight_packet"]["sent_bytes"] == 1
    assert out["budget_discarded"] is False  # 队列非空，零头不算作废
    # 再推进 1ms：0.5 字节额度不足 1 整字节，本次不发送
    out = st.advance_port(0, 1)
    assert out["sent_bytes_this_call"] == 0
    assert out["queue_depth"] == 1


# --------------------------------------------------------------------------- #
# 3) 结束连接：丢未发、留半发；同号重接归新连接
# --------------------------------------------------------------------------- #
def test_end_discards_unsent_keeps_partial(state):
    conn = attach(state, "r1", 3)
    state.enqueue_packet("r1", 100)
    p2 = state.enqueue_packet("r1", 100)["packet_id"]
    state.enqueue_packet("r1", 100)  # 第三个包：结束时应被丢弃

    state.advance_port(0, 15)  # 150 字节：p1 发完，p2 发 50，p3 未动
    ended = state.end_connection("r1")
    assert ended.generation == conn.generation == 1

    ps = state.traffic.port(0)
    assert [p.packet_id for p in ps.queue] == [p2]  # p3 被丢弃
    assert ps.queue[0].sent_bytes == 50
    assert ps.buffer_used == 100  # 半发包仍按整包占用
    drop_reasons = [d["reason"] for d in ps.dropped_packets]
    assert "connection_ended" in drop_reasons

    # 半发包沿原口发完
    out = state.advance_port(0, 100)
    assert out["sent_packet_ids"] == [p2]
    assert ps.buffer_used == 0


def test_reattach_same_id_gets_new_generation_and_packets_are_separate(state):
    attach(state, "r1", 3)
    old_p = state.enqueue_packet("r1", 100)["packet_id"]
    state.advance_port(0, 4)  # 旧包发了 40 字节，未发完
    state.end_connection("r1")
    # 旧半发包仍在 port0 队列
    assert state.traffic.port(0).queue[0].packet_id == old_p

    conn2, created = state.attach("r1", 3)
    assert created is True and conn2.generation == 2
    new_p = state.enqueue_packet("r1", 100)
    assert new_p["generation"] == 2
    # 队列顺序：旧代号半发包在前（入队更早），新包在后
    ps = state.traffic.port(0)
    assert [p.generation for p in ps.queue] == [1, 2]

    # 再次结束：只丢新代号的未发包，旧代号半发包不受影响
    state.end_connection("r1")
    remaining = [(p.packet_id, p.generation) for p in ps.queue]
    assert remaining == [(old_p, 1)]

    out = state.advance_port(0, 100)
    assert out["sent_packet_ids"] == [old_p]


def test_duplicate_policy_existing_keeps_generation(state):
    conn, _ = state.attach("r1", 3)
    again, created = state.attach("r1", 3, duplicate_policy="existing")
    assert created is False and again.generation == conn.generation


# --------------------------------------------------------------------------- #
# 4) 重置、查询、启动配置
# --------------------------------------------------------------------------- #
def test_reset_clears_buffers_and_progress(state):
    attach(state, "r1", 3)
    state.enqueue_packet("r1", 100)
    state.enqueue_packet("r1", 100)
    state.advance_port(0, 15)
    state.reset()
    for p in range(PORT_COUNT):
        ps = state.traffic.port(p)
        assert ps.buffer_used == 0 and len(ps.queue) == 0
        assert len(ps.sent_packets) == 0 and len(ps.dropped_packets) == 0
    # 报文编号归 1
    attach(state, "r2", 3)
    assert state.enqueue_packet("r2", 10)["packet_id"] == 1


def test_get_packet_locations(state):
    attach(state, "r1", 3)
    pid = state.enqueue_packet("r1", 100)["packet_id"]
    assert state.traffic.get_packet(pid)["location"] == "queue"
    state.advance_port(0, 100)
    assert state.traffic.get_packet(pid)["location"] == "sent"
    with pytest.raises(PacketNotFound):
        state.traffic.get_packet(9999)


def test_startup_config_and_env_parsing():
    capacities, rates = load_port_config(
        3,
        buffer_capacities=[100, 200, 300],
        rates_bytes_per_ms=[1, 2.5, 3],
    )
    assert capacities == [100, 200, 300] and rates == [1.0, 2.5, 3.0]

    capacities, rates = load_port_config(
        3,
        environ={
            "ECMP_BUFFER_CAPACITIES": "500,600,700",
            "ECMP_EGRESS_RATES_BPS": "5000,10000,20000",
        },
    )
    assert capacities == [500, 600, 700]
    assert rates == [5.0, 10.0, 20.0]

    with pytest.raises(InvalidPortConfig):
        load_port_config(3, buffer_capacities=[100, 200], rates_bytes_per_ms=[1, 1, 1])
    with pytest.raises(InvalidPortConfig):
        TrafficManager([0, 100, 100], [1, 1, 1])
    with pytest.raises(InvalidPortConfig):
        TrafficManager([100, 100, 100], [1, 0, 1])
    with pytest.raises(InvalidPortConfig):
        load_port_config(3, environ={"ECMP_BUFFER_CAPACITIES": "1,2"})


def test_default_config_values():
    state = SwitchState()
    for p in range(PORT_COUNT):
        ps = state.traffic.port(p)
        assert ps.buffer_capacity == DEFAULT_BUFFER_CAPACITY
        assert ps.rate_bytes_per_ms == 10.0


# --------------------------------------------------------------------------- #
# 5) 引擎级并发：跨口不互斥、同口 FIFO 不错乱、结果可线性化
# --------------------------------------------------------------------------- #
def test_concurrent_enqueue_and_advance_across_ports(state):
    # 三个口各挂一条连接
    attach(state, "c0", 3)  # port0
    attach(state, "c1", 1)  # port1
    attach(state, "c2", 2)  # port2
    errors = []

    barrier = threading.Barrier(6)

    def enqueuer(port, cid):
        barrier.wait()
        try:
            for i in range(100):
                r = state.enqueue_packet(cid, 10)
                assert r["status"] == "queued", r
        except AssertionError as exc:  # noqa: PT017
            errors.append(repr(exc))

    def advancer(port):
        barrier.wait()
        for _ in range(100):
            state.advance_port(port, 1)  # 每次 10 字节，恰好发一个 10 字节包

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [
            pool.submit(enqueuer, p, f"c{p}") for p in range(3)
        ] + [pool.submit(advancer, p) for p in range(3)]
        for f in futs:
            f.result()

    assert not errors
    # 每个口：300 包入队（100 条/口），缓冲最终排空，已发历史 + 在队 = 100
    for p in range(3):
        ps = state.traffic.port(p)
        assert ps.total_sent_count + len(ps.queue) == 100
        assert all(pkt.size == 10 for pkt in ps.sent_packets)
        # FIFO：已发编号严格递增
        sent_ids = [pkt.packet_id for pkt in ps.sent_packets]
        assert sent_ids == sorted(sent_ids)


def test_advance_port_lock_does_not_block_other_ports(state):
    attach(state, "c0", 3)
    attach(state, "c1", 1)
    state.enqueue_packet("c0", 100)
    state.enqueue_packet("c1", 100)

    lock0 = state.traffic.port_lock(0)
    acquired = threading.Event()

    def hold_port0():
        with lock0:
            acquired.set()
            threading.Event().wait(0.3)  # 占住 port0 锁 300ms

    t = threading.Thread(target=hold_port0)
    t.start()
    acquired.wait()

    # port0 被占住，但 port1 的推进必须立刻成功（白盒证明口锁独立）
    out = state.advance_port(1, 5)  # 50 字节，包发一半
    assert out["in_flight_packet"]["connection_id"] == "c1"
    assert out["in_flight_packet"]["sent_bytes"] == 50
    t.join()


def test_concurrent_enqueue_same_port_never_overcommits_buffer(state):
    attach(state, "c0", 3)
    n = 64
    barrier = threading.Barrier(n)

    def one(_):
        barrier.wait()
        return state.enqueue_packet("c0", 100)  # 容量 1000 => 至多 10 个在队

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(one, range(n)))

    queued = [r for r in results if r["status"] == "queued"]
    dropped = [r for r in results if r["status"] == "dropped"]
    assert len(queued) == 10 and len(dropped) == n - 10
    ps = state.traffic.port(0)
    assert ps.buffer_used == 1000
    # 成功编号全局唯一且单调
    ids = sorted(r["packet_id"] for r in queued)
    assert len(set(ids)) == len(ids)
