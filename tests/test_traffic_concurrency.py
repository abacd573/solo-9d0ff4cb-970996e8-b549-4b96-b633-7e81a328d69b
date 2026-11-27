"""排队发包跨口并发测试（对真实 uvicorn 进程发 HTTP）。

验证任务要求的并发语义：
- 并发入队、推进、结束的结果符合某个先后顺序（线性化）；
- 推进一个口时其他口仍可入队和推进（口间不互斥）；
- 同口缓冲绝不超支，报文编号全局唯一且单调；
- 结束连接与入队/推进并发时，未发送报文被丢弃、半发包最终发完。
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest


@pytest.fixture()
def http(live_server):
    with httpx.Client(base_url=live_server, timeout=30.0) as client:
        yield client


def reset(client: httpx.Client):
    r = client.post("/reset", json={})
    assert r.status_code == 200, r.text


def setup_connections(client: httpx.Client):
    # 默认表：bucket3->p0, bucket1->p1, bucket2->p2
    for cid, bucket in (("c0", 3), ("c1", 1), ("c2", 2)):
        r = client.post(
            "/connections", json={"connection_id": cid, "bucket": bucket}
        )
        assert r.status_code == 201, r.text


# --------------------------------------------------------------------------- #
# 1) 三口同时喧嚣：入队 + 推进 + 结束/重接，最终状态可线性化核对
# --------------------------------------------------------------------------- #
def test_cross_port_concurrent_enqueue_advance_is_linearizable(
    http: httpx.Client,
):
    reset(http)
    setup_connections(http)
    errors: list[tuple] = []
    # 每口入队的报文大小与编号记录，由各自的 worker 单线程维护，无需锁。
    enqueued: dict[int, list[int]] = {0: [], 1: [], 2: []}
    cid_by_port = {0: "c0", 1: "c1", 2: "c2"}

    n_enqueue = 120
    n_advance = 60
    barrier = threading.Barrier(6)

    def enqueuer(port: int):
        barrier.wait()
        for i in range(n_enqueue):
            try:
                r = http.post(
                    "/packets",
                    json={"connection_id": cid_by_port[port], "bytes": 20},
                )
                if r.status_code != 200:
                    errors.append(("enqueue_status", port, r.status_code, r.text[:120]))
                    continue
                body = r.json()
                if body["status"] == "queued":
                    if body["port"] != port:
                        errors.append(("wrong_port", body))
                    enqueued[port].append(body["packet_id"])
            except httpx.HTTPError as exc:
                errors.append(("http", repr(exc)))

    def advancer(port: int):
        barrier.wait()
        for _ in range(n_advance):
            try:
                # 2ms * 10B/ms(默认速率) = 20 字节，恰好一个包
                r = http.post(
                    "/ports/advance",
                    json={"port": port, "duration_ms": 2},
                )
                if r.status_code != 200:
                    errors.append(("advance_status", port, r.status_code, r.text[:120]))
                    continue
                body = r.json()
                # 同一次推进里发完的编号必须按入队顺序（FIFO）
                ids = body["sent_packet_ids"]
                if ids != sorted(ids):
                    errors.append(("fifo_violation", port, ids))
            except httpx.HTTPError as exc:
                errors.append(("http", repr(exc)))

    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(enqueuer, p) for p in range(3)]
        futs += [pool.submit(advancer, p) for p in range(3)]
        for f in futs:
            f.result()

    assert not errors, errors[:5]

    ports = http.get("/ports").json()["items"]
    all_ids: list[int] = []
    for port in range(3):
        view = ports[port]
        queued_ids = view["queued_packet_ids"]
        sent_ids = view["sent_packet_ids"]
        # 记账：入队成功的每个包要么仍在队列、要么已发完
        accounted = set(queued_ids) | set(sent_ids)
        assert accounted == set(enqueued[port]), (
            port,
            len(accounted),
            len(enqueued[port]),
        )
        # 缓冲占用恒等于在队报文整包大小之和
        assert view["buffer_used_bytes"] == 20 * len(queued_ids)
        assert view["buffer_used_bytes"] <= view["capacity"]
        # 已发顺序符合入队顺序
        assert sent_ids == sorted(sent_ids)
        all_ids.extend(enqueued[port])

    # 报文编号全局唯一且单调分配
    assert len(all_ids) == len(set(all_ids))
    assert sorted(all_ids) == list(range(1, len(all_ids) + 1))


# --------------------------------------------------------------------------- #
# 2) 推进 port0 不阻塞 port1 的入队与推进（计时证明）
# --------------------------------------------------------------------------- #
def test_advancing_one_port_does_not_block_others(http: httpx.Client):
    reset(http)
    setup_connections(http)
    # 给 port0 排足够多的包，让连续推进一直有活干
    for _ in range(50):
        http.post("/packets", json={"connection_id": "c0", "bytes": 100})

    stop = threading.Event()

    def hog_port0():
        while not stop.is_set():
            http.post(
                "/ports/advance", json={"port": 0, "duration_ms": 1}
            )

    t = threading.Thread(target=hog_port0)
    t.start()
    try:
        latencies = []
        for _ in range(20):
            t0 = time.time()
            r = http.post("/packets", json={"connection_id": "c1", "bytes": 50})
            latencies.append(time.time() - t0)
            assert r.status_code == 200 and r.json()["status"] == "queued"

            t0 = time.time()
            r = http.post(
                "/ports/advance", json={"port": 1, "duration_ms": 5}
            )
            latencies.append(time.time() - t0)
            assert r.status_code == 200
    finally:
        stop.set()
        t.join(timeout=10)

    # port1 的入队/推进都是普通内存操作，若被 port0 串行化会出现明显长尾；
    # 取 p95 上界 2 秒（留足 HTTP/调度余量），实测通常在几十毫秒内。
    latencies.sort()
    p95 = latencies[int(len(latencies) * 0.95) - 1]
    assert p95 < 2.0, p95


# --------------------------------------------------------------------------- #
# 3) 结束连接与入队/推进并发：未发包丢弃、半发包发完、重接报文归新代号
# --------------------------------------------------------------------------- #
def test_concurrent_end_keeps_partial_and_discards_unsent(http: httpx.Client):
    reset(http)
    # 用独立连接号，避免与其他用例的状态残留混淆
    cid = "life-c1"
    r = http.post("/connections", json={"connection_id": cid, "bucket": 3})
    assert r.status_code == 201
    gen1 = r.json()["generation"]

    # 入队 40 个 100 字节包（默认口缓冲 4096，约 40 个装满）
    queued = []
    for _ in range(40):
        body = http.post(
            "/packets", json={"connection_id": cid, "bytes": 100}
        ).json()
        if body["status"] == "queued":
            queued.append(body["packet_id"])

    end_result = {}
    stop = threading.Event()

    def advance_then_end():
        # 先推进 155ms = 1550 字节：前 15 个包发完（1500），第 16 个半发 50
        r = http.post(
            "/ports/advance", json={"port": 0, "duration_ms": 155}
        )
        assert r.status_code == 200
        end_result["first_batch"] = r.json()["sent_packet_ids"]
        # 立刻结束连接
        r = http.delete(f"/connections/{cid}")
        assert r.status_code == 200
        end_result["body"] = r.json()
        stop.set()

    t = threading.Thread(target=advance_then_end)
    t.start()
    # 结束发生的同时继续向 port1/port2 入队（其他口不受影响）
    http.post("/connections", json={"connection_id": "other1", "bucket": 1})
    while not stop.is_set():
        r = http.post(
            "/packets", json={"connection_id": "other1", "bytes": 30}
        )
        assert r.status_code == 200
    t.join(timeout=10)

    body = end_result["body"]
    discarded = set(body["traffic"]["discarded_packet_ids"])
    partial = [
        p["packet_id"] for p in body["traffic"]["retained_partial_packets"]
    ]
    # 前 15 个已发完；第 16 个半发保留；其余未发的全部丢弃
    assert end_result["first_batch"] == queued[:15]
    assert partial == [queued[15]]
    assert discarded == set(queued[16:])
    # 半发包仍占整包缓冲
    assert body["traffic"]["buffer_after"]["buffer_used_bytes"] == 100

    # 半发包最终沿原口发完
    r = http.post("/ports/advance", json={"port": 0, "duration_ms": 1000})
    sent = r.json()["sent_packet_ids"]
    assert queued[15] in sent
    assert r.json()["buffer"]["buffer_used_bytes"] == 0

    # 同号重接：代号 +1，新报文归新连接且能正常入队/发送
    r = http.post("/connections", json={"connection_id": cid, "bucket": 3})
    assert r.status_code == 201 and r.json()["generation"] == gen1 + 1
    r = http.post("/packets", json={"connection_id": cid, "bytes": 80})
    assert r.status_code == 200 and r.json()["generation"] == gen1 + 1
    r = http.post("/ports/advance", json={"port": 0, "duration_ms": 100})
    assert r.json()["sent_packet_ids"]


# --------------------------------------------------------------------------- #
# 4) 同口并发入队缓冲绝不超支，丢包与成功之和等于请求数
# --------------------------------------------------------------------------- #
def test_concurrent_enqueue_buffer_accounting(http: httpx.Client):
    reset(http)
    http.post("/connections", json={"connection_id": "c0", "bucket": 3})
    n = 80
    barrier = threading.Barrier(n)

    def one(_):
        barrier.wait()
        return http.post(
            "/packets", json={"connection_id": "c0", "bytes": 100}
        ).json()

    with ThreadPoolExecutor(max_workers=n) as pool:
        results = list(pool.map(one, range(n)))

    queued = [r for r in results if r["status"] == "queued"]
    dropped = [r for r in results if r["status"] == "dropped"]
    # 默认缓冲 4096：最多容纳 40 个 100 字节包
    assert len(queued) == 40
    assert len(dropped) == n - 40
    port = http.get("/ports/0").json()
    assert port["buffer_used_bytes"] == 4000
    assert port["available_buffer_bytes"] == 96
    ids = sorted(r["packet_id"] for r in queued)
    assert ids == list(range(1, 41))
