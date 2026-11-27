"""排队发包 HTTP 层测试（FastAPI TestClient，进程内）。

覆盖任务要求的“分次发送、结束后重接”端到端语义，以及缓冲丢包、
口查询、错误码、/api 前缀与 /docs 可见性。
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import create_app


@pytest.fixture()
def client():
    # 小缓冲便于断言丢包：每口 1000 字节，速率 10 字节/毫秒。
    app = create_app(
        buffer_capacities=[1000, 1000, 1000],
        rates_bytes_per_ms=[10, 10, 10],
    )
    with TestClient(app) as c:
        yield c


def reset(client):
    r = client.post("/reset", json={})
    assert r.status_code == 200


def test_docs_lists_traffic_endpoints(client: TestClient):
    schema = client.get("/openapi.json").json()
    paths = schema["paths"]
    for path in (
        "/packets",
        "/enqueue",
        "/connections/{connection_id}/packets",
        "/packets/{packet_id}",
        "/ports",
        "/ports/{port}",
        "/ports/advance",
        "/ports/{port}/advance",
    ):
        assert path in paths, path


def test_enqueue_and_split_sending_full_flow(client: TestClient):
    reset(client)
    r = client.post("/connections", json={"connection_id": "c1", "bucket": 3})
    assert r.status_code == 201 and r.json()["egress_port"] == 0

    # 三个 100 字节报文依次入队
    ids = []
    for _ in range(3):
        r = client.post("/packets", json={"connection_id": "c1", "bytes": 100})
        assert r.status_code == 200
        body = r.json()
        assert body["status"] == "queued"
        ids.append(body["packet_id"])
    assert ids == [1, 2, 3]

    ports = client.get("/ports").json()["items"]
    p0 = ports[0]
    assert p0["buffer_used_bytes"] == 300
    assert p0["queued_packet_ids"] == [1, 2, 3]

    # 推进 25ms = 250 字节：1、2 发完，3 发一半（50）
    r = client.post("/ports/advance", json={"port": 0, "duration_ms": 25})
    body = r.json()
    assert body["sent_packet_ids"] == [1, 2]
    assert body["in_flight_packet"]["packet_id"] == 3
    assert body["in_flight_packet"]["sent_bytes"] == 50
    # 半发包仍按整包占 100 字节缓冲
    assert body["buffer"]["buffer_used_bytes"] == 100

    # 未发完的报文下次接着发：5ms=50 字节恰好发完 3
    r = client.post("/ports/p0/advance", json={"duration_ms": 5})
    body = r.json()
    assert body["sent_packet_ids"] == [3]
    assert body["buffer"]["available_buffer_bytes"] == 1000

    # 队列空了，剩余额度作废
    r = client.post("/ports/advance", json={"port": 0, "duration_ms": 10})
    body = r.json()
    assert body["sent_packet_ids"] == []
    assert body["budget_discarded"] is True
    assert body["unused_budget_bytes"] == 100


def test_buffer_full_returns_dropped_packet(client: TestClient):
    reset(client)
    client.post("/connections", json={"connection_id": "d1", "bucket": 0})
    for _ in range(10):
        r = client.post("/packets", json={"connection_id": "d1", "bytes": 100})
        assert r.json()["status"] == "queued"
    r = client.post("/packets", json={"connection_id": "d1", "bytes": 100})
    body = r.json()
    assert r.status_code == 200
    assert body["status"] == "dropped" and body["reason"] == "buffer_full"
    assert body["packet_id"] is None
    assert body["buffer"]["available_buffer_bytes"] == 0

    # 端口视图能看到丢包计数
    port = client.get("/ports/0").json()
    assert port["dropped_count"] == 1
    assert port["dropped_packets"][0]["reason"] == "buffer_full"


def test_end_connection_and_same_id_reattach(client: TestClient):
    reset(client)
    client.post("/connections", json={"connection_id": "r1", "bucket": 3})
    client.post("/packets", json={"connection_id": "r1", "bytes": 100})
    p2 = client.post("/packets", json={"connection_id": "r1", "bytes": 100}).json()
    p3 = client.post("/packets", json={"connection_id": "r1", "bytes": 100}).json()

    # 15ms=150：p1 发完、p2 半发（50）、p3 未发
    client.post("/ports/advance", json={"port": 0, "duration_ms": 15})

    r = client.delete("/connections/r1")
    body = r.json()
    assert body["traffic"]["discarded_packet_ids"] == [p3["packet_id"]]
    assert [
        x["packet_id"] for x in body["traffic"]["retained_partial_packets"]
    ] == [p2["packet_id"]]
    assert body["traffic"]["buffer_after"]["buffer_used_bytes"] == 100

    # 半发包沿原口发完
    r = client.post("/ports/advance", json={"port": 0, "duration_ms": 100})
    assert r.json()["sent_packet_ids"] == [p2["packet_id"]]

    # 同号重接：新代号，新报文归新连接
    r = client.post("/connections", json={"connection_id": "r1", "bucket": 3})
    assert r.status_code == 201 and r.json()["generation"] == 2
    r = client.post("/packets", json={"connection_id": "r1", "bytes": 60})
    new_packet = r.json()
    assert new_packet["generation"] == 2
    assert new_packet["packet_id"] == p3["packet_id"] + 1


def test_packets_follow_pinned_egress_after_rebalance(client: TestClient):
    reset(client)
    # bucket3 默认出口 port0
    client.post("/connections", json={"connection_id": "c1", "bucket": 3})
    # 改表把 bucket3 挪到 port1，老连接仍固化在 port0
    r = client.post(
        "/rebalance", json={"target_counts": [2, 4, 2], "exception_cap": 100}
    )
    assert r.status_code == 200
    r = client.post("/packets", json={"connection_id": "c1", "bytes": 100})
    assert r.json()["port"] == 0  # 固化出口，不随新表漂移
    port1 = client.get("/ports/1").json()
    assert port1["queue_depth"] == 0


def test_packet_lookup_and_error_codes(client: TestClient):
    reset(client)
    client.post("/connections", json={"connection_id": "c1", "bucket": 3})
    pid = client.post(
        "/packets", json={"connection_id": "c1", "bytes": 100}
    ).json()["packet_id"]

    assert client.get(f"/packets/{pid}").json()["location"] == "queue"
    assert client.get("/packets/9999").status_code == 404
    assert client.post(
        "/packets", json={"connection_id": "ghost", "bytes": 10}
    ).status_code == 404
    assert client.post(
        "/packets", json={"connection_id": "c1", "bytes": 0}
    ).status_code == 422
    assert client.post(
        "/ports/advance", json={"port": 9, "duration_ms": 5}
    ).status_code == 422
    assert client.post(
        "/ports/advance", json={"duration_ms": 5}
    ).status_code == 400
    assert client.post(
        "/ports/p9/advance", json={"duration_ms": 5}
    ).status_code == 422

    # 连接号路径形式入队
    r = client.post(
        "/connections/c1/packets", json={"connection_id": "c1", "bytes": 10}
    )
    assert r.status_code == 200 and r.json()["status"] == "queued"
    # 路径/主体连接号不一致
    r = client.post(
        "/connections/c1/packets", json={"connection_id": "other", "bytes": 10}
    )
    assert r.status_code == 400


def test_reset_clears_traffic_state(client: TestClient):
    reset(client)
    client.post("/connections", json={"connection_id": "c1", "bucket": 3})
    client.post("/packets", json={"connection_id": "c1", "bytes": 100})
    client.post("/ports/advance", json={"port": 0, "duration_ms": 5})
    r = client.post("/reset", json={})
    ports = r.json()["ports"]
    assert all(p["buffer_used_bytes"] == 0 for p in ports)
    assert all(p["queue_depth"] == 0 for p in ports)
    assert all(p["sent_count"] == 0 for p in ports)

    # 重置后重新接入，报文编号从 1 开始
    client.post("/connections", json={"connection_id": "c2", "bucket": 3})
    r = client.post("/packets", json={"connection_id": "c2", "bytes": 10})
    assert r.json()["packet_id"] == 1


def test_api_prefix_aliases_work(client: TestClient):
    reset(client)
    r = client.post(
        "/api/connections", json={"connection_id": "c1", "bucket": 3}
    )
    assert r.status_code == 201
    r = client.post(
        "/api/packets", json={"connection_id": "c1", "bytes": 100}
    )
    assert r.status_code == 200 and r.json()["packet_id"] == 1
    r = client.post(
        "/api/v1/ports/advance", json={"port": 0, "duration_ms": 100}
    )
    assert r.status_code == 200 and r.json()["sent_packet_ids"] == [1]
    assert client.get("/api/ports").status_code == 200


def test_state_includes_ports_view(client: TestClient):
    reset(client)
    client.post("/connections", json={"connection_id": "c1", "bucket": 3})
    client.post("/packets", json={"connection_id": "c1", "bytes": 120})
    state = client.get("/state").json()
    assert len(state["ports"]) == 3
    assert state["ports"][0]["queue_depth"] == 1
    assert state["ports_buffer"][0]["buffer_used_bytes"] == 120
