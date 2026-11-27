"""FastAPI 入口：ECMP 改表演练服务。

启动：``uvicorn app.main:app --host 0.0.0.0 --port 8000``，
然后打开 ``http://localhost:8000/docs``。

路由同时挂在根路径与 ``/api`` 前缀下（例如 ``POST /rebalance``
与 ``POST /api/rebalance`` 等价），并提供 ``/attach``、
``/change-table``、``.../end`` 等动作性别名。
"""

from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Body, FastAPI, Query, Request
from fastapi.responses import JSONResponse

from .ecmp import (
    BUCKET_COUNT,
    PORT_COUNT,
    Connection,
    ECMPError,
    SwitchState,
    normalize_port,
)
from .models import (
    AdvanceRequest,
    ConnectionCreate,
    PacketEnqueue,
    RebalanceRequest,
    ResetRequest,
)
from .traffic import TrafficError

router = APIRouter()


# --------------------------------------------------------------------------- #
# 序列化辅助
# --------------------------------------------------------------------------- #
def _conn_dict(state: SwitchState, conn: Connection, created: Optional[bool] = None) -> dict:
    table = state.current_table()
    data = conn.to_dict(table)
    if created is not None:
        data["created"] = created
    return data


# --------------------------------------------------------------------------- #
# 元信息 / 健康检查 / 全量状态
# --------------------------------------------------------------------------- #
@router.get("/", tags=["meta"], summary="服务信息与接口索引")
def root() -> dict:
    return {
        "service": "ecmp-rehash-drill",
        "version": "1.0.0",
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "docs": "/docs",
        "health": "/health",
        "endpoints": {
            "attach": "POST /connections  (别名 POST /attach)",
            "list_connections": "GET /connections",
            "get_connection": "GET /connections/{connection_id}",
            "egress": "GET /connections/{connection_id}/egress",
            "end_connection": "DELETE /connections/{connection_id}  (别名 POST .../end)",
            "enqueue": "POST /packets  (别名 POST /enqueue, POST /connections/{id}/packets)",
            "get_packet": "GET /packets/{packet_id}",
            "advance": "POST /ports/advance  (别名 POST /ports/{port}/advance)",
            "list_ports": "GET /ports",
            "get_port": "GET /ports/{port}",
            "table": "GET /table",
            "rebalance": "POST /rebalance  (别名 /rehash, /change-table, /table/rebalance)",
            "exceptions": "GET /exceptions",
            "state": "GET /state",
            "reset": "POST /reset",
        },
    }


@router.get("/health", tags=["meta"], summary="健康检查")
def health(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    return {
        "status": "ok",
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "active_connections": state.connection_count(),
    }


@router.get("/state", tags=["state"], summary="全量演练状态（桶表+连接+例外矩阵）")
def get_state(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    snap = state.snapshot()
    return {
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "ports_info": [
            {"id": p, "name": f"uplink-{p}"} for p in range(PORT_COUNT)
        ],
        **snap,
    }


@router.post("/reset", tags=["state"], summary="重置：清空连接并恢复默认/指定桶表")
def reset_state(
    request: Request, payload: Optional[ResetRequest] = Body(default=None)
) -> dict:
    state: SwitchState = request.app.state.switch
    initial = payload.initial_table if payload is not None else None
    snap = state.reset(initial)
    return {"reset": True, **snap}


# --------------------------------------------------------------------------- #
# 连接管理
# --------------------------------------------------------------------------- #
@router.get(
    "/connections/list",
    tags=["connections"],
    summary="连接列表（信封形式 {total, connections}）",
)
def list_connections_envelope(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    conns = [c.to_dict(table) for c in state.list_connections()]
    return {"total": len(conns), "count": len(conns), "connections": conns}


@router.get(
    "/connections",
    tags=["connections"],
    summary="列出全部活动连接（直接返回数组）",
)
def list_connections(request: Request) -> list[dict]:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    return [c.to_dict(table) for c in state.list_connections()]


@router.post(
    "/connections",
    status_code=201,
    tags=["connections"],
    summary="按连接号 + 已算好的桶号接入",
)
@router.post(
    "/attach",
    status_code=201,
    tags=["connections"],
    summary="接入连接（/connections 的动作性别名）",
)
def attach_connection(
    request: Request, payload: ConnectionCreate
) -> JSONResponse:
    state: SwitchState = request.app.state.switch
    conn, created = state.attach(
        payload.connection_id,
        payload.bucket,
        duplicate_policy=payload.duplicate_policy,
    )
    body = _conn_dict(state, conn, created=created)
    if not created:
        # 幂等策略下的重复接入：返回 200 而不是 201。
        return JSONResponse(status_code=200, content=body)
    return JSONResponse(status_code=201, content=body)


@router.get(
    "/connections/{connection_id}",
    tags=["connections"],
    summary="查询连接（含固化出口与当前是否例外）",
)
def get_connection(request: Request, connection_id: str) -> dict:
    state: SwitchState = request.app.state.switch
    conn = state.get_connection(connection_id)
    return _conn_dict(state, conn)


@router.get(
    "/egress/{connection_id}",
    tags=["connections"],
    summary="只查出口（GET /connections/{id}/egress 的短别名）",
)
@router.get(
    "/connections/{connection_id}/egress",
    tags=["connections"],
    summary="查询某条连接的出口",
)
def get_egress(request: Request, connection_id: str) -> dict:
    state: SwitchState = request.app.state.switch
    conn = state.get_connection(connection_id)
    table = state.current_table()
    current_port = int(table[conn.bucket])
    return {
        "connection_id": conn.connection_id,
        "id": conn.connection_id,
        "bucket": conn.bucket,
        "egress_port": conn.egress_port,
        "egress": conn.egress_port,
        "port": conn.egress_port,
        "table_port": current_port,
        "exception": conn.egress_port != current_port,
    }


@router.delete(
    "/connections/{connection_id}",
    tags=["connections"],
    summary="结束连接：丢弃未发送报文，半发包沿原口发完",
)
def delete_connection(request: Request, connection_id: str) -> dict:
    state: SwitchState = request.app.state.switch
    conn = state.get_connection(connection_id)
    # 先记录口上的处置结果，再删除连接（end_connection 内部联动流量子系统）。
    port = conn.egress_port
    before = state.traffic.port(port).snapshot()
    ended = state.end_connection(connection_id)
    after = state.traffic.port(port).snapshot()
    discarded_ids = [
        p["packet_id"]
        for p in after["dropped_packets"]
        if p.get("connection_id") == ended.connection_id
        and p.get("generation") == ended.generation
        and p.get("reason") == "connection_ended"
    ]
    return {
        "ended": True,
        "deleted": True,
        "connection_id": ended.connection_id,
        "id": ended.connection_id,
        "bucket": ended.bucket,
        "egress_port": ended.egress_port,
        "generation": ended.generation,
        "traffic": {
            "port": port,
            "discarded_packet_ids": discarded_ids,
            "retained_partial_packets": [
                p
                for p in after["queued_packets"]
                if p["connection_id"] == ended.connection_id
                and p["generation"] == ended.generation
                and p["sent_bytes"] > 0
            ],
            "buffer_before": before["buffer"],
            "buffer_after": after["buffer"],
        },
    }


@router.post(
    "/end/{connection_id}",
    tags=["connections"],
    summary="结束连接（短别名）",
)
@router.post(
    "/connections/{connection_id}/end",
    tags=["connections"],
    summary="结束连接（DELETE 的 POST 别名）",
)
def end_connection_post(request: Request, connection_id: str) -> dict:
    return delete_connection(request, connection_id)


# --------------------------------------------------------------------------- #
# 排队发包
# --------------------------------------------------------------------------- #
@router.post(
    "/packets",
    tags=["traffic"],
    summary="报文按连接固化出口入队；成功返回报文编号，装不下返回丢包",
)
@router.post(
    "/enqueue",
    tags=["traffic"],
    summary="报文入队（/packets 的动作性别名）",
)
def enqueue_packet(request: Request, payload: PacketEnqueue) -> dict:
    state: SwitchState = request.app.state.switch
    return state.enqueue_packet(payload.connection_id, payload.bytes_)


@router.post(
    "/connections/{connection_id}/packets",
    tags=["traffic"],
    summary="向指定连接的固化出口入队报文（路径参数连接号）",
)
def enqueue_packet_on_connection(
    request: Request, connection_id: str, payload: PacketEnqueue
) -> dict:
    state: SwitchState = request.app.state.switch
    if payload.connection_id != connection_id:
        raise ECMPError(
            f"connection_id mismatch: path has {connection_id!r}, "
            f"body has {payload.connection_id!r}"
        )
    return state.enqueue_packet(connection_id, payload.bytes_)


@router.get(
    "/packets/{packet_id}",
    tags=["traffic"],
    summary="按编号查询报文（在队/半发/已发/丢弃）",
)
def get_packet(request: Request, packet_id: int) -> dict:
    state: SwitchState = request.app.state.switch
    return state.traffic.get_packet(int(packet_id))


@router.get(
    "/ports",
    tags=["traffic"],
    summary="查看全部上联口：缓冲上限/占用/队列/发送进度",
)
def list_ports(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    ports = state.port_snapshot()
    return {
        "ports": PORT_COUNT,
        "count": len(ports),
        "items": ports,
        "buffers": [p["buffer"] for p in ports],
    }


@router.get(
    "/ports/{port}",
    tags=["traffic"],
    summary="查看单个上联口的队列与缓冲",
)
def get_port(request: Request, port: str) -> dict:
    state: SwitchState = request.app.state.switch
    port_id = normalize_port(port)
    return state.traffic.port(port_id).snapshot()


@router.post(
    "/ports/advance",
    tags=["traffic"],
    summary="推进某口若干毫秒：按固定速率依入队顺序发送",
)
def advance_port(request: Request, payload: AdvanceRequest) -> dict:
    state: SwitchState = request.app.state.switch
    if payload.port is None:
        raise TrafficError("request body must contain port")
    port_id = normalize_port(payload.port)
    return state.advance_port(port_id, payload.duration_ms)


@router.post(
    "/ports/{port}/advance",
    tags=["traffic"],
    summary="推进指定口（路径参数端口号；body 只填 duration_ms 即可）",
)
def advance_port_by_path(
    request: Request, port: str, payload: Optional[AdvanceRequest] = Body(default=None)
) -> dict:
    state: SwitchState = request.app.state.switch
    port_id = normalize_port(port)
    if payload is None:
        raise TrafficError("request body must contain duration_ms")
    if payload.port is not None:
        body_port = normalize_port(payload.port)
        if body_port != port_id:
            raise ECMPError(
                f"port mismatch: path has {port_id}, body has {body_port}"
            )
    return state.advance_port(port_id, payload.duration_ms)


# --------------------------------------------------------------------------- #
# 桶表 / 例外查询
# --------------------------------------------------------------------------- #
@router.get("/table", tags=["table"], summary="查看在用桶表与各口桶数")
def get_table(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    from .ecmp import table_counts

    return {
        "buckets": BUCKET_COUNT,
        "ports": PORT_COUNT,
        "in_use_table": list(table),
        "table": list(table),
        "table_by_bucket": {str(b): int(p) for b, p in enumerate(table)},
        "port_counts": table_counts(table),
        "exception_count": state.current_exception_count(),
        "active_connections": state.connection_count(),
    }


@router.get("/exceptions", tags=["table"], summary="列出当前所有例外连接")
def list_exceptions(request: Request) -> dict:
    state: SwitchState = request.app.state.switch
    table = state.current_table()
    items = []
    for conn in state.list_connections():
        current_port = int(table[conn.bucket])
        if conn.egress_port != current_port:
            items.append(
                {
                    "connection_id": conn.connection_id,
                    "bucket": conn.bucket,
                    "egress_port": conn.egress_port,
                    "pinned_egress": conn.egress_port,
                    "table_port": current_port,
                }
            )
    return {"count": len(items), "exceptions": items}


# --------------------------------------------------------------------------- #
# 改表
# --------------------------------------------------------------------------- #
@router.post(
    "/rebalance",
    tags=["rebalance"],
    summary="按目标桶数求最少例外分配，上限内启用，超限保留原表",
)
@router.post(
    "/change-table",
    tags=["rebalance"],
    summary="改表（/rebalance 的动作性别名）",
)
@router.post(
    "/rehash",
    tags=["rebalance"],
    summary="ECMP 重哈希/改表（/rebalance 的领域术语别名）",
)
@router.post(
    "/table/rebalance",
    tags=["rebalance"],
    summary="改表（/rebalance 的资源路径别名）",
)
def rebalance(
    request: Request,
    payload: Optional[RebalanceRequest] = Body(default=None),
    # 无 JSON body 时也允许纯查询参数快速调用，例如：
    # POST /rebalance?target_counts=4&target_counts=2&target_counts=2&exception_cap=1
    target_counts_query: Optional[list[str]] = Query(
        default=None,
        alias="target_counts",
        description="查询参数形式的目标桶数（可重复或逗号分隔）",
    ),
    exception_cap_query: Optional[int] = Query(
        default=None, alias="exception_cap"
    ),
    strict: bool = Query(
        default=False,
        description="为 true 时，因超上限未启用返回 409（默认 200 + applied=false）",
    ),
) -> JSONResponse:
    if payload is None:
        if not target_counts_query:
            from fastapi.exceptions import RequestValidationError

            # 走 FastAPI 标准 422 形态。
            raise RequestValidationError(
                [
                    {
                        "type": "missing",
                        "loc": ("body", "target_counts"),
                        "msg": "Field required: target_counts",
                    }
                ]
            )
        raw_values: list[str] = []
        for item in target_counts_query:
            raw_values.extend(part.strip() for part in str(item).split(",") if part.strip())
        try:
            targets = [int(v) for v in raw_values]
        except ValueError as exc:
            raise ECMPError("target_counts contains non-integer values") from exc
        payload = RebalanceRequest(
            target_counts=targets,
            exception_cap=exception_cap_query,
        )

    state: SwitchState = request.app.state.switch
    result = state.rebalance(
        target_counts=payload.target_counts,
        exception_cap=payload.exception_cap,
        mode=payload.mode,
        dry_run=payload.dry_run,
        plan_delay_seconds=payload.plan_delay_ms / 1000.0,
    )
    if strict and result["status"] == "cap_exceeded":
        return JSONResponse(status_code=409, content=result)
    return JSONResponse(status_code=200, content=result)


# --------------------------------------------------------------------------- #
# App 工厂与异常处理
# --------------------------------------------------------------------------- #
def create_app(
    state: Optional[SwitchState] = None,
    buffer_capacities: Optional[list[int]] = None,
    rates_bytes_per_ms: Optional[list[float]] = None,
) -> FastAPI:
    app = FastAPI(
        title="ECMP 改表演练 API",
        description=(
            "8 个哈希桶 / 3 个上联口的 ECMP 改表 + 排队发包演练。\n\n"
            "**连接与改表**\n"
            "- 用 `POST /connections` 填连接号和已算好的桶号接入；\n"
            "- `GET /connections/{id}/egress` 查出口，"
            "`DELETE /connections/{id}` 结束连接；\n"
            "- 新连接按在用桶表选口，老连接沿用接入时固化的出口，"
            "与当前桶表不一致的每条连接计一条例外；\n"
            "- `POST /rebalance` 填各口目标桶数与例外上限，"
            "求桶数达标且例外最少的分配：上限内启用，超限保留原表。\n\n"
            "**排队发包**\n"
            "- `POST /packets` 填活动连接号和报文字节数，报文按该连接的"
            "固化出口入队，成功返回报文编号；待发和半发包都按整包占用缓冲，"
            "装不下返回 `status=dropped` 丢包；\n"
            "- 各口缓冲上限与固定速率在启动时配置（环境变量 "
            "`ECMP_BUFFER_CAPACITIES` / `ECMP_EGRESS_RATES_BPS`）；\n"
            "- `POST /ports/advance` 选一个口推进若干毫秒，按固定速率、"
            "依入队顺序发送，返回发完的报文编号和可用缓冲字节数；"
            "未发完的报文下次接着发，队列空了剩余额度作废；\n"
            "- 结束连接丢弃本次接入尚未发送的报文，已发出部分字节的沿原口"
            "发完；同号重接的报文按新接入代号归新连接；\n"
            "- 推进一个口时其他口仍可入队和推进；`POST /reset` 清空缓冲与"
            "全部发送进度。\n\n"
            "同一组接口也挂在 `/api` 与 `/api/v1` 前缀下。"
        ),
        version="1.1.0",
    )
    app.state.switch = state or SwitchState(
        buffer_capacities=buffer_capacities,
        rates_bytes_per_ms=rates_bytes_per_ms,
    )
    app.include_router(router)
    app.include_router(router, prefix="/api", include_in_schema=False)
    app.include_router(router, prefix="/api/v1", include_in_schema=False)

    @app.exception_handler(ECMPError)
    async def ecmp_error_handler(_: Request, exc: ECMPError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.http_status,
            content={
                "error": exc.code,
                "code": exc.code,
                "detail": exc.message,
                "message": exc.message,
            },
        )

    @app.exception_handler(TrafficError)
    async def traffic_error_handler(_: Request, exc: TrafficError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.http_status,
            content={
                "error": exc.code,
                "code": exc.code,
                "detail": exc.message,
                "message": exc.message,
            },
        )

    return app


app = create_app()
