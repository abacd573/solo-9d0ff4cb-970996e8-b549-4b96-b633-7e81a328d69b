# ECMP 改表演练（FastAPI）

交换机调整上联分流时，**已接入的连接沿接入时选定的出口跑完整个生命周期**；
改表只影响新连接，并为“固化出口 ≠ 新桶表端口”的老连接保留例外表项。
本服务用内置的 **8 个哈希桶** 和 **3 个上联口** 演练这一过程，并在改表时求
“桶数达标且例外连接最少”的确定性最优分配。

此外提供 **上联口排队发包演练**：报文按连接的固化出口入队，各口缓冲上限与
固定速率在启动时配置；值班员可逐次推进某个口，查看发完了哪些报文、腾出多少
缓冲，并观察缓冲装满丢包、分次发送、结束连接丢未发/留半发、同号重接等语义。

- 交互式文档：<http://localhost:8000/docs>（Swagger UI，示例已预填，可直接 Try it out）
- ReDoc：<http://localhost:8000/redoc>
- 端口编号约定：上联口为整数 `0 / 1 / 2`（也接受 `"p0"`、`"port-1"`、`"uplink-2"` 形式）；
  桶号为 `0..7`。桶表是长度 8 的数组，`table[bucket] = port`。
- 初始在用桶表：`[0,1,2,0,1,2,0,1]`，各口桶数 `[3,3,2]`。

---

## 1. 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

容器内运行测试（含真实 uvicorn 子进程上的并发接入测试）：

```bash
docker compose --profile test run --rm tests
```

旧版 `docker-compose` 也可使用，仓库里提供了等价的 `docker-compose.yml`。

### 本地 Python 运行

```bash
python -m pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000

# 测试
python -m pip install -r requirements-dev.txt
python -m pytest -v
```

### 命令行走查 / 并发演练

```bash
# 连续改表 + 超限保留原表 + 结束例外连接的完整 curl 脚本
bash scripts/demo_flow.sh

# 仅用标准库的并发接入/喧嚣改表演练（服务需已启动）
python3 scripts/chaos_demo.py

# 排队发包走查：入队/缓冲丢包/分次发送/结束连接/同号重接
bash scripts/demo_packets.sh
```

---

## 2. 核心语义

### 连接接入与“原路跑完”

`POST /connections` 填 **连接号** 和 **已算好的桶号**：

1. 在锁内做“连接号查重 + 读当前在用桶表 + 固化出口 + 落表”；
2. 该连接的出口 `egress_port` 永远等于接入瞬间的 `table[bucket]`，之后改表不变；
3. 新连接始终按 **当前在用桶表** 选口。

对任意桶表 `T`，一条活动连接 `c` 是例外，当且仅当
`c.egress_port != T[c.bucket]`。**同一桶上的多条连接分别计数**
（“每条连接占一条例外”）。

### 改表：桶数达标 + 例外最少 + 上限闸门

`POST /rebalance` 入参：

| 字段 | 别名 | 说明 |
| --- | --- | --- |
| `target_counts` | `targets` / `target` / `target_bucket_counts` / `bucket_counts` / `counts` | 各口目标桶数，长度 3；可为 `[4,2,2]` 或 `{"0":4,"p1":2,"p2":2}` |
| `exception_cap` | `max_exceptions` / `exception_limit` / `limit` / `cap` / `threshold` | 例外上限；最少例外 ≤ 上限才启用，否则保留原表。省略表示不限 |
| `mode` | `count_mode` | `exact`（默认，每口桶数恰好等于目标，三项和必须为 8）或 `at_least`（每口至少达标，总和可 < 8，余量自由分配） |
| `dry_run` | `preview` | `true` 时只返回候选表，不改在用表 |
| `plan_delay_ms` | `delay_ms` | 演练/测试钩子：快照选表与生效提交之间注入延迟，演示并发变动 |

求解：枚举全部 `3^8 = 6561` 张桶表，过滤出桶数达标者，用
`matrix[b][p]`（桶 `b` 上固化出口为 `p` 的活动连接数）计算
`例外 = 连接总数 - Σ_b matrix[b][T[b]]`，取最小；持平时选字典序最小的桶表，
结果确定可复现。

响应始终包含提示要求的两项：

- `in_use_table` / `table`：**在用桶表**（上限内为新表，超限为原表）；
- `minimum_exceptions` / `min_exceptions`：达标分配所需的 **最少例外数**
  （按 **生效瞬间** 的连接计算）。

此外还返回 `applied`、`status`
（`applied` / `unchanged` / `cap_exceeded` / `dry_run` / `infeasible`）、
`reason`、`candidate_table`（求出的最优候选，超限时也给出）、
`port_counts`、`exception_count`（在用表当前实际例外数）、
`planned_minimum_exceptions`（选表快照口径）、`effect_connections`、
`exception_matrix` 与生效时连接快照，便于自证与排查。

查询参数形式也支持，便于 curl：

```bash
curl -X POST "http://localhost:8000/rebalance?target_counts=4,2,2&exception_cap=1"
# strict=true 时，超上限不启用会返回 409（默认 200 + applied=false）
curl -X POST "http://localhost:8000/rebalance?strict=true" \
  -H 'Content-Type: application/json' -d '{"target_counts":[3,3,2],"exception_cap":0}'
```

### 并发一致性（“选表期间连接照常接入和结束”）

`SwitchState` 用一把 `RLock` 保护全部状态，接口均为普通 `def`，由 FastAPI
线程池真实并发执行：

- 接入的查重与写入、结束的查找与删除都是原子临界区；
- 改表分两阶段：先在锁内拍矩阵快照、锁外求解（不阻塞接入/结束）；
  真正生效时 **重新在锁内按当时连接求解，并把“求解 + 替换桶表”放在同一临界区**，
  因此启用的表对 **生效时的连接** 必然例外最少；
- 即使选表窗口内连接大幅变动，也以生效口径重新判定上限：
  可能“快照算出来能过上限、生效时却超限”，此时照样保留原表
  （有确定性测试与 `plan_delay_ms` 演示）。

### 排队发包：入队、缓冲、分次发送

值班员用这组接口逐步查看上联口“发完了哪些报文、腾出多少缓冲”。

**启动配置（每个上联口独立）**，经 `compose.yaml` 环境变量或
`create_app(buffer_capacities=..., rates_bytes_per_ms=...)` 设置：

| 环境变量 | 含义 | 默认 |
| --- | --- | --- |
| `ECMP_BUFFER_CAPACITIES` | 各口缓冲上限（字节，逗号分隔 3 项） | `4096,4096,4096` |
| `ECMP_EGRESS_RATES_BPS` | 各口固定发送速率（**字节/秒**，逗号分隔 3 项） | `10000,10000,10000`（=10 字节/毫秒） |

语义规则：

1. **入队** `POST /packets`，填活动连接号和报文字节数；报文按该连接的
   **固化出口** 进入对应口的 FIFO 队列，成功返回全局单调递增的报文编号
   （`status="queued"`）。连接不存在返回 404，字节数非正整数返回 422。
2. **整包占缓冲**：待发和发了一半的报文都按整包大小占用口缓冲；只有整包
   发完或被丢弃时才一次性释放。剩余空间装不下整包时返回
   `status="dropped", reason="buffer_full"`，丢包不分配编号、不占缓冲。
3. **推进发送** `POST /ports/advance`，选一个口推进若干毫秒：
   发送额度 = 口固定速率（字节/毫秒）× 毫秒数，严格按入队顺序从队头发；
   队头报文可只发一部分，响应返回本次发完的报文编号
   `sent_packet_ids` 与当前可用缓冲字节数 `buffer.available_buffer_bytes`。
4. **未发完下次接着发**：半发包保留在队头并记录 `sent_bytes`；
   队列排空后本次剩余额度直接作废（`budget_discarded=true`），不结转。
5. **结束连接** `DELETE /connections/{id}`：丢弃本次接入 **尚未发送**
   （`sent_bytes=0`）的报文并释放其缓冲；已发出部分字节的报文保留在原口，
   由后续推进沿原口发完。
6. **同号重接归新连接**：每次接入分配递增的接入代号 `generation`；
   重接后新报文带新代号，与旧连接可能残留的半发包互不影响，
   结束时只处置当前代号的报文。
7. **重置** `POST /reset`：清空所有口的队列、缓冲占用、发送/丢包历史，
   报文编号归 1。

### 发包并发模型（“推进一个口时其他口仍可入队和推进”）

- 每个上联口一把独立的锁，推进只拿本口锁，因此口与口之间互不阻塞；
- 入队与结束连接需要先拿连接表全局锁、再拿对应口锁（锁顺序固定
  “全局 → 口”，无反向获取，故无死锁），并发请求的结果必然等价于某个
  全局先后顺序（线性化）；
- 报文编号由独立的编号锁分配，跨口入队不会在编号上互相阻塞。

---

## 3. HTTP 接口一览

主前缀与 `/api`、`/api/v1` 等价（后两者不出现在 Swagger 中以减少噪音）。

| 方法 & 路径 | 作用 |
| --- | --- |
| `POST /connections` | 接入：body `{"connection_id":"C1","bucket":3}`，返回固化出口（201；同号 409） |
| `POST /attach` | 接入的动作性别名 |
| `GET /connections` | 全部活动连接（直接返回数组） |
| `GET /connections/list` | 同上，信封形式 `{total, connections}` |
| `GET /connections/{id}` | 连接详情：固化出口、当前桶表端口、是否例外 |
| `GET /connections/{id}/egress`、`GET /egress/{id}` | 只查出口 |
| `DELETE /connections/{id}` | 结束连接：丢弃未发送报文，半发包沿原口发完（未知 id 返回 404） |
| `POST /connections/{id}/end`、`POST /end/{id}` | 结束连接的 POST 别名 |
| `POST /packets`、`POST /enqueue` | 报文入队：body `{"connection_id":"C1","bytes":200}`，成功返回编号；装不下返回 `status=dropped` |
| `POST /connections/{id}/packets` | 向指定连接固化出口入队（连接号在路径上） |
| `GET /packets/{packet_id}` | 按编号查报文（在队 `queue` / 已发 `sent` / 丢弃 `dropped`） |
| `GET /ports`、`GET /ports/{port}` | 各口缓冲上限/占用、队列、发送与丢包进度 |
| `POST /ports/advance`、`POST /ports/{port}/advance` | 推进某口若干毫秒，返回发完的编号与可用缓冲 |
| `GET /table` | 在用桶表与各口桶数、当前例外数 |
| `POST /rebalance` | 求最少例外分配并按上限决定启用/保留 |
| `POST /rehash`、`POST /change-table`、`POST /table/rebalance` | 改表别名 |
| `GET /exceptions` | 当前例外连接清单与条数 |
| `GET /state` | 全量状态（桶表、连接、例外矩阵） |
| `POST /reset` | 清空连接并恢复默认/指定桶表 |
| `GET /health`、`GET /` | 健康检查 / 接口索引 |

### 典型走查

```bash
curl -X POST localhost:8000/connections -H 'Content-Type: application/json' \
  -d '{"connection_id":"C1001","bucket":1}'
curl localhost:8000/connections/C1001/egress

curl -X POST localhost:8000/rebalance -H 'Content-Type: application/json' \
  -d '{"target_counts":[4,2,2],"exception_cap":0}'
```

---

## 4. 测试结构

- `tests/test_engine.py`：纯领域逻辑（独立暴力枚举交叉验证、固化出口、
  每连接计数、上限闸门、`plan_hook` 确定性验证“生效时重算”）。
- `tests/test_api.py`：TestClient 语义测试（完整业务闭环、错误码、别名、
  `at_least`、`dry_run`、`strict`、响应自证最优）。
- `tests/test_concurrency.py`：启动 **真实 uvicorn 子进程**，用多线程 +
  栅栏压测：256 条并发不同连接接入、32 并发同号竞争、并发结束同一连接、
  接入/结束喧嚣下连续 25 次改表的不变量、选表窗口翻转判定。
- `tests/test_traffic_engine.py`：排队发包引擎单测——入队编号、整包缓冲、
  装满丢包、FIFO 分次发送、额度作废、结束丢弃/半发保留、同号重接代号、
  启动配置解析、口锁独立性白盒证明、同口缓冲不超支。
- `tests/test_traffic_api.py`：发包接口的 TestClient 端到端语义与错误码。
- `tests/test_traffic_concurrency.py`：真实 uvicorn 上的三口并发喧嚣
  （入队+推进+结束/重接），线性化核对、口间不阻塞计时、缓冲记账。

> 说明：并发栅栏的参与方数必须整除任务数（本仓库踩过 `Barrier(32)` 配 240
> 个任务导致最后 16 个任务永久等待的测试自身缺陷，已修正为 256）。

发包演练的 curl 走查见 `scripts/demo_packets.sh`（在 `/docs` 里同样的参数
可直接 Try it out）。

状态仅保存在进程内存中（演练服务），重启或 `POST /reset` 即还原；未接数据库。
