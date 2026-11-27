# 交付说明（DELIVERY）

> 任务（本次）：给 ECMP 演练加 **排队发包接口**——按活动连接号 + 报文字节数
> 入队（走连接固化出口，成功返回编号，装不下丢包）；启动时配置各口缓冲上限，
> 待发/半发包按整包占缓冲；选口推进若干毫秒按固定速率 FIFO 发送，返回发完的
> 报文编号与可用缓冲；半发包下次续发、队列空剩余额度作废；结束连接丢未发、
> 半发包沿原口发完；同号重接归新连接；并发入队/推进/结束可线性化且口间不互斥；
> 重置清空缓冲与发送进度；Docker Compose 启动并在 /docs 试排队发包；
> 自测分次发送、结束后重接、跨口并发。
>
> 前序任务（ECMP 改表演练）的功能与验证仍全部保留，见下文附录章节。

---

## 一、所做功能（对照需求逐条）

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| 填活动连接号 + 报文字节数入队，成功返回编号 | `POST /packets`（别名 `POST /enqueue`、`POST /connections/{id}/packets`），引擎 `SwitchState.enqueue_packet` / `TrafficManager.enqueue` | 编号全局单调递增，仅成功入队才分配；报文按连接 **固化出口** 进对应口 FIFO；连接不存在 404、字节数非正整数 422 |
| 启动时设各口缓冲上限 | `SwitchState(buffer_capacities=..., rates_bytes_per_ms=...)`、`create_app(...)`、环境变量 `ECMP_BUFFER_CAPACITIES` / `ECMP_EGRESS_RATES_BPS`（`app/traffic.py: load_port_config`，compose.yaml 已给出示例） | 默认每口 4096 字节、10 字节/毫秒（速率环境变量按字节/秒给，内部除以 1000） |
| 待发与未发完报文按整包占缓冲，装不下返回丢包 | `TrafficManager.enqueue`、`PortState.buffer_used` | 入队即加整包大小，整包发完/丢弃才一次性释放；不足时返回 `status=dropped, reason=buffer_full`，丢包不占编号、不占缓冲，并记入口丢包历史 |
| 选一个口推进若干毫秒，固定速率依入队顺序发送 | `POST /ports/advance`（别名 `POST /ports/{port}/advance`），`TrafficManager.advance` | 额度 = 速率(字节/毫秒) × 毫秒；返回 `sent_packet_ids`、`buffer.available_buffer_bytes`、在途半发包、队列、剩余额度等 |
| 返回发完的报文编号和可用缓冲字节数 | 推进响应 `sent_packet_ids` 与 `buffer.available_buffer_bytes`（另含扁平字段 `available` 等别名） | 同时返回 `sent_packets` 明细、`in_flight_packet`、`queue_depth` |
| 未发完下次接着发 | `Packet.sent_bytes` 持久化在队头；下次推进从剩余字节继续 | 半发包仍按整包占缓冲，发完才释放 |
| 队列空了丢掉本次剩余额度 | `advance` 中 `unused_budget_bytes` / `budget_discarded` | 额度不结转到下次调用；零头因取整剩余且队列非空时不误报作废 |
| 结束连接丢弃本次接入未发送报文 | `DELETE /connections/{id}` → `SwitchState.end_connection` → `TrafficManager.end_connection` | 按 `(连接号, 接入代号)` 匹配，`sent_bytes==0` 的报文出队并释放整包缓冲，响应回带 `discarded_packet_ids` |
| 已发出部分字节的沿原口发完 | 同上，半发包保留在原口队列 | 响应回带 `retained_partial_packets`；后续推进照常发送 |
| 同号重接的报文归新连接 | `Connection.generation`（接入代号），`SwitchState._generation_counter` | 每次接入代号递增；报文带代号，结束只处置当前代号；旧代号半发包不受影响 |
| 并发入队/推进/结束符合某个先后顺序 | 全局 `RLock`（连接表）+ 每口一把 `RLock`，锁顺序固定“全局 → 口” | 入队/结束在全局锁内查连接再拿口锁；所有操作等价于某条全局线性序列，有并发测试核对记账不变量 |
| 推进一个口时其他口仍可入队和推进 | 推进只拿本口锁（`TrafficManager.advance` 不拿全局锁） | 白盒测试占住 port0 锁时 port1 推进立即成功；真实 HTTP 测试用计时证明口间不阻塞 |
| 重置清空缓冲和发送进度 | `POST /reset` → `TrafficManager.reset` | 清空各口队列/已发/丢弃历史、缓冲占用归零、报文编号归 1、代号计数清空 |
| Docker Compose 启动，/docs 试排队发包 | `compose.yaml` / `docker-compose.yml` 增加两个环境变量；Swagger 模型带预填 example | `scripts/demo_packets.sh` 提供完整 curl 走查，参数可直接照搬到 Swagger |
| 交付前核对、自测三大场景 | 见第二节 | 分次发送、结束后重接、跨口并发均有自动化测试与真实服务实测 |

额外提供：`GET /ports` / `GET /ports/{port}` 口队列与缓冲视图、
`GET /packets/{id}` 报文定位（queue/sent/dropped）、`GET /state` 内嵌三口快照、
`/api` 与 `/api/v1` 等价前缀、丢包/已发历史（每口保留最近 200 条防膨胀）。

---

## 二、实测结果（本沙箱真实执行）

沙箱：Linux + Python 3.11.2，**无 Docker CLI/守护进程、无 root**；
系统 Python 自带无 pip，先用 `get-pip.py --target=/tmp/pylibs` 引导，再把
`requirements.txt` + `requirements-dev.txt` 装进交付目录之外的 `/tmp/pylibs`。

### 1. 自动化测试：59 项全部通过（旧 26 + 新增 33），连跑三轮稳定

命令：`PYTHONPATH=/tmp/pylibs:/workspace python3 -m pytest -q`

```
59 passed, 1 warning in 14.37s      # 三轮结果一致（14.08s / 14.47s / 14.18s）
```

新增测试文件：

- `tests/test_traffic_engine.py`（19 项，纯引擎）：入队编号与固化出口、
  未知连接/非法字节数、装满丢包且不占编号、整包计费率、FIFO 分次发送、
  半发包续发、空队列额度作废、口间独立、零时长 no-op、结束丢未发留半发、
  同号重接代号隔离、幂等接入代号不变、重置清零且编号归 1、报文定位、
  启动配置与环境变量解析（含非法配置拒绝）、默认值、三口并发入队+推进、
  **口锁独立性白盒证明**、同口并发缓冲绝不超支（64 线程抢 10 个整包名额）。
- `tests/test_traffic_api.py`（10 项，TestClient）：/docs 路径齐备、
  分次发送全流程、缓冲丢包响应、结束+同号重接、改表后报文仍跟固化出口、
  404/422/400 错误码、路径形式入队与连接号不一致拒绝、重置、/api 前缀、/state 口视图。
- `tests/test_traffic_concurrency.py`（4 项，真实 uvicorn 子进程 + HTTP）：
  六线程三口喧嚣（240 次入队 + 120 次推进）后逐口核对
  “在队 ∪ 已发 = 全部成功入队、缓冲恒等于整包之和、FIFO、编号全局唯一连续”；
  持续推进 port0 期间 port1 入队/推进延迟 p95 < 2s 的口间不阻塞计时；
  推进半发后并发结束（丢弃集合、半发保留、重接代号 +1）；
  80 线程同口入队恰好 40 成功 40 丢包、缓冲 4000/4096 不超支。

### 2. 真实 uvicorn 服务走查（`bash scripts/demo_packets.sh`，实测节选）

默认配置（每口 4096 字节、10 字节/毫秒）下：

- 3 个 100 字节包入队 port0（编号 1/2/3，缓冲占用 100→200→300）；
- 推进 25ms（额度 250）：发完 `[1,2]`，报文 3 半发 50 字节，缓冲仍占 100；
- 再推进 5ms：报文 3 发完，缓冲归零、可用 4096；
- 空队列推进 10ms：`unused_budget_bytes=100, budget_discarded=true`；
- 连续入队第 41 个 100 字节包时返回
  `status=dropped, reason=buffer_full, packet_id=null, available=96`；
- port1 入队 200 字节包并推进 10ms：半发 100 字节，与 port0 互不影响；
- 结束 c-b：两个未发 150 字节包 `discarded=[45,46]`，200 字节半发包
  `retained_partial=[44]`，缓冲仍按整包占 200；再推进后 44 沿原口发完；
- 同号重接 c-b：`generation=2`，新报文编号 47、代号 2；
- reset：三口队列/缓冲/收发计数全部归零。

### 3. 跨口并发真实服务实测（标准库线程，对 uvicorn:8000）

六线程栅栏并发（三口各 80 次入队 20 字节 + 各 40 次推进 2ms）：

```
errors: []
per-port packets: [(0, 41, 39), (1, 41, 39), (2, 41, 39)]
total accounted: 240 (expect 240)
跨口并发线性化核对通过 ✅
```

每口满足 `buffer_used == 20 × queue_depth ≤ capacity`、已发编号严格递增，
240 个成功报文编号恰好覆盖 1..240 无重复无空洞。

### 4. 前序功能回归

- 原有 `scripts/chaos_demo.py` 实测通过：256 并发接入全 201、同号竞争
  恰好 1 个赢家、20 次喧嚣改表全部 200 且自证最优、固化出口零漂移；
- 原 26 项测试（引擎 8 + API 12 + 并发 6）一项未改全部通过。

### 5. 静态校验

- `python -m compileall app tests scripts`：通过；
- `pyflakes app tests scripts`：无告警（清理了 3 个未用导入与 3 个未用变量）；
- `bash -n scripts/demo_packets.sh`：通过；
- `compose.yaml` / `docker-compose.yml`：PyYAML 解析通过，新增环境变量键值正确；
- `/openapi.json` 实测列出 26 条主路径，`PacketEnqueue` / `AdvanceRequest`
  的 schema 与 Swagger 预填 example 正常，`/docs` 与 `/redoc` 返回 200。

---

## 三、设计与正确性要点

1. **口锁独立 → 口间不互斥**：推进路径只获取目标口的 `RLock`，完全不碰
   连接表全局锁；入队/结束按固定顺序“全局锁 → 口锁”取锁，不存在反向获取，
   因此无死锁路径，并发历史等价于某个全局先后顺序（线性化）。
2. **整包缓冲模型**：`buffer_used` 只在入队（+size）与整包发完/丢弃（−size）
   时变动，半发包不部分释放，语义与“待发和未发完都按整包占用”严格一致，
   并发测试直接断言 `buffer_used == Σ 在队整包大小`。
3. **接入代号隔离重接**：`Connection` 为不可变 dataclass 并新增
   `generation`（默认 0，不破坏旧构造方式）；结束连接按
   `(cid, generation)` 过滤，旧代号半发包与新连接报文可在同一口队列共存，
   FIFO 顺序由入队时刻自然保证。
4. **发送额度确定性**：额度为 `速率 × 毫秒` 的浮点值、按整字节 `int()` 下发，
   队头单位时间最多发一个包，循环步数有界；小数速率有专门测试锁定取整行为。
5. **编号分配不扩大临界区**：报文编号由独立 `Lock` 分配，丢包不申请编号，
   保证成功编号全局唯一连续，又不让跨口入队在编号上串行。
6. **重置语义完整**：`reset` 在全局锁内依次拿各口锁清空队列/历史/计数，
   并把编号与连接代号计数器归零，避免重置后出现编号或代号残留。

---

## 四、未完成项 / 已知限制（如实说明）

1. **未能在本沙箱执行 `docker compose up --build`**：环境无 `docker`/
   `dockerd` 与 root。已做的等效验证：用与 Dockerfile 相同的启动命令
   `python -m uvicorn app.main:app --host 127.0.0.1 --port 8000` 实跑，
   全部 HTTP/并发/演示脚本通过；compose 文件通过 YAML 解析且仅新增标准
   `environment` 键。建议在有 Docker 的机器上执行
   `docker compose up --build` 与 `docker compose --profile test run --rm tests` 收尾。
2. **状态仅在内存、单 worker**：延续演练定位，未做持久化与多副本；
   `uvicorn --workers N` 各进程状态不共享，Compose 仍默认单 worker。
3. **速率/缓冲仅启动时配置**：运行期修改口配置会破坏在途报文的缓冲记账，
   故未提供热更新接口；需要新配置时重启或 `reset` 后重建 app。
4. **历史列表有界**：每口已发/丢弃记录只保留最近 200 条（`HISTORY_LIMIT`），
   全量事实以计数器（`sent_count`/`dropped_count`）与在队队列为准。
5. **丢包用 HTTP 200 + `status=dropped` 表达**而非 4xx/5xx：演练场景下丢包
   是正常业务结果，响应同时给出 `reason=buffer_full` 与当时缓冲视图，
   便于值班员在 /docs 直接观察；若验收方要求 507 状态码可在路由层薄封装切换。
6. 本地依赖安装在交付目录之外的 `/tmp/pylibs`，不属于交付物；
   评审环境按 `requirements*.txt` 安装即可（本次未新增第三方依赖）。

---

## 附录：前序任务（ECMP 改表演练）交付摘要

前序的 8 桶/3 口固化出口、全枚举 6561 张表求最少例外、例外上限闸门、
两阶段生效时重算等功能与文档保持有效，原说明要点：

- `POST /connections` 接入并固化出口；`POST /rebalance` 求“桶数达标且例外
  最少”的确定性最优分配，上限内启用、超限保留原表；
- 原测试 26 项（含真实 uvicorn 并发接入/喧嚣改表）在本次改动后仍全绿；
- 原 `scripts/demo_flow.sh`、`scripts/chaos_demo.py` 未改动并实测通过。
