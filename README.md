# EndpointSlice 重分片转发演练（FastAPI）

用本地 FastAPI 服务复现 Kubernetes 重新分片期间 EndpointSlice 的行为，并把
`GET /` 转发到样例后端。核心目标：

- **同一后端短暂出现在两份 EndpointSlice**：只要任一就绪分片仍把它标为就绪，
  它就能接新请求；轮询中每个地址只算一次。
- **滚动发布的缓存预热**：刚就绪的后端仍在预热缓存。预热窗口（默认 6 秒）内
  每个地址可以**立即接一次流**，之后两次被选中至少间隔 2 秒；该间隔由网关
  统一记账，并发请求共用。窗口结束后回到普通轮询。
- **预热中的 503**：轮询跳过尚不能接流（冷却中）的地址，其余地址照常接流；
  如果存在就绪地址但全部在等预热间隔，返回 `503 all_warming`，并在
  `retry_after_seconds` 字段与 `Retry-After` 头里给出最早可重试等待时间。
- **预热状态随分片表迁移**：迁片或全量重列前后一直就绪的地址，预热计时与
  选中历史原样延续；在生效表中曾失去就绪的地址，重新就绪后从头预热——即使
  这段时间没有任何请求（状态在换表时即时重建）。
- **没有就绪地址**：转发返回 `503 no_ready_endpoint`。
- **订阅断线后全量重列**：可分多批提交完整分片清单；全部到齐前继续用旧表转发，
  到齐后一次性原子换表。
- **迟到事件隔离**：已断开的订阅再提交事件会被拒绝，且不影响当前转发表。
- **可视化**：`/docs`（Swagger UI）可直接完成迁片、重列、滚动接流和转发的全部
  演示；`/status` 展示当前分片表、地址来源、轮询位置、**各就绪地址的预热状态**
  和计数。

## 目录

```
app/
  main.py        FastAPI 路由（转发、订阅、重列、状态）
  service.py     分片状态机：增量事件、分批全量重列、原子换表、预热选路
  warmup.py      每地址预热窗口/间隔记账与换表对账（reconcile）
  registry.py    分片 -> 去重就绪地址快照 + 轮询游标
  forwarder.py   对选中后端的 HTTP GET
  backend.py     样例后端（返回自身身份）
  schemas.py     请求/响应模型与地址校验
scripts/demo.sh  端到端演练脚本（真实 HTTP，带断言）
tests/           pytest 用例（stub 掉出站请求，注入可控时钟）
Dockerfile.backend / Dockerfile.gateway / docker-compose.yml
```

## 启动

```bash
docker compose up --build -d
docker compose ps            # backend-a / backend-b / backend-c / gateway 均 healthy
```

- 网关：<http://127.0.0.1:8000>，文档：<http://127.0.0.1:8000/docs>
- 样例后端：`backend-a:9000`、`backend-b:9000`、`backend-c:9000`（仅在 compose
  网络内暴露；C 初始不挂在分片表里，供滚动加入演示）
- 网关启动时用 `DRILL_INITIAL_SLICES` 载入初始分片（见 `docker-compose.yml`），
  A、B 两台各就绪一条地址。
- 预热参数可用环境变量覆盖：`DRILL_WARMUP_SECONDS`（默认 6.0）、
  `DRILL_WARMUP_INTERVAL`（默认 2.0，且必须不大于窗口）。

不想用 Docker 时也可直接本机跑：

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
BACKEND_NAME=backend-a BACKEND_ID=a .venv/bin/uvicorn app.backend:app --port 19001 &
BACKEND_NAME=backend-b BACKEND_ID=b .venv/bin/uvicorn app.backend:app --port 19002 &
BACKEND_NAME=backend-c BACKEND_ID=c .venv/bin/uvicorn app.backend:app --port 19003 &
.venv/bin/uvicorn app.main:app --port 18000
DRILL_A=http://127.0.0.1:19001 DRILL_B=http://127.0.0.1:19002 \
  DRILL_C=http://127.0.0.1:19003 ./scripts/demo.sh http://127.0.0.1:18000
```

## 预热选路规则

| 时刻 | 地址状态 | 选路行为 |
| --- | --- | --- |
| 地址刚变为就绪 | 预热中、从未被选中 | 轮询到它时**立即选中一次** |
| 首次选中后的 2 秒内 | 预热中、冷却中 | 轮询跳过它，选其他可接流地址 |
| 距上次选中 ≥ 2 秒且窗口未结束 | 预热中、间隔已过 | 可再次选中，并重新计时 2 秒 |
| 就绪超过 6 秒 | 预热结束 | 无额外限制，参与普通轮询 |
| 全部就绪地址都在冷却 | — | `503 all_warming` + `Retry-After`（取最短等待，向上取整秒） |
| 没有任何就绪地址 | — | `503 no_ready_endpoint`（不带 Retry-After） |

并发请求在服务锁内串行完成“判定 + 记账”，所以一个地址的免费选中机会和
2 秒间隔对所有并发请求是同一份预算：10 个请求同时打到只有一个新就绪地址的
网关，只有 1 个 200，其余 9 个收到 `all_warming` 503。

## 在 `/docs` 演示

下面的顺序与 `scripts/demo.sh` 一致，都可以在 Swagger UI 里逐条点。

1. **载入初始表** — `POST /admin/reset`
   ```json
   {"slices":[{"name":"demo-slice-a","endpoints":[
     {"address":"http://backend-a:9000","ready":true},
     {"address":"http://backend-b:9000","ready":true}]}]}
   ```
   随后 `GET /status` 的 `warmup.addresses` 显示 A、B 都在预热
   （`warming:true`、`selectable_now:true`、`last_selected_seconds_ago:null`）。
2. **预热免费一次 + 间隔 503** — 连续 `GET /`：前两次分别命中 A、B（各自的
   免费名额），第三次返回 `503 all_warming`，响应头 `Retry-After: 2`；
   等 2 秒后再请求恢复。6 秒后 `warming` 全部变 `false`，轮询恢复 A/B 交替。
3. **迁片** — `POST /subscription` 拿到 `session_id`，再
   `POST /subscription/{id}/events`（Swagger 里已内置示例）：
   ```json
   {"events":[
     {"kind":"upsert","slice_name":"demo-slice-a","endpoints":[
       {"address":"http://backend-a:9000","ready":true},
       {"address":"http://backend-b:9000","ready":true}]},
     {"kind":"upsert","slice_name":"demo-slice-b","endpoints":[
       {"address":"http://backend-a:9000","ready":true}]}]}
   ```
   A 同时被两片引用但 `ready_addresses` 只出现一次；A 始终就绪，预热不重置。
4. **就绪 OR / 503** — 把 `demo-slice-a` 里两个地址标成 `ready:false`、只留
   `demo-slice-b` 标 A 就绪：`GET /` 仍命中 A；删除 `demo-slice-b` 后 `GET /`
   返回 `503 no_ready_endpoint`。
5. **同址恢复重新预热** — 把 A 重新标为就绪（即使中间没有请求），
   `/status` 里 A 的 `warmup_elapsed_seconds` 归零、重新拥有一次免费选中。
6. **断线 + 全量重列** — `DELETE /subscription/{id}` 断开订阅；
   再 `POST /resync {"total_batches":2}`，用
   `POST /resync/{rid}/batches` 乱序提交两批。提交第 1 批后 `GET /` 仍用旧表；
   第 2 批到齐时 `complete:true` 并整体换表。重列前后一直就绪的地址在
   `/status` 中保留原 `last_selected_seconds_ago`（预热延续），新出现的地址
   从 0 开始预热。
7. **滚动加入新后端** — 重新 `POST /subscription`，upsert 一个只含
   `http://backend-c:9000` 的新分片：
   ```json
   {"events":[{"kind":"upsert","slice_name":"new-c","endpoints":[
     {"address":"http://backend-c:9000","ready":true}]}]}
   ```
   连续 `GET /`：A、B 照常接流，轮到 C 时凭免费名额接一次；紧接着 C 显示
   `selectable_now:false` 并被轮询跳过。再把 A、B 标为未就绪，只剩冷却中的 C
   时，`GET /` 返回 `503 all_warming`；等过 `Retry-After` 后 C 恢复接流。
8. **迟到事件** — 用断开前拿到的 `session_id` 再提交事件：返回 `409`，
   `GET /status` 显示分片表未变。
9. **观察** — `GET /status` 看 `generation`、`address_sources`、
   `round_robin_cursor`、`warmup`、`selections` 与 `recent_events`。

## 行为约定

| 场景 | 行为 |
| --- | --- |
| 地址在多片中出现 | 是否就绪 = 各分片 `ready` 的 OR；轮询按地址去重 |
| 增量事件 | 整片 `upsert` 替换同名分片；`delete` 删片；一批事件一次提交 |
| 换表对账预热 | 一直就绪的地址保留预热；失去就绪即删除记账，重新就绪从头预热 |
| 重列提交批次 | 可乱序、可空批；未收齐前转发使用旧快照 |
| 重列收齐 | 合并后一次性构建新快照并整体替换，`generation + 1` |
| 预热窗口内选路 | 每地址免费一次；之后两次选中至少间隔 2 秒（并发共用） |
| 全部地址冷却中 | `GET /` 返回 `503 all_warming`，带 `Retry-After` 与最短等待秒数 |
| 无就绪地址 | `GET /` 返回 `503 no_ready_endpoint` |
| 选中后端不可达 | 返回 `503 upstream_error`（后端有响应但非 200 时为 `502`） |
| 断开订阅 | 转发表保持不变；后续事件 `409`，计数 `events_rejected` |
| 重列期间 | 拒绝开启新订阅和提交增量事件，避免与全量清单互相覆盖 |

实现要点：读路径（选地址、`/status`）只在锁内取一次不可变快照引用，转发本身
不持锁；写路径先构建完整新快照再整体赋值，并在同一把锁内对预热账本做
reconcile，所以任何时刻读到的都是整张旧表或整张新表，预热状态与生效表严格
一致。选路判定与 `last_selected_at` 记账在锁内一次完成，并发请求不可能让同一
地址在间隔内被选中两次。

## 自测

```bash
ruff check app tests
python -m pytest          # 34 passed
./scripts/demo.sh http://127.0.0.1:8000
```

`pytest` 覆盖：多片同址去重、就绪 OR、两类 503、轮询顺序、增量增删、乱序分批
重列、收齐前旧表、收齐后换表、重列放弃、迟到事件拒绝、重列期间拒绝增量、
跨批复用分片名冲突、未知 ID、输入校验、原子换表期间并发读不出现混合表、
`/status` 计数，以及预热专题：免费一次、2 秒间隔、最早可重试时间、并发共用
间隔预算、窗口结束恢复普通轮询、迁片/重列预热延续、失就绪后重新预热（无请求
亦生效）、冷却跳过与游标公平性、重置后重新预热、非法预热参数。

## 已知边界（余项）

- 状态在进程内存中，单 worker；重启即清空，未做多副本共享或持久化。
- 演练用基础 URL（如 `http://backend-a:9000`）代替 EndpointSlice 里的 IP，
  便于跨容器直连；接入真实集群时需把地址换成 `ip:port` 并配套解析。
- 全量重列目前要求先断开订阅；如果运行期仍有活动订阅，重列接口会返回 `409`。
- 选中后端失败不会自动重试另一台（演练只关心选路与分片表语义）。
- 预热窗口与间隔为网关静态配置（环境变量），不区分后端；真实系统通常会按
  后端能力或探针信号下发。
