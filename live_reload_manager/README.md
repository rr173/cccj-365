# 同端口零停机换版的本地进程管理服务

一个只监听本机地址、只管理本程序所启动进程的 Python 服务。它在**同一个 TCP 端口**上
完成工作进程换版，而不中断任何旧客户端的在途连接与请求。

* 管理面：FastAPI + SQLite（`manager.py`）
* 工作进程：独立 Python 进程，真实持有并处理 TCP 连接（`worker.py`）
* 业务协议：换行分隔 JSON（newline-delimited JSON）
* 进程间传递：Unix 域套接字 + `SCM_RIGHTS` 传递已 accept 的连接 FD
* 仅允许运行 `presets.py` 中预置的版本，**没有上传/执行任意代码的接口**

## 为什么一条连接永远不会跨版

管理服务自己持有对外业务端口的监听套接字。每 accept 一条新连接，就按"当前接纳
版本"选定一个工作进程，把已连接的套接字 FD 通过 `SCM_RIGHTS` 传过去。归属在
accept 的瞬间决定，之后永不改变：

* 切换之后新 accept 的连接只给新版；
* 切换之前已 accept 的连接留在旧版进程里，即使下一条请求在切换之后才发出；
* 每条连接的整个生命期、以及它上面的所有回复，都钉在同一个进程/版本上，不会混版。

旧进程进入 draining，拒绝任何**新**连接（管理器也不会再把连接路由给它），但继续处理
手上已有的连接；当它的真实连接数降到 0 时自行退出。这是按真实连接计数驱动的，**没有
任何"固定 sleep 几秒后退出"**。

## 持久化与 ACK 语义（SQLite，WAL + synchronous=FULL）

1. 工作进程收到请求后，先通过 RPC 让管理端把请求**登记落库**，然后才开始业务处理；
2. 处理完成只更新 `completed_at` 并写回复套接字——这两者都**不等于** ACK；
3. 客户端回传 `{"type":"ack","id":...}`，管理端把 ACK 落库后该请求才算已确认；
4. 因此，任何没有持久化 ACK 的已登记请求都显示为未确认，哪怕客户端其实已经收到回复；
5. ACK 可按请求 ID 重发：管理端幂等处理并回 `duplicate:true`，**不会重放业务逻辑**；
6. 对未知请求 ID 的 ACK 不报错、也不凭空造记录（回 `existed:false`）。

测试暂停：`POST /requests/{id}/pause` 可在请求存在前后登记一个暂停点，工作进程在该请求
**已持久登记、尚未处理**时挂起，直到 `POST /requests/{id}/release` 放行。

## 发布、探测闸门、切换、取消、回退

* `POST /publish` 启动一个试运行（trial）独立进程，它带一个独立的真实探测端口；
* 只有对该 trial 发出的**真实请求**完成数达到 `required`，`POST /publish/{id}/switch`
  才允许切换，否则返回 409；
* `POST /publish/{id}/cancel` 取消尚未切换的发布并清理 trial 进程；
* 切换与取消在数据库事务里竞争同一个发布行，**最终只有一个实际结果**（switched 或
  cancelled），已切换的发布永远不能再被取消/伪装成未发布；
* `POST /rollback` 启动一个仍可启动的旧版本，只影响之后的新连接；已被新版接纳的连接
  继续由原进程收尾。

## 工作进程崩溃

监督线程通过"控制套接字 ping + `(pid, 进程启动时间)` 双重核对"发现崩溃后：

* 实例标记为 `crashed`，受影响的开放连接在 `/status` 的 `crashed_connections` 中可见；
* 这些连接上未确认的请求保留在 `unacked_requests` 中，**不会被自动转给别的进程重放**，
  请求行仍归属于已死的实例与版本；
* 之后管理员可回退；对老请求的 ACK 仍可经新进程持久化（幂等、不触发业务）；
* 该进程占用的**执行额度立即归还**，它仍在等待或执行的请求被标记为
  `worker_died`（归属保留），并立即让位给其它进程的等待请求。

## 跨版本共享执行额度（换版限流）

换版期间新旧连接会同时压向下游。启用额度后，**所有工作版本、所有工作进程、所有连接**
共用同一份额度（持久化在 SQLite 中，非进程内计数），因此旧版和新版的在途请求一起计入
同一个池子。

* **配置（必须先于接收业务流量）**：
  `PUT /quota/config {"global_limit": N, "groups": {"default": a, "batch": b}}`。
  必须包含 `default`；上限为非负整数，`0` 表示暂停授予；配置后启用额度。
  随后可随时 `PUT /quota/global`、`PUT /quota/groups/{group}` 调整上限。
* **业务请求归属**：TCP 请求可带 `"group": "<name>"`，省略归 `default`；未知组返回
  `{"type":"error","error":"unknown_group",...}`，不登记、不执行。
  健康探测（trial 探测端口）与 ACK 不占额度。
* **等待与授予**：请求登记后先进入 `waiting`，取得**全局与所属组两级**额度后进入
  `granted` 才执行。每次授予按**持久登记顺序**（`registered_at, id`）挑选，
  跳过本组已满者（让其它的组继续推进），全局用尽即停止。
* **下调上限**：已授予的请求继续执行并正常完成；占用 `>=` 新上限时不再授予新请求，
  直到占用降到上限以下。
* **暂停点（测试用）**：对已启用额度的请求使用 `POST /requests/{id}/pause`，工作进程会在
  **已取得额度、尚未开始业务**处挂起，`/quota/executing` 中可见其为 `granted` 且 `paused`，
  直到 `POST /requests/{id}/release`。
* **取消**：`POST /quota/requests/{id}/cancel` 仅对仍在 `waiting` 的请求生效，成功即
  `{"cancelled": true}`，该请求永不执行，原 TCP 连接收到带请求 ID 的
  `{"type":"cancelled","id":...}`；若已在 `granted`/完成，则返回
  `{"cancelled": false, "reason": "too_late"}`。取消与授予相遇时以事务中实际生效者为准。
* **归还**：业务工作结束（`request_completed`）即在同事务内归还额度；客户端持久 ACK 语义不变。
* **查询**：`GET /quota`（总览、各组用量、`waiting`/`executing` 列表）、
  `GET /quota/waiting`、`GET /quota/executing`；`GET /requests` 每行新增
  `outcome`（`completed` / `cancelled_while_waiting` / `worker_died` / `executing` / `waiting`）
  与 `quota_state`。
* **未启用时**：配置为 `enabled:false` 时不参与额度，回复与旧协议逐字节一致（无新增字段）。
* **进程死亡 vs 管理服务重启**：
  * 工作进程死亡：只归还**它**占用的额度，并把它仍在等待/执行的请求标记为
    `worker_died`，归属保留；其它进程的已授予额度不受影响。
  * 管理服务重启：**不归还任何额度**；存活进程已取得的额度仍有效，已登记的等待请求
    保留原顺序，每条请求仍由原进程执行至多一次。

## 管理服务自身重启

工作进程不是管理进程的线程，而是独立 OS 进程，管理端死掉不影响它们手上的连接。重启后：

* 按 SQLite 里的 `(pid, start_time)` 与工作进程自己的控制套接字做双重身份核对后重新
  接管，**不会重复启动**，也不会因为 PID 被复用而误杀别的进程（身份不含启动时间不匹配
  绝不发信号）；
* 可查询各版本的真实进程、当前接纳版本、各实例的开放连接/未确认请求等排空进度；
* 恢复期间新连接会被短暂拒绝（监听套接字在管理端就绪后才开始 accept），已接纳连接继续
  由原工作进程处理；在管理端不可用时到达的请求会在工作进程里等待持久登记，恢复后自动
  完成，不丢不重。

## HTTP 接口

| 方法 & 路径 | 作用 |
| --- | --- |
| `POST /activate` `{version}` | 首次激活一个预置版本 |
| `POST /publish` `{version, required?}` | 发布试运行版本 |
| `POST /publish/{id}/switch` | 探测达标后切换当前接纳版本 |
| `POST /publish/{id}/cancel` | 取消未切换的发布并清理 trial |
| `POST /rollback` `{version}` | 回退到仍可启动的旧版本 |
| `GET /status` | 总览：当前版本、实例、未确认请求、崩溃连接、计数 |
| `GET /instances[/{id}]` | 各版本真实进程与排空进度 |
| `GET /connections`、`GET /requests`、`GET /publishes`、`GET /switches` | 明细查询 |
| `POST /requests/{id}/pause` / `.../release` | 测试暂停/放行 |
| `PUT /quota/config` `{global_limit, groups:{...}}` | 启用额度并配置各组上限（须先于业务流量） |
| `PUT /quota/global` `{limit}` | 调整全局并发上限 |
| `PUT /quota/groups/{group}` `{limit}` | 调整某组上限 |
| `POST /quota/disable` | 关闭额度（释放所有等待请求） |
| `GET /quota` / `/quota/waiting` / `/quota/executing` | 查询额度总览、等待中、执行中请求 |
| `POST /quota/requests/{id}/cancel` | 取消仍在等待的请求 |
| `GET /healthz` | 就绪探针 |

## 业务协议（同一 TCP 端口，换行 JSON）

```
请求:  {"id": "req-1", "content": "hello"}
回复:  {"id": "req-1", "version": "v1", "result": "v1:HELLO"}
ACK:   {"type": "ack", "id": "req-1"}
ACK回复: {"type":"ack","id":"req-1","acked":true,"duplicate":false,"existed":true}
```

请求可选带 `"group"`（启用额度时）。启用额度后回复额外携带 `"group"`；请求被管理员取消时，
原连接收到 `{"type":"cancelled","id":"req-1","cancelled":true,...}`；未知组收到
`{"type":"error","id":"req-1","error":"unknown_group","group":...}`。
内容以 `slow:` 开头会触发长请求，用于演示排空与额度占用；普通请求按预置版本的延迟处理。

## 运行

依赖安装（本仓库的依赖装在独立目录，不污染系统 Python）：

```bash
python3 get-pip.py --user --break-system-packages   # 仅在无 pip 的环境需要
PYTHONUSERBASE=./tools/pyuser python3 -m pip install --user --break-system-packages \
    fastapi uvicorn httpx pytest
```

启动管理服务（端口 0 表示由系统分配，实际端口写入 `<state-dir>/http.json`）：

```bash
PYTHONUSERBASE=./tools/pyuser python3 manager.py \
    --state-dir ./run --host 127.0.0.1 --port 9000 --http-port 8080
```

端到端演示（真实多进程，覆盖旧连接跨切换、新连接进新版、长请求排空、崩溃、重启、暂停，
以及跨版本共享额度、组隔离与取消）：

```bash
PYTHONUSERBASE=./tools/pyuser python3 demo.py
```

测试（管理端本身也作为独立子进程启动，并包含真实重启用例；`tests/test_quota.py`
覆盖换版前/后共享额度、组隔离、下调上限、暂停点、取消竞争、进程死亡与重启）：

```bash
PYTHONUSERBASE=./tools/pyuser python3 -m pytest tests/ -q
```

## 文件

| 文件 | 职责 |
| --- | --- |
| `manager.py` | FastAPI 管理服务、监听/路由、FD 传递、监督、发布状态机、恢复 |
| `worker.py` | 独立工作进程：处理拿到的真实 TCP 连接与换行 JSON 协议 |
| `db.py` | SQLite 持久化层（所有状态变更先落库） |
| `presets.py` | 允许运行的预置版本白名单 |
| `common.py` | 帧编解码、`(pid,start_time)` 进程身份工具 |
| `demo.py` | 可运行的端到端场景演示 |
| `tests/test_live_reload.py` | 换版/排空/崩溃/重启/暂停的端到端测试 |
| `tests/test_quota.py` | 跨版本共享执行额度的端到端测试 |
