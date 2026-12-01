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

## 持久后台作业

长请求的调用方可以先拿到**受理回执**、稍后再取结果。后台作业与普通 TCP 请求
共用同一份执行额度，但拥有**独立的 ID 空间**（`/requests` 的查询、取消与 ACK
永远看不到作业，反之亦然）。

* **提交**：`POST /jobs {"id", "content", "group"?}`。`group` 省略等同 `default`；
  启用额度时未知组返回 400 且不落库。作业内容使用预置版本的字符串转换
  （`<version>:<CONTENT 大写>`），**由真实工作进程执行**，不是管理进程内的计算。
* **回执在落库之后**：处理函数在同一个 `BEGIN IMMEDIATE` 事务里插入 `jobs` 行并
  提交，之后才返回 201；读得到回执就一定读得到落库记录。
* **幂等重送**：同一 `id` + 相同 `content` + 相同 `group`（省略组 = `default`）
  返回**已存在的作业**（HTTP 200，`created:false`），不会重复执行；
  参数不同返回 409，且不修改已存作业。并发重送在事务里串行化，**只创建一份**。
* **接手机制**：作业可以在没有可接纳工作进程时受理并等待。取得执行资格时，
  由**当时正在接纳新连接的实例**接手本次尝试（记录 `attempts[]` 的
  `instance_id`/`version`）。试运行（trial）实例永不接后台作业。
  换版/回退后，已接手的尝试仍由原实例收尾，**排空同时等待它的尝试与原
  TCP 连接**结束；未接手的作业由新的接纳实例处理。
* **尝试次数**：首次尝试所属进程在结果落库前被**确认死亡**时，作业回到等待队尾，
  **最多再尝试一次**；重试按新的接手时点选择当时的接纳实例。二次尝试同样失败时，
  作业 `status=terminated` 并给出 `terminated_reason`。
* **至多一次**：每个 `(job, attempt_no)` 最多执行一次；已落库的成功结果不会被
  迟到的回复、随后的进程死亡或重复提交改写。
* **额度**：启用额度时作业与普通请求共同占用全局/组两级额度，并按**进入等待的
  持久先后顺序**统一选择（`requests.registered_at` / `jobs.enqueued_at`）；
  组满或当前没有可接后台作业的实例时，其他合格工作仍可推进。每次尝试的额度在
  **结果落库**（成功）或**确认执行进程已死亡**（重排/终止）时归还。未启用额度时
  作业由当前接纳实例直接接手。仍有等待/执行中作业的组不能被移除。
* **查询**：`GET /jobs`、`GET /jobs/{id}` 返回状态、每次尝试的工作进程与版本、
  成功结果（`result`、`result_version`）或终止原因（`terminated_reason`）。
  `GET /quota` 的 `in_use` 同时计入作业，另见 `jobs_waiting` / `jobs_executing`。
* **进程死亡 vs 管理服务重启**：进程死亡 → 按上面规则重排/终止，**仅归还它占用的
  额度**；管理服务重启 → **不归还任何额度**，存活实例已接手的尝试与额度保留，
  它在恢复后继续上报（可能已完成计算的）结果。普通 TCP 请求仍按原规则处理
  进程死亡（标记 `worker_died`，不重放）。

调用示例：

```bash
curl -sX POST localhost:$HTTP/jobs -H 'content-type: application/json' \
     -d '{"id":"job-1","content":"hello","group":"batch"}'   # 201, 落库后回执
curl -s localhost:$HTTP/jobs/job-1                           # 状态/尝试/结果
```

## 作业终局通知（按业务组订阅的拉取接口）

归档、运营等下游系统不需要知道作业 ID、也不需要轮询作业列表：各自创建**订阅**，
按业务组领取并确认作业终局通知。作业**成功**或**用尽重试次数而终止**时，在终局
落库的**同一个事务**里，按那一刻生效的订阅与组规则产生通知——通知存在当且仅当
终局已落库；工作进程重复上报不会产生第二条通知。

* **订阅管理**：`POST /subscriptions {"name"?, "groups": [...]}` 创建（201，
  ID 每次都是新生成的）；`PUT /subscriptions/{id}/groups {"groups": [...]}`
  整体替换组集合；`POST /subscriptions/{id}/close` 永久关闭（幂等）。
  `GET /subscriptions[/{id}]` 查看订阅与待领/已领计数。
* **终局即分流**：每个匹配订阅各自收到**同一条通知**（相同的稳定通知 ID），
  内容含通知 ID、作业 ID、业务组和已落库的终局信息（`outcome=succeeded` 时带
  `result`/`result_version`，`outcome=terminated` 时带 `terminated_reason`）。
  首次失败进入重试**不**产生通知。
* **不补发、不撤回**：创建订阅不补发已结束的作业；改组规则只影响之后的终局——
  已产生的待确认通知不撤回，按旧规则漏过的也不补发。关闭后该订阅的剩余通知与
  领取资格被放弃（其它订阅不受影响）；同一下游重新开通时使用**新的订阅 ID**。
* **领取**：`POST /subscriptions/{id}/claims {"limit"?, "lease_seconds"?}`
  一次领取有限批（默认 10 条，上限 500；租约默认 30 秒，上限 3600），按
  **终局落库顺序**从当前可领取的通知中取。每条返回本次领取的 `claim_token`
  与到期时间 `claim_expires_at`。同一订阅可有多个消费者并行：租约有效期内
  一条通知只会被其中一个领取，其它通知可继续发出、独立确认。到期未确认的
  通知重新可领，**通知 ID 不变、领取凭据换新**。
* **确认**：`POST /subscriptions/{id}/acks {"notification_id", "claim_token"}`。
  只有本订阅当前有效领取的凭据能确认；过期、已使用或其它订阅的凭据都不能
  改变状态。回复用 `acked` 与 `reason` 明确告知是否生效：
  `acked`（生效）、`already_acked`（同一凭据重复确认，幂等）、
  `stale_token`（凭据不符）、`expired`（租约已过期）、
  `not_claimed`（未领取）、`unknown_notification`（从未投递或已全部结清回收）。
* **重启与积压**：终局、领取、确认都先落库再回复，管理服务在回复前退出时，
  下次启动保持相应事实（已领取的在租约内不会被重复发出，过期领取按新凭据
  重发）。下游停机积压通知时，作业的执行、额度归还与终局查询不等它恢复；
  领取只按订阅索引取自己的可领行，不逐条扫描历史作业或其它订阅的积压。
* **回收**：一条通知对所有相关订阅都已确认或放弃后，其投递数据即被回收；
  原作业与尝试记录仍可查询。

调用示例：

```bash
SUB=$(curl -sX POST localhost:$HTTP/subscriptions -H 'content-type: application/json' \
      -d '{"name":"archive","groups":["batch"]}' | python3 -c 'import sys,json;print(json.load(sys.stdin)["id"])')
curl -sX POST localhost:$HTTP/subscriptions/$SUB/claims \
     -H 'content-type: application/json' -d '{"limit":5,"lease_seconds":60}'
# -> {"claims":[{"notification_id":"ntf-...","job_id":"job-1","group":"batch",
#      "outcome":"succeeded","result":"v1:HELLO","result_version":"v1",
#      "claim_token":"...","claim_expires_at":...}, ...]}
curl -sX POST localhost:$HTTP/subscriptions/$SUB/acks -H 'content-type: application/json' \
     -d '{"notification_id":"ntf-...","claim_token":"..."}'
# -> {"notification_id":"ntf-...","acked":true,"reason":"acked"}
```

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
| `POST /jobs` `{id, content, group?}` | 提交持久后台作业；回执仅在落库后返回 |
| `GET /jobs` / `GET /jobs/{id}` | 作业状态、各次尝试的进程与版本、结果或终止原因 |
| `POST /subscriptions` `{name?, groups:[...]}` | 创建终局通知订阅（新 ID，不补发已结束作业） |
| `PUT /subscriptions/{id}/groups` `{groups:[...]}` | 替换组集合（只影响之后的终局） |
| `POST /subscriptions/{id}/close` | 永久关闭订阅（幂等；放弃其剩余通知） |
| `POST /subscriptions/{id}/claims` `{limit?, lease_seconds?}` | 按终局落库顺序领取一批通知，返回领取凭据与到期时间 |
| `POST /subscriptions/{id}/acks` `{notification_id, claim_token}` | 确认一条已领取通知；回复告知是否生效 |
| `GET /subscriptions[/{id}]` | 订阅列表/详情与待领、已领计数 |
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
覆盖换版前/后共享额度、组隔离、下调上限、暂停点、取消竞争、进程死亡与重启；
`tests/test_jobs.py` 覆盖回执丢失后的重送、并发重送、作业与普通请求竞争额度、
无 TCP 连接的旧工作进程收尾，以及同一作业在管理服务重启与执行进程死亡时的不同结果；
`tests/test_notifications.py` 覆盖两个订阅互不影响地处理同一终局、改组规则前后的
分流、管理服务重启后过期领取与旧凭据的行为、关闭订阅与投递数据回收）：

```bash
PYTHONUSERBASE=./tools/pyuser python3 -m pytest tests/ -q
```

单个测试文件可独立复跑：

```bash
PYTHONUSERBASE=./tools/pyuser python3 -m pytest tests/test_jobs.py -q
PYTHONUSERBASE=./tools/pyuser python3 -m pytest tests/test_notifications.py -q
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
| `tests/test_jobs.py` | 持久后台作业的端到端测试（回执/重送竞争/额度竞争/排空/死亡/重启） |
| `tests/test_notifications.py` | 终局通知订阅的端到端测试（双订阅/改规则/重启后领取与确认/关闭与回收） |
