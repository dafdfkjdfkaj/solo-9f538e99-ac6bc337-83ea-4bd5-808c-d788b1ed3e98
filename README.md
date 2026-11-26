# 固定槽 · 槽外暂存 · 可靠发送 / 整理回滚 / 中断续发演练台

一个可交互的全栈状态演练：SQLite 模拟 16 个 4 KiB 来宾内存槽、后备盘、固定槽（pin）、
槽外暂存、连续 4 槽整理与新虚拟机分配；另起一个**独立接收端服务和独立数据卷**，
模拟网卡对端按发送顺序落盘、去重、给回执。覆盖题目要求的三条关键故障链：

1. **提交后改写**：网卡仍发“提交时来宾看到的正文”（含未写回脏页），来宾读到新值；
2. **写回故障**：整理中“待发正文转暂存 / 解除固定 / 搬页 / 写回”在同一事务，失败整批回到批前；
3. **中断续发**：接收端已落盘、发送端未记回执时发送端进程退出；重启后对账并按原顺序补齐，
   已收页在接收端只落盘/交付一次，发送端确认全部收齐才解除固定、清空暂存。

## 启动

### Docker Compose（推荐，两个服务 + 两个独立命名卷）

```bash
docker compose up --build
# 发送端网页：http://localhost:8000
# 接收端网页：http://localhost:8001
```

- `sender`（`app.py`）使用卷 `sender-data`（容器内 `/data/sender.db`），
  环境变量 `ENABLE_HARD_CRASH=1`、`AUTO_RECOVER=1`；
  “💥 武装退出”后下一次发送会在接收端落盘、回执未记账的窗口 `os._exit(86)`，
  容器退出后 `restart: unless-stopped` 自动重启，启动线程自动对账续发。
- `receiver`（`receiver_app.py`）使用**独立卷** `receiver-data`
  （`/receiver-data/receiver.db`），与发送端生命周期、数据完全分离。
- 宿主机端口可覆盖：`PORT=18000 RECEIVER_PORT=18001 docker compose up --build`。

> 说明：镜像的启动命令刻意使用单进程多线程的 `python app.py`（而非多 worker gunicorn），
> 这样故障注入的 `os._exit` 直接结束 PID 1，compose 才能演示容器级重启。

### 本地双进程（无需 Docker；测试只需标准库，跑 HTTP 测试需 Flask）

```bash
pip install -r requirements.txt

# 终端 A：接收端（独立 DB 文件，相当于独立卷）
RECEIVER_DB_PATH=/tmp/drill/receiver.db PORT=8001 python receiver_app.py

# 终端 B：发送端
DB_PATH=/tmp/drill/sender.db RECEIVER_URL=http://127.0.0.1:8001 \
ENABLE_HARD_CRASH=1 AUTO_RECOVER=1 PORT=8000 python app.py
# 打开 http://127.0.0.1:8000 与 http://127.0.0.1:8001
```

不设置 `ENABLE_HARD_CRASH` 时（单元测试默认），崩溃注入只返回模拟错误，不会真的退出测试进程。

### 自动化测试与真进程 E2E

```bash
python -m unittest discover -s tests -v   # 34 个测试
python scripts/e2e_check.py               # 真起两个子进程，含 os._exit(86)+重启续发
```

## 网页操作地图（建议演练顺序）

1. **发送单**：输入 `0, 2, 14`（或用页号格子按顺序点选），固定槽上限 `2`、暂存上限 `1`，
   提交。P0/P2 驻留 → 固定槽 0/2；P14 非驻留 → 槽外暂存 1 页。
   - 把固定槽上限改成 `1` 再提交同样的单：默认“超额转暂存”需要 2 个暂存位
     （P2 超额 + P14 非驻留），而暂存上限只有 1 → **仍被拒且用量不变**；
     把暂存调到 2 则接单：P0 固定、P2 作为“固定槽超额”转暂存。
   - 下拉选“严格模式”后，固定槽上限 `1` 对 2 个驻留页会直接以“固定槽额度不够”拒单。
2. **改写隔离**：在“来宾读写”里向 P0 写 `AFTER-SUBMIT`，来宾读到新值；
   该固定槽旧正文 COW 到暂存，发送单里 P0 的取数位置从“固定槽 #0”变成“暂存 #…”，
   但快照仍是提交时的 `LIVE-P00…`。
   - 若暂存上限为 `0`，改写会把旧槽冻结成青色 `NIC快照槽(nic-fixed)`，
     来宾新值重映射到区外空槽或直写后备盘，读写仍是新值。
3. **发送 / 暂停回执 / 崩溃窗口**：
   - “⏸ 暂停回执”（发送端或接收端网页均可）后“按顺序全部发送”：
     接收端照常落盘，发送端显示“📥 接收端已落盘，未记回执”，固定与暂存不释放；
     此时来宾读写、第 6 区整理都能继续。恢复回执后“拉取/对账回执”即收齐收尾。
   - 选择崩溃点（默认“下一条未回执页”）→“武装”，再点“发送下一页/全部发送”：
     compose/双进程模式下发送端以 86 退出；接收端已有该页。容器/进程重启后会自动
     `recover`，也可手动点“🛠 模拟重启：对账并按原顺序续发”。
4. **整理 + 写回故障回滚**：提交 `0,1,2`（固定 3、暂存 4），在第 6 区选目标 `0–3`、
   转暂存 `3`、搬页 `1`、写回 `2`、勾“第 2 次写回失败”，先“选定方案并暂停”。
   可在暂停期把 P1 改脏，再“继续”：规划为 P0 转暂存+搬到槽 15、P1/P2 转暂存+写回，
   第 2 次写回（P2）触发故障，**整个 `BEGIN IMMEDIATE` 事务回滚**：
   转暂存行消失、三个 `send_items.source_type` 恢复为 `slot`、槽 0/1/2 重新 `pinned=1`、
   槽 15 仍空；暂停期独立提交的来宾改写保留。点“清除故障后执行”即可成功并把 0–3 分配给新 VM。
5. **接收端区**：按 `arrival_no` 显示“实收顺序 / 单号 / 单内顺序 / 页 / 正文 / 重复次数”。
   重启对账走持久化 `GET /api/orders/<uid>`（不受暂停开关影响）；普通“拉回执”走
   `GET /api/receipts/<uid>`，暂停期间返回空，不会绕过人为暂停。

## HTTP / JSON API 速览

```bash
B=http://127.0.0.1:8000
curl -s $B/api/state | jq '.stats, .pins, .staging, .receiver.stats'

# 提交：page_ids/pages 均可；pin_cap 别名 fixed_slots/pin_limit；staging_cap 别名 staging_limit
curl -s -X POST $B/api/orders -H 'Content-Type: application/json' \
  -d '{"page_ids":[0,2,14],"pin_cap":2,"staging_cap":1}'

curl -s -X POST $B/api/guest/write -H 'Content-Type: application/json' \
  -d '{"page_id":0,"content":"new guest value"}'
curl -s -X POST $B/api/send -d '{}' -H 'Content-Type: application/json'   # /api/orders/current/send
curl -s -X POST $B/api/orders/current/poll -d '{}' -H 'Content-Type: application/json'
curl -s -X POST $B/api/crash/arm -H 'Content-Type: application/json' -d '{"seq":1}'
curl -s -X POST $B/api/recover -d '{}' -H 'Content-Type: application/json'

curl -s -X POST $B/api/receiver/acks -H 'Content-Type: application/json' -d '{"paused":true}'

curl -s -X POST $B/api/compactions -H 'Content-Type: application/json' \
  -d '{"target_start":0,"stage_quota":3,"move_quota":1,"writeback_quota":2,"fail_on_writeback_index":2}'
curl -s -X POST $B/api/compactions/1/execute -H 'Content-Type: application/json' -d '{}'
# 旧接口名保持可用：/api/batches、/api/batches/<id>/resume、/api/guest/read、/api/reset
```

接收端直连 API（默认 :8001）：`POST /api/receive`、`GET /api/state`、
`GET /api/orders/<uid>`（持久对账）、`GET /api/receipts/<uid>`（暂停感知回执）、
`POST /api/acks`、`POST /api/reset`。

## 实现说明

### 模块与存储

- `sim_core.py`：发送端全部状态机与事务，不依赖 Flask。SQLite 表：
  - `slots(..., pinned)`：`owner ∈ old-vm/new-vm/nic-fixed/NULL`，部分唯一索引保证
    每个页在 `old-vm` 下至多一个缓存槽；
  - `disk_pages`：后备盘与写盘计数；
  - `send_orders` / `send_items`：单号 `order_uid`（也是接收端幂等键的一部分）、
    顺序 `seq`、**提交快照 `snapshot_content`**、取数来源
    `source_type ∈ slot/staging`、`source_slot_no/staging_id`、
    `remote_persisted/acked/sent_count/receipt_json`；
  - `staging_pages`：当前槽外暂存占用，`reason ∈ nonresident_submit/
    cow_rewrite/compaction_transfer`；
  - `compaction_batches`、`events`、`kv`。
- `receiver_core.py`：接收端独立 SQLite 卷。`received_pages` 上有
  `UNIQUE(order_uid, seq)`，自增 `arrival_no` 即全局实收顺序；重发同正文只增加
  `duplicate_posts`，冲突正文返回 409，从存储层保证“只交付一次”。
- `transport.py`：`LocalReceiverTransport`（测试用，直连另一个 DB 文件，等价独立卷）
  与基于 stdlib urllib 的 `HttpReceiverTransport`（compose / E2E 用）。
- `app.py` / `receiver_app.py`：两个 Flask 服务；`templates/`、`static/` 为网页。

### 额度与放置

提交时在一个 `BEGIN IMMEDIATE` 事务内读取“来宾视角正文”（驻留读槽、否则读盘）作为快照。
表单提供两种超额策略（API 参数 `overflow_to_staging`，默认 `true`）：

- **默认（超额转暂存）**：按发送顺序把至多 `pin_cap - 已有固定` 个驻留页固定，
  其余正文——非驻留页（`nonresident_submit`）和没排上固定槽的驻留页
  （`resident_overflow_submit`）——全部进暂存；要求
  `N - 实际固定数 + 已用暂存 ≤ staging_cap`。
- **严格模式（`overflow_to_staging=false` 或网页下拉选“严格”）**：每个选中的驻留页
  都必须固定，要求 `已有固定 + R ≤ pin_cap`，且 `N-R + 已用暂存 ≤ staging_cap`。

任一额度不满足直接 400，且任何写入/固定都尚未发生（异常时 rollback），所以“槽位和用量照旧”。
通过后：被固定的驻留页 `slots.pinned=1`；其余写 `staging_pages` 并把 item 指向暂存。
同时只允许一个 `status=active` 发送单。

### 快照一致性：来宾改写为什么不会污染网卡正文

不变量：**只要 item 仍是 `source_type=slot`，该固定槽正文就等于提交快照且不会被原地改写。**

- 改写固定槽且还有暂存额度：先把旧正文写入暂存（`cow_rewrite`）、item 改指暂存、
  槽 `pinned=0`，然后才在同事务把新值写进同一槽并置脏；
- 暂存已满：把旧槽改成 `owner=nic-fixed, role=fixed` 的纯网卡快照槽（保持 `pinned=1`），
  来宾新值走普通缺页写路径——区外空槽重映射为脏缓存，没有空槽则直写后备盘。
  因此来宾读一定得到新值，而网卡仍从冻结槽读旧正文。
- `resolve_item_body()` 是唯一“网卡取数口”，强制来源必须是 pinned 槽或暂存，
  并与持久快照核对（正常路径恒等；万一不一致则用快照兜底并记事件）。

### 整理的最大化与回滚

目标 4 槽内每个槽生成可选项：已空 / 干净直释 / 脏页搬移（需区外空槽+搬页额度）/
脏页写回（写回额度）/ 固定页先 `stage_transfer`（消耗“本批转暂存额度”且受
`staging_cap - staging_used` 的剩余容量约束）再按干净、脏搬、脏写处理 / 不动作。
因为目标只有 4 槽，`compute_plan()` 用 DFS 枚举全部组合，在
`S/M/W` 预算和区外空槽约束下取**腾出槽数最大**的方案；平局沿用“能搬则先搬”，
并优先少占暂存/少写回，保证结果确定。

执行是单事务，顺序为：①转暂存并把 item 改指 staging、解 pin → ②释放干净页/冻结槽
→ ③搬脏页 → ④写回（可注入第 k 次失败）→ ⑤四槽全空则同事务分配 `new-vm/hugepage`。
写回注入点抛出 `WritebackSimulated` 后 `ROLLBACK`：①中的暂存行和解 pin 一并撤销，
“整理和发送占用回到批前”。失败信息与结果同时保留 `actual_*=0` 和
`attempted_before_failure`。暂停期来宾写是独立已提交事务，回滚不影响它们。

### 回执、崩溃窗口、续发与收尾

- 发送：`deliver_pending()` 按 `seq` 升序逐页调用接收端；接收端事务落盘后，
  未暂停时同步返回收据，发送端用独立短事务记 `acked`；暂停时返回 `202/ack_held`，
  发送端只记 `remote_persisted`，不记 ack。
- 崩溃注入点严格位于“`transport.deliver()` 已返回（对端已提交落盘）”之后、
  “记 ack 的事务”之前：先持久化解除一次性武装（避免重启崩溃循环），
  再调用回调——compose/`ENABLE_HARD_CRASH=1` 下 `os._exit(86)`，测试回调则抛
  `SenderCrashSimulated`。
- 重启恢复 `recover_active_order()`：①用持久对账接口 `fetch_order` 把接收端已有页
  补记 ack（丢失回执窗口）；②仍缺的 item 按 `seq` 顺序发送（接收端唯一键去重，
  重复 POST 返回 `duplicate=true` 并补 ack）；③再走一次暂停感知轮询。
- 每次登记 ack 后 `_finalize_locked()` 在同一事务检查是否全部 acked；只有全齐才
  清 `staging_pages`、解除普通固定槽的 pin、把 `nic-fixed` 快照槽回收为空槽，
  并把订单置 `complete`、清 `current_order_id`。绝不提前部分解除。
- 发送端后台线程（仅 `AUTO_RECOVER=1`）启动时等接收端健康并做一次恢复，
  之后每 2 秒做一次**暂停感知**的回执轮询（不会主动发新页，也不会绕过暂停）。

## 实测记录

环境：Python 3.11.2，临时用户态安装 Flask 3.1.3 + PyYAML；本执行环境**没有
`docker`/`docker compose` 可执行程序和守护进程**（见“缺项”）。

### 单元 / HTTP 测试（真实输出）

```text
$ python3 -m unittest discover -s tests
..................................
Ran 34 tests in ~3.1s

OK
```

- `tests/test_sim_core.py`（8，沿用并保持通过）：样例布局、目标 4 对齐、
  暂停改写影响搬迁内容、第 2 次写回失败整批回滚且保留暂停写、缺页先区外槽后直读直写、
  暂停期耗尽区外槽改变计划、纯写回保留区外槽、run_now。
- `tests/test_send_flow.py`（15，stdlib + 独立 receiver DB）：1–4/去重校验、
  两项额度拒绝且状态不变、**默认超额转暂存的顺序放置**、严格模式固定额度拒绝、
  放置正确、唯一活动单、COW 改写快照隔离、暂存满冻结+重映射、
  非驻留快照、按序发送与收尾、**崩溃窗口后重开连接恢复**、丢 ack 重发去重、
  暂停回执下来宾写与整理仍可完成后轮询收尾、**写回故障回滚发送占用**、
  暂存上限阻断转移。
- `tests/test_send_api.py`（8，Flask test client + 本地 receiver）：网页包含所有
  规定区块、HTTP 下单/发送/接收端状态、额度 400、改写旧快照、整理失败 409 回滚、
  崩溃窗口返回 500 且发送端未 ack/接收端已落盘、暂停回执与 poll、no-JS 表单 302 流程。
- `tests/test_app_api.py`（3，旧接口契约）：首页含“大页”、旧 `/api/batches`
  暂停-改写-409 回滚-重试分配、非法对齐 400。

### 真双进程 E2E（`python scripts/e2e_check.py`，真实输出摘要）

脚本用两个临时独立 DB 文件、两个 `subprocess` 真起 `receiver_app.py` 与 `app.py`
（`ENABLE_HARD_CRASH=1, AUTO_RECOVER=1`），全部断言通过：

```text
✓ receiver/sender healthy
✓ guest rewrite completes (hit_dirty_cow_staging)
✓ receiver persisted submit-time dirty snapshot, not rewritten value
✓ hard crash armed at seq=1
✓ send connection dropped as process died: RemoteDisconnected
✓ sender exited with code 86 (got 86)
✓ receiver independently persisted seqs 0,1
✓ sender disk missed the seq1 receipt window: {0: True, 1: False, 2: False}
sender restarted; waiting for AUTO_RECOVER ...
✓ restart auto-reconciled and re-sent missing pages to completion
✓ pins released ... ✓ staging cleared ...
✓ receiver has exactly seqs 0,1,2
✓ restart reconciled before resend -> no duplicate POSTs; delivered once
✓ seq1 body correct despite lost receipt ; ✓ seq2 missing page filled in order
✓ actual arrival order monotonic = send order
✓ send reports receipt held by paused receiver
✓ order stays unacked and pinned while receipts paused
✓ guest write during ack wait succeeds (cow_frozen_remap) and reads new value
✓ poll with paused receipts records nothing
✓ resume + poll ... finalizes ; ✓ receiver got submit-time P2 snapshot

E2E CHECK PASSED
```

另外用临时端口真起两服务验证过：发送端首页在接收端已连接时渲染“接收端已连接/
暂停回执/实收顺序”等分支、`/ui/fragment`、`:8001` 接收端页与静态资源均 200；
`compose.yaml` 已用 PyYAML 解析并断言两服务、两独立卷、receiver 启动命令正确。

## 已知简化与缺项

- 这是状态/事务演练，不是 Linux 内核/KVM/真实网卡 DMA/页表；没有真实 mmap、
  skb、RDMA 或网络丢包，“发送”是进程内/HTTP 的模拟调用。
- “4 KiB 页”用短文本 + 4096 字节写入上限模拟，未填满整页。
- 写回故障是指定序号的应用层注入；崩溃窗口是一次性武装的 `os._exit(86)`；
  没有模拟真实磁盘坏块、部分写、掉电或 fsync 时序（SQLite 提交本身是持久的）。
- 为让“退出发送端”可被演示，镜像用单进程 Flask 开发服务器；不是生产级
  WSGI/多副本部署，也没有登录鉴权、多租户、CSRF 或 TLS，只适合本机/可信演练网络。
  多 worker 下 `os._exit` 只会杀掉一个 worker，因此 compose 刻意不用 gunicorn 多 worker。
- **本环境没有 docker 可执行程序/守护进程，未能实际 `docker compose up --build`**；
  已做的等价验证是：PyYAML 校验 compose、真实双子进程 E2E（含进程 86 退出与重启恢复）、
  以及 Flask test client 全套 HTTP 测试。镜像构建本身未在本环境实跑。
- 回执暂停是“暂停普通回执通道”；重启持久对账接口按设计仍能读到接收端已落盘页，
  这是中断续发所必需的可信对账，而非绕过——普通“拉回执”和后台轮询都严格遵守暂停开关。
- 平局策略固定为“腾出数最大 → 搬页优先 → 少写回/少转暂存”；暂未提供相反偏好策略。
- 没有浏览器像素级 E2E/截图；前端仅有原生 JS 点选与 2.5 秒局部刷新，
  所有操作都有 no-JS 表单兜底，验证以 unittest + curl/子进程脚本为主。
