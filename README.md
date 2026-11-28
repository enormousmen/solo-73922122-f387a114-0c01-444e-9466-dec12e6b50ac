# 双节点训练调度台（Flask + Docker Compose）

一个单文件调度核心 + Flask 页面的模拟系统：集群固定有 `node-1`、`node-2` 两台模拟训练节点，每台节点同一时刻最多执行一个任务。页面可提交双机单/单机单、把单机单标记为不可暂停、结束任务、按节点暂扣或放行回执、模拟保存失败，并实时查看节点归属、训练步数、保存点、回执围栏和调度事件。在此基础上新增了**算力结算（节点拍计量）**：值班员在页面填写一个已结束拍号，系统按任务把截至该拍的未结节点拍出成结算单，并持久化到挂载卷。

## 启动

### Docker Compose

```bash
docker compose up --build
```

打开 <http://localhost:5000>。

健康检查：

```bash
curl http://localhost:5000/healthz
```

### 本地 Python 运行

```bash
python -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python app.py
```

打开 <http://127.0.0.1:5000>。

也可用确定性 tick 做 HTTP 试跑（不启用后台计时器）：

```bash
SCHEDULER_BACKGROUND=0 SAVE_DELAY_TICKS=1 STEPS_PER_TICK=1 \
  PORT=5000 python app.py

# 另一个终端
python scripts/smoke_http.py
```

## 已实现的调度规则

1. **每台节点一单**：节点有 `idle / running / checkpointing / reserved / dual` 状态和当前租约任务。
2. **提交双机单和单机单**：单机单可勾选“不可暂停”；双机单始终需要两台节点。
3. **遮挡时回填**：队首双机单被不可暂停单机单挡住时，空闲节点会跳过队列后面的不可暂停单，优先接最早的可暂停单机单，避免再增加一个无法抢占的阻挡者。
4. **停止派发并准备双机**：当两台都空闲，或占用者全部是可暂停单机单时，队首双机单进入 `preparing`，不再派发新的单机单；空闲节点立即预留给双机单。
5. **凭回执收回节点**：对运行中的可暂停单机单发起“保存步数并停算”请求后，节点仍归原单所有；只有处理了 `checkpoint_ack`（含保存步数、`stopped=true`、epoch）后，节点才变为预留给双机单。
6. **齐机启动**：两台节点都成为同一双机单的 `reserved` 租约后，才在同一次调度决策中一起进入 `dual/running`。
7. **保存失败处理**：任一节点的保存失败回执被接收后，双机单标记为 `start_failed`；保存失败的模拟进程没有停算，会继续增加步数。
8. **保存点续跑**：已确认并暂停的单机单，在双机单启动失败、被结束或正常完成后，从 `checkpoint_step` 恢复。
9. **旧回执围栏**：每次派发、保存请求、强制结束、失败撤销和续跑都会增加节点 `active_epoch`。放行旧回执时会同时校验 `receipt.epoch == node.active_epoch`、任务归属和节点状态；不匹配则标记为 `stale`，不会释放或改动当前节点。
10. **按节点控制回执**：每个节点可“暂扣回执”；暂扣的回执进入该节点的待放行列表，可整节点放行并取消暂扣，也可单张放行。
11. **模拟保存失败**：每个节点有“模拟保存失败”开关；若当前已有保存请求，也会令本次保存失败，否则作用于下一次保存。
12. **结束任务**：
    - 排队单直接移出队列；
    - 运行中的单机单由用户显式结束并注销节点租约，旧回执随后会被 epoch 围栏拒绝；
    - 暂停单结束后不再续跑；
    - 准备中/运行中的双机单结束后，撤销未完成的保存请求，并让已暂停单机单从保存点续跑。
13. **可观测页面/API**：节点归属、当前步数、保存点、epoch、暂扣/失败标记、任务进度、队列、回执处理结果和事件日志均可见；页面在非填写状态下约每 4 秒自动刷新，填写表单时会暂停刷新。

## 算力结算（节点拍计量）

### 计量口径

- **节点拍**：一台节点实际推进训练一个 tick 记 1 个节点拍。双机单共同推进一拍时，两台各记 1 个，合计 **2 个节点拍**。
- **保存失败照计**：保存失败后训练进程没有停算、继续推进，所在节点每拍仍计节点拍。
- **不计的两类**：
  - 已保存并**停算、等待回执**（`sim_status=stopped` / 调度态 `checkpointing`）的节点，停算期间不产生节点拍；
  - 仅被**预留**给双机单、没有实际计算（`reserved`）的节点不计。
- 计量以“轮（meter round）”为单位。重置会结束当前轮并另起一轮；用量台账只保留当前轮，历史结算单持久化保留。

### 出单与并发

- 值班员在“算力结算”卡片填写一个**已结束拍号**（1 ≤ 拍号 ≤ 当前拍），系统按任务汇总截至该拍、且尚未入单的节点拍，**每个有用量的任务生成一张结算单**；没有可结用量时提示“没有可结用量，未生成结算单”，不建单。
- 出单在调度器锁内原子认领节点拍（给台账记录打上 `bill_id`），因此**两笔结算同时提交时，同一个节点拍最多进入一张单**；后到的一笔只能认领剩余未结用量。
- 结算单写盘在**后台线程**进行（先写临时文件再 `os.replace` 原子替换并 `fsync`），不持有调度锁，**写盘期间训练照常推进**。
- **写盘成功才标记“已结清”**；写盘失败会把单据标记为“写盘失败”、报错并释放该单认领的节点拍，用量保持可再次结算，且不会在卷上留下残文件。页面/API 提供“模拟下次结算写盘失败”开关用于演练失败路径。

### 重置与持久化

- 重置（reset）会先**等待所有正在写盘的结算结束**，再清空调度内存状态并把计量轮次 +1；旧结算单 JSON 仍保留在卷上，页面“结算单”表格仍可查询，重启进程也会从卷中恢复。
- 结算单目录由环境变量 `BILL_DIR` 指定；Docker Compose 把命名卷 `dual-node-scheduler-bills` 挂载到容器内 `/data/bills`。

## 主要 HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/state` | 完整调度状态 JSON |
| `POST` | `/api/jobs` | 提交任务：`{"kind":"dual|single","pausable":true,"target_steps":0}` |
| `POST` | `/api/jobs/<id>/end` | 结束任务 |
| `POST` | `/api/nodes/<id>/hold` | `{"hold":true|false}` 暂扣/取消暂扣后续回执 |
| `POST` | `/api/nodes/<id>/release-receipts` | 放行该节点所有暂扣回执，可传 `{"unhold":true}` |
| `POST` | `/api/nodes/<id>/fail-save` | `{"enabled":true|false}` 设置/取消模拟保存失败 |
| `POST` | `/api/receipts/<id>/release` | 放行单张暂扣回执 |
| `POST` | `/api/settlements` | 按已结束拍号出单：`{"up_to_tick":N}`，按任务返回生成的结算单；无可结用量时 `empty=true` |
| `POST` | `/api/settlements/fail-next-write` | `{"enabled":true|false}` 模拟下一笔结算单写盘失败 |
| `POST` | `/api/tick` | 手动推进模拟 tick：`{"count":N}` |
| `POST` | `/api/reset` | 等待在途写盘结束后重置演示状态并进入下一计量轮（旧结算单保留） |
| `GET` | `/healthz` | 健康检查 |

HTML 表单使用同名无 `/api` 路由，提交后重定向回首页。

## 代码结构

```text
app.py                  # Flask 路由、后台 tick 线程
scheduler_core.py       # 无线程框架依赖的调度状态机、节点拍计量与结算持久化
templates/index.html    # 服务端渲染的调度页（含算力结算卡片）
static/style.css        # 页面样式
scripts/smoke_http.py   # 真实 HTTP 链路冒烟试跑（含暂扣计量、并发出单、写盘失败重试）
tests/test_scheduler.py # 调度规则单元测试
tests/test_settlement.py# 节点拍计量、并发不重复、写盘失败、重置轮次与持久化测试
Dockerfile
docker-compose.yml      # 命名卷 dual-node-scheduler-bills -> /data/bills
```

## 交付前验证

已在本工作区执行：

```bash
python3 -m py_compile app.py scheduler_core.py scripts/smoke_http.py
python3 -m unittest discover -s tests -v
```

结果：**19 个测试全部通过**（原有 8 个调度规则测试 + 新增 11 个结算测试）。新增测试覆盖：单机每拍 1 个节点拍、双机一拍 2 个、保存失败继续计量而停算/预留不计、按任务出单并落盘、拍号上界、并发出单不重复认领、写盘失败报错且用量可重结、空用量提示、非法拍号拒绝、重置等待在途写盘并推进轮次保留旧单、重启从持久卷恢复账单。

另用独立目录安装 Flask 3.1.3，以确定性 tick（`SCHEDULER_BACKGROUND=0`、`BILL_DIR` 指向临时目录）启动真实 HTTP 服务并运行 `scripts/smoke_http.py`，关键实际输出：

```text
dual start OK: D-003 checkpoints: 3
resume after dual end OK: 3 3
save-failure resume OK: 节点 node-2 保存失败 next steps: 4
stale receipt fence OK: R-0001 拒绝：epoch=2（当前 3）
held-receipt metering OK: open node-ticks hold at 8 while receipt withheld
concurrent billing OK: claimed 8 unique node-ticks, open = 0
failed write OK: B-05-0003 -> 模拟写盘失败：结算单未持久化
retry after write failure OK: B-05-0005 settled, open = 0
empty settlement OK: 没有可结用量，未生成结算单
SMOKE_HTTP_OK
```

同时验证了：`/` 返回 200 且含“算力结算/节点拍/按此拍出单”等控件；HTML 表单 POST 返回 302，空用量重定向带错误提示；API 对未来拍号返回 400；落盘 JSON 的 `status=settled` 且带文件路径与结清时间，失败单据不留残文件；同卷重启后恢复全部历史结算单，reset 后轮次 +1 且旧单仍在；并实测结算返回后立即 `tick()` 不被写盘阻塞、训练继续推进。`docker-compose.yml` 已通过 PyYAML 解析，卷映射 `scheduler-bills:/data/bills` 与 `BILL_DIR=/data/bills` 一致。

## 未完成 / 环境限制

- 当前交付环境没有 `docker` / `docker compose` 可执行程序和 Docker daemon，因此**未能在这里实际执行 `docker compose up --build`**；已提供标准 `python:3.11-slim` 镜像、`VOLUME ["/data/bills"]`、Compose 命名卷与健康检查，并完成 YAML 语法解析和卷配置核对。
- 节点是进程内确定性模拟，不是真实 GPU/NCCL/SSH 训练进程；“保存”“停算”和节点拍计量都由 tick 推进。
- 调度状态与当前轮用量台账保存在内存中（重置/重启会清空内存台账），只有**结算单**持久化到卷；没有登录鉴权和多用户协作锁（并发安全依赖进程内调度锁，单进程多线程有效）。
- 为避免演示状态无限增长，事件和旧回执只保留最近一部分；结算单不做自动清理，会持续累积在卷上。
- “模拟写盘失败”是演示开关，仅令下一笔写盘失败，用于演练失败与重结路径。
