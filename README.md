# 转码分片临时 DEBUG 配额服务

值班员在转码分片卡住时，通过 FastAPI 接口按**作业号（job_id）**临时开启 DEBUG：
设置**截止时间**和**条数上限（共享配额）**。两个本地样例进程给同一作业写带
**分片号（shard_id）**的日志，共用配额。

## 核心规则与实现保证

| 需求 | 实现方式 |
| --- | --- |
| 按作业临时开 DEBUG，带截止时间和条数上限 | `POST /api/v1/debug/sessions`，支持绝对 `expires_at` 或相对 `ttl_seconds`；每作业至多一个 ACTIVE 会话（应用检查 + 数据库部分唯一索引双重保证，并发双开必有一个 409） |
| 两个样例进程、带分片号、共用额度 | `POST /api/v1/sample-runs` 拉起 N 个独立 OS 进程（`sample/worker.py`），每行日志带 `shard_id`，配额按 job 维度共享 |
| 并发写入不超额 | DEBUG 入库在**单事务**内完成：`SELECT ... FOR UPDATE`（PostgreSQL 行锁；SQLite 用 `BEGIN IMMEDIATE` 写锁 + `busy_timeout` 等效串行化）→ 校验配额 → 插入日志 → `quota_used += 1` → 提交 |
| 入库失败不扣额 | 插入与扣额同事务，任何异常统一 `rollback()`，`quota_used` 不变；测试用 `FAIL_EVERY_NTH_DEBUG` 故障注入验证 |
| 撤销/到期后排队 DEBUG 作废 | 撤销置 `REVOKED`；到期惰性扫描置 `EXPIRED`。之后到达的 DEBUG 一律拒绝 |
| 重开不能补收 | 新会话有新的 `created_at`；`generated_at` 早于新会话开启时间的迟到日志直接拒绝（旧窗口期间产生、窗口结束后才送达的行无法回填） |
| 已存日志可查；未开调试过滤 DEBUG，INFO 照常 | `GET /api/v1/logs/{job_id}`：无 ACTIVE 会话时自动过滤 DEBUG（数据不删除，`include_debug=true` 可显式查看），INFO/WARNING/ERROR 始终返回 |
| 样例可延后送达已产生的日志 | worker 先按生产时间打 `generated_at`，再按随机延迟投递；服务以**到达时刻**判定会话有效性，以 `generated_at` 判定是否落在窗口内 |

## 启动方式

### Docker Compose（PostgreSQL + API）

```bash
docker compose up --build
# API: http://localhost:8000  交互式文档: http://localhost:8000/docs
```

### 本地无 Docker（SQLite，自测用）

```bash
python3 -m venv --without-pip .venv   # 若 ensurepip 缺失
python3 get-pip.py                    # 在 venv 内引导 pip
.venv/bin/pip install -r requirements.txt
bash scripts/run_local.sh
```

## /docs 操作流程（Swagger UI）

1. `POST /api/v1/debug/sessions`：body 示例
   `{"job_id":"job-1001","quota_limit":20,"ttl_seconds":600}`
2. `POST /api/v1/sample-runs`：触发两个样例分片进程，示例
   `{"job_id":"job-1001","processes":2,"lines_per_process":20,"debug_ratio":0.7,"max_delay_seconds":2}`
3. `GET /api/v1/sample-runs?job_id=...`：查看进程执行结果（含每进程 accepted/rejected）
4. `GET /api/v1/logs/job-1001`：查日志（会话 ACTIVE 时含 DEBUG，撤销/过期后自动过滤）
5. `POST /api/v1/debug/sessions/job-1001/revoke`：提前撤销
6. `GET /api/v1/debug/sessions?job_id=...`：查看会话状态与配额用量

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/debug/sessions` | 开 DEBUG（409=已有 ACTIVE，422=参数/时间非法） |
| POST | `/api/v1/debug/sessions/{job_id}/revoke` | 撤销 |
| GET | `/api/v1/debug/sessions` | 会话列表（可按 job 过滤，惰性过期） |
| GET | `/api/v1/debug/sessions/{job_id}/active` | 当前 ACTIVE 会话 |
| POST | `/api/v1/logs` | 日志入库（批量，逐条返回 accepted/reason） |
| GET | `/api/v1/logs/{job_id}` | 查日志（DEBUG 自动过滤，支持 level/limit/offset） |
| POST | `/api/v1/sample-runs` | 拉起本地样例分片进程 |
| GET | `/api/v1/sample-runs` | 样例运行记录 |

## 测试

```bash
.venv/bin/python -m pytest tests/ -q          # 13 项：含真实 uvicorn + 120 并发打 10 配额
.venv/bin/python -I scripts/smoke_test.py http://127.0.0.1:8000   # 端到端冒烟（需先起服务）
```

关键测试：
- `test_concurrent_debug_writers_never_exceed_quota`：24 线程 × 5 次并发，配额 10，恰好 10 条入库
- `test_two_sample_processes_share_one_quota`：两个真实 OS 进程共享配额不超额
- `test_revoke_under_concurrent_traffic`：撤销后并发流量全部被拒
- `test_insert_failure_does_not_charge_quota`：故障注入下入库失败配额不变
- `test_revoke_voids_queued_debug_and_reopen_cannot_backfill`：撤销作废 + 重开不可补收
- `test_concurrent_open_only_one_active`：并发双开唯一索引兜底

## 数据模型

- `debug_sessions`：job_id、status(ACTIVE/REVOKED/EXPIRED)、quota_limit、quota_used、expires_at；部分唯一索引保证每 job 仅一个 ACTIVE
- `log_entries`：job_id、shard_id、level、message、generated_at（生产时间）、stored_at（入库时间）、session_id（DEBUG 配额溯源）
- `sample_runs`：样例进程组的运行状态与输出

## 已知余项

- 本环境无 Docker daemon，Compose 文件未实际 `up` 验证；已用 SQLite 全量自测，PostgreSQL 方言差异（`FOR UPDATE`、部分索引、psycopg 驱动）按标准用法编写，建议有 Docker 时执行一次 `docker compose up --build` 复验。
- 样例进程在 API 容器内以子进程方式运行（loopback 回调），未做跨主机调度。
- 无鉴权层，定位为内网值班工具；如需暴露外网应加认证。
