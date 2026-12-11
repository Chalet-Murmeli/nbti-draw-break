# 接口与数据契约规范 (`nbti_draw_break`)

## 1. 核心业务实体：拉拔道次记录 (`DrawingPassRecord`)

每条拉拔道次记录包含以下 12 个业务字段：

| 字段名 | 类型 | 单位 / 约束 | 说明 |
| --- | --- | --- | --- |
| `spool_id` | `str` | 非空字符串 | 线盘唯一编号，例如 `SP-2026-001` |
| `die_pass_no` | `int` | `>= 1` | 拉拔道次序号 |
| `filament_count` | `float` | `> 0` | 铌钛超导芯丝数量（允许含大偏移基数） |
| `area_reduction_pct` | `float` | `(0.0, 60.0]` | 本道次断面缩减率（百分比） |
| `draw_tension_n` | `float` | `(0.0, 20000.0)` | 拉拔张力读数（牛顿），异常哨兵值将被隔离 |
| `die_angle_deg` | `float` | `(2.0, 45.0]` | 拉丝模半角（度） |
| `lubricant_temp_c` | `float` | `[-10.0, 180.0]` | 润滑液温度（摄氏度） |
| `copper_ratio` | `float` | `(0.1, 12.0]` | 铜超比（Cu/NbTi 截面积比） |
| `break_rate_per_km` | `float` | `>= 0.0` | 观测每公里断丝率（次/km） |
| `wire_length_m` | `float` | `>= 0.0` | 道次统计有效线长（米，允许含大偏移基数） |
| `is_dummy_pass` | `bool` | `True / False` | 是否为穿模引线或微批填充虚道次 |
| `pass_ts` | `int` | Unix 毫秒/秒戳 | 道次采样时间戳，用于时间窗截断过滤 |

规范排序键定义为 `(spool_id, die_pass_no, pass_ts)`。

## 2. 特征向量与数值约定

模型使用 6 维缩放特征向量（顺序固定）：

1. `area_reduction_pct`
2. `draw_tension_n`
3. `die_angle_deg`
4. `lubricant_temp_c`
5. `copper_ratio`
6. `filament_density`（由 `filament_count` 与 `wire_length_m` 平移缩放项派生）

传感器哨兵值判定集合包含：非有限值（`NaN`、`Inf`、`-Inf`）、`<= 0.0` 的张力读数、`<= -900.0` 的占位负值以及 `>= 50000.0` 的溢出错码。

定点归约精度系数：`QUANT_SCALE = 10**12`（12 位十进制小数精度）。

## 3. SQLite WAL 表结构

数据库文件默认启用 `PRAGMA journal_mode=WAL`、`PRAGMA synchronous=NORMAL` 与 `PRAGMA foreign_keys=ON`，包含 4 张核心表：

### 3.1 `die_schedules`
保存配模基线与特征缩放锚点版本：
- `schedule_id TEXT PRIMARY KEY`
- `version INTEGER NOT NULL UNIQUE`
- `is_active INTEGER NOT NULL`
- `feature_means_json TEXT NOT NULL`
- `feature_scales_json TEXT NOT NULL`
- `feature_anchors_json TEXT NOT NULL`
- `base_tension_n REAL NOT NULL`
- `max_break_threshold REAL NOT NULL`
- `created_ts INTEGER NOT NULL`

### 3.2 `wire_checkpoints`
保存模型参数检查点与张力补偿状态：
- `checkpoint_id TEXT PRIMARY KEY`
- `schedule_version INTEGER NOT NULL`
- `step_index INTEGER NOT NULL`
- `weights_json TEXT NOT NULL`
- `bias REAL NOT NULL`
- `tension_comp_n REAL NOT NULL`
- `total_effective_weight_q INTEGER NOT NULL`
- `state_digest TEXT NOT NULL`
- `is_active INTEGER NOT NULL`
- `created_ts INTEGER NOT NULL`

### 3.3 `spool_commit_log`
保存幂等提交记录、可撤回状态与定点贡献增量：
- `commit_id TEXT PRIMARY KEY`
- `spool_ids_json TEXT NOT NULL`
- `batch_digest TEXT NOT NULL`
- `schedule_version INTEGER NOT NULL`
- `prev_checkpoint_id TEXT NOT NULL`
- `next_checkpoint_id TEXT NOT NULL`
- `delta_payload_json TEXT NOT NULL`
- `status TEXT NOT NULL`（`COMMITTED` / `RETRACTED` / `ROLLED_BACK`）
- `created_ts INTEGER NOT NULL`

### 3.4 `quarantined_passes`
保存被缩颈离群门控拦截或传感器故障隔离的道次记录：
- `id INTEGER PRIMARY KEY AUTOINCREMENT`
- `commit_id TEXT NOT NULL`
- `spool_id TEXT NOT NULL`
- `die_pass_no INTEGER NOT NULL`
- `pass_ts INTEGER NOT NULL`
- `reason TEXT NOT NULL`
- `risk_score REAL NOT NULL`
- `created_ts INTEGER NOT NULL`

## 3.5 交盘放行表结构

除上述核心表外，交盘放行子系统额外维护 5 张 WAL 表，保证覆盖度、签发结论与待复核状态在进程重启后仍然可查：

### 3.5.1 `spool_pass_observations`
持久化物理道次观测，主键为 `(spool_id, die_pass_no, pass_ts, payload_digest)`，天然幂等去重：
- `is_dummy INTEGER NOT NULL`
- `payload_json TEXT NOT NULL`（规范化 JSON，含全部 12 字段）
- `payload_digest TEXT NOT NULL`（`payload_json` 的 SHA-256）
- `commit_id TEXT NOT NULL`、`created_ts INTEGER NOT NULL`

### 3.5.2 `spool_expectations`
声明线盘计划道次覆盖：`spool_id TEXT PRIMARY KEY`、`expected_pass_count INTEGER`、`expected_pass_numbers_json TEXT`、`declared_by TEXT`、`updated_ts INTEGER`、`deadline_ts INTEGER`（可选完成截止时间）。

### 3.5.3 `spool_releases`
不可变放行结论：`release_id TEXT PRIMARY KEY`、`spool_id TEXT`、`revision INTEGER`（`UNIQUE (spool_id, revision)`）、`decision TEXT`（`RELEASE` / `REJECT` / `WAIT`）、`signed INTEGER`、`payload_json`、`payload_digest`、`data_digest`、`missing_passes_json`、`warnings_json`、`signature`、`key_id`、`policy_version`、`created_ts`。只有 `RELEASE` 行 `signed=1` 且永不改写；后续若观测数据摘要漂移，不更新该行，仅登记待复核事件。

### 3.5.4 `spool_handover_state`
每线盘当前交盘状态：`spool_id TEXT PRIMARY KEY`、`current_release_id`、`status`、`pending_review INTEGER`、`pending_reason`、`pending_since_ts`、`updated_ts`。

### 3.5.5 `spool_review_events`
复核事件流：`id INTEGER PRIMARY KEY AUTOINCREMENT`、`spool_id`、`reason`、`detail_json`、`created_ts`、`resolved INTEGER`、`resolved_by`、`resolved_ts`、`resolution_json`。

## 3.6 交盘放行判定规范

- **覆盖度规范化**：对每个 `die_pass_no`，按 `(is_dummy 升序, pass_ts 升序, payload_digest 升序)` 选唯一胜者；同一键的多个不同 payload 记为冲突道次。`data_digest` 覆盖全部去重观测行，因此新增或冲突数据必改变摘要，而重复投递不改变摘要。
- **放行判定**：`WAIT`（挂起等待，默认）→ 数据齐备且无风险预警时 `RELEASE`；`REJECT` 于内部空洞（低于已观测最高道次的缺失）、冲突重复、`hold` 级连升张力、预警数超限、空观测。缺测仅在未到截止时间且未强制裁决时挂起；到达截止 / 强制裁决后由风险规则裁定，无风险预警可放行，并需在审计中显式记录缺失道次号。
- **签发不可变**：`RELEASE` 结论连同 `data_digest` 与 HMAC 签名写入 `spool_releases`；迟到数据只能登记 `late_data_after_signed_release` 待复核事件，不得改写已签发结论。
- **待复核隔离**：`pending_review=1` 的线盘在发布事务内二次校验，任何并发或中断恢复路径都不得将其自动放行，只有显式 `resolve`（须提供复核人）后才可再次放行。

## 4. CLI 命令规范

入口模块：`python3 -m nbti_draw_break.cli`

| 子命令 | 参数 | 返回内容（JSON） |
| --- | --- | --- |
| `demo` | `--db`（可选，默认内存） | 五模式一致性核验摘要、更新后权重、张力补偿量与对账裁决 |
| `bench` | `--items`（默认 600）、`--batches`（默认 30） | 耗时、吞吐率、`tracemalloc` 峰值与常驻内存、线性度检查结果 |
| `fault-replay` | `--db`（可选，默认临时目录） | 并发乐观锁冲突拦截数、回滚后零脏状态核验、迟到线盘撤回恢复精度 |
| `handover` | `--bench`、`--spools`（默认 20）、`--passes-per-spool`（默认 20） | 交盘放行演练摘要（分片不变、连升张力、缺测裁决、迟到数据、待复核隔离）与可选有界内存基准 |
| `serve` | `--host`（默认 `127.0.0.1`）、`--port`（默认 `18487`）、`--db` | 启动多线程 HTTP 服务 |

## 5. HTTP API 规范

所有接口请求与响应均采用 `application/json; charset=utf-8` 编码：

- `GET /healthz` -> `200 OK`：`{"status": "ok", "active_schedule_version": 1, "active_step": 0}`
- `GET /routes` -> `200 OK`：`{"routes": ["GET /healthz", "GET /routes", "POST /api/wire/spools", "GET /api/wire/schedules", "POST /api/wire/rollback", "GET /api/wire/audit"]}`
- `POST /api/wire/spools` -> 请求体含 `commit_id`、`expected_version`（可选）、`micro_batch_size`（可选）、`window_min_ts`、`window_max_ts`、`passes`（道次列表）；返回 `200 OK`（更新结果与对账摘要）或 `409 Conflict`（乐观锁版本冲突 / 幂等摘要冲突）或 `400 Bad Request`（参数校验错误）。
- `GET /api/wire/schedules` -> 返回全部 `die_schedules` 列表与当前激活 `wire_checkpoint`。
- `POST /api/wire/rollback` -> 请求体支持 `target_version`（配模回滚）或 `retract_spool_id`（迟到线盘撤回）；返回 `200 OK` 及恢复后的检查点信息。
- `GET /api/wire/audit` -> 返回最近提交历史、隔离道次统计、暂扣线盘评估报告、待复核线盘清单及各线盘交盘状态。另含交盘路由：
  - `POST /api/wire/handover/expectation` -> 请求体 `spool_id`、`expected_pass_count` 或 `expected_pass_numbers`、可选 `deadline_ts`，返回计划覆盖声明。
  - `POST /api/wire/handover/release` -> 请求体可含 `passes`（再生效观测）、`spool_ids`、`commit_id`、`force_decision`、`publish`，返回每线盘裁决、缺测道次索引与放行结论。
  - `POST /api/wire/handover/review` -> 请求体 `spool_id` + `action`（`defer` / `resolve`），`defer` 置待复核，`resolve` 须带 `resolved_by`。
  - `GET /api/wire/handover` -> 列出全部线盘交盘状态与签发结论。
  - `GET /api/wire/handover/release?spool_id=...` -> 查询单线盘覆盖度、状态与历次放行结论。
