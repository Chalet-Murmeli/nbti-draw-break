> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 超导铌钛线材多芯拉拔断丝率微批梯度累积引擎 (`nbti_draw_break`)

针对超导铌钛（NbTi/Cu）多芯复合线材连续拉拔工艺，提供基于 Python 3.11 纯标准库的断丝率预测特征微批梯度累积、拉拔张力补偿与批不变数值对齐引擎。

## 本地运行与一键验证

本项目仅依赖 Python 3.11 标准库，无需安装任何第三方包，可直接在本地执行单元测试与命令行探针：

```bash
# 运行全量单元测试（unittest）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 如本地已安装 pytest，也可运行
pytest -q

# 运行端到端拉拔断丝率微批演练与五模式一致性核验
PYTHONPATH=src python3 -m nbti_draw_break.cli demo

# 运行线性内存与吞吐基准测试
PYTHONPATH=src python3 -m nbti_draw_break.cli bench --items 600 --batches 30

# 运行并发配模回滚、乐观锁冲突与迟到线盘撤回故障回放
PYTHONPATH=src python3 -m nbti_draw_break.cli fault-replay

# 运行交盘放行演练：分片不变、张力连升预警、缺测裁决、迟到数据与待复核隔离
# 追加 --bench 可同时输出有界内存基准
PYTHONPATH=src python3 -m nbti_draw_break.cli handover --bench

# 启动本地 HTTP 诊断与批提交服务（默认端口 18487）
PYTHONPATH=src python3 -m nbti_draw_break.cli serve --host 127.0.0.1 --port 18487
```

## 系统架构与子包职责

源码采用 `src/nbti_draw_break/` 布局，内部拆分为八个独立业务子包，跨子包依赖构成严格有向无环图（DAG），仅通过公开契约与服务接口交互：

- `pass_ingest`：拉拔道次数据校验、时间窗截断过滤、虚道次（垫片/空拉）掩码标记与微批切片。
- `spool_store`：SQLite WAL 状态持久化（`die_schedules`、`wire_checkpoints`、`spool_commit_log`、`quarantined_passes`），支持配模版本固定、乐观锁并发校验、幂等提交、迟到线盘撤回与回滚隔离。
- `wire_scale`：读取固定配模基线，完成大偏移芯数（`filament_count`）与线长（`wire_length_m`）平移不变中心化、张力传感器异常哨兵值隔离与零方差保护。
- `filament_gate`：基于稳健统计阈值识别严重缩颈与断芯离群道次，执行确定性降权、隔离标记与断丝阈值仲裁。
- `strand_fold`：多道次分片确定性归约器，通过规范键排序与定点精确累加保障单道次、微批、全盘整批、乱序输入及分片并行五种模式逐位等价。
- `draw_accum`：断丝率预测微批梯度累积、L2 范数裁剪、道次衰减步长更新与拉拔张力补偿量计算，支持原子化版本提交。
- `break_audit`：批前与批后对账汇总、断丝率误差指标统计、张力漂移检测以及异常线盘暂扣裁决。
- `handover_gate`：交盘放行裁决。基于持久化道次观测做覆盖度规范化、张力连续走高预警、缺测裁决、签发不可变放行结论并将迟到数据转入待复核。
- `wire_probe`：五模式一致性回放核验、并发配模回滚脏状态回放以及基于 `tracemalloc` 的线性内存基准探针。

## 核心数值与工程特性

- **五模式逐位等价**：无论是逐道次流式处理、按微批切分、整盘一次提交、随机打乱道次顺序，还是按道次分片归约后合并，模型参数更新向量与张力补偿结果保持完全一致。
- **虚道次精确零贡献**：标记为 `is_dummy_pass=True` 的穿模引导段或填充道次在梯度分子与有效权重分母中均严格计为零。
- **大偏移平稳缩放与哨兵隔离**：对千万级偏移的芯数及累计线长执行锚点平移缩放，隔离 `-999.0`、`99999.0`、`NaN`、`Inf` 等张力传感器异常读数，并在常量特征下自动启用零方差保护。
- **事务化状态管理**：所有配模参数版本均持久化至 SQLite WAL，具备乐观锁冲突检测、重复提交幂等去重、迟到线盘精确撤回与回滚隔离能力。
- **交盘放行可审计且批不变**：同一线盘的道次观测按规范键去重归并，任意切分、乱序或大偏移上报均得到同一覆盖度、同一预警与同一裁决签名；缺测道次按道次号显式登记，放行结论一经签发即不可改写，迟到数据只会触发待复核而不会回滚已签发结论。
- **连升张力预警**：基于相邻道次张力单调爬升检测"连续几道张力走高却未触发断丝预警"，短连升降权提示，长连升直接阻断放行；若该窗口内已有断丝报警则不重复告警。
- **缺测由系统裁定**：缺测且未到声明截止时间时挂起等待；到达截止或显式强制裁决时由风险规则判定能否放行（无风险预警可放行，内部空洞一律拒绝）；待复核线盘在任何并发或中断恢复场景下都不会被自动放行。

## HTTP API 路由

服务基于标准库 `ThreadingHTTPServer` 实现，提供以下 JSON 接口：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 服务存活探针与数据库状态检查 |
| `GET` | `/routes` | 列出当前服务全部已注册路由 |
| `POST` | `/api/wire/spools` | 提交线盘拉拔道次微批并执行梯度更新与对账 |
| `GET` | `/api/wire/schedules` | 查询全部配模方案版本与当前激活检查点 |
| `POST` | `/api/wire/rollback` | 回滚激活配模至目标版本或撤回指定迟到线盘 |
| `GET` | `/api/wire/audit` | 获取近期批处理对账记录、误差指标、暂扣线盘与待复核清单 |
| `POST` | `/api/wire/handover/expectation` | 声明线盘计划道次覆盖与可选完成截止时间 |
| `POST` | `/api/wire/handover/release` | 再生效道次并编译/签发线盘放行结论 |
| `POST` | `/api/wire/handover/review` | 将线盘转为待复核（`defer`）或复核放行（`resolve`） |
| `GET` | `/api/wire/handover` | 列出全部线盘交盘状态、签发结论与缺测道次 |
| `GET` | `/api/wire/handover/release` | 查询单线盘覆盖度、状态与历次放行结论 |

## 可选容器化部署

如需在容器环境中运行 HTTP 服务，可在项目根目录使用单容器配置启动：

```bash
docker compose up -d --build
```

容器默认监听 `18487` 端口，启动后可通过 `http://127.0.0.1:18487/healthz` 检查服务状态。
