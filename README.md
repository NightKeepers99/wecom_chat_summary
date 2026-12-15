# WeCom Chat Summary

企业微信高并发多方业务群聊的**会话解缠（Stage-1）与任务抽取（Stage-2）**系统。

> **当前迭代说明**：近期全部优化集中在 **Stage-1（群聊会话解缠 + 路由复核 + 离线核对台）**；**Stage-2（`scripts/process_tasks.py` 任务抽取与归因）暂未改动**，保持原有实现，待 Stage-1 效果验收稳定后再衔接升级。

---

## 一、项目做什么？用什么技术解决什么问题？

在门店运营/客服群里，几十家门店同时发起上下架、退单、账号重置等诉求，客服穿插回复、批量 `@` 多家店、隔数小时引用追问，原始聊天流高度交织。本项目采用**结构还原（Stage-1）与业务归因（Stage-2）解耦**的两阶段 LLM 驱动架构：

| 核心痛点 | 采用的技术方案 | 解决什么问题 |
| --- | --- | --- |
| **多方话题高度穿插、消息无显式线程 ID** | **滑窗切片 + `Instructor` + `Pydantic v2` 结构化批量推理**（`reason` 前置轻量 CoT + 重试 + 二分拆批） | 每次送入连续 25~30 条消息 + 12 条只读 Overlap，强约束输出合法父指针 `parentMessageId` 与闭环信号，杜绝格式幻觉与未来指针 |
| **长周期群聊上下文无限膨胀、雪球误合并** | **持久化活跃会话池（`active_sessions`）+ BM25 热池召回 + 时间窗边界（60m 空闲 TTL / 120m 寿命上限）+ 24h 冷池按引用捞回** | 无引用消息只在紧凑热池内匹配，切断跨小时雪球合并；带企微 `------` 引用（含多层双引用与中段子消息）的跨时段/跨天追问仍可从 24h 冷池精准捞回并暴露锚点 |
| **主 Prompt 越写越长导致指令稀释、跨单误合并与批量 `@` 漏关单** | **两级结构路由（`R0–R3`）+ 按需加载外部 `.md` 复核手册（`ReviewStage`）** | 主 Prompt 保持精简（<1,000 字）；第一轮初判后，纯代码按置信度与结构特征（无引用长间隔、`@` 多人、被引用未决）只把可疑消息送入定向复核并动态注入对应手册，复核结果复用拓扑校验，失败自动退回第一轮 |
| **单父树环路、1 对多归属与低置信度乱挂风险** | **原生 Python `dict` 父链回溯 + `threadIds: [int]` 多键数组 + `LOW` 置信度硬熔断 + 裸“稍等”首响回填** | 零图库依赖确定性推导 `threadIds`（单归属 `[tid]`、R2 批量完结与首响回填 `[t1, t2, ...]`、真正未决 `[]`）；严格防环/防时间倒挂；低置信度挂载自动降级为 `UNRESOLVED` |
| **LLM 推理黑盒、人工核对与调参成本高** | **通用分析日志（`message_analysis_logs`）+ 离线核对台 HTML + 回归对比/校准脚本** | 完整记录每批决策依据、热池快照、路由分布与复核前后对比；一键导出离线网页核对打标并支持再导出**自带打标的单文件 HTML**分享，用脚本量化评估与校准 TTL/寿命参数 |

### Stage-1 端到端数据链路

```text
message（只读）
  → 滑窗切片 & 预处理（保留企微 \u2005 @昵称与员工名前缀匹配，批内带 MM-DD HH:MM:SS）
  → 批前懒清理（--write 时幂等落库 STALE）+ BM25 热池选取 + 24h 冷池按引用捞回（含双引用与中段锚点）
  → 主 LLM 批量指针推理（Instructor JSON + Pydantic 校验 + LOW 熔断）
  → 代码路由（R0 直通 / R1 新诉求vs补充 / R2 批量@关单 / R3 被引用未决）
  → 按需单轮复核（注入独立 .md 手册）+ 拓扑校验融合
  → 原生 dict 确定性推导 threadIds（含 R2 多归属 reply 与真正未决 []）
  → 纯代码裸“稍等”首响回填（将安全时间窗内同客服裸短确认回填进 threadIds）
  → 严格顺序落库：messagerelation → active_sessions → relation_cursors → message_analysis_logs
```

> **数据安全底线**：原始 `message` 集合严格只读；所有运行默认 **dry-run**（纯内存模拟、不写库），仅显式指定 `--write` 时才写 MongoDB；单日 `--write` 若目标日期已有数据默认报错拒绝，须显式加 `--overwrite` 才允许联动清理重跑。
> 注：`--write` 模式下每批调 LLM 之前会先执行 `mark_stale_sessions` 将超时旧会话幂等置为 `STALE` 落库，批次失败重跑不破坏数据。

---

## 二、准备环境

```bash
source .venv/bin/activate
pip install -r requirements.txt
```

在项目根目录创建 `.env`（**严禁提交 Git 或外传**）：

```dotenv
MONGO_HOST=<mongo-host>
MONGO_PORT=3737
MONGO_DB=<mongo-database>
MONGO_USER=<mongo-user>
MONGO_PASSWORD=<mongo-password>

QWEN_API_KEY=<your-api-key>
QWEN_MODEL=<model-name>
QWEN_BASE_URL=<openai-compatible-base-url>

# 可选 LLM 配置（默认 temperature=0.0、关闭思考模式；Kimi 等有硬性限制的模型会自动适配）
LLM_TEMPERATURE=0.0
LLM_ENABLE_THINKING=false
```

---

## 三、常用命令

### 1. Stage-1：会话解缠（`scripts/process_relations.py`）

**① dry-run 调试（默认不写库，按单日 `--date` 自动切分并导出 JSONL）：**

```bash
./.venv/bin/python scripts/process_relations.py \
  --platform-key "<platformKey>" \
  --group-id "<groupId>" \
  --date "2026-12-06" \
  --review-stage all \
  --output-jsonl logs/relations_dry_run.jsonl
```

**② 指定单日写库（生产安全模式：若当天已有数据自动拒绝，不删库不调 LLM）：**

```bash
./.venv/bin/python scripts/process_relations.py \
  --platform-key "<platformKey>" \
  --group-id "<groupId>" \
  --date "2026-12-06" \
  --review-stage all \
  --write
```

**③ 测试环境 / 人工覆盖重跑（显式加 `--overwrite`，先联动清理当天旧数据再重跑）：**

```bash
./.venv/bin/python scripts/process_relations.py \
  --platform-key "<platformKey>" \
  --group-id "<groupId>" \
  --date "2026-12-06" \
  --review-stage all \
  --write \
  --overwrite
```

### 2. 导出离线核对台（`scripts/export_relation_inspector.py`）

一次性从 MongoDB 只读拉取 `messagerelation` 与 `message_analysis_logs`，注入 `tools/relation_inspector.html` 生成可离线双击打开的核对台（支持 `threadIds` 1 对多展示、按日期分组、跨天跳转、Trace 复核对比、人工打标与**一键导出自带打标的单文件 HTML**分享）：

```bash
./.venv/bin/python scripts/export_relation_inspector.py \
  --platform-key "<platformKey>" \
  --group-id "<groupId>" \
  --dates "2026-12-05,2026-12-06" \
  --open
```

### 3. 回归对比与时间窗参数校准（只读评估）

```bash
# 对比两次运行结果（支持 .jsonl / .json / 核对台 .html / mongo:platform:group:date）
./.venv/bin/python scripts/compare_relation_runs.py \
  --baseline logs/baseline.jsonl \
  --candidate logs/relation_inspector.html \
  --qc logs/agent_qa_qc.json \
  --date 2026-12-06

# 按历史数据校准空闲 TTL 与会话最大寿命上限
./.venv/bin/python scripts/calibrate_session_windows.py \
  --source logs/relation_inspector.html \
  --qc logs/agent_qa_qc.json
```

### 4. Stage-2：任务抽取（后续规划，当前未处理）

Stage-2（基于 `messagerelation` 进行任务分类、状态判定、响应时间计算与业务字段抽取）属于后续迭代内容，目前暂未处理，待 Stage-1 验收定型后统一推进。

### 5. 连通性检查与单元测试

```bash
./.venv/bin/python scripts/check_connections.py
./.venv/bin/pytest -q
```

---

## 四、Stage-1 核心参数速查

| 参数 | 默认值 | 说明 |
| --- | :---: | --- |
| `--date` | `None` | 单日快捷参数 `YYYY-MM-DD`，自动展开为 `[当天 00:00:00, 次日 00:00:00)`（与 `--start`/`--end` 互斥） |
| `--batch-size` / `--max-batch-size` | `25` / `30` | 滑窗目标批大小 / 连发顺延上限 |
| `--overlap-size` | `12` | 只读前文 Overlap 消息条数 |
| `--max-sessions` | `50` | 送入主 LLM 的热池会话上限（超限时 BM25 截断） |
| `--ttl-hours` | `1.0` | 热池空闲 TTL（小时），超时置 `STALE` 移出无引用热池 |
| `--max-lifetime-minutes` | `120.0` | 会话进入无引用热池的最大存活分钟数（`0` 关闭上限） |
| `--cooling-minutes` | `10.0` | 已完结会话的冷却期（分钟） |
| `--cold-recall-hours` | `24.0` | 含企微引用消息的冷池按需捞回时间窗（小时） |
| `--review-stage` | `off` | Phase 2 定向复核开关：`off` / `r1` / `r2` / `all` |
| `--review-max-per-batch` | `10` | 单批送入定向复核的最大消息条数 |
| `--review-thinking` | `off` | 定向复核轮是否开启思考模式：`on` / `off` |
| `--write` | 关（dry-run） | 显式开启 MongoDB 写入（同时写入 `message_analysis_logs`） |
| `--overwrite` | 关 | 单日 `--write` 且当天已有数据时，显式解锁联动清理重跑 |

> `--date` / `--start` / `--end` 按 `createTime` 过滤。单日 `--write` 默认防误删（已有数据直接报错退出）；仅显式加 `--overwrite` 时才联动清理当天旧的 `messagerelation`、`active_sessions`、`message_analysis_logs`（`relation` + `task` 一次清理）与 `messagetask`（按 `taskOccurTime` 业务日期范围），`relation_cursors` 原地覆盖且默认不倒退无需删除。

---

## 五、文档与目录入口

- [`AGENTS.md`](AGENTS.md)：核心架构定位与数据安全底线。
- [`docs/PROJECT_STATUS.md`](docs/PROJECT_STATUS.md)：当前进展、验证结果与后续规划。
- [`docs/superpowers/specs/`](docs/superpowers/specs/) 与 [`docs/superpowers/plans/`](docs/superpowers/plans/)：各阶段设计文档与实施计划。
- [`src/wecom_relation/prompts/review/`](src/wecom_relation/prompts/review/)：Phase 2 独立复核手册（`review_new_vs_supplement.md`、`review_batch_close.md`、`review_quoted_unresolved.md`）。
- [`tools/relation_inspector.html`](tools/relation_inspector.html)：离线核对台模板（也可直接双击打开后拖入 `.xlsx`/`.json`/`.jsonl`，并一键导出自带打标的单文件 HTML）。
