---
name: relation-qa
description: 对 Stage-1 群聊会话解缠结果（优先直接读取离线 relation_inspector_*.html，或兜底只读查询 MongoDB）进行以 root / 闭合 / threadIds 为核心的纯语义质检，支持单文件快检/全量与双文件 Diff 增量对比，输出分维度报告及可直接导入核对台的预打标 JSON。
---

# Stage-1 会话关系语义质检（relation-qa）

本 Skill 在**不依赖硬编码业务规则**的前提下，以 **查 `root` → 查闭合 → 查 `threadIds`** 三条业务主线对 Stage-1 解缠结果做上帝视角语义质检，**彻底不再纠结线程内部的 `parentMessageId` 指向**。

## 一、核心三步质检口径

### 1. 一查 `root`（开单边界）
- **该合没合（`错误拆分`）**：同一件事的连续拆条（先图 / 先 `@` / 先单号后正文）、补充说明、或同一未结诉求的原样重发催单，被错拆成了多个独立 `root`；
- **该拆没拆（`跨店/跨单误合并`）**：不同门店，或同门店完整独立的“门店+渠道+全新不同商品”表单 / 上下架方向反转，没开新 `root` 反而合进了旧会话；
- **漏开新单（`错误未决`）**：本是独立完整的新诉求，却被判成 `unresolved (T:[])`。

### 2. 二查闭合（未闭环 `root` 核查）
- 重点核对带 `ORPHAN_ROOT` 标记的未闭环 `root`（含门店发起与客服主动发起）：
  - 往后看 90 分钟上下文：若确实一直无人回复（或隔天才处理），属**合法未闭环，不判错**；
  - 若后文明明有客服回复、多 `@` 批量完结或门店“同意”却漏挂进了该 `root`，按实际漏挂对象在对应回复上记 **`多线漏关`** 或 **`错误未决`**。

### 3. 三查 `threadIds`（归属集合，**彻底豁免线程内 `parentId`**）
- **硬豁免**：只要 `threadIds` 归属正确，同线程内 `parentMessageId` 挂在 `root` 还是上一条 `reply`，**一律算正确，绝不判错**；
- **1 对多合法形态**：批量回复/完结（R2 / R4·REFLECT）与跨多线裸稍等回填（`StaffAckBackfiller`），落库为 `reply + P=None + T=[t1, t2, ...]` 是**标准合法形态**，只要 `T` 中各线程确为对应会话即完全正确；
- **5 类精简业务问题标签（`cats` 仅从中选取）**：
  1. `跨店/跨单误合并`（最高）：同一个 `threadId` 混入不同门店/不同独立事项，或 1 对多 `threadIds` 混入无关门店；
  2. `归属线程错`（高）：单线非 `root` 消息挂进了错误的会话 `threadId`（含无引用“稍等”错挂到已结单旧会话）；
  3. `多线漏关`（中-高）：1 对多回复明确 `@` 了某门店已操作/反馈，且上下文清晰可见该门店待办 `root`，但 `threadIds` 漏掉了它；
  4. `错误拆分`（中）：本应挂入旧 `root` 的拆条/补充/原样催办被误拆为独立 `root`；
  5. `错误未决`（中）：结合前后文可唯一确定归属（或应开新 `root`），却落成了 `unresolved (T:[])`。

### 4. `bad` vs `doubt` 严控红线（防乱标、防噪音）
- **标 `bad`（确凿有误）**：**必须 100% 有上下文铁证**才能标；
- **标 `doubt`（待确认）**：仅用于以下 **3 类真正拿不准的高风险易错项**（绝不把所有 1 对多一刀切标 `doubt`）：
  1. 1 对多疑似漏关但缺实锤证据（如 `@` 了人名、前文只有未写店名的 `store:Uxx`，或对应 `root` 在切片外看不到）；
  2. 超长多店广播（`@ ≥ 10` 家店）已落多条线，但门店过多难以肉眼 100% 核清有无个别漏项；
  3. 同店短间隔拆合边界实在难以定性；
- **合法豁免（一律不标 `bad` 或 `doubt`）**：
  - 线程内部 `parentMessageId` 指向差异；
  - 系统异常广播、营销推广广告、无上下文孤立“谢谢/好的/稍等”；
  - 跨度超过数小时（尤其跨非工作时段）且一直无人响应的原样重发另开 `root`；
  - 已确认正确的 1 对多归属、裸稍等回填、日终反思补漏。

## 二、输入识别与执行模式（优先直接吃离线 `.html`，零 DB 依赖）

**严禁让 LLM 直接 `read_file` 整个 `.html`**；一律先运行 `scripts/prepare_qa_slices.py` 提取紧凑纯文本切片到 `logs/qa_tmp/`：

1. **传入 1 个 `.html`（单快照质检）**：
   - **默认 `focus`（高风险快检，省 ~50%～60% Token）**：
     ```bash
     .venv/bin/python scripts/prepare_qa_slices.py --html "<path.html>" --mode focus
     ```
     自动提取高风险条目（`unresolved`/`supplement`/`related`/无引用 `reply`/R1-R3/R4·REFLECT/正文 `@≥2`/同人 15m 内连发 `root`/未闭环 `ORPHAN_ROOT`）及前后 ±3 条上下文。
   - **用户要求“全量/最终验收”时用 `full`**：
     ```bash
     .venv/bin/python scripts/prepare_qa_slices.py --html "<path.html>" --mode full
     ```
2. **传入 2 个 `.html`（旧版 + 新版对比 / 增量质检，省 ~75%～85% Token）**：
   ```bash
   .venv/bin/python scripts/prepare_qa_slices.py --old-html "<old.html>" --html "<new.html>"
   ```
   仅对判定变动的消息（`[CHECK | OLD=...]`）及前后 ±3 条上下文切分送审；若存在旧版 `logs/agent_qa_qc_*.json`，未变动消息直接继承旧打标。
3. **未传任何 `.html`**：
   - 运行 `.venv/bin/python scripts/prepare_qa_slices.py --mode focus`（自动找 `logs/` 下最新的 `relation_inspector_*.html`）；仅当无 `.html` 时才兜底只读查询 MongoDB。

## 三、标准执行流程

1. **生成紧凑切片**：运行 `scripts/prepare_qa_slices.py`，读取 stdout 定量指标（含未决率、多线数、悬空 `root` 数、R1-R3 与 R4·REFLECT 补漏统计）与切片清单（`logs/qa_tmp/slice_*.txt`）。
2. **并行分片语义通读**：
   - 针对每个切片并发调用只读子 Agent（`research`），严格按上述 **三步口径 + 5 类标签 + `bad`/`doubt` 红线** 仅输出真正有误（`bad`）或确有疑点（`doubt`）的 JSON 数组（含 `messageId`、`status`、`cats`、`note`）。
3. **汇总与产出**：
   - 合并去重所有分片结果（同 `messageId` 优先保留 `bad`）；
   - 输出核对台可直接导入的 JSON：`logs/agent_qa_qc_<date_or_tag>.json`（结构：`{ "__qcExport": true, "source": "agent_relation_qa", "marks": { "<mid>": { "status": "bad"|"doubt", "cats": [...], "note": "..." } } }`）；
   - 向用户汇报简洁质检报告：总体准确率 + **三项业务维度分项指标（`root` 开单、闭合漏挂、`threadIds` 归属）**、5 类错误分布、以及 Top 3 根因建议；
   - 清理 `logs/qa_tmp/` 临时切片目录。
