---
name: relation-qa
description: 对 Stage-1 群聊会话解缠结果（messagerelation + message_analysis_logs）进行纯语义、上帝视角的 Agent 交叉质检，输出问题归因报告及可直接导入 tools/relation_inspector.html 核对台的预打标 JSON。
---

# Stage-1 会话关系语义质检（relation-qa）

本 Skill 用于在**不依赖硬编码正则规则**的前提下，利用强推理 Agent 对 `messagerelation` 和 `message_analysis_logs` 做全语义、上帝视角的交叉质检。

## 一、纯语义质检口径（6 类问题 + 1 类豁免）

逐段通读群聊完整时间线及每条消息的 `relationType`、`threadId`、`parentMessageId`、`reason`、`downgraded` 与 `originalParentMessageId`，按以下业务语义判定：

1. **跨店/跨单误合并（`跨店/跨单误合并`，最高严重度）**：
   - 同一个 `threadId` 下混入了两个不同门店，或同一门店明显不同的独立业务事项（例如先问退货、隔一段时间又问另一批商品上架）。
2. **父指针指错（`父指针指错`，高严重度）**：
   - 显式引用回复或无引用回复挂错到了**另一个会话（导致 `threadId` 归属错误）**，或本应为 `unresolved`（1 对多）却强挂到了某一单条会话。
   - **豁免**：若 `threadId` 归属正确（例如同线程内引用图片消息却挂到了该线程的根消息 `root`），**不影响 Stage-2 线程聚合，不算错误**，不要标 `bad` 或 `doubt`。
3. **错误拆分（`错误拆分`，中严重度）**：
   - 明显是同一件事的连续发言、补充说明、先图/先`@`后正文倒装、或同一未完结事项的直接追问/催单，却被拆成了多个独立 `root`（或某条成了 `unresolved`）。
4. **错误未决（`错误未决`，中严重度）**：
   - 被判为 `unresolved`（含低置信度熔断），但结合**完整前后文**（包括同客服随后显式引用/完结了某条唯一对应诉求，或当时场上只有 1 条刚发起且未响应的诉求）可以明确确定归属。
5. **倒装顺序错（`倒装顺序错`，低-中严重度）**：
   - 先发 `@门店`/图片/单号、紧接着发正文说明，结果串联错乱或脱链。
6. **召回截断漏旧会话（`召回截断漏旧会话`，中严重度）**：
   - 结合 `message_analysis_logs` 的 `hotPoolDropped` / `coldRecalledIds`，确认模型是因为旧会话被截断/未捞回才误开新 `root` 或误判 `unresolved`。

### 合理未决（豁免，**不要**误标为错）
- 客观 1 对多群广播、纯礼貌闲聊/无上下文的孤立“谢谢/好的”；
- 并发高峰期同时存在 ≥2 条未响应诉求、且前后文均无法确定归属的无引用“稍等/收到”（属于设计内合法未决）。

## 二、标准执行流程

1. **只读切片导出**：
   - 只读连接 MongoDB，拉取目标 `(platformKey, groupId, date)` 的 `messagerelation`（按 `sendTimeMil` 升序）和 `message_analysis_logs`；
   - 将每条消息与其对应的 `decision`（`confidence`、`reason`、`downgraded`、`originalParentMessageId`）及批次召回摘要拼成精简可读文本，按 **每段 ~120~150 条消息（相邻段重叠 10 条防止边界断链）** 写入临时切片文件（放于 `logs/qa_tmp/`，禁止提交 git）。
2. **并行分片语义通读**：
   - 针对每个切片并发调用只读子 Agent（`research`），严格按上述语义口径逐条审查，仅返回**真正有误（`bad`）或高度存疑（`doubt`）**的条目列表（JSON 数组，含 `messageId`、`status`、`cats`、`note`）。
3. **汇总与产出**：
   - 合并去重所有分片结果（同一 `messageId` 若在重叠区被多次标出，优先保留 `bad` 并合并说明）；
   - 输出核对台可直接上传的 JSON 文件：`logs/agent_qa_qc_<date>.json`（结构为 `{ "__qcExport": true, "source": "agent_relation_qa", "marks": { "<mid>": { "status": "bad"|"doubt", "cats": [...], "note": "..." } } }`）；
   - 向用户汇报简洁质检报告：总消息数、确认有误数、高度存疑数、语义估算准确率、按错误分类的分布统计、以及 Top 3 根因与 Prompt/架构优化建议。
   - 清理 `logs/qa_tmp/` 临时切片文件。
