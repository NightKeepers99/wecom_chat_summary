# 项目架构与基本边界

本文件只保留项目的核心架构定位与基本工程安全底线，具体模块设计与演进方案见 `docs/superpowers/specs/`。

## 核心架构

项目采用 **结构还原（Stage-1）与业务归因（Stage-2）解耦** 的两阶段 LLM 驱动架构：

1. **Stage-1：群聊会话解缠（`message` → `messagerelation`）**
   - **LLM-first 滑窗批量推理**：基于持久化水位游标（`relation_cursors`）顺序切片（微批 + 重叠 Overlap），结合持久化活跃会话池（`active_sessions`，含冷却期与懒清理 TTL），将完整连续群聊上下文送入 LLM 批量预测父指针与会话闭环信号。
   - **结构化约束与树拓扑剥离**：使用 `Instructor` + `Pydantic v2` 强制约束输出 Schema 与拓扑合法性；使用原生 Python `dict` 父链回溯校验无环并确定性推导 `threadId`（单父节点森林无需图库）。
   - **可扩展召回接口**：预留 `SessionRetriever` 抽象层，一期默认零向量/零重排（全量活跃池或元数据保底），未来高并发场景可无侵入接入 Reranker（如 `bge-reranker-v2-m3`）或向量检索。

2. **Stage-2：任务抽取与归因（`messagerelation` → `messagetask`）**
   - 基于 Stage-1 剥离后的独立会话线程进行任务分类、状态判定、响应时间计算（含未决短确认补偿）与结构化业务字段提取。

## 基本数据与安全底线

- 原始 `message` 集合只读，任何处理流程不得改写原始消息。
- `unresolved` 是合法结果，无法唯一归属时保持未决，不强行关联。
- 默认运行模式为 **dry-run**（仅内存模拟与输出统计/JSONL，不写库）；只有显式指定 `--write` 时才写入 MongoDB。
- 评估效果不只看未决率，需综合核对父边准确率、跨店错误合并、错误拆分、耗时与 Token。
- 不读取、输出或提交 `.env`、API Key、数据库密码及其他凭据；不提交 `logs/` 与未脱敏原始聊天导出。
