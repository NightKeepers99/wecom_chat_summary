# 消息关系评估资料

本目录保存可共享、可重复比较的脱敏评估资料。评估目标、标注规则和指标定义见 `../docs/superpowers/specs/2026-12-08-relation-evaluation-baseline-design.md`。

## 目录约定

后续产生真实资料时使用：

```text
evals/
├── README.md
├── golden/       # 人工确认的脱敏黄金案例，每个JSONL文件一行一个完整消息窗口
└── results/      # 各版本评估结果，每个JSON文件对应一次固定运行
```

当前已包含两份人工确认的脱敏黄金集：
- `golden/interleaved_threads_v1.jsonl`：20 条多门店交错会话对照集（仅显式引用父边纳入父消息准确率分母，`169975` 不计分）。
- `golden/interleaved_threads_v2.jsonl`：27 条高保真脱敏交错会话（保留真实 `@` 内空格、无空格粘连、含空格坐席昵称及 `thirdUserId != userName` 映射，已校准明确的非引用直接父边，`169975` 不计分）。

## 黄金数据

`golden/*.jsonl` 每行保存一个完整案例，至少包含：

- `caseId`、`datasetVersion`、`description`、`tags`
- 可选 `staffDirectory`（`thirdUserId -> userName` 脱敏映射，用于还原坐席账号与群昵称分离场景）
- 按发送顺序排列的 `messages`
- 需要评分的目标消息 `expectations`
- 每条期望结果的 `messageId`、`relationType`、`parentMessageId`、`threadId`
- 可选 `scoreThread=false`、`scoreParent=false`：分别排除线程和父消息评分；两者都排除时也排除关系类型评分

输入窗口必须保留必要的上下文、发言人角色、引用结构和穿插消息。使用稳定的消息 ID 和发言人占位符，正文脱敏后不能改变原有的人工关系判断。

只有人工确认的案例才能进入评分集。人工意见不一致的案例单独记录争议，不强行指定答案。

## 评估结果

`results/*.json` 至少记录：

- `datasetVersion` 和黄金集文件标识
- 代码 Commit、模型、提示词或提示词版本
- 运行时间、参数和是否重复运行
- 各指标的分子、分母和结果
- 分场景指标、异常、耗时和 Token
- 逐消息预测或对应明细文件标识

结果按新版本新增文件，不覆盖旧结果。新旧版本必须使用同一黄金集版本进行比较。

## 可以提交与禁止提交

可以提交：

- 已脱敏且人工确认的黄金案例
- 不含敏感信息的评估指标和逐消息预测
- 可复现评估所需的格式说明和代码

禁止提交：

- `.env`、API Key、数据库凭据
- 原始聊天导出和真实人员、门店、订单、账单、电话、地址等信息
- `logs/` 中的完整 LLM 调试 JSONL
- 原始案例与脱敏案例的本地映射
- 未经人工确认的“黄金答案”或虚构评估分数

## 使用顺序

1. 建立并人工复核黄金案例。
2. 固定数据集版本，运行当前代码并保存基线。
3. 每次只修改一种关系行为，使用同一数据集运行新版本。
4. 对比总体和分场景指标，人工审查所有关键退化。
6. 回填对应 Plan 和 `../docs/PROJECT_STATUS.md`，再决定是否锁版。

## 离线运行

以下命令只读取黄金 JSONL，不连接 MongoDB。`--no-llm` 用于确定性基线；真实模型评估去掉该参数，`--repeat 3` 记录三次结果。输出文件必须不存在，避免覆盖历史基线。

```bash
.venv/bin/python scripts/evaluate_relations.py \
  --golden evals/golden/interleaved_threads_v2.jsonl \
  --output evals/results/interleaved_threads_v2_rule_baseline.json \
  --source-version "14e1bcf" \
  --prompt-version 2026-12-08-semantic-relation-decision \
  --no-llm
```
