"""Step 5: Instructor + Pydantic v2 滑窗批量指针推理、4 段式 Prompt 与 4 层容错机制。"""

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

import instructor
from instructor.core.exceptions import (
    IncompleteOutputException,
    InstructorRetryException,
)
from openai import BadRequestError
from pydantic import ValidationError

from wecom_common.llm_trace import (
    extract_reasoning_content,
    extract_token_usage,
    now_local_str,
    truncate_reasoning_content,
)
from wecom_relation.domain.schemas import (
    BatchDisentangleResult,
    MessageDecision,
    OverlapMessageItem,
    WindowInputPayload,
)
from wecom_relation.pipeline.window_builder import BuiltWindowContext


logger = logging.getLogger(__name__)

# 固定 4 段式 System Prompt（严禁堆砌版本补丁墙或 Stage-2 业务字段）
SYSTEM_PROMPT = """你是多方业务群聊会话解缠专家。你只负责还原消息间的直接回复树（为每条新消息先输出不超过50字的简明 reason 说明判断依据，再输出 action、relationType、parentMessageId、closeSignal、confidence），不做任务分类或业务字段提取。

输入为严格 JSON，包含 3 个字段：
- activeSessions：当前候选会话摘要（RESOLVED_COOLING=刚完结冷却中；COLD_RECALLED=按引用从24h冷池捞回；idleMinutes=距本批首条消息的静默分钟数）；
- overlapMessages：紧接本批之前的只读历史消息（attachable=false 表示 UNRESOLVED，严禁挂载）；
- batchMessages：本批待决策的新消息，你必须 100% 逐条输出决策，不漏条、不重复、不编造 ID。

判断原则（5 条）：
1. 开新会话（NEW）：发起独立新诉求时输出 NEW（relationType="root", parentMessageId=null）；同一人连续拆条表达同一件事（含先发@门店/图片/单号、后发正文说明）时，最先发的那条做 NEW，后续紧随拆条依次 ATTACH（supplement）到前面消息，严禁将 parentMessageId 指向本批排在后面的消息。
2. 归属挂载（ATTACH）：含引用块的消息（包括命中 COLD_RECALLED 冷会话时）应正常挂载，绝不当新单；回复、追问、补充、确认、完结通知均指向最直接的父消息（来自 activeSessions 的 rootMessageId/lastMessageId、attachable=true 的 overlapMessages 或本批更早消息）。
3. 严防跨主体合并：不同门店或不同独立事项严禁合并，即使同一人短时间连发也必须拆成独立会话。
4. 保守未决（UNRESOLVED）：仅在结合完整前后文能唯一确定归属时才 ATTACH；客观一对多、群广播、强歧义短句一律输出 UNRESOLVED；把握不足时标 confidence="LOW"。
5. 保守闭环（closeSignal）：宁晚关不早关；仅明确宣告已处理/已退/已拒绝/已解决/不需要了才输出 STAFF_COMPLETED/USER_CONFIRMED/REJECTED_CANCELLED，“稍等/核实中/反问信息”一律输出 NONE。

示例：
1) 多话题穿插：U01问A单(101)->NEW；U02问B单(102)->NEW；客服回A单(103)->ATTACH(reply, parent=101)；客服回B单(104)->ATTACH(reply, parent=102)。
2) 同人连发不跨主体：U01发“门店甲退A品”(201)->NEW，1秒后发[图片](202)->ATTACH(supplement, parent=201)；随后发“门店乙加B品”(203)->NEW。
3) 引用回复+闭环：客服引用201回“已退完”(204)->ATTACH(reply, parent=201, closeSignal="STAFF_COMPLETED")；U01回“好的谢谢”(205)->ATTACH(reply, parent=204, closeSignal="USER_CONFIRMED")。
4) 并发歧义未决：301(门店甲)与302(门店乙)同时待处理，客服无引用发“都处理好了”(303)->UNRESOLVED(confidence="HIGH")。"""


def _format_error_brief(error: BaseException, max_chars: int = 300) -> str:
    """提取精简异常摘要，避免 InstructorRetryException 将完整 ChatCompletion 刷屏到日志。"""
    text = str(error)
    marker = "<last_exception>"
    end_marker = "</last_exception>"
    if marker in text:
        inner = text.split(marker, 1)[1]
        if end_marker in inner:
            inner = inner.split(end_marker, 1)[0]
        text = inner
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    compact = " | ".join(lines) if lines else type(error).__name__
    if len(compact) > max_chars:
        return compact[: max_chars - 3] + "..."
    return compact


class DisentanglementError(RuntimeError):
    """滑窗推理在重试与二分拆批后仍失败时抛出，阻止游标推进。"""


@dataclass
class DisentanglerStats:
    call_count: int = 0
    split_count: int = 0
    error_count: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    total_latency_ms: int = 0

    def to_dict(self) -> Dict[str, int]:
        return {
            "callCount": self.call_count,
            "splitCount": self.split_count,
            "errorCount": self.error_count,
            "promptTokens": self.prompt_tokens,
            "completionTokens": self.completion_tokens,
            "totalTokens": self.total_tokens,
            "totalLatencyMs": self.total_latency_ms,
        }


class LlmDisentangler:
    """基于 Instructor + Pydantic v2 的滑窗批量指针推理器，内置 4 层容错机制。"""

    def __init__(
        self,
        openai_client: Any,
        model: str = "qwen3.7-flash",
        temperature: Optional[float] = 0.0,
        max_tokens: Optional[int] = 16384,
        enable_thinking: Optional[bool] = None,
        max_retries: int = 2,
        min_split_size: int = 5,
        mode: instructor.Mode = instructor.Mode.JSON,
        debug_recorder: Optional[Any] = None,
        instructor_client: Optional[Any] = None,
    ):
        self.model = model
        self.temperature = temperature
        self.max_tokens = max_tokens
        self.enable_thinking = enable_thinking
        self.max_retries = max_retries
        self.min_split_size = max(1, min_split_size)
        self.debug_recorder = debug_recorder
        self.stats = DisentanglerStats()
        self.last_batch_meta: Dict[str, Any] = {}
        self.last_batch_split_count: int = 0
        self._active_batch_acc: Optional[Dict[str, Any]] = None
        self._client = (
            instructor_client
            if instructor_client is not None
            else instructor.from_openai(openai_client, mode=mode)
        )

    def disentangle_window(
        self, window: BuiltWindowContext
    ) -> List[MessageDecision]:
        """对单个滑窗执行推理；校验重试仍失败时自动二分拆批降级。"""
        if not window.batch_ids:
            self.last_batch_meta = {}
            self.last_batch_split_count = 0
            return []
        acc: Dict[str, Any] = {
            "startTime": "",
            "endTime": "",
            "latencyMs": 0,
            "retries": 0,
            "promptTokens": 0,
            "completionTokens": 0,
            "totalTokens": 0,
            "splitCount": 0,
            "reasoningParts": [],
        }
        self._active_batch_acc = acc
        try:
            decisions = self._run_with_split(
                payload=window.payload,
                batch_ids=window.batch_ids,
                valid_anchor_ids=set(window.valid_anchor_ids),
                order_index=dict(window.order_index),
                known_threads=dict(window.known_threads),
            )
        finally:
            self._active_batch_acc = None
            meta: Dict[str, Any] = {
                "model": self.model,
                "enableThinking": self.enable_thinking,
                "startTime": acc["startTime"],
                "endTime": acc["endTime"],
                "latencyMs": acc["latencyMs"],
                "retries": acc["retries"],
                "usage": {
                    "promptTokens": acc["promptTokens"],
                    "completionTokens": acc["completionTokens"],
                    "totalTokens": acc["totalTokens"],
                },
            }
            merged_reasoning = truncate_reasoning_content(
                "\n---\n".join(acc["reasoningParts"])
            )
            if merged_reasoning is not None:
                meta["reasoningContent"] = merged_reasoning
            self.last_batch_meta = meta
            self.last_batch_split_count = int(acc["splitCount"])
        return decisions

    def _run_with_split(
        self,
        payload: WindowInputPayload,
        batch_ids: List[int],
        valid_anchor_ids: Set[int],
        order_index: Dict[int, int],
        known_threads: Dict[int, int],
    ) -> List[MessageDecision]:
        try:
            result = self._call_llm(
                payload=payload,
                batch_ids=batch_ids,
                valid_anchor_ids=valid_anchor_ids,
                order_index=order_index,
            )
            return list(result.decisions)
        except (InstructorRetryException, IncompleteOutputException, ValidationError) as error:
            if isinstance(error.__cause__, (TypeError, BadRequestError)):
                self.stats.error_count += 1
                brief = _format_error_brief(error)
                logger.error("LLM请求参数错误 batchIds=%s 原因=%s", batch_ids, brief)
                raise DisentanglementError(
                    f"LLM client request error for batchIds={batch_ids}: {brief}"
                ) from error
            if len(batch_ids) <= self.min_split_size:
                self.stats.error_count += 1
                brief = _format_error_brief(error)
                logger.error(
                    "LLM解缠失败（已达最小拆批上限=%d） batchIds=%s 原因=%s",
                    len(batch_ids),
                    batch_ids,
                    brief,
                )
                self._record_debug(
                    {
                        "event": "disentangle_failed",
                        "model": self.model,
                        "batchIds": batch_ids,
                        "error": brief,
                    }
                )
                raise DisentanglementError(
                    f"LLM disentanglement failed at min_split_size={len(batch_ids)} "
                    f"for batchIds={batch_ids}: {brief}"
                ) from error

            # 第 3 层容错：自动二分拆批降级
            self.stats.split_count += 1
            if self._active_batch_acc is not None:
                self._active_batch_acc["splitCount"] += 1
            mid = len(batch_ids) // 2
            logger.warning(
                "滑窗批量推理校验失败，自动二分拆批 原批大小=%d 拆分=%d+%d 原因=%s",
                len(batch_ids),
                mid,
                len(batch_ids) - mid,
                _format_error_brief(error),
            )

            left_items = payload.batchMessages[:mid]
            right_items = payload.batchMessages[mid:]
            left_ids = [item.messageId for item in left_items]
            right_ids = [item.messageId for item in right_items]

            base_anchors = valid_anchor_ids - set(batch_ids)

            left_payload = WindowInputPayload(
                activeSessions=payload.activeSessions,
                overlapMessages=payload.overlapMessages,
                batchMessages=left_items,
            )
            left_decisions = self._run_with_split(
                payload=left_payload,
                batch_ids=left_ids,
                valid_anchor_ids=base_anchors | set(left_ids),
                order_index={mid_id: idx for idx, mid_id in enumerate(left_ids)},
                known_threads=known_threads,
            )

            # 将左半批结果转为右半批的只读 Overlap，防止跨拆批断链
            left_threads = self._derive_local_threads(left_decisions, known_threads)
            left_decision_map = {d.messageId: d for d in left_decisions}
            extra_overlap: List[OverlapMessageItem] = []
            left_attachable_ids: Set[int] = set()
            for item in left_items:
                dec = left_decision_map[item.messageId]
                attachable = dec.action != "UNRESOLVED"
                if attachable:
                    left_attachable_ids.add(item.messageId)
                extra_overlap.append(
                    OverlapMessageItem(
                        messageId=item.messageId,
                        sendTime=item.sendTime,
                        sender=item.sender,
                        msgType=item.msgType,
                        content=item.content,
                        threadId=left_threads[item.messageId] if attachable else None,
                        attachable=attachable,
                    )
                )

            right_known_threads = dict(known_threads)
            for mid_id in left_attachable_ids:
                right_known_threads[mid_id] = left_threads[mid_id]

            right_payload = WindowInputPayload(
                activeSessions=payload.activeSessions,
                overlapMessages=list(payload.overlapMessages) + extra_overlap,
                batchMessages=right_items,
            )
            right_decisions = self._run_with_split(
                payload=right_payload,
                batch_ids=right_ids,
                valid_anchor_ids=base_anchors | left_attachable_ids | set(right_ids),
                order_index={mid_id: idx for idx, mid_id in enumerate(right_ids)},
                known_threads=right_known_threads,
            )
            return left_decisions + right_decisions
        except DisentanglementError:
            raise
        except Exception as error:
            self.stats.error_count += 1
            logger.error(
                "LLM接口调用异常 batchIds=%s 原因=%s",
                batch_ids,
                error,
            )
            self._record_debug(
                {
                    "event": "disentangle_api_error",
                    "model": self.model,
                    "batchIds": batch_ids,
                    "error": str(error),
                }
            )
            raise DisentanglementError(
                f"LLM API error for batchIds={batch_ids}: {error}"
            ) from error

    def _call_llm(
        self,
        payload: WindowInputPayload,
        batch_ids: List[int],
        valid_anchor_ids: Set[int],
        order_index: Dict[int, int],
    ) -> BatchDisentangleResult:
        started_at = time.perf_counter()
        call_start_str = now_local_str()
        self.stats.call_count += 1
        logger.info(
            "调用LLM解缠 model=%s 批大小=%d 活跃会话=%d Overlap=%d messageId=%d..%d",
            self.model,
            len(batch_ids),
            len(payload.activeSessions),
            len(payload.overlapMessages),
            batch_ids[0],
            batch_ids[-1],
        )

        user_content = payload.model_dump_json(exclude_none=True)
        request_kwargs: Dict[str, Any] = {
            "model": self.model,
            "response_model": BatchDisentangleResult,
            "max_retries": self.max_retries,
            "context": {
                "batch_ids": batch_ids,
                "valid_anchor_ids": valid_anchor_ids,
                "order_index": order_index,
            },
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": user_content},
            ],
        }
        if self.temperature is not None:
            request_kwargs["temperature"] = self.temperature
        if self.max_tokens is not None:
            request_kwargs["max_tokens"] = self.max_tokens
        if self.enable_thinking is not None:
            if "kimi" in self.model.lower():
                request_kwargs["extra_body"] = {
                    "thinking": {
                        "type": "enabled" if self.enable_thinking else "disabled"
                    }
                }
            else:
                request_kwargs["extra_body"] = {
                    "enable_thinking": self.enable_thinking
                }

        result, completion = self._invoke_client(request_kwargs)
        latency_ms = int((time.perf_counter() - started_at) * 1000)
        call_end_str = now_local_str()
        usage = self._extract_usage(completion)
        reasoning = extract_reasoning_content(completion)

        self.stats.total_latency_ms += latency_ms
        self.stats.prompt_tokens += usage["promptTokens"]
        self.stats.completion_tokens += usage["completionTokens"]
        self.stats.total_tokens += usage["totalTokens"]
        if self._active_batch_acc is not None:
            if not self._active_batch_acc["startTime"]:
                self._active_batch_acc["startTime"] = call_start_str
            self._active_batch_acc["endTime"] = call_end_str
            self._active_batch_acc["latencyMs"] += latency_ms
            self._active_batch_acc["promptTokens"] += usage["promptTokens"]
            self._active_batch_acc["completionTokens"] += usage["completionTokens"]
            self._active_batch_acc["totalTokens"] += usage["totalTokens"]
            if reasoning is not None:
                self._active_batch_acc["reasoningParts"].append(reasoning)
        logger.info(
            "LLM解缠成功 批大小=%d 耗时=%dms tokens(prompt=%d, completion=%d, total=%d)",
            len(batch_ids),
            latency_ms,
            usage["promptTokens"],
            usage["completionTokens"],
            usage["totalTokens"],
        )

        self._record_debug(
            {
                "event": "disentangle_batch",
                "model": self.model,
                "batchSize": len(batch_ids),
                "batchIds": batch_ids,
                "latencyMs": latency_ms,
                "usage": usage,
                "input": payload.model_dump(exclude_none=True),
                "output": result.model_dump(exclude_none=True),
            }
        )
        return result

    def _invoke_client(
        self, request_kwargs: Dict[str, Any]
    ) -> Tuple[BatchDisentangleResult, Any]:
        completions = self._client.chat.completions
        if hasattr(completions, "create_with_completion"):
            return completions.create_with_completion(**request_kwargs)
        result = completions.create(**request_kwargs)
        return result, None

    @staticmethod
    def _extract_usage(completion: Any) -> Dict[str, int]:
        return extract_token_usage(completion)

    @staticmethod
    def _derive_local_threads(
        decisions: Sequence[MessageDecision],
        known_threads: Dict[int, int],
    ) -> Dict[int, int]:
        decision_map = {d.messageId: d for d in decisions}
        resolved: Dict[int, int] = {}
        for dec in decisions:
            if dec.action in ("NEW", "UNRESOLVED"):
                resolved[dec.messageId] = dec.messageId
                continue
            cur = dec.parentMessageId
            while cur is not None:
                if cur in resolved:
                    resolved[dec.messageId] = resolved[cur]
                    break
                if cur in known_threads and cur not in decision_map:
                    resolved[dec.messageId] = known_threads[cur]
                    break
                parent_dec = decision_map.get(cur)
                if parent_dec is None or parent_dec.action == "NEW":
                    resolved[dec.messageId] = cur
                    break
                cur = parent_dec.parentMessageId
            else:
                resolved[dec.messageId] = dec.messageId
        return resolved

    def _record_debug(self, payload: Dict[str, Any]) -> None:
        if self.debug_recorder is not None:
            self.debug_recorder.record(payload)


__all__ = [
    "DisentanglementError",
    "DisentanglerStats",
    "LlmDisentangler",
    "SYSTEM_PROMPT",
]
