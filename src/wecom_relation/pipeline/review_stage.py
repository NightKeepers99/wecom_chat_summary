"""Step 6c & 6d: 按路由按需注入专项手册的单轮定向复核器（含拓扑硬校验与失败退回）。"""

import json
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Literal, Mapping, Optional, Sequence, Tuple

import instructor
from pydantic import ValidationError

from wecom_common.llm_trace import (
    extract_token_usage,
    now_local_str,
)
from wecom_relation.domain.models import (
    ActiveSession,
    MessageRelation,
    NormalizedMessage,
    SessionStatus,
)
from wecom_relation.domain.schemas import (
    BatchDisentangleResult,
    MessageDecision,
    ReviewResult,
    ReviewVerdict,
)
from wecom_relation.pipeline.router import RouteDecision
from wecom_relation.pipeline.window_builder import BuiltWindowContext


logger = logging.getLogger(__name__)

ReviewMode = Literal["off", "r1", "r2", "all"]

PROMPTS_REVIEW_DIR = Path(__file__).resolve().parent.parent / "prompts" / "review"
R1_MANUAL_NAME = "review_new_vs_supplement@v1"
R2_MANUAL_NAME = "review_batch_close@v1"


@dataclass
class ReviewApplyOutcome:
    """复核合并结果：最终决策列表 + R2 顺带关单映射（threadId -> 触发消息时间戳）。"""

    decisions: List[MessageDecision]
    extra_closures: Dict[int, int] = field(default_factory=dict)
    meta: Optional[Dict[str, Any]] = None


def _load_manual_text(filename: str) -> str:
    path = PROMPTS_REVIEW_DIR / filename
    return path.read_text(encoding="utf-8").strip()


def _resolve_review_temperature(model: str, enable_thinking: bool, default_temp: Optional[float]) -> Optional[float]:
    if "kimi" in (model or "").lower():
        return 1.0 if enable_thinking else 0.6
    if enable_thinking:
        return None
    return default_temp


def _collect_thread_history(
    thread_id: int,
    current_msg: NormalizedMessage,
    pre_relations: Sequence[MessageRelation],
    rolling_overlap: Sequence[MessageRelation],
    all_relations_in_memory: Optional[Sequence[MessageRelation]],
    sessions_by_thread: Mapping[int, ActiveSession],
    max_items: int = 12,
) -> List[Dict[str, Any]]:
    """纯内存安全拼装目标线程历史消息（首次空库与 dry-run 均可用）。"""
    cur_mid = current_msg.record.message_id
    cur_mil = current_msg.record.send_time_mil
    by_mid: Dict[int, MessageRelation] = {}

    for source in (all_relations_in_memory or (), rolling_overlap, pre_relations):
        for rel in source:
            if rel.message_id == cur_mid:
                continue
            if rel.thread_id == thread_id and (
                rel.send_time_mil < cur_mil
                or (rel.send_time_mil == cur_mil and rel.message_id < cur_mid)
            ):
                by_mid[rel.message_id] = rel

    ordered = sorted(by_mid.values(), key=lambda r: (r.send_time_mil, r.message_id))
    if ordered:
        return [
            {
                "messageId": r.message_id,
                "sendTime": r.send_time,
                "sender": r.user_name or r.third_user_id,
                "relationType": r.relation_type.value,
                "content": (r.content or "")[:200],
            }
            for r in ordered[-max_items:]
        ]

    # 若内存无明细（如跨日冷启动），回退到热池会话摘要
    sess = sessions_by_thread.get(thread_id)
    if sess is not None:
        items = [
            {
                "messageId": sess.root_message_id,
                "sender": sess.initiator_name or sess.initiator_id,
                "relationType": "root",
                "content": sess.root_preview,
            }
        ]
        if sess.last_message_id != sess.root_message_id:
            items.append(
                {
                    "messageId": sess.last_message_id,
                    "sender": "",
                    "relationType": "last",
                    "content": sess.last_message_preview,
                }
            )
        return items
    return []


class ReviewStage:
    """Phase 2 代码触发定向复核器：按需加载独立 .md 手册，每批最多 1 次复核调用。"""

    def __init__(
        self,
        openai_client: Optional[Any] = None,
        model: str = "kimi-for-coding",
        mode: ReviewMode = "off",
        max_per_batch: int = 10,
        enable_thinking: bool = False,
        temperature: Optional[float] = 0.0,
        max_tokens: int = 8192,
        instructor_mode: instructor.Mode = instructor.Mode.JSON,
        instructor_client: Optional[Any] = None,
    ):
        self.model = model
        self.mode: ReviewMode = mode
        self.max_per_batch = max(1, int(max_per_batch))
        self.enable_thinking = bool(enable_thinking)
        self.temperature = temperature
        self.max_tokens = max_tokens
        self._r1_manual = _load_manual_text("review_new_vs_supplement.md")
        self._r2_manual = _load_manual_text("review_batch_close.md")
        if instructor_client is not None:
            self._client = instructor_client
        elif openai_client is not None:
            self._client = instructor.from_openai(openai_client, mode=instructor_mode)
        else:
            self._client = None

    def _is_route_enabled(self, route: str) -> bool:
        if self.mode == "off":
            return False
        if self.mode == "all":
            return route in ("R1", "R2")
        if self.mode == "r1":
            return route == "R1"
        if self.mode == "r2":
            return route == "R2"
        return False

    def apply(
        self,
        *,
        window: BuiltWindowContext,
        batch_messages: Sequence[NormalizedMessage],
        decisions: Sequence[MessageDecision],
        pre_relations: Sequence[MessageRelation],
        routes: Mapping[int, RouteDecision],
        selected_sessions: Sequence[ActiveSession],
        sessions_by_thread: Mapping[int, ActiveSession],
        rolling_overlap: Sequence[MessageRelation],
        all_relations_in_memory: Optional[Sequence[MessageRelation]] = None,
    ) -> ReviewApplyOutcome:
        """执行单批定向复核；失败、超时或校验不通过时安全退回第一轮决策。"""
        # 先把路由标签挂到决策 PrivateAttr 上（便于 trace 记录）
        for dec in decisions:
            rd = routes.get(dec.messageId)
            if rd is not None and self.mode != "off":
                dec._route = rd.route
                dec._route_reason = rd.reason

        if self.mode == "off" or self._client is None:
            return ReviewApplyOutcome(decisions=list(decisions))

        msg_map = {m.record.message_id: m for m in batch_messages}
        dec_map = {d.messageId: d for d in decisions}
        rel_map = {r.message_id: r for r in pre_relations}

        r1_mids: List[int] = []
        r2_mids: List[int] = []
        for msg in batch_messages:
            mid = msg.record.message_id
            rd = routes.get(mid)
            if rd is None or not self._is_route_enabled(rd.route):
                continue
            if rd.route == "R1":
                r1_mids.append(mid)
            elif rd.route == "R2":
                r2_mids.append(mid)

        # 总数截断（优先保留 R2，其次 R1，超出部分维持第一轮结果）
        if len(r1_mids) + len(r2_mids) > self.max_per_batch:
            r2_mids = r2_mids[: self.max_per_batch]
            remain = max(0, self.max_per_batch - len(r2_mids))
            r1_mids = r1_mids[:remain]

        if not r1_mids and not r2_mids:
            return ReviewApplyOutcome(decisions=list(decisions))

        # 1. 按命中路由动态拼装复核 System Prompt（不拼主 SYSTEM_PROMPT）
        manuals_used: List[str] = []
        prompt_parts: List[str] = []
        if r1_mids:
            manuals_used.append(R1_MANUAL_NAME)
            prompt_parts.append(f"## 归属复核手册（针对 r1Targets）\n{self._r1_manual}")
        if r2_mids:
            manuals_used.append(R2_MANUAL_NAME)
            prompt_parts.append(f"## 闭环复核手册（针对 r2Targets）\n{self._r2_manual}")
        prompt_parts.append(
            "输出严格 JSON（ReviewResult），为每个 target 消息输出一条 ReviewVerdict。"
        )
        system_prompt = "\n\n".join(prompt_parts)

        # 2. 组装复核上下文（代码直接喂入目标线程历史与热池摘要）
        payload: Dict[str, Any] = {}
        if r1_mids:
            r1_targets = []
            for mid in r1_mids:
                msg = msg_map[mid]
                dec = dec_map[mid]
                rel = rel_map[mid]
                r1_targets.append(
                    {
                        "messageId": mid,
                        "sendTime": msg.record.send_time,
                        "sender": msg.sender_label,
                        "content": msg.normalized_content,
                        "routeReason": routes[mid].reason,
                        "gapMinutes": routes[mid].gap_minutes,
                        "firstDecision": {
                            "action": dec.action,
                            "relationType": dec.relationType,
                            "parentMessageId": dec.parentMessageId,
                            "confidence": dec.confidence,
                            "reason": dec.reason,
                        },
                        "targetThreadId": rel.thread_id,
                        "targetThreadHistory": _collect_thread_history(
                            thread_id=rel.thread_id,
                            current_msg=msg,
                            pre_relations=pre_relations,
                            rolling_overlap=rolling_overlap,
                            all_relations_in_memory=all_relations_in_memory,
                            sessions_by_thread=sessions_by_thread,
                        ),
                    }
                )
            payload["r1Targets"] = r1_targets
            payload["candidateSessions"] = [
                {
                    "threadId": item.threadId,
                    "status": item.status,
                    "rootMessageId": item.rootMessageId,
                    "lastMessageId": item.lastMessageId,
                    "rootPreview": item.rootPreview,
                    "topicSummary": item.topicSummary,
                }
                for item in window.payload.activeSessions
            ]

        if r2_mids:
            payload["r2Targets"] = [
                {
                    "messageId": mid,
                    "sendTime": msg_map[mid].record.send_time,
                    "sender": msg_map[mid].sender_label,
                    "mentions": list(msg_map[mid].mentions),
                    "content": msg_map[mid].normalized_content,
                }
                for mid in r2_mids
            ]
            payload["openHotSessions"] = [
                {
                    "threadId": s.thread_id,
                    "status": s.status.value,
                    "initiator": s.initiator_name or s.initiator_id,
                    "mentionedNames": list(s.mentioned_names),
                    "rootPreview": s.root_preview,
                    "topicSummary": s.topic_summary,
                }
                for s in selected_sessions
                if s.status in (SessionStatus.OPEN, SessionStatus.IN_PROGRESS)
            ]

        # 3. 发起单次复核 LLM 调用（失败安全退回第一轮）
        start_time = now_local_str()
        t0 = time.perf_counter()
        meta: Dict[str, Any] = {
            "model": self.model,
            "startTime": start_time,
            "endTime": "",
            "latencyMs": 0,
            "promptTokens": 0,
            "completionTokens": 0,
            "totalTokens": 0,
            "thinking": self.enable_thinking,
            "manuals": manuals_used,
            "targetCount": len(r1_mids) + len(r2_mids),
            "appliedCount": 0,
            "droppedCount": 0,
            "error": None,
        }
        try:
            review_result, completion = self._call_llm(system_prompt, payload)
        except Exception as exc:
            meta["endTime"] = now_local_str()
            meta["latencyMs"] = int((time.perf_counter() - t0) * 1000)
            meta["error"] = f"{type(exc).__name__}: {str(exc)[:200]}"
            logger.warning(
                "定向复核调用失败，退回第一轮结果 targets=%d 原因=%s",
                meta["targetCount"],
                meta["error"],
            )
            return ReviewApplyOutcome(decisions=list(decisions), meta=meta)

        meta["endTime"] = now_local_str()
        meta["latencyMs"] = int((time.perf_counter() - t0) * 1000)
        usage = extract_token_usage(completion)
        meta["promptTokens"] = usage.get("promptTokens", 0)
        meta["completionTokens"] = usage.get("completionTokens", 0)
        meta["totalTokens"] = usage.get("totalTokens", 0)

        # 4. 逐条合并 + 复用 BatchDisentangleResult 拓扑硬校验
        final_decisions, extra_closures, applied_cnt, dropped_cnt = self._merge_and_validate(
            decisions=decisions,
            verdicts=review_result.items,
            r1_mids=set(r1_mids),
            r2_mids=set(r2_mids),
            msg_map=msg_map,
            window=window,
        )
        meta["appliedCount"] = applied_cnt
        meta["droppedCount"] = dropped_cnt
        logger.info(
            "定向复核完成 targets=%d(R1=%d,R2=%d) applied=%d dropped=%d extraClosures=%d 耗时=%dms tokens=%d",
            meta["targetCount"],
            len(r1_mids),
            len(r2_mids),
            applied_cnt,
            dropped_cnt,
            len(extra_closures),
            meta["latencyMs"],
            meta["totalTokens"],
        )
        return ReviewApplyOutcome(
            decisions=final_decisions,
            extra_closures=extra_closures,
            meta=meta,
        )

    def _call_llm(
        self, system_prompt: str, payload: Dict[str, Any]
    ) -> Tuple[ReviewResult, Any]:
        req_kwargs: Dict[str, Any] = {
            "model": self.model,
            "response_model": ReviewResult,
            "max_retries": 0,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
            ],
            "max_tokens": self.max_tokens,
        }
        temp = _resolve_review_temperature(self.model, self.enable_thinking, self.temperature)
        if temp is not None:
            req_kwargs["temperature"] = temp
        if self.enable_thinking:
            if "kimi" in (self.model or "").lower():
                req_kwargs["extra_body"] = {"thinking": {"type": "enabled"}}
            else:
                req_kwargs["extra_body"] = {"enable_thinking": True}
        else:
            if "kimi" in (self.model or "").lower():
                req_kwargs["extra_body"] = {"thinking": {"type": "disabled"}}
            else:
                req_kwargs["extra_body"] = {"enable_thinking": False}

        if hasattr(self._client, "chat") and hasattr(
            self._client.chat.completions, "create_with_completion"
        ):
            return self._client.chat.completions.create_with_completion(**req_kwargs)
        result = self._client.chat.completions.create(**req_kwargs)
        return result, None

    @staticmethod
    def _merge_and_validate(
        *,
        decisions: Sequence[MessageDecision],
        verdicts: Sequence[ReviewVerdict],
        r1_mids: set,
        r2_mids: set,
        msg_map: Mapping[int, NormalizedMessage],
        window: BuiltWindowContext,
    ) -> Tuple[List[MessageDecision], Dict[int, int], int, int]:
        working = [d.model_copy(deep=True) for d in decisions]
        # 保留 PrivateAttr（model_copy 会复制，但显式确认无损）
        for orig, cp in zip(decisions, working):
            cp._downgraded = orig._downgraded
            cp._original_action = orig._original_action
            cp._original_parent_message_id = orig._original_parent_message_id
            cp._route = orig._route
            cp._route_reason = orig._route_reason

        idx_by_mid = {d.messageId: i for i, d in enumerate(working)}
        extra_closures: Dict[int, int] = {}
        applied_cnt = 0
        dropped_cnt = 0

        val_ctx = {
            "batch_ids": list(window.batch_ids),
            "valid_anchor_ids": set(window.valid_anchor_ids),
            "order_index": dict(window.order_index),
        }

        for v in verdicts:
            mid = v.messageId
            if mid not in idx_by_mid:
                continue
            pos = idx_by_mid[mid]
            cur = working[pos]
            before = {
                "action": cur.action,
                "relationType": cur.relationType,
                "parentMessageId": cur.parentMessageId,
            }

            if mid in r2_mids:
                # R2 仅采集 closedThreadIds，绝不改消息本身的 action / parent
                trigger_mil = msg_map[mid].record.send_time_mil
                closed_list = [int(t) for t in v.closedThreadIds if isinstance(t, int)]
                for tid in closed_list:
                    extra_closures[tid] = trigger_mil
                cur._review_info = {
                    "verdict": "KEEP",
                    "before": before,
                    "after": before,
                    "closedThreadIds": closed_list,
                    "reason": v.reason[:50],
                    "applied": True,
                }
                applied_cnt += 1
                continue

            if mid not in r1_mids:
                continue

            if v.verdict == "KEEP":
                cur._review_info = {
                    "verdict": "KEEP",
                    "before": before,
                    "after": before,
                    "closedThreadIds": [],
                    "reason": v.reason[:50],
                    "applied": True,
                }
                applied_cnt += 1
                continue

            # 试改副本并跑整批拓扑硬校验
            trial = cur.model_copy(deep=True)
            if v.verdict == "NEW":
                trial.action = "NEW"
                trial.relationType = "root"
                trial.parentMessageId = None
            elif v.verdict == "REATTACH":
                if v.newParentMessageId is None:
                    cur._review_info = {
                        "verdict": "REATTACH",
                        "before": before,
                        "after": before,
                        "closedThreadIds": [],
                        "reason": v.reason[:50],
                        "applied": False,
                    }
                    dropped_cnt += 1
                    continue
                trial.parentMessageId = v.newParentMessageId

            trial_list = [
                (trial if i == pos else d).model_dump()
                for i, d in enumerate(working)
            ]
            try:
                BatchDisentangleResult.model_validate(
                    {"decisions": trial_list}, context=val_ctx
                )
            except ValidationError:
                cur._review_info = {
                    "verdict": v.verdict,
                    "before": before,
                    "after": before,
                    "closedThreadIds": [],
                    "reason": v.reason[:50],
                    "applied": False,
                }
                dropped_cnt += 1
                continue

            # 校验通过，提交变更
            cur.action = trial.action
            cur.relationType = trial.relationType
            cur.parentMessageId = trial.parentMessageId
            after = {
                "action": cur.action,
                "relationType": cur.relationType,
                "parentMessageId": cur.parentMessageId,
            }
            cur._review_info = {
                "verdict": v.verdict,
                "before": before,
                "after": after,
                "closedThreadIds": [],
                "reason": v.reason[:50],
                "applied": True,
            }
            applied_cnt += 1

        return working, extra_closures, applied_cnt, dropped_cnt


__all__ = [
    "R1_MANUAL_NAME",
    "R2_MANUAL_NAME",
    "ReviewApplyOutcome",
    "ReviewMode",
    "ReviewStage",
]
