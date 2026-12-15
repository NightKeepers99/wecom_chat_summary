"""Step 6c & 6d: 按路由按需注入专项手册的单轮定向复核器（含拓扑硬校验与失败退回）。"""

import json
import logging
import re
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
from wecom_relation.pipeline.preprocessor import MessagePreprocessor
from wecom_relation.pipeline.router import RouteDecision
from wecom_relation.pipeline.window_builder import BuiltWindowContext


logger = logging.getLogger(__name__)

ReviewMode = Literal["off", "r1", "r2", "all"]

PROMPTS_REVIEW_DIR = Path(__file__).resolve().parent.parent / "prompts" / "review"
R1_MANUAL_NAME = "review_new_vs_supplement@v1"
R2_MANUAL_NAME = "review_batch_close@v1"
R3_MANUAL_NAME = "review_quoted_unresolved@v1"
_QUOTE_DIVIDER_RE = re.compile(r"\n?-{4,}\n?|\n?—{2,}\n?")


@dataclass
class ReviewApplyOutcome:
    """复核合并结果：最终决策列表 + R2 顺带关单映射 + R2 多归属线程映射。"""

    decisions: List[MessageDecision]
    extra_closures: Dict[int, int] = field(default_factory=dict)
    multi_thread_assignments: Dict[int, List[int]] = field(default_factory=dict)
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
            if thread_id in rel.thread_ids and (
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
        self._r3_manual = _load_manual_text("review_quoted_unresolved.md")
        if instructor_client is not None:
            self._client = instructor_client
        elif openai_client is not None:
            self._client = instructor.from_openai(openai_client, mode=instructor_mode)
        else:
            self._client = None

    def _is_route_enabled(self, route: str, reason: str = "") -> bool:
        if self.mode == "off":
            return False
        if self.mode == "all":
            if route in ("R1", "R2"):
                return True
            return route == "R3" and reason == "QUOTED_UNRESOLVED"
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
        r3_mids: List[int] = []
        for msg in batch_messages:
            mid = msg.record.message_id
            rd = routes.get(mid)
            if rd is None or not self._is_route_enabled(rd.route, rd.reason):
                continue
            if rd.route == "R1":
                r1_mids.append(mid)
            elif rd.route == "R2":
                r2_mids.append(mid)
            elif rd.route == "R3":
                r3_mids.append(mid)

        # 总数截断（优先保留 R2，其次 R3，再其次 R1，超出部分维持第一轮结果）
        if len(r1_mids) + len(r2_mids) + len(r3_mids) > self.max_per_batch:
            r2_mids = r2_mids[: self.max_per_batch]
            remain = max(0, self.max_per_batch - len(r2_mids))
            r3_mids = r3_mids[:remain]
            remain = max(0, remain - len(r3_mids))
            r1_mids = r1_mids[:remain]

        if not r1_mids and not r2_mids and not r3_mids:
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
        if r3_mids:
            manuals_used.append(R3_MANUAL_NAME)
            prompt_parts.append(f"## 未决复核手册（针对 r3Targets）\n{self._r3_manual}")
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
                        "targetThreadId": rel.primary_thread_id,
                        "targetThreadHistory": _collect_thread_history(
                            thread_id=rel.primary_thread_id,
                            current_msg=msg,
                            pre_relations=pre_relations,
                            rolling_overlap=rolling_overlap,
                            all_relations_in_memory=all_relations_in_memory,
                            sessions_by_thread=sessions_by_thread,
                        ) if rel.primary_thread_id is not None else [],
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

        r2_candidate_opened_at: Dict[int, int] = {}
        r2_quoted_primary_threads: Dict[int, int] = {}
        if r2_mids:
            max_r2_mil = max(msg_map[mid].record.send_time_mil for mid in r2_mids)
            payload["r2Targets"] = [
                {
                    "messageId": mid,
                    "sendTime": msg_map[mid].record.send_time,
                    "sender": msg_map[mid].sender_label,
                    "mentions": re.findall(
                        r"@([^\s@]+)",
                        MessagePreprocessor.strip_quote_header(
                            msg_map[mid].record.content or ""
                        ),
                    ),
                    "content": msg_map[mid].normalized_content,
                }
                for mid in r2_mids
            ]
            open_hot_sessions = []
            seen_open_tids: set = set()
            for s in selected_sessions:
                if s.status in (SessionStatus.OPEN, SessionStatus.IN_PROGRESS):
                    seen_open_tids.add(s.thread_id)
                    r2_candidate_opened_at[s.thread_id] = s.opened_at_mil
                    open_hot_sessions.append(
                        {
                            "threadId": s.thread_id,
                            "status": s.status.value,
                            "initiatorRole": s.initiator_role,
                            "initiator": s.initiator_name or s.initiator_id,
                            "mentionedNames": list(s.mentioned_names),
                            "rootPreview": s.root_preview,
                            "topicSummary": s.topic_summary,
                        }
                    )
            # 补齐本批第一轮已新开（NEW）且早于 R2 目标消息的会话，防止同批批量完结漏关单
            for msg in batch_messages:
                mid_b = msg.record.message_id
                if msg.record.send_time_mil > max_r2_mil:
                    continue
                dec_b = dec_map.get(mid_b)
                if dec_b is None or dec_b.action != "NEW" or dec_b.closeSignal != "NONE":
                    continue
                tid_b = (
                    rel_map[mid_b].primary_thread_id
                    if mid_b in rel_map and rel_map[mid_b].primary_thread_id is not None
                    else mid_b
                )
                if tid_b in seen_open_tids:
                    continue
                seen_open_tids.add(tid_b)
                r2_candidate_opened_at[tid_b] = msg.record.send_time_mil
                open_hot_sessions.append(
                    {
                        "threadId": tid_b,
                        "status": SessionStatus.OPEN.value,
                        "initiatorRole": msg.sender_role,
                        "initiator": msg.sender_name or msg.sender_label,
                        "mentionedNames": list(msg.mentions),
                        "rootPreview": msg.normalized_content[:100],
                        "topicSummary": (
                            dec_b.summaryUpdate.strip()
                            if dec_b.summaryUpdate and dec_b.summaryUpdate.strip()
                            else msg.normalized_content[:60]
                        ),
                    }
                )
            # 补齐 R2 目标消息第一轮显式挂载的会话（即便主推理误判已关或热池状态已变，也保底纳入候选）
            for mid in r2_mids:
                rel_r2 = rel_map.get(mid)
                tid_r2 = rel_r2.primary_thread_id if rel_r2 is not None else None
                if (
                    tid_r2 is not None
                    and dec_map[mid].action == "ATTACH"
                    and _QUOTE_DIVIDER_RE.search(msg_map[mid].record.content or "")
                ):
                    r2_quoted_primary_threads[mid] = tid_r2
                if tid_r2 is None or tid_r2 in seen_open_tids:
                    continue
                if tid_r2 in msg_map:
                    root_msg = msg_map[tid_r2]
                    dec_root = dec_map.get(tid_r2)
                    seen_open_tids.add(tid_r2)
                    r2_candidate_opened_at[tid_r2] = root_msg.record.send_time_mil
                    open_hot_sessions.append(
                        {
                            "threadId": tid_r2,
                            "status": SessionStatus.OPEN.value,
                            "initiatorRole": root_msg.sender_role,
                            "initiator": root_msg.sender_name or root_msg.sender_label,
                            "mentionedNames": list(root_msg.mentions),
                            "rootPreview": root_msg.normalized_content[:100],
                            "topicSummary": (
                                dec_root.summaryUpdate.strip()
                                if dec_root and dec_root.summaryUpdate and dec_root.summaryUpdate.strip()
                                else root_msg.normalized_content[:60]
                            ),
                        }
                    )
                elif tid_r2 in sessions_by_thread:
                    s_r2 = sessions_by_thread[tid_r2]
                    seen_open_tids.add(tid_r2)
                    r2_candidate_opened_at[tid_r2] = s_r2.opened_at_mil
                    open_hot_sessions.append(
                        {
                            "threadId": s_r2.thread_id,
                            "status": s_r2.status.value,
                            "initiatorRole": s_r2.initiator_role,
                            "initiator": s_r2.initiator_name or s_r2.initiator_id,
                            "mentionedNames": list(s_r2.mentioned_names),
                            "rootPreview": s_r2.root_preview,
                            "topicSummary": s_r2.topic_summary,
                        }
                    )
            payload["openHotSessions"] = open_hot_sessions

        if r3_mids:
            payload["r3Targets"] = [
                {
                    "messageId": mid,
                    "sendTime": msg_map[mid].record.send_time,
                    "sender": msg_map[mid].sender_label,
                    "content": msg_map[mid].normalized_content,
                    "firstDecision": {
                        "action": dec_map[mid].action,
                        "relationType": dec_map[mid].relationType,
                        "confidence": dec_map[mid].confidence,
                        "reason": dec_map[mid].reason,
                        "originalParentMessageId": dec_map[mid]._original_parent_message_id,
                    },
                }
                for mid in r3_mids
            ]
            payload["batchTimeline"] = [
                {
                    "messageId": m.record.message_id,
                    "sendTime": m.record.send_time,
                    "sender": m.sender_label,
                    "action": dec_map[m.record.message_id].action,
                    "parentMessageId": dec_map[m.record.message_id].parentMessageId,
                    "content": m.normalized_content[:160],
                }
                for m in batch_messages
            ]
            if "candidateSessions" not in payload:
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
            "targetCount": len(r1_mids) + len(r2_mids) + len(r3_mids),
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
        (
            final_decisions,
            extra_closures,
            multi_thread_assignments,
            applied_cnt,
            dropped_cnt,
        ) = self._merge_and_validate(
            decisions=decisions,
            verdicts=review_result.items,
            r1_mids=set(r1_mids),
            r2_mids=set(r2_mids),
            r3_mids=set(r3_mids),
            msg_map=msg_map,
            window=window,
            r2_candidate_opened_at=r2_candidate_opened_at,
            r2_quoted_primary_threads=r2_quoted_primary_threads,
        )
        meta["appliedCount"] = applied_cnt
        meta["droppedCount"] = dropped_cnt
        logger.info(
            "定向复核完成 targets=%d(R1=%d,R2=%d,R3=%d) applied=%d dropped=%d extraClosures=%d multiThread=%d 耗时=%dms tokens=%d",
            meta["targetCount"],
            len(r1_mids),
            len(r2_mids),
            len(r3_mids),
            applied_cnt,
            dropped_cnt,
            len(extra_closures),
            len(multi_thread_assignments),
            meta["latencyMs"],
            meta["totalTokens"],
        )
        return ReviewApplyOutcome(
            decisions=final_decisions,
            extra_closures=extra_closures,
            multi_thread_assignments=multi_thread_assignments,
            meta=meta,
        )

    def _call_llm(
        self, system_prompt: str, payload: Dict[str, Any]
    ) -> Tuple[ReviewResult, Any]:
        req_kwargs: Dict[str, Any] = {
            "model": self.model,
            "response_model": ReviewResult,
            "max_retries": 1,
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
        r3_mids: Optional[set] = None,
        msg_map: Mapping[int, NormalizedMessage],
        window: BuiltWindowContext,
        r2_candidate_opened_at: Optional[Mapping[int, int]] = None,
        r2_quoted_primary_threads: Optional[Mapping[int, int]] = None,
    ) -> Tuple[List[MessageDecision], Dict[int, int], Dict[int, List[int]], int, int]:
        r3_set = r3_mids or set()
        candidate_opened_map = dict(r2_candidate_opened_at or {})
        quoted_primary_map = dict(r2_quoted_primary_threads or {})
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
        multi_thread_assignments: Dict[int, List[int]] = {}
        applied_cnt = 0
        dropped_cnt = 0

        val_ctx = {
            "batch_ids": list(window.batch_ids),
            "valid_anchor_ids": set(window.valid_anchor_ids),
            "order_index": dict(window.order_index),
        }

        # 按批内时间顺序处理，确保上游 R3 升格为 NEW 后，下游 R3 显式引用可合法挂入
        ordered_verdicts = sorted(
            verdicts, key=lambda item: idx_by_mid.get(item.messageId, len(working))
        )

        for v in ordered_verdicts:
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
                # R2 采集 closedThreadIds，校验候选存在性与时序；>=2 条有效归属时落盘为多归属 reply
                trigger_mil = msg_map[mid].record.send_time_mil
                raw_closed = [int(t) for t in v.closedThreadIds if isinstance(t, int)]
                closed_list: List[int] = []
                for tid in raw_closed:
                    if tid in closed_list:
                        continue
                    if candidate_opened_map:
                        if tid not in candidate_opened_map:
                            continue
                        if candidate_opened_map[tid] > trigger_mil:
                            continue
                    closed_list.append(tid)
                # 保底并入一轮已显式引用挂载的线程，防止 R2 批量完结覆盖丢失显式引用
                quoted_tid = quoted_primary_map.get(mid)
                if (
                    quoted_tid is not None
                    and quoted_tid not in closed_list
                    and (closed_list or v.verdict == "UNRESOLVED")
                    and (
                        not candidate_opened_map
                        or (
                            quoted_tid in candidate_opened_map
                            and candidate_opened_map[quoted_tid] <= trigger_mil
                        )
                    )
                ):
                    closed_list.insert(0, quoted_tid)
                for tid in closed_list:
                    extra_closures[tid] = trigger_mil

                is_multi_reply = len(closed_list) >= 2 or (
                    len(closed_list) == 1
                    and (
                        v.verdict == "UNRESOLVED"
                        or (v.verdict == "KEEP" and cur.action == "UNRESOLVED")
                    )
                )

                if v.verdict == "UNRESOLVED" and cur.action != "UNRESOLVED":
                    trial = cur.model_copy(deep=True)
                    trial.action = "UNRESOLVED"
                    trial.relationType = "unresolved"
                    trial.parentMessageId = None
                    trial.closeSignal = "NONE"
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
                            "verdict": "UNRESOLVED",
                            "before": before,
                            "after": before,
                            "closedThreadIds": closed_list,
                            "reason": v.reason[:50],
                            "applied": False,
                        }
                        dropped_cnt += 1
                        continue

                    cur.action = trial.action
                    cur.relationType = trial.relationType
                    cur.parentMessageId = trial.parentMessageId
                    cur.closeSignal = trial.closeSignal
                    if is_multi_reply:
                        multi_thread_assignments[mid] = list(closed_list)
                        after = {
                            "action": "BATCH_REPLY",
                            "relationType": "reply",
                            "parentMessageId": None,
                            "threadIds": list(closed_list),
                        }
                    else:
                        after = {
                            "action": cur.action,
                            "relationType": cur.relationType,
                            "parentMessageId": cur.parentMessageId,
                        }
                    cur._review_info = {
                        "verdict": "UNRESOLVED",
                        "before": before,
                        "after": after,
                        "closedThreadIds": closed_list,
                        "reason": v.reason[:50],
                        "applied": True,
                    }
                    applied_cnt += 1
                    continue

                if is_multi_reply:
                    multi_thread_assignments[mid] = list(closed_list)
                    after = {
                        "action": "BATCH_REPLY",
                        "relationType": "reply",
                        "parentMessageId": None,
                        "threadIds": list(closed_list),
                    }
                else:
                    after = before

                cur._review_info = {
                    "verdict": v.verdict,
                    "before": before,
                    "after": after,
                    "closedThreadIds": closed_list,
                    "reason": v.reason[:50],
                    "applied": True,
                }
                applied_cnt += 1
                continue

            if mid not in r1_mids and mid not in r3_set:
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
                trial.closeSignal = "NONE"
                if mid in r3_set:
                    trial.confidence = "HIGH"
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
                trial.action = "ATTACH"
                if trial.relationType in ("root", "unresolved"):
                    parent_msg = msg_map.get(v.newParentMessageId)
                    if (
                        parent_msg is not None
                        and parent_msg.record.sender_id == msg_map[mid].record.sender_id
                    ):
                        trial.relationType = "supplement"
                    else:
                        trial.relationType = "reply"
                trial.parentMessageId = v.newParentMessageId
                if mid in r3_set:
                    trial.confidence = "HIGH"
            else:
                # 非法 verdict 安全跳过
                dropped_cnt += 1
                continue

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
            cur.closeSignal = trial.closeSignal
            cur.confidence = trial.confidence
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

        return working, extra_closures, multi_thread_assignments, applied_cnt, dropped_cnt


__all__ = [
    "R1_MANUAL_NAME",
    "R2_MANUAL_NAME",
    "R3_MANUAL_NAME",
    "ReviewApplyOutcome",
    "ReviewMode",
    "ReviewStage",
]
