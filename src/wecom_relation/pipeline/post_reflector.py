"""Stage-1b: 日终残局反思（以悬空 root 为主角的从左往右小批全局配对，Append-only 补漏）。"""

import json
import logging
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

import instructor
from openai import OpenAI
from pydantic import BaseModel, Field

from wecom_common.ack_utils import is_bare_compensation_ack, is_short_ack_content
from wecom_common.llm_trace import extract_token_usage, now_local_str
from wecom_relation.domain.models import (
    ActiveSession,
    MessageRelation,
    RelationType,
    SessionStatus,
)
from wecom_relation.pipeline.preprocessor import MessagePreprocessor


logger = logging.getLogger(__name__)

DEFAULT_REFLECT_LOOKBACK_MS = 90 * 60 * 1000
DEFAULT_REFLECT_MAX_ROOTS_PER_BATCH = 5
DEFAULT_REFLECT_BATCH_GAP_MS = 15 * 60 * 1000
REFLECT_PROMPT_PATH = (
    Path(__file__).resolve().parent.parent
    / "prompts"
    / "review"
    / "reflect_orphan_reconcile.md"
)
_RAW_AT_RE = re.compile(r"@([^\s@]+)")


class OrphanRootMatch(BaseModel):
    """单条悬空 root 的反思配对结果。"""

    threadId: int = Field(
        description="命中的悬空 root threadId（必须来自 orphanRoots）",
    )
    matchedReplyIds: List[int] = Field(
        default_factory=list,
        description="匹配到的候选回复 messageId 列表（必须来自 candidateReplies 且严格晚于该 root）",
    )
    shouldClose: bool = Field(
        default=False,
        description="matchedReplyIds 是否已明确宣告办结或同意，可将该会话标记为 RESOLVED 关单",
    )
    reason: str = Field(
        default="",
        description="不超过50字的简明判断依据",
    )


class LeftToRightReflectResult(BaseModel):
    """小批从左往右日终残局反思输出（仅返回存在明确匹配回复的悬空 root）。"""

    matches: List[OrphanRootMatch] = Field(
        default_factory=list,
        description="仅包含确有明确对应回复的悬空 root；无对应回复的悬空 root 直接省略",
    )


@dataclass
class ReflectRunOutcome:
    """Stage-1b 日终反思结果汇总。"""

    updated_relations: List[MessageRelation] = field(default_factory=list)
    touched_sessions: List[ActiveSession] = field(default_factory=list)
    decisions: List[Dict[str, Any]] = field(default_factory=list)
    target_ids: List[int] = field(default_factory=list)
    reconciled_count: int = 0
    added_links_count: int = 0
    orphan_pool_initial: int = 0
    orphan_pool_remaining: int = 0
    llm_meta: Dict[str, Any] = field(default_factory=dict)


def _resolve_reflect_temperature(
    model: str, default_temp: float = 0.0
) -> Optional[float]:
    m = (model or "").lower()
    if "kimi-k2.5" in m or "kimi-for-coding" in m:
        return 0.6
    return default_temp


def _format_short_time(send_time: str) -> str:
    text = (send_time or "").strip()
    if len(text) >= 19 and text[4] == "-" and text[7] == "-":
        return text[5:19]
    return text


def _is_image_relation(rel: MessageRelation) -> bool:
    if rel.message_type == 2:
        return True
    cleaned = (rel.content or "").strip()
    return not cleaned or cleaned == "[图片]"


def _has_quote_header(content: str) -> bool:
    return "------" in (content or "")


def _extract_raw_mentions(content: str) -> List[str]:
    """提取剥离引用头后的正文原始 @ 列表（保留重复出现次数，供模型如实判断同店多单）。"""
    body = MessagePreprocessor.strip_quote_header(content or "")
    return _RAW_AT_RE.findall(body)


def _count_raw_mentions(content: str) -> int:
    """统计剥离引用头后的正文原始 @ 出现次数（不去重）。"""
    return len(_extract_raw_mentions(content))


class PostRunReflector:
    """日终确定性残局对账器：以悬空 root 为主角从左往右小批全局配对，Append-only 补漏。"""

    def __init__(
        self,
        openai_client: Any,
        model: str,
        *,
        lookback_ms: int = DEFAULT_REFLECT_LOOKBACK_MS,
        max_roots_per_batch: int = DEFAULT_REFLECT_MAX_ROOTS_PER_BATCH,
        batch_gap_ms: int = DEFAULT_REFLECT_BATCH_GAP_MS,
        temperature: float = 0.0,
        max_tokens: int = 2048,
        prompt_path: Path = REFLECT_PROMPT_PATH,
        instructor_client: Optional[Any] = None,
    ):
        self.model = model
        self.lookback_ms = max(0, int(lookback_ms))
        self.max_roots_per_batch = max(1, int(max_roots_per_batch))
        self.batch_gap_ms = max(0, int(batch_gap_ms))
        self.temperature = temperature
        self.max_tokens = max(512, int(max_tokens))
        self.prompt_path = prompt_path
        self._system_prompt = self.prompt_path.read_text(encoding="utf-8").strip()
        if instructor_client is not None:
            self._client = instructor_client
        else:
            mode = (
                instructor.Mode.JSON
                if "kimi" in (model or "").lower()
                else instructor.Mode.TOOLS
            )
            self._client = instructor.from_openai(openai_client, mode=mode)

    @classmethod
    def from_env(
        cls,
        *,
        model: str,
        temperature: float = 0.0,
        lookback_ms: int = DEFAULT_REFLECT_LOOKBACK_MS,
        max_roots_per_batch: int = DEFAULT_REFLECT_MAX_ROOTS_PER_BATCH,
        batch_gap_ms: int = DEFAULT_REFLECT_BATCH_GAP_MS,
    ) -> Optional["PostRunReflector"]:
        api_key = os.getenv("QWEN_API_KEY") or os.getenv("OPENAI_API_KEY")
        if not api_key:
            logger.warning("未检测到 QWEN_API_KEY/OPENAI_API_KEY，跳过 Stage-1b 日终反思")
            return None
        base_url = os.getenv(
            "QWEN_BASE_URL",
            "https://maas.qianwenaiapi.com/compatible-mode/v1",
        )
        client = OpenAI(api_key=api_key, base_url=base_url)
        return cls(
            openai_client=client,
            model=model,
            temperature=temperature,
            lookback_ms=lookback_ms,
            max_roots_per_batch=max_roots_per_batch,
            batch_gap_ms=batch_gap_ms,
        )

    def reflect(
        self,
        *,
        all_relations: List[MessageRelation],
        sessions_by_thread: Dict[int, ActiveSession],
        ack_backfiller: Optional[Any] = None,
        platform_key: str = "",
        group_id: str = "",
        relation_repository: Optional[Any] = None,
        write: bool = False,
    ) -> ReflectRunOutcome:
        if not all_relations or self.lookback_ms <= 0:
            return ReflectRunOutcome()

        started_at_str = now_local_str()
        started_perf = time.perf_counter()

        orphan_pool = self._build_orphan_pool(
            all_relations=all_relations,
            sessions_by_thread=sessions_by_thread,
        )
        orphan_initial_count = len(orphan_pool)
        if not orphan_pool:
            return ReflectRunOutcome()

        candidate_replies = self._select_candidate_replies(all_relations)
        if not candidate_replies:
            return ReflectRunOutcome(
                orphan_pool_initial=orphan_initial_count,
                orphan_pool_remaining=len(orphan_pool),
            )

        orphan_batches = self._build_orphan_batches(
            orphan_pool=orphan_pool,
            candidate_replies=candidate_replies,
        )
        if not orphan_batches:
            return ReflectRunOutcome(
                orphan_pool_initial=orphan_initial_count,
                orphan_pool_remaining=len(orphan_pool),
            )

        total_eligible_roots = sum(len(b) for b in orphan_batches)
        logger.info(
            "开始 Stage-1b 日终反思 悬空root=%d(有候选=%d) 候选回复池=%d 批次数=%d",
            orphan_initial_count,
            total_eligible_roots,
            len(candidate_replies),
            len(orphan_batches),
        )

        idx_by_mid: Dict[int, int] = {
            r.message_id: i for i, r in enumerate(all_relations)
        }
        candidate_mids: List[int] = [r.message_id for r in candidate_replies]

        before_snapshot_by_mid: Dict[int, MessageRelation] = {}
        updated_by_mid: Dict[int, MessageRelation] = {}
        touched_sessions_by_tid: Dict[int, ActiveSession] = {}
        reply_log_acc: Dict[int, Dict[str, Any]] = {}

        call_count = 0
        error_count = 0
        prompt_tokens = 0
        completion_tokens = 0
        total_tokens = 0
        added_links_count = 0

        total_batches = len(orphan_batches)
        for batch_idx, batch_roots in enumerate(orphan_batches, start=1):
            # 批前实时读取最新 all_relations，确保跨批同步 alreadyMatchedThreads
            batch_replies: List[MessageRelation] = []
            for cmid in candidate_mids:
                cur_reply = all_relations[idx_by_mid[cmid]]
                reply_tids = set(cur_reply.thread_ids)
                if any(
                    entry["sendTimeMil"]
                    < cur_reply.send_time_mil
                    <= entry["sendTimeMil"] + self.lookback_ms
                    and entry["threadId"] not in reply_tids
                    for entry in batch_roots
                ):
                    batch_replies.append(cur_reply)

            if not batch_replies:
                continue

            payload = self._build_batch_payload(
                batch_roots=batch_roots,
                batch_replies=batch_replies,
                all_relations=all_relations,
                idx_by_mid=idx_by_mid,
                sessions_by_thread=sessions_by_thread,
            )

            call_count += 1
            try:
                parsed, raw_completion = self._call_llm(payload)
                usage = extract_token_usage(raw_completion)
                prompt_tokens += usage["promptTokens"]
                completion_tokens += usage["completionTokens"]
                total_tokens += usage["totalTokens"]
            except Exception as exc:
                error_count += 1
                logger.warning(
                    "Stage-1b 日终反思批次调用失败（已隔离跳过） 批次=%d/%d 悬空root=%d 原因=%s",
                    batch_idx,
                    total_batches,
                    len(batch_roots),
                    exc,
                )
                continue

            batch_root_map = {entry["threadId"]: entry for entry in batch_roots}
            batch_reply_ids = {r.message_id for r in batch_replies}
            seen_root_ids = set()

            batch_hit_roots = 0
            batch_added_links = 0
            batch_closed_roots: List[int] = []

            for match in parsed.matches:
                tid = match.threadId
                if (
                    not isinstance(tid, int)
                    or tid not in batch_root_map
                    or tid in seen_root_ids
                ):
                    continue
                seen_root_ids.add(tid)
                root_entry = batch_root_map[tid]
                root_mil = root_entry["sendTimeMil"]

                valid_reply_ids: List[int] = []
                for raw_rid in match.matchedReplyIds:
                    if not isinstance(raw_rid, int) or raw_rid not in batch_reply_ids:
                        continue
                    if raw_rid in valid_reply_ids:
                        continue
                    cur_reply = all_relations[idx_by_mid[raw_rid]]
                    if not (root_mil < cur_reply.send_time_mil <= root_mil + self.lookback_ms):
                        continue
                    if tid in cur_reply.thread_ids:
                        continue
                    valid_reply_ids.append(raw_rid)

                if not valid_reply_ids:
                    continue

                batch_hit_roots += 1
                should_close = bool(match.shouldClose)
                reason_str = (match.reason or "").strip()[:80]
                if should_close:
                    batch_closed_roots.append(tid)

                sess = sessions_by_thread.get(tid)
                for rid in valid_reply_ids:
                    cur_reply = all_relations[idx_by_mid[rid]]
                    if rid not in before_snapshot_by_mid:
                        before_snapshot_by_mid[rid] = cur_reply

                    new_tids = tuple(dict.fromkeys([*cur_reply.thread_ids, tid]))
                    new_parent = new_tids[0] if len(new_tids) == 1 else None
                    updated_reply = MessageRelation(
                        platform_key=cur_reply.platform_key,
                        group_id=cur_reply.group_id,
                        message_id=cur_reply.message_id,
                        thread_ids=new_tids,
                        parent_message_id=new_parent,
                        relation_type=RelationType.REPLY,
                        session_id=cur_reply.session_id,
                        third_user_id=cur_reply.third_user_id,
                        user_name=cur_reply.user_name,
                        message_type=cur_reply.message_type,
                        content=cur_reply.content,
                        create_time=cur_reply.create_time,
                        send_time=cur_reply.send_time,
                        send_time_mil=cur_reply.send_time_mil,
                    )
                    all_relations[idx_by_mid[rid]] = updated_reply
                    updated_by_mid[rid] = updated_reply
                    added_links_count += 1
                    batch_added_links += 1

                    acc = reply_log_acc.setdefault(
                        rid,
                        {
                            "addedThreadIds": [],
                            "closedThreadIds": [],
                            "reasons": [],
                            "candidateCount": len(batch_roots),
                        },
                    )
                    if tid not in acc["addedThreadIds"]:
                        acc["addedThreadIds"].append(tid)
                    if should_close and tid not in acc["closedThreadIds"]:
                        acc["closedThreadIds"].append(tid)
                    if reason_str:
                        acc["reasons"].append(f"T:{tid} {reason_str}")

                    if sess is not None:
                        self._touch_session(
                            sess=sess,
                            rel=updated_reply,
                            closed=should_close,
                        )
                        touched_sessions_by_tid[tid] = sess

                    if not should_close and tid in orphan_pool:
                        followup_preview = (
                            f"{updated_reply.user_name or updated_reply.third_user_id}: "
                            f"{(updated_reply.content or '').strip()[:80]}"
                        )
                        orphan_pool[tid]["followups"].append(followup_preview)

                if should_close:
                    orphan_pool.pop(tid, None)

            logger.info(
                "日终反思批次 %d/%d 悬空root=%d 候选回复=%d 命中root=%d 新增关联=%d 关单=%s",
                batch_idx,
                total_batches,
                len(batch_roots),
                len(batch_replies),
                batch_hit_roots,
                batch_added_links,
                batch_closed_roots,
            )

        # 反向按回复 messageId 聚合 decisions，与 relation_inspector.html 100% 兼容
        ordered_updated_mids = sorted(
            reply_log_acc.keys(),
            key=lambda mid: (all_relations[idx_by_mid[mid]].send_time_mil, mid),
        )
        decisions: List[Dict[str, Any]] = []
        for mid in ordered_updated_mids:
            before_rel = before_snapshot_by_mid[mid]
            after_rel = all_relations[idx_by_mid[mid]]
            acc = reply_log_acc[mid]
            merged_reason = "；".join(dict.fromkeys(acc["reasons"]))[:140]
            decisions.append(
                {
                    "messageId": mid,
                    "beforeRelationType": before_rel.relation_type.value,
                    "afterRelationType": after_rel.relation_type.value,
                    "beforeThreadIds": list(before_rel.thread_ids),
                    "addedThreadIds": list(acc["addedThreadIds"]),
                    "closedThreadIds": list(acc["closedThreadIds"]),
                    "afterThreadIds": list(after_rel.thread_ids),
                    "afterParentMessageId": after_rel.parent_message_id,
                    "candidateCount": acc["candidateCount"],
                    "reason": merged_reason,
                    "applied": True,
                }
            )

        target_ids = list(ordered_updated_mids)
        reconciled_count = len(updated_by_mid)

        # 若新补漏救回了会话，顺手局部补跑一次裸“稍等”首响回填
        if ack_backfiller is not None and updated_by_mid:
            reflected_batch = list(updated_by_mid.values())
            ack_backfiller.backfill_batch(
                platform_key=platform_key,
                group_id=group_id,
                batch_relations=reflected_batch,
                all_relations=all_relations,
                rolling_overlap=[],
                sessions_by_thread=sessions_by_thread,
                relation_repository=relation_repository if write else None,
                write=write,
            )

        elapsed_ms = int((time.perf_counter() - started_perf) * 1000)
        finished_at_str = now_local_str()
        llm_meta: Dict[str, Any] = {
            "model": self.model,
            "callCount": call_count,
            "errorCount": error_count,
            "latencyMs": elapsed_ms,
            "startedAt": started_at_str,
            "finishedAt": finished_at_str,
            "usage": {
                "promptTokens": prompt_tokens,
                "completionTokens": completion_tokens,
                "totalTokens": total_tokens,
            },
        }

        if call_count > 0:
            logger.info(
                "Stage-1b 日终反思完成 悬空root=%d->%d 批次数=%d 补漏回复=%d(新增关联=%d) 调用=%d 失败=%d Token=%s 耗时=%dms",
                orphan_initial_count,
                len(orphan_pool),
                total_batches,
                reconciled_count,
                added_links_count,
                call_count,
                error_count,
                f"{total_tokens:,}",
                elapsed_ms,
            )

        return ReflectRunOutcome(
            updated_relations=list(updated_by_mid.values()),
            touched_sessions=list(touched_sessions_by_tid.values()),
            decisions=decisions,
            target_ids=target_ids,
            reconciled_count=reconciled_count,
            added_links_count=added_links_count,
            orphan_pool_initial=orphan_initial_count,
            orphan_pool_remaining=len(orphan_pool),
            llm_meta=llm_meta,
        )

    def _call_llm(
        self, payload: Dict[str, Any]
    ) -> Tuple[LeftToRightReflectResult, Any]:
        req_kwargs: Dict[str, Any] = {
            "model": self.model,
            "response_model": LeftToRightReflectResult,
            "max_retries": 1,
            "messages": [
                {"role": "system", "content": self._system_prompt},
                {"role": "user", "content": json.dumps(payload, ensure_ascii=False)},
            ],
            "max_tokens": self.max_tokens,
        }
        temp = _resolve_reflect_temperature(self.model, self.temperature)
        if temp is not None:
            req_kwargs["temperature"] = temp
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

    def _build_orphan_batches(
        self,
        *,
        orphan_pool: Mapping[int, Dict[str, Any]],
        candidate_replies: Sequence[MessageRelation],
    ) -> List[List[Dict[str, Any]]]:
        """按时间顺序筛选有候选回复的悬空 root，并按时间间隙与批大小上限自然切批。"""
        ordered_orphans = sorted(
            orphan_pool.values(),
            key=lambda item: (item["sendTimeMil"], item["threadId"]),
        )
        eligible: List[Dict[str, Any]] = []
        for entry in ordered_orphans:
            root_mil = entry["sendTimeMil"]
            tid = entry["threadId"]
            has_candidate = any(
                root_mil < r.send_time_mil <= root_mil + self.lookback_ms
                and tid not in r.thread_ids
                for r in candidate_replies
            )
            if has_candidate:
                eligible.append(entry)

        if not eligible:
            return []

        batches: List[List[Dict[str, Any]]] = []
        cur_batch: List[Dict[str, Any]] = []
        for entry in eligible:
            if cur_batch:
                gap_exceeded = (
                    self.batch_gap_ms > 0
                    and (entry["sendTimeMil"] - cur_batch[-1]["sendTimeMil"])
                    > self.batch_gap_ms
                )
                size_reached = len(cur_batch) >= self.max_roots_per_batch
                if gap_exceeded or size_reached:
                    batches.append(cur_batch)
                    cur_batch = []
            cur_batch.append(entry)
        if cur_batch:
            batches.append(cur_batch)
        return batches

    @staticmethod
    def _build_orphan_pool(
        *,
        all_relations: Sequence[MessageRelation],
        sessions_by_thread: Mapping[int, ActiveSession],
    ) -> Dict[int, Dict[str, Any]]:
        """纯内存构建未闭环 root 池（合并当天 all_relations 与跨天 sessions_by_thread）。"""
        by_tid: Dict[int, List[MessageRelation]] = {}
        for rel in all_relations:
            for tid in rel.thread_ids:
                by_tid.setdefault(tid, []).append(rel)

        orphan_pool: Dict[int, Dict[str, Any]] = {}
        seen_tids = set()

        # 来源 A：当天 all_relations 中的全部 root（含门店发起 + 客服主动发起）
        for rel in all_relations:
            if rel.relation_type != RelationType.ROOT:
                continue
            tid = rel.message_id
            seen_tids.add(tid)
            sess = sessions_by_thread.get(tid)
            thread_msgs = by_tid.get(tid, [rel])
            is_staff_root = bool(rel.user_name.strip())

            if is_staff_root:
                if sess is not None and sess.status == SessionStatus.RESOLVED:
                    continue
            else:
                if sess is not None and sess.status == SessionStatus.RESOLVED:
                    continue
                has_substantive_staff = any(
                    m.message_id != tid
                    and bool(m.user_name.strip())
                    and not is_short_ack_content(m.content)
                    for m in thread_msgs
                )
                ordered_thread = sorted(
                    thread_msgs, key=lambda m: (m.send_time_mil, m.message_id)
                )
                last_non_img = next(
                    (m for m in reversed(ordered_thread) if not _is_image_relation(m)),
                    ordered_thread[-1],
                )
                waiting_after_store_reply = (
                    last_non_img.message_id != tid
                    and not bool(last_non_img.user_name.strip())
                )
                if has_substantive_staff and not waiting_after_store_reply:
                    continue

            followups = [
                f"{m.user_name or 'store'}: {(m.content or '').strip()[:80]}"
                for m in thread_msgs
                if m.message_id != tid and not _is_image_relation(m)
            ][-3:]
            mentions = _extract_raw_mentions(rel.content)
            orphan_pool[tid] = {
                "threadId": tid,
                "sendTime": _format_short_time(rel.send_time),
                "sendTimeMil": rel.send_time_mil,
                "initiatorRole": "staff" if is_staff_root else "store",
                "initiator": rel.user_name if is_staff_root else rel.third_user_id[-8:],
                "mentionedNames": mentions,
                "rootPreview": (rel.content or "").strip()[:140],
                "followups": followups,
            }

        # 来源 B：sessions_by_thread 中前一天继承进来的跨天未结会话
        for tid, sess in sessions_by_thread.items():
            if tid in seen_tids:
                continue
            if sess.status not in (SessionStatus.OPEN, SessionStatus.IN_PROGRESS):
                continue
            thread_msgs = by_tid.get(tid, [])
            is_staff_root = (sess.initiator_role or "").lower() == "staff"
            if not is_staff_root:
                has_substantive_staff = any(
                    m.message_id != tid
                    and bool(m.user_name.strip())
                    and not is_short_ack_content(m.content)
                    for m in thread_msgs
                )
                if has_substantive_staff:
                    continue
            followups = [
                f"{m.user_name or 'store'}: {(m.content or '').strip()[:80]}"
                for m in thread_msgs
                if m.message_id != tid and not _is_image_relation(m)
            ][-3:]
            orphan_pool[tid] = {
                "threadId": tid,
                "sendTime": _format_short_time(sess.create_time or ""),
                "sendTimeMil": sess.opened_at_mil,
                "initiatorRole": "staff" if is_staff_root else "store",
                "initiator": sess.initiator_name or sess.initiator_id[-8:],
                "mentionedNames": list(sess.mentioned_names),
                "rootPreview": (sess.root_preview or sess.topic_summary or "")[:140],
                "followups": followups,
            }

        return orphan_pool

    @staticmethod
    def _select_candidate_replies(
        all_relations: Sequence[MessageRelation],
    ) -> List[MessageRelation]:
        """纯结构筛选 3 类候选封口回复（零业务关键词硬编码，严格保留 is_staff）：
        1) 客服多 @ (>=2) 实质回复（含带 ------ 引用）；
        2) 客服无引用单 @ (==1) 实质回复；
        3) 仍为 unresolved 的实质回复（不区分客服/门店，双向闭合）。
        明确排除：root、纯图片、裸短确认、以及纯 1 对 1 引用（带 ------ 且 <=1 @）。
        """
        candidates: List[MessageRelation] = []
        ordered = sorted(
            all_relations, key=lambda r: (r.send_time_mil, r.message_id)
        )
        for rel in ordered:
            if rel.relation_type == RelationType.ROOT:
                continue
            if _is_image_relation(rel):
                continue
            if is_bare_compensation_ack(rel.content) or is_short_ack_content(
                rel.content
            ):
                continue

            is_staff = bool(rel.user_name.strip())
            has_quote = _has_quote_header(rel.content)
            raw_at_cnt = _count_raw_mentions(rel.content)

            hit_staff_multi_at = is_staff and raw_at_cnt >= 2
            hit_staff_unquoted_single_at = (
                is_staff and (not has_quote) and raw_at_cnt == 1
            )
            hit_unresolved = rel.relation_type == RelationType.UNRESOLVED

            if hit_staff_multi_at or hit_staff_unquoted_single_at or hit_unresolved:
                candidates.append(rel)
        return candidates

    @staticmethod
    def _build_batch_payload(
        *,
        batch_roots: Sequence[Dict[str, Any]],
        batch_replies: Sequence[MessageRelation],
        all_relations: Sequence[MessageRelation],
        idx_by_mid: Mapping[int, int],
        sessions_by_thread: Mapping[int, ActiveSession],
    ) -> Dict[str, Any]:
        compact_roots = [
            {
                "threadId": item["threadId"],
                "sendTime": item["sendTime"],
                "initiatorRole": item["initiatorRole"],
                "initiator": item["initiator"],
                **({"mentionedNames": item["mentionedNames"]} if item["mentionedNames"] else {}),
                "content": item["rootPreview"],
                **({"followups": item["followups"]} if item["followups"] else {}),
            }
            for item in batch_roots
        ]

        compact_replies: List[Dict[str, Any]] = []
        for rel in batch_replies:
            is_staff = bool(rel.user_name.strip())
            already_matched: List[Dict[str, Any]] = []
            for tid in rel.thread_ids:
                preview = ""
                matched_time = ""
                if tid in idx_by_mid:
                    ref_rel = all_relations[idx_by_mid[tid]]
                    preview = (ref_rel.content or "").strip()[:80]
                    matched_time = _format_short_time(ref_rel.send_time)
                elif tid in sessions_by_thread:
                    ref_sess = sessions_by_thread[tid]
                    preview = (ref_sess.root_preview or "")[:80]
                    matched_time = _format_short_time(ref_sess.create_time or "")
                already_matched.append(
                    {
                        "threadId": tid,
                        **({"sendTime": matched_time} if matched_time else {}),
                        "summary": preview,
                    }
                )

            mentions = _extract_raw_mentions(rel.content)
            compact_replies.append(
                {
                    "messageId": rel.message_id,
                    "sendTime": _format_short_time(rel.send_time),
                    "senderRole": "staff" if is_staff else "store",
                    "sender": rel.user_name if is_staff else rel.third_user_id[-8:],
                    "relationType": rel.relation_type.value,
                    **({"mentions": mentions} if mentions else {}),
                    **(
                        {"alreadyMatchedThreads": already_matched}
                        if already_matched
                        else {}
                    ),
                    "content": (rel.content or "").strip()[:260],
                }
            )

        return {
            "orphanRoots": compact_roots,
            "candidateReplies": compact_replies,
        }

    @staticmethod
    def _touch_session(
        *,
        sess: ActiveSession,
        rel: MessageRelation,
        closed: bool,
    ) -> None:
        if rel.send_time_mil >= sess.last_active_at_mil:
            sess.last_message_id = rel.message_id
            sess.last_message_preview = (rel.content or "").strip()[:100]
            sess.last_active_at_mil = rel.send_time_mil
        sess.message_count = max(1, sess.message_count) + 1
        participant = rel.user_name or rel.third_user_id
        if participant and participant not in sess.participants:
            sess.participants.append(participant)
        if closed:
            sess.status = SessionStatus.RESOLVED
            sess.resolved_at_mil = rel.send_time_mil
        elif sess.status == SessionStatus.OPEN:
            sess.status = SessionStatus.IN_PROGRESS
        sess.updated_at = now_local_str()


__all__ = [
    "DEFAULT_REFLECT_BATCH_GAP_MS",
    "DEFAULT_REFLECT_LOOKBACK_MS",
    "DEFAULT_REFLECT_MAX_ROOTS_PER_BATCH",
    "LeftToRightReflectResult",
    "OrphanRootMatch",
    "PostRunReflector",
    "ReflectRunOutcome",
]
