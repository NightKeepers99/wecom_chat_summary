"""Step 7: 活跃会话池状态演化、冷却复活与批前懒清理 TTL（支持内存模拟与落库同步）。"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Set

from wecom_relation.domain.models import (
    ActiveSession,
    MessageRelation,
    NormalizedMessage,
    SessionStatus,
    now_local_str,
)
from wecom_relation.domain.schemas import MessageDecision
from wecom_relation.infrastructure.session_repository import (
    DEFAULT_COOLING_WINDOW_MS,
    DEFAULT_SESSION_MAX_LIFETIME_MS,
    DEFAULT_SESSION_TTL_MS,
)


logger = logging.getLogger(__name__)


class SessionStateUpdater:
    """维护 ActiveSession 的状态机流转：
    - OPEN -> IN_PROGRESS -> RESOLVED（10 分钟冷却期）
    - 冷却期内收到 closeSignal == "NONE" 的非客套追问自动复活回 IN_PROGRESS
    - rootPreview 创建后不可变，防止摘要漂移
    - 批前懒清理将超 TTL 的 OPEN/IN_PROGRESS 会话置为 STALE
    """

    def __init__(
        self,
        ttl_ms: int = DEFAULT_SESSION_TTL_MS,
        cooling_ms: int = DEFAULT_COOLING_WINDOW_MS,
        max_lifetime_ms: Optional[int] = DEFAULT_SESSION_MAX_LIFETIME_MS,
    ):
        self.ttl_ms = ttl_ms
        self.cooling_ms = cooling_ms
        self.max_lifetime_ms = max_lifetime_ms

    def lazy_expire_in_memory(
        self,
        sessions_by_thread: Dict[int, ActiveSession],
        batch_start_mil: int,
        now_iso: Optional[str] = None,
    ) -> int:
        """内存模式批前懒清理：将超过空闲 TTL 或最大寿命上限的 OPEN/IN_PROGRESS 会话置为 STALE。"""
        cutoff = batch_start_mil - self.ttl_ms
        lifetime_cutoff = (
            batch_start_mil - self.max_lifetime_ms
            if (self.max_lifetime_ms is not None and self.max_lifetime_ms > 0)
            else None
        )
        timestamp = now_iso or now_local_str()
        expired_count = 0
        for session in sessions_by_thread.values():
            if session.status in (SessionStatus.OPEN, SessionStatus.IN_PROGRESS) and (
                session.last_active_at_mil < cutoff
                or (lifetime_cutoff is not None and session.opened_at_mil < lifetime_cutoff)
            ):
                session.status = SessionStatus.STALE
                session.updated_at = timestamp
                expired_count += 1
        return expired_count

    def filter_hot_sessions(
        self,
        sessions_by_thread: Dict[int, ActiveSession],
        batch_start_mil: int,
    ) -> List[ActiveSession]:
        """从内存会话池筛选处于热池（OPEN/IN_PROGRESS 未超 TTL 且未超寿命上限，或 RESOLVED 处于冷却期）的会话。"""
        ttl_cutoff = batch_start_mil - self.ttl_ms
        cooling_cutoff = batch_start_mil - self.cooling_ms
        lifetime_cutoff = (
            batch_start_mil - self.max_lifetime_ms
            if (self.max_lifetime_ms is not None and self.max_lifetime_ms > 0)
            else None
        )
        hot: List[ActiveSession] = []
        for session in sessions_by_thread.values():
            if session.opened_at_mil > batch_start_mil:
                continue
            if (
                session.status in (SessionStatus.OPEN, SessionStatus.IN_PROGRESS)
                and session.last_active_at_mil >= ttl_cutoff
                and (lifetime_cutoff is None or session.opened_at_mil >= lifetime_cutoff)
            ):
                hot.append(session)
            elif (
                session.status == SessionStatus.RESOLVED
                and session.resolved_at_mil is not None
                and session.resolved_at_mil >= cooling_cutoff
            ):
                hot.append(session)
        return hot

    def apply_batch(
        self,
        sessions_by_thread: Dict[int, ActiveSession],
        batch_messages: Sequence[NormalizedMessage],
        decisions: Sequence[MessageDecision],
        relations: Sequence[MessageRelation],
        now_iso: Optional[str] = None,
        session_repository: Optional[Any] = None,
        extra_closures: Optional[Mapping[int, int]] = None,
        allowed_hot_thread_ids: Optional[Set[int]] = None,
    ) -> List[ActiveSession]:
        """按本批决策与关系结果演化活跃会话池，返回本批新增或变更的会话列表。"""
        timestamp = now_iso or now_local_str()
        decision_map = {dec.messageId: dec for dec in decisions}
        relation_map = {rel.message_id: rel for rel in relations}
        touched_threads: Dict[int, ActiveSession] = {}
        created_count = 0
        updated_count = 0
        resolved_count = 0
        revived_count = 0

        for msg in batch_messages:
            record = msg.record
            mid = record.message_id
            dec = decision_map[mid]
            rel = relation_map[mid]

            if dec.action == "UNRESOLVED" or len(rel.thread_ids) != 1:
                continue
            tid = rel.thread_ids[0]

            if dec.action == "NEW":
                is_closed = dec.closeSignal != "NONE"
                root_preview = msg.normalized_content[:100]
                topic_summary = (
                    dec.summaryUpdate.strip()
                    if dec.summaryUpdate and dec.summaryUpdate.strip()
                    else msg.normalized_content[:60]
                )
                session = ActiveSession(
                    platform_key=record.platform_key,
                    group_id=record.group_id,
                    thread_id=tid,
                    status=SessionStatus.RESOLVED if is_closed else SessionStatus.OPEN,
                    initiator_id=record.sender_id,
                    initiator_role=msg.sender_role,
                    initiator_name=msg.sender_name,
                    participants=[record.sender_id],
                    mentioned_names=list(msg.mentions),
                    root_preview=root_preview,
                    topic_summary=topic_summary,
                    root_message_id=mid,
                    last_message_id=mid,
                    last_message_preview=msg.normalized_content[:80],
                    message_count=1,
                    opened_at_mil=record.send_time_mil,
                    last_active_at_mil=record.send_time_mil,
                    resolved_at_mil=record.send_time_mil if is_closed else None,
                    create_time=record.create_time,
                    date=record.create_time[:10] if len(record.create_time) >= 10 else "",
                    updated_at=timestamp,
                )
                sessions_by_thread[tid] = session
                touched_threads[tid] = session
                created_count += 1
                if is_closed:
                    resolved_count += 1
                continue

            # ATTACH
            session = sessions_by_thread.get(tid)
            if session is None and session_repository is not None:
                fetched = session_repository.find_sessions_by_thread_ids(
                    platform_key=record.platform_key,
                    group_id=record.group_id,
                    thread_ids=[tid],
                )
                if fetched:
                    session = fetched[0]
                    sessions_by_thread[tid] = session
            if session is None:
                logger.warning(
                    "挂载到不在活跃池中的线程，跳过状态更新 threadId=%d messageId=%d",
                    tid,
                    mid,
                )
                continue

            if record.sender_id not in session.participants:
                session.participants.append(record.sender_id)
            for mention in msg.mentions:
                if mention not in session.mentioned_names:
                    session.mentioned_names.append(mention)

            session.last_message_id = mid
            session.last_message_preview = msg.normalized_content[:80]
            session.message_count += 1
            if record.send_time_mil > session.last_active_at_mil:
                session.last_active_at_mil = record.send_time_mil
            if dec.summaryUpdate and dec.summaryUpdate.strip():
                session.topic_summary = dec.summaryUpdate.strip()
            # root_preview 永久只读，绝不覆盖

            if dec.closeSignal != "NONE":
                session.status = SessionStatus.RESOLVED
                session.resolved_at_mil = record.send_time_mil
                resolved_count += 1
            else:
                if session.status in (SessionStatus.RESOLVED, SessionStatus.STALE):
                    # 冷却期或冷池捞回的会话收到非客套追问，自动复活回 IN_PROGRESS
                    old_status = session.status.value
                    session.status = SessionStatus.IN_PROGRESS
                    session.resolved_at_mil = None
                    revived_count += 1
                    logger.info(
                        "会话复活(%s->IN_PROGRESS) threadId=%d 触发消息=%d",
                        old_status,
                        session.thread_id,
                        mid,
                    )
                elif session.status == SessionStatus.OPEN:
                    session.status = SessionStatus.IN_PROGRESS

            session.updated_at = timestamp
            touched_threads[tid] = session
            updated_count += 1

        batch_closed_count = 0
        if extra_closures:
            for tid, trigger_mil in extra_closures.items():
                if (
                    allowed_hot_thread_ids is not None
                    and tid not in allowed_hot_thread_ids
                    and tid not in touched_threads
                ):
                    continue
                target = sessions_by_thread.get(tid)
                if target is None:
                    continue
                if target.status not in (SessionStatus.OPEN, SessionStatus.IN_PROGRESS):
                    continue
                if target.opened_at_mil > trigger_mil:
                    continue
                target.status = SessionStatus.RESOLVED
                target.resolved_at_mil = trigger_mil
                target.updated_at = timestamp
                touched_threads[tid] = target
                batch_closed_count += 1

        logger.info(
            "活跃池演化 新建=%d 更新=%d 完结=%d 批量关单=%d 复活=%d 当前池总数=%d",
            created_count,
            updated_count,
            resolved_count,
            batch_closed_count,
            revived_count,
            len(sessions_by_thread),
        )
        return list(touched_threads.values())


__all__ = ["SessionStateUpdater"]
