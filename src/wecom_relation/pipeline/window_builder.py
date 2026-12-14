"""Step 4: 滑窗上下文结构化组装与合法锚点白名单构建。"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Literal, Optional, Sequence, Set, Tuple

from wecom_relation.domain.models import (
    ActiveSession,
    MessageRelation,
    NormalizedMessage,
    RelationType,
    SessionStatus,
)
from wecom_relation.domain.schemas import (
    ActiveSessionItem,
    BatchMessageItem,
    OverlapMessageItem,
    WindowInputPayload,
)
from wecom_relation.pipeline.preprocessor import MessagePreprocessor, SenderAliasRegistry


@dataclass(frozen=True)
class BuiltWindowContext:
    """组装完成的滑窗上下文及配套拓扑校验元数据。"""

    payload: WindowInputPayload
    batch_ids: List[int]
    valid_anchor_ids: Set[int]
    order_index: Dict[int, int]
    known_threads: Dict[int, int]
    known_send_times: Dict[int, Tuple[int, int]]


class WindowContextBuilder:
    """将活跃会话池、Overlap 只读前文与本批消息组装为强类型 WindowInputPayload。"""

    def __init__(self, alias_registry: SenderAliasRegistry):
        self.alias_registry = alias_registry

    @staticmethod
    def _session_status_label(
        status: SessionStatus,
        is_cold_recalled: bool = False,
    ) -> Literal["OPEN", "IN_PROGRESS", "RESOLVED_COOLING", "COLD_RECALLED"]:
        if is_cold_recalled:
            return "COLD_RECALLED"
        if status == SessionStatus.OPEN:
            return "OPEN"
        if status == SessionStatus.IN_PROGRESS:
            return "IN_PROGRESS"
        return "RESOLVED_COOLING"

    @staticmethod
    def _format_local_md_hm(ts_mil: int) -> str:
        tz = timezone(timedelta(hours=8))
        return datetime.fromtimestamp(ts_mil / 1000.0, tz=tz).strftime("%m-%d %H:%M")

    def build(
        self,
        active_sessions: Sequence[ActiveSession],
        overlap_relations: Sequence[MessageRelation],
        batch_messages: Sequence[NormalizedMessage],
        cold_recalled_thread_ids: Optional[Set[int]] = None,
    ) -> BuiltWindowContext:
        valid_anchor_ids: Set[int] = set()
        known_threads: Dict[int, int] = {}
        known_send_times: Dict[int, Tuple[int, int]] = {}
        recalled_ids = cold_recalled_thread_ids or set()
        batch_start_mil = (
            batch_messages[0].record.send_time_mil if batch_messages else None
        )

        session_items: List[ActiveSessionItem] = []
        for session in active_sessions:
            initiator_label = self.alias_registry.label_for(session.initiator_id)
            participant_labels = list(
                dict.fromkeys(
                    self.alias_registry.label_for(uid) for uid in session.participants
                )
            )
            idle_minutes = (
                max(0, int((batch_start_mil - session.last_active_at_mil) // 60_000))
                if batch_start_mil is not None
                else None
            )
            session_items.append(
                ActiveSessionItem(
                    threadId=session.thread_id,
                    status=self._session_status_label(
                        session.status,
                        is_cold_recalled=(session.thread_id in recalled_ids),
                    ),
                    initiator=initiator_label,
                    participants=participant_labels,
                    mentionedNames=list(session.mentioned_names),
                    rootMessageId=session.root_message_id,
                    rootPreview=session.root_preview,
                    lastMessageId=session.last_message_id,
                    lastMessagePreview=session.last_message_preview,
                    topicSummary=session.topic_summary or None,
                    lastActiveTime=self._format_local_md_hm(session.last_active_at_mil),
                    idleMinutes=idle_minutes,
                )
            )
            valid_anchor_ids.add(session.root_message_id)
            valid_anchor_ids.add(session.last_message_id)
            known_threads[session.root_message_id] = session.thread_id
            known_threads[session.last_message_id] = session.thread_id
            known_send_times[session.root_message_id] = (
                session.opened_at_mil,
                session.root_message_id,
            )
            known_send_times[session.last_message_id] = (
                session.last_active_at_mil,
                session.last_message_id,
            )

        overlap_items: List[OverlapMessageItem] = []
        for rel in overlap_relations:
            is_attachable = rel.relation_type != RelationType.UNRESOLVED
            content, msg_type = MessagePreprocessor.normalize_text(
                rel.content, rel.message_type
            )
            overlap_items.append(
                OverlapMessageItem(
                    messageId=rel.message_id,
                    sendTime=MessagePreprocessor.extract_hms(rel.send_time),
                    sender=self.alias_registry.label_for(rel.third_user_id),
                    msgType="image" if msg_type == "image" else "text",
                    content=content,
                    threadId=rel.thread_id if is_attachable else None,
                    attachable=is_attachable,
                )
            )
            if is_attachable:
                valid_anchor_ids.add(rel.message_id)
                known_threads[rel.message_id] = rel.thread_id
                known_send_times[rel.message_id] = (rel.send_time_mil, rel.message_id)

        batch_items: List[BatchMessageItem] = []
        batch_ids: List[int] = []
        order_index: Dict[int, int] = {}
        for idx, msg in enumerate(batch_messages):
            mid = msg.record.message_id
            batch_ids.append(mid)
            order_index[mid] = idx
            valid_anchor_ids.add(mid)
            batch_items.append(
                BatchMessageItem(
                    messageId=mid,
                    sendTime=msg.send_time_hms,
                    sender=msg.sender_label,
                    msgType="image" if msg.msg_type_label == "image" else "text",
                    content=msg.normalized_content,
                )
            )

        payload = WindowInputPayload(
            activeSessions=session_items,
            overlapMessages=overlap_items,
            batchMessages=batch_items,
        )
        return BuiltWindowContext(
            payload=payload,
            batch_ids=batch_ids,
            valid_anchor_ids=valid_anchor_ids,
            order_index=order_index,
            known_threads=known_threads,
            known_send_times=known_send_times,
        )


__all__ = ["BuiltWindowContext", "WindowContextBuilder"]
