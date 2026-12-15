"""Stage-1 群聊会话解缠核心领域模型定义。"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from enum import Enum
from typing import Any, Dict, List, Mapping, Optional, Tuple


_LOCAL_TZ = timezone(timedelta(hours=8))


def now_local_str() -> str:
    """返回东八区当前时间字符串（YYYY-MM-DD HH:MM:SS），与 createTime / sendTime 格式一致。"""
    return datetime.now(_LOCAL_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _derive_date_str(create_time: str, ts_mil: int = 0) -> str:
    text = str(create_time or "").strip()
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    if ts_mil > 0:
        return datetime.fromtimestamp(ts_mil / 1000.0, tz=_LOCAL_TZ).strftime("%Y-%m-%d")
    return ""


class RelationType(str, Enum):
    ROOT = "root"
    REPLY = "reply"
    SUPPLEMENT = "supplement"
    RELATED = "related"
    UNRESOLVED = "unresolved"


class SessionStatus(str, Enum):
    OPEN = "OPEN"
    IN_PROGRESS = "IN_PROGRESS"
    RESOLVED = "RESOLVED"
    STALE = "STALE"


@dataclass(frozen=True)
class MessageRecord:
    """只读原始消息记录（来自 MongoDB message 集合）。"""

    message_id: int
    platform_key: str
    group_id: str
    sender_id: str
    content: str
    message_type: int
    create_time: str
    send_time: str
    send_time_mil: int
    session_id: Optional[int] = None
    msg_id: str = ""

    @classmethod
    def from_mongo(cls, document: Mapping[str, Any]) -> "MessageRecord":
        raw_session_id = document.get("sessionId")
        raw_msg_id = document.get("msgId")
        return cls(
            message_id=int(document["id"]),
            platform_key=str(document["platformKey"]),
            group_id=str(document["groupId"]),
            sender_id=str(document["thirdUserId"]),
            content=str(document["content"]),
            message_type=int(document["type"]),
            create_time=str(document["createTime"]),
            send_time=str(document["sendTime"]),
            send_time_mil=int(document["sendTimeMil"]),
            session_id=int(raw_session_id) if raw_session_id is not None else None,
            msg_id=str(raw_msg_id) if raw_msg_id is not None else "",
        )


@dataclass(frozen=True)
class NormalizedMessage:
    """极简结构化预处理后的消息（无语义分类、无内容阉割）。"""

    record: MessageRecord
    sender_role: str
    sender_name: str
    sender_label: str
    msg_type_label: str
    normalized_content: str
    mentions: Tuple[str, ...] = ()
    send_time_hms: str = ""


@dataclass
class ActiveSession:
    """持久化活跃会话池文档（MongoDB active_sessions 集合）。"""

    platform_key: str
    group_id: str
    thread_id: int
    status: SessionStatus
    initiator_id: str
    initiator_role: str
    initiator_name: str
    participants: List[str] = field(default_factory=list)
    mentioned_names: List[str] = field(default_factory=list)
    root_preview: str = ""
    topic_summary: str = ""
    root_message_id: int = 0
    last_message_id: int = 0
    last_message_preview: str = ""
    message_count: int = 1
    opened_at_mil: int = 0
    last_active_at_mil: int = 0
    resolved_at_mil: Optional[int] = None
    create_time: str = ""
    date: str = ""
    updated_at: str = ""
    summary_embedding: Optional[List[float]] = None

    def to_mongo(self) -> Dict[str, Any]:
        date_val = self.date or _derive_date_str(self.create_time, self.opened_at_mil)
        doc: Dict[str, Any] = {
            "platformKey": self.platform_key,
            "groupId": self.group_id,
            "threadId": self.thread_id,
            "status": self.status.value,
            "initiatorId": self.initiator_id,
            "initiatorRole": self.initiator_role,
            "initiatorName": self.initiator_name,
            "participants": list(self.participants),
            "mentionedNames": list(self.mentioned_names),
            "rootPreview": self.root_preview,
            "topicSummary": self.topic_summary,
            "rootMessageId": self.root_message_id,
            "lastMessageId": self.last_message_id,
            "lastMessagePreview": self.last_message_preview,
            "messageCount": self.message_count,
            "openedAtMil": self.opened_at_mil,
            "lastActiveAtMil": self.last_active_at_mil,
            "resolvedAtMil": self.resolved_at_mil,
            "createTime": self.create_time,
            "date": date_val,
            "updateTime": self.updated_at or now_local_str(),
        }
        if self.summary_embedding is not None:
            doc["summaryEmbedding"] = list(self.summary_embedding)
        return doc

    @classmethod
    def from_mongo(cls, document: Mapping[str, Any]) -> "ActiveSession":
        resolved_raw = document.get("resolvedAtMil")
        create_time = str(document.get("createTime") or "")
        opened_at_mil = int(document["openedAtMil"])
        return cls(
            platform_key=str(document["platformKey"]),
            group_id=str(document["groupId"]),
            thread_id=int(document["threadId"]),
            status=SessionStatus(str(document["status"])),
            initiator_id=str(document["initiatorId"]),
            initiator_role=str(document["initiatorRole"]),
            initiator_name=str(document.get("initiatorName") or ""),
            participants=[str(x) for x in document.get("participants", [])],
            mentioned_names=[str(x) for x in document.get("mentionedNames", [])],
            root_preview=str(document.get("rootPreview") or ""),
            topic_summary=str(document.get("topicSummary") or ""),
            root_message_id=int(document["rootMessageId"]),
            last_message_id=int(document["lastMessageId"]),
            last_message_preview=str(document.get("lastMessagePreview") or ""),
            message_count=int(document.get("messageCount", 1)),
            opened_at_mil=opened_at_mil,
            last_active_at_mil=int(document["lastActiveAtMil"]),
            resolved_at_mil=int(resolved_raw) if resolved_raw is not None else None,
            create_time=create_time,
            date=str(document.get("date") or _derive_date_str(create_time, opened_at_mil)),
            updated_at=str(document.get("updateTime") or ""),
            summary_embedding=document.get("summaryEmbedding"),
        )


@dataclass(frozen=True)
class RelationCursor:
    """持久化水位游标文档（MongoDB relation_cursors 集合）。"""

    platform_key: str
    group_id: str
    last_processed_send_time_mil: int
    last_processed_message_id: int
    updated_at: str = ""
    create_time: str = ""
    date: str = ""

    def to_mongo(self) -> Dict[str, Any]:
        date_val = self.date or _derive_date_str(
            self.create_time, self.last_processed_send_time_mil
        )
        return {
            "platformKey": self.platform_key,
            "groupId": self.group_id,
            "lastProcessedSendTimeMil": self.last_processed_send_time_mil,
            "lastProcessedMessageId": self.last_processed_message_id,
            "createTime": self.create_time,
            "date": date_val,
            "updateTime": self.updated_at or now_local_str(),
        }

    @classmethod
    def from_mongo(cls, document: Mapping[str, Any]) -> "RelationCursor":
        create_time = str(document.get("createTime") or "")
        send_mil = int(document["lastProcessedSendTimeMil"])
        return cls(
            platform_key=str(document["platformKey"]),
            group_id=str(document["groupId"]),
            last_processed_send_time_mil=send_mil,
            last_processed_message_id=int(document["lastProcessedMessageId"]),
            updated_at=str(document.get("updateTime") or ""),
            create_time=create_time,
            date=str(document.get("date") or _derive_date_str(create_time, send_mil)),
        )


@dataclass(frozen=True)
class MessageRelation:
    """与原始消息一一对应的幂等关系输出（MongoDB messagerelation 集合）。"""

    platform_key: str
    group_id: str
    message_id: int
    thread_ids: Tuple[int, ...]
    parent_message_id: Optional[int]
    relation_type: RelationType
    session_id: Optional[int] = None
    third_user_id: str = ""
    user_name: str = ""
    message_type: int = 1
    content: str = ""
    create_time: str = ""
    send_time: str = ""
    send_time_mil: int = 0

    @property
    def primary_thread_id(self) -> Optional[int]:
        """单归属/主会话 ID；未决消息（thread_ids 为空）返回 None。"""
        return self.thread_ids[0] if self.thread_ids else None

    @classmethod
    def from_mongo(cls, document: Mapping[str, Any]) -> "MessageRelation":
        raw_parent = document.get("parentMessageId")
        raw_session = document.get("sessionId")
        rel_type = RelationType(str(document["relationType"]))
        raw_tids = document.get("threadIds")
        if isinstance(raw_tids, (list, tuple)):
            thread_ids = tuple(int(x) for x in raw_tids if x is not None)
        elif document.get("threadId") is not None and rel_type != RelationType.UNRESOLVED:
            thread_ids = (int(document["threadId"]),)
        else:
            thread_ids = ()
        return cls(
            platform_key=str(document["platformKey"]),
            group_id=str(document["groupId"]),
            message_id=int(document["messageId"]),
            thread_ids=thread_ids,
            parent_message_id=int(raw_parent) if raw_parent is not None else None,
            relation_type=rel_type,
            session_id=int(raw_session) if raw_session is not None else None,
            third_user_id=str(document.get("thirdUserId") or ""),
            user_name=str(document.get("userName") or ""),
            message_type=int(document.get("type", 1)),
            content=str(document.get("content") or ""),
            create_time=str(document.get("createTime") or ""),
            send_time=str(document.get("sendTime") or ""),
            send_time_mil=int(document.get("sendTimeMil", 0)),
        )


__all__ = [
    "ActiveSession",
    "MessageRecord",
    "MessageRelation",
    "NormalizedMessage",
    "RelationCursor",
    "RelationType",
    "SessionStatus",
    "now_local_str",
]
