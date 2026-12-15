"""Stage 2 任务生成所需的领域模型。"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class RelationMessage:
    """精确映射 messagerelation 集合的只读字段（threadIds 支持 1 对多归属）。"""

    platform_key: str
    group_id: str
    message_id: int
    thread_ids: Tuple[int, ...]
    parent_message_id: Optional[int]
    relation_type: str
    session_id: Optional[int]
    third_user_id: str
    user_name: str
    message_type: int
    content: str
    create_time: str
    send_time: str
    send_time_mil: int

    @property
    def is_staff(self) -> bool:
        return bool(self.user_name.strip())

    @property
    def primary_thread_id(self) -> Optional[int]:
        return self.thread_ids[0] if self.thread_ids else None

    @classmethod
    def from_document(cls, doc: Dict[str, Any]) -> "RelationMessage":
        raw_session = doc.get("sessionId")
        session_id = int(raw_session) if raw_session is not None and raw_session != "" else None
        raw_parent = doc.get("parentMessageId")
        parent_id = int(raw_parent) if raw_parent is not None else None
        rel_type = str(doc.get("relationType", ""))
        raw_tids = doc.get("threadIds")
        if isinstance(raw_tids, (list, tuple)):
            thread_ids = tuple(int(x) for x in raw_tids if x is not None)
        elif doc.get("threadId") is not None and rel_type != "unresolved":
            thread_ids = (int(doc["threadId"]),)
        else:
            thread_ids = ()
        return cls(
            platform_key=str(doc.get("platformKey", "")),
            group_id=str(doc.get("groupId", "")),
            message_id=int(doc["messageId"]),
            thread_ids=thread_ids,
            parent_message_id=parent_id,
            relation_type=rel_type,
            session_id=session_id,
            third_user_id=str(doc.get("thirdUserId", "")),
            user_name=str(doc.get("userName", "") or ""),
            message_type=int(doc.get("type", 1)),
            content=str(doc.get("content", "") or ""),
            create_time=str(doc.get("createTime", "")),
            send_time=str(doc.get("sendTime", "")),
            send_time_mil=int(doc.get("sendTimeMil", 0)),
        )


@dataclass(frozen=True)
class ThreadBundle:
    """单个有效 threadId 经过确定性聚合后的上下文快照。"""

    platform_key: str
    group_id: str
    thread_id: int
    root_message: RelationMessage
    messages: Tuple[RelationMessage, ...]
    message_ids: Tuple[int, ...]
    session_ids: Tuple[int, ...]
    task_occur_time: str
    task_content: str
    handler: str
    agent_response_time: str
    compensated_ack_message: Optional[RelationMessage] = None
    followup_staff_messages: Tuple[RelationMessage, ...] = ()
    is_chitchat_prefiltered: bool = False
    prefilter_reason: str = ""


@dataclass(frozen=True)
class TaskRecord:
    """精确映射 messagetask 集合的 24 个可写字段（_id 由 MongoDB 自动生成）。"""

    id: int
    platform_key: str
    group_id: str
    message_ids: List[int]
    session_ids: List[int]
    session_group_ids: List[int]
    task_occur_time: str
    agent_response_time: str
    task_complete_time: str
    handler: str
    operator: str
    task_content: str
    task_status: int
    task_type: str
    task_info_json: str
    task_info_collected: bool
    create_date: str
    create_time: str
    update_date: str
    update_time: str
    from_type: str = ""
    project_name: str = ""
    brand_name: str = ""
    base_info_collected: bool = False
    debug_meta: Dict[str, Any] = field(default_factory=dict, repr=False, compare=False)
