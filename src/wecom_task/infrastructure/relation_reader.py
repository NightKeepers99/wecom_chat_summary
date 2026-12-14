"""messagerelation 的只读读取器（支持在线 MongoDB 与离线 JSONL 双模式）。"""

import json
import re
from typing import Iterable, List, Optional, Protocol, Sequence, Set, Tuple

from pymongo import ASCENDING

from wecom_task.domain.models import RelationMessage


SHORT_ACK_WORDS = {"稍等", "好的", "好", "收到", "嗯", "ok"}
COMPENSATION_ACK_WORDS = {"稍等", "收到", "好的"}
_MENTION_PREFIX_RE = re.compile(r"^(?:@[^\s@]{1,20}(?:\s+[^\s@]{1,20}){0,2}\s+)+")


def is_short_ack_content(content: str) -> bool:
    """判断消息正文是否为短确认（支持前导 @昵称，用于识别会话内已有短确认）。"""
    text = (content or "").strip()
    if not text or "\n" in text:
        return False
    stripped = _MENTION_PREFIX_RE.sub("", text).strip(" 。！!，,.")
    if stripped.casefold() in SHORT_ACK_WORDS:
        return True
    plain = text.strip(" 。！!，,.")
    return plain.casefold() in SHORT_ACK_WORDS


def is_bare_compensation_ack(content: str) -> bool:
    """判断消息是否为可用于跨线程补偿的裸短确认（不含 @ 提及，不含礼貌收尾词）。"""
    text = (content or "").strip()
    if not text or "\n" in text or "@" in text:
        return False
    plain = text.strip(" 。！!，,.")
    return plain.casefold() in COMPENSATION_ACK_WORDS


class RelationReader(Protocol):
    def find_root_thread_ids(
        self,
        platform_key: str,
        group_id: str,
        start_create_time: Optional[str] = None,
        end_create_time: Optional[str] = None,
    ) -> List[int]:
        ...

    def find_thread_messages(
        self,
        platform_key: str,
        group_id: str,
        thread_id: int,
    ) -> List[RelationMessage]:
        ...

    def find_unresolved_staff_acks(
        self,
        platform_key: str,
        group_id: str,
        staff_third_user_ids: Set[str],
        start_send_time_mil: int,
        end_send_time_mil: int,
    ) -> List[RelationMessage]:
        ...


class MongoRelationReader:
    """只读查询 MongoDB messagerelation 集合。"""

    def __init__(self, collection):
        self.collection = collection

    def find_root_thread_ids(
        self,
        platform_key: str,
        group_id: str,
        start_create_time: Optional[str] = None,
        end_create_time: Optional[str] = None,
    ) -> List[int]:
        query = {
            "platformKey": platform_key,
            "groupId": group_id,
            "relationType": "root",
        }
        if start_create_time or end_create_time:
            time_filter = {}
            if start_create_time:
                time_filter["$gte"] = start_create_time
            if end_create_time:
                time_filter["$lt"] = end_create_time
            query["createTime"] = time_filter

        cursor = self.collection.find(query, {"_id": 0, "threadId": 1}).sort(
            [("sendTimeMil", ASCENDING), ("messageId", ASCENDING)]
        )
        seen = set()
        result: List[int] = []
        for doc in cursor:
            tid = int(doc["threadId"])
            if tid not in seen:
                seen.add(tid)
                result.append(tid)
        return result

    def find_thread_messages(
        self,
        platform_key: str,
        group_id: str,
        thread_id: int,
    ) -> List[RelationMessage]:
        cursor = self.collection.find(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "threadId": thread_id,
            },
            {"_id": 0},
        ).sort([("sendTimeMil", ASCENDING), ("messageId", ASCENDING)])
        return [RelationMessage.from_document(doc) for doc in cursor]

    def find_unresolved_staff_acks(
        self,
        platform_key: str,
        group_id: str,
        staff_third_user_ids: Set[str],
        start_send_time_mil: int,
        end_send_time_mil: int,
    ) -> List[RelationMessage]:
        if not staff_third_user_ids or start_send_time_mil >= end_send_time_mil:
            return []
        cursor = self.collection.find(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "relationType": "unresolved",
                "thirdUserId": {"$in": sorted(staff_third_user_ids)},
                "userName": {"$ne": ""},
                "sendTimeMil": {
                    "$gt": start_send_time_mil,
                    "$lt": end_send_time_mil,
                },
            },
            {"_id": 0},
        ).sort([("sendTimeMil", ASCENDING), ("messageId", ASCENDING)])
        matches = [RelationMessage.from_document(doc) for doc in cursor]
        return [
            msg
            for msg in matches
            if msg.is_staff and is_bare_compensation_ack(msg.content)
        ]


class JsonlRelationReader:
    """从本地 messagerelation JSONL 离线读取，支持无数据库端到端验证与 A/B。"""

    def __init__(self, jsonl_path: Optional[str] = None, messages: Optional[Iterable[RelationMessage]] = None):
        if messages is not None:
            loaded = list(messages)
        elif jsonl_path is not None:
            loaded = self._load_jsonl(jsonl_path)
        else:
            raise ValueError("Either jsonl_path or messages must be provided")
        self._messages: List[RelationMessage] = sorted(
            loaded, key=lambda item: (item.send_time_mil, item.message_id)
        )

    @staticmethod
    def _load_jsonl(path: str) -> List[RelationMessage]:
        items: List[RelationMessage] = []
        with open(path, "r", encoding="utf-8") as handle:
            for line in handle:
                stripped = line.strip()
                if not stripped:
                    continue
                items.append(RelationMessage.from_document(json.loads(stripped)))
        return items

    def list_scopes(self) -> List[Tuple[str, str]]:
        seen = set()
        scopes: List[Tuple[str, str]] = []
        for msg in self._messages:
            key = (msg.platform_key, msg.group_id)
            if key not in seen:
                seen.add(key)
                scopes.append(key)
        return scopes

    def find_root_thread_ids(
        self,
        platform_key: str,
        group_id: str,
        start_create_time: Optional[str] = None,
        end_create_time: Optional[str] = None,
    ) -> List[int]:
        seen = set()
        result: List[int] = []
        for msg in self._messages:
            if msg.platform_key != platform_key or msg.group_id != group_id:
                continue
            if msg.relation_type != "root":
                continue
            if start_create_time and msg.create_time < start_create_time:
                continue
            if end_create_time and msg.create_time >= end_create_time:
                continue
            if msg.thread_id not in seen:
                seen.add(msg.thread_id)
                result.append(msg.thread_id)
        return result

    def find_thread_messages(
        self,
        platform_key: str,
        group_id: str,
        thread_id: int,
    ) -> List[RelationMessage]:
        return [
            msg
            for msg in self._messages
            if msg.platform_key == platform_key
            and msg.group_id == group_id
            and msg.thread_id == thread_id
        ]

    def find_unresolved_staff_acks(
        self,
        platform_key: str,
        group_id: str,
        staff_third_user_ids: Set[str],
        start_send_time_mil: int,
        end_send_time_mil: int,
    ) -> List[RelationMessage]:
        if not staff_third_user_ids or start_send_time_mil >= end_send_time_mil:
            return []
        return [
            msg
            for msg in self._messages
            if msg.platform_key == platform_key
            and msg.group_id == group_id
            and msg.relation_type == "unresolved"
            and msg.third_user_id in staff_third_user_ids
            and msg.is_staff
            and start_send_time_mil < msg.send_time_mil < end_send_time_mil
            and is_bare_compensation_ack(msg.content)
        ]
