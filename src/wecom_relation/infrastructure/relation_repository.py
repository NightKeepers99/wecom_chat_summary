"""消息关系结果的 MongoDB 持久化、Overlap 查询与索引管理。"""

import re
from dataclasses import asdict
from typing import Any, Dict, Iterable, List, Optional

from pymongo import ASCENDING, DESCENDING, UpdateOne

from wecom_relation.domain.models import MessageRelation


class RelationRepository:
    """持久化 14 字段消息关系结果；创建仓储对象不会操作数据库。"""

    def __init__(self, collection):
        self.collection = collection

    @staticmethod
    def to_document(relation: MessageRelation) -> Dict[str, Any]:
        values = asdict(relation)
        return {
            "platformKey": values["platform_key"],
            "groupId": values["group_id"],
            "messageId": values["message_id"],
            "threadId": values["thread_id"],
            "parentMessageId": values["parent_message_id"],
            "relationType": values["relation_type"].value,
            "sessionId": values["session_id"],
            "thirdUserId": values["third_user_id"],
            "userName": values["user_name"],
            "type": values["message_type"],
            "content": values["content"],
            "createTime": values["create_time"],
            "date": str(values["create_time"])[:10] if len(str(values["create_time"])) >= 10 else str(values["send_time"])[:10],
            "sendTime": values["send_time"],
            "sendTimeMil": values["send_time_mil"],
        }

    def upsert_relations(self, relations: Iterable[MessageRelation]) -> None:
        """按平台、群和消息 ID 幂等更新或插入关系，不修改原始消息。"""
        documents = [self.to_document(relation) for relation in relations]
        keys = [
            (item["platformKey"], item["groupId"], item["messageId"])
            for item in documents
        ]
        if len(keys) != len(set(keys)):
            raise ValueError("Duplicate relation key")
        if not documents:
            return
        operations = [
            UpdateOne(
                {
                    "platformKey": item["platformKey"],
                    "groupId": item["groupId"],
                    "messageId": item["messageId"],
                },
                {
                    "$set": item,
                    "$unset": {
                        "cleanType": "",
                        "evidence": "",
                        "msgId": "",
                    },
                },
                upsert=True,
            )
            for item in documents
        ]
        self.collection.bulk_write(operations)

    def find_recent_relations(
        self,
        platform_key: str,
        group_id: str,
        limit: int = 8,
        before_send_time_mil: Optional[int] = None,
        before_message_id: Optional[int] = None,
    ) -> List[MessageRelation]:
        """查询紧接本批之前的最近 N 条已处理消息（按时间正序返回），用于滑窗 Overlap。

        使用单范围条件 + 倒序索引扫描（无 $or 归并），命中 idx_relation_platform_group_time。
        """
        if limit <= 0:
            return []
        query_filter: Dict[str, Any] = {
            "platformKey": platform_key,
            "groupId": group_id,
        }
        fetch_limit = limit
        if before_send_time_mil is not None:
            if before_message_id is not None:
                query_filter["sendTimeMil"] = {"$lte": before_send_time_mil}
                fetch_limit = limit + 5
            else:
                query_filter["sendTimeMil"] = {"$lt": before_send_time_mil}

        cursor = (
            self.collection.find(query_filter, {"_id": 0})
            .sort([("sendTimeMil", DESCENDING), ("messageId", DESCENDING)])
            .limit(fetch_limit)
        )
        rows = [MessageRelation.from_mongo(doc) for doc in cursor]
        if before_send_time_mil is not None and before_message_id is not None:
            rows = [
                r
                for r in rows
                if (r.send_time_mil, r.message_id)
                < (before_send_time_mil, before_message_id)
            ][:limit]
        rows.reverse()
        return rows

    def find_recent_match_for_recall(
        self,
        platform_key: str,
        group_id: str,
        snippet: str,
        before_send_time_mil: int,
        min_send_time_mil: int,
    ) -> Optional[MessageRelation]:
        """在冷池时间窗内按文本片段或长单号反查最近一条已归属消息，用于冷会话捞回。"""
        cleaned = snippet.strip()
        if not cleaned:
            return None
        query_filter = {
            "platformKey": platform_key,
            "groupId": group_id,
            "relationType": {"$ne": "unresolved"},
            "sendTimeMil": {
                "$gte": min_send_time_mil,
                "$lt": before_send_time_mil,
            },
            "content": {"$regex": re.escape(cleaned)},
        }
        doc = (
            self.collection.find(query_filter, {"_id": 0})
            .sort([("sendTimeMil", DESCENDING), ("messageId", DESCENDING)])
            .limit(1)
        )
        rows = list(doc)
        if not rows:
            return None
        return MessageRelation.from_mongo(rows[0])

    def delete_relations_by_date(
        self,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        """单日写库前，按 (platformKey, groupId, date) 精确删除当天旧关系（全索引命中）。"""
        result = self.collection.delete_many(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "date": date,
            }
        )
        return int(getattr(result, "deleted_count", 0))

    def create_indexes(self) -> None:
        self.collection.create_index(
            [("platformKey", ASCENDING), ("groupId", ASCENDING), ("messageId", ASCENDING)],
            unique=True,
            name="uq_platform_group_message",
        )
        self.collection.create_index(
            [("platformKey", ASCENDING), ("groupId", ASCENDING), ("date", ASCENDING)],
            name="idx_relation_platform_group_date",
        )
        self.collection.create_index(
            [
                ("platformKey", ASCENDING),
                ("groupId", ASCENDING),
                ("sendTimeMil", ASCENDING),
                ("messageId", ASCENDING),
            ],
            name="idx_relation_platform_group_time",
        )
        self.collection.create_index(
            [
                ("platformKey", ASCENDING),
                ("groupId", ASCENDING),
                ("threadId", ASCENDING),
                ("sendTimeMil", ASCENDING),
                ("messageId", ASCENDING),
            ],
            name="idx_thread_chronology",
        )
        self.collection.create_index(
            [
                ("platformKey", ASCENDING),
                ("groupId", ASCENDING),
                ("parentMessageId", ASCENDING),
            ],
            name="idx_parent_message",
        )


__all__ = ["RelationRepository"]
