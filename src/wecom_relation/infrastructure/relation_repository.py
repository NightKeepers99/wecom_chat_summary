"""消息关系结果的 MongoDB 持久化与 Overlap 查询。"""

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
            "threadIds": list(values["thread_ids"]),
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
                        "threadId": "",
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

    def count_relations_by_date(
        self,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        """按 (platformKey, groupId, date) 快速统计目标日期已有关系条数（用于防误删预检）。"""
        query = {
            "platformKey": platform_key,
            "groupId": group_id,
            "date": date,
        }
        if hasattr(self.collection, "count_documents"):
            return int(self.collection.count_documents(query))
        return len(list(self.collection.find(query, {"_id": 0, "messageId": 1})))

    def find_thread_relations(
        self,
        platform_key: str,
        group_id: str,
        thread_id: int,
    ) -> List[MessageRelation]:
        """按 (platformKey, groupId, threadIds) 查询指定线程历史关系（按时间正序）。"""
        cursor = (
            self.collection.find(
                {
                    "platformKey": platform_key,
                    "groupId": group_id,
                    "threadIds": int(thread_id),
                },
                {"_id": 0},
            ).sort([("sendTimeMil", ASCENDING), ("messageId", ASCENDING)])
        )
        return [MessageRelation.from_mongo(doc) for doc in cursor]

    def find_candidate_acks_in_window(
        self,
        *,
        platform_key: str,
        group_id: str,
        third_user_id: str,
        start_send_time_mil: int,
        end_send_time_mil: int,
    ) -> List[MessageRelation]:
        """查询时间窗内同客服的未决或已回填短确认候选消息（命中 idx_relation_platform_group_time）。"""
        if start_send_time_mil >= end_send_time_mil:
            return []
        cursor = (
            self.collection.find(
                {
                    "platformKey": platform_key,
                    "groupId": group_id,
                    "thirdUserId": third_user_id,
                    "userName": {"$ne": ""},
                    "sendTimeMil": {
                        "$gt": start_send_time_mil,
                        "$lt": end_send_time_mil,
                    },
                },
                {"_id": 0},
            ).sort([("sendTimeMil", ASCENDING), ("messageId", ASCENDING)])
        )
        return [MessageRelation.from_mongo(doc) for doc in cursor]

    def attach_thread_to_ack(
        self,
        *,
        platform_key: str,
        group_id: str,
        ack_message_id: int,
        thread_id: int,
    ) -> Optional[MessageRelation]:
        """跨批首响回填：将 thread_id 幂等写入指定裸稍等消息的 threadIds（1条设 parentMessageId=t1，>=2条置 None）。"""
        doc = self.collection.find_one(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "messageId": int(ack_message_id),
            },
            {"_id": 0},
        )
        if not doc:
            return None
        existing = MessageRelation.from_mongo(doc)
        new_tids = tuple(dict.fromkeys([*existing.thread_ids, int(thread_id)]))
        new_parent = new_tids[0] if len(new_tids) == 1 else None
        self.collection.update_one(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "messageId": int(ack_message_id),
            },
            {
                "$set": {
                    "threadIds": list(new_tids),
                    "parentMessageId": new_parent,
                    "relationType": "reply",
                },
                "$unset": {"threadId": ""},
            },
        )
        return MessageRelation(
            platform_key=existing.platform_key,
            group_id=existing.group_id,
            message_id=existing.message_id,
            thread_ids=new_tids,
            parent_message_id=new_parent,
            relation_type=existing.relation_type.__class__("reply"),
            session_id=existing.session_id,
            third_user_id=existing.third_user_id,
            user_name=existing.user_name,
            message_type=existing.message_type,
            content=existing.content,
            create_time=existing.create_time,
            send_time=existing.send_time,
            send_time_mil=existing.send_time_mil,
        )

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


__all__ = ["RelationRepository"]
