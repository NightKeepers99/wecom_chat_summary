"""按时间窗口或持久化游标只读查询原始消息，并转换为领域记录。"""

import logging
from typing import Any, Dict, Iterator, Optional

from pymongo import ASCENDING

from wecom_relation.domain.models import MessageRecord, RelationCursor


logger = logging.getLogger(__name__)

_MESSAGE_PROJECTION = {
    "_id": 0,
    "sendTime": 1,
    "sendTimeMil": 1,
    "createTime": 1,
    "groupId": 1,
    "platformKey": 1,
    "thirdUserId": 1,
    "id": 1,
    "sessionId": 1,
    "content": 1,
    "type": 1,
}


class MessageRepository:
    """提供原始 message 集合的只读、有序游标查询。"""

    def __init__(self, collection):
        self.collection = collection

    def find_messages(
        self,
        platform_key: str,
        group_id: str,
        start_create_time: str,
        end_create_time: str,
        batch_size: int = 500,
    ) -> Iterator[MessageRecord]:
        """按 createTime 窗口过滤并按 (sendTimeMil ASC, id ASC) 排序。"""
        query_filter: Dict[str, Any] = {
            "platformKey": platform_key,
            "groupId": group_id,
            "createTime": {
                "$gte": start_create_time,
                "$lt": end_create_time,
            },
        }
        return self._iterate_query(query_filter, batch_size=batch_size)

    def find_messages_after_cursor(
        self,
        platform_key: str,
        group_id: str,
        cursor: Optional[RelationCursor] = None,
        end_send_time_mil: Optional[int] = None,
        end_create_time: Optional[str] = None,
        batch_size: int = 500,
    ) -> Iterator[MessageRecord]:
        """按持久化水位游标增量拉取严格晚于游标且不超过截止时间的新消息（单范围查询，无 $or 嵌套）。"""
        query_filter: Dict[str, Any] = {
            "platformKey": platform_key,
            "groupId": group_id,
        }
        time_range: Dict[str, Any] = {}
        if cursor is not None:
            time_range["$gte"] = cursor.last_processed_send_time_mil
        if end_send_time_mil is not None:
            time_range["$lte"] = end_send_time_mil
        if time_range:
            query_filter["sendTimeMil"] = time_range
        if end_create_time is not None:
            query_filter["createTime"] = {"$lt": end_create_time}

        for record in self._iterate_query(query_filter, batch_size=batch_size):
            if cursor is not None and (record.send_time_mil, record.message_id) <= (
                cursor.last_processed_send_time_mil,
                cursor.last_processed_message_id,
            ):
                continue
            yield record

    def _iterate_query(
        self, query_filter: Dict[str, Any], batch_size: int = 500
    ) -> Iterator[MessageRecord]:
        cursor = (
            self.collection.find(query_filter, _MESSAGE_PROJECTION)
            .sort([("sendTimeMil", ASCENDING), ("id", ASCENDING)])
            .batch_size(batch_size)
        )
        total_count = 0
        batch_count = 0
        for document in cursor:
            total_count += 1
            batch_count += 1
            if batch_count == batch_size:
                logger.info(
                    "消息读取批次 本批行数=%d 累计行数=%d", batch_count, total_count
                )
                batch_count = 0
            yield MessageRecord.from_mongo(document)
        if batch_count:
            logger.info("消息读取批次 本批行数=%d 累计行数=%d", batch_count, total_count)
        logger.info("消息读取完成 总行数=%d", total_count)


__all__ = ["MessageRecord", "MessageRepository"]
