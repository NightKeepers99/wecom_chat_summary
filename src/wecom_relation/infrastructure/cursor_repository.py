"""持久化水位游标（relation_cursors 集合）的 MongoDB 读写封装。"""

import logging
from typing import Optional

from pymongo import ASCENDING

from wecom_relation.domain.models import RelationCursor


logger = logging.getLogger(__name__)


class CursorRepository:
    """管理每个 (platformKey, groupId) 的处理水位游标。"""

    def __init__(self, collection):
        self.collection = collection

    def get_cursor(
        self, platform_key: str, group_id: str
    ) -> Optional[RelationCursor]:
        document = self.collection.find_one(
            {"platformKey": platform_key, "groupId": group_id},
            {"_id": 0},
        )
        if not document:
            return None
        return RelationCursor.from_mongo(document)

    def save_cursor(
        self, cursor: RelationCursor, allow_rewind: bool = False
    ) -> bool:
        """持久化水位游标；默认仅允许前进，防止历史时间窗重跑倒退线上水位。"""
        if not allow_rewind:
            existing = self.get_cursor(cursor.platform_key, cursor.group_id)
            if existing is not None:
                old_pos = (
                    existing.last_processed_send_time_mil,
                    existing.last_processed_message_id,
                )
                new_pos = (
                    cursor.last_processed_send_time_mil,
                    cursor.last_processed_message_id,
                )
                if new_pos <= old_pos:
                    logger.info(
                        "跳过游标倒退写入 groupId=%s 现有=%s 新值=%s",
                        cursor.group_id,
                        old_pos,
                        new_pos,
                    )
                    return False

        doc = cursor.to_mongo()
        self.collection.update_one(
            {
                "platformKey": cursor.platform_key,
                "groupId": cursor.group_id,
            },
            {"$set": doc},
            upsert=True,
        )
        logger.debug(
            "更新水位游标 platformKey=%s groupId=%s sendTimeMil=%d messageId=%d",
            cursor.platform_key,
            cursor.group_id,
            cursor.last_processed_send_time_mil,
            cursor.last_processed_message_id,
        )
        return True

    def create_indexes(self) -> None:
        self.collection.create_index(
            [("platformKey", ASCENDING), ("groupId", ASCENDING)],
            unique=True,
            name="uq_cursor_platform_group",
        )


__all__ = ["CursorRepository"]
