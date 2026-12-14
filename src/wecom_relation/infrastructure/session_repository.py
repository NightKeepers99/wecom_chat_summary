"""持久化活跃会话池（active_sessions 集合）的 MongoDB 读写与批前懒清理 TTL。"""

import logging
from datetime import datetime, timezone
from typing import Iterable, List, Optional

from pymongo import ASCENDING, UpdateOne

from wecom_relation.domain.models import ActiveSession, SessionStatus, now_local_str

logger = logging.getLogger(__name__)

DEFAULT_SESSION_TTL_MS = 1 * 3600 * 1000
DEFAULT_SESSION_MAX_LIFETIME_MS = 2 * 3600 * 1000
DEFAULT_COOLING_WINDOW_MS = 10 * 60 * 1000
DEFAULT_COLD_RECALL_MS = 24 * 3600 * 1000


class SessionRepository:
    """管理活跃会话池的读取、批前懒清理 TTL 归档与幂等写回。"""

    def __init__(self, collection):
        self.collection = collection

    def mark_stale_sessions(
        self,
        platform_key: str,
        group_id: str,
        batch_start_mil: int,
        ttl_ms: int = DEFAULT_SESSION_TTL_MS,
        max_lifetime_ms: Optional[int] = DEFAULT_SESSION_MAX_LIFETIME_MS,
    ) -> int:
        """批前懒清理：将超过空闲 TTL 或超过最大寿命上限的 OPEN/IN_PROGRESS 会话置为 STALE。"""
        cutoff_mil = batch_start_mil - ttl_ms
        expire_conditions = [{"lastActiveAtMil": {"$lt": cutoff_mil}}]
        if max_lifetime_ms is not None and max_lifetime_ms > 0:
            expire_conditions.append({"openedAtMil": {"$lt": batch_start_mil - max_lifetime_ms}})
        query_filter = {
            "platformKey": platform_key,
            "groupId": group_id,
            "status": {"$in": [SessionStatus.OPEN.value, SessionStatus.IN_PROGRESS.value]},
        }
        if len(expire_conditions) == 1:
            query_filter.update(expire_conditions[0])
        else:
            query_filter["$or"] = expire_conditions
        result = self.collection.update_many(
            query_filter,
            {
                "$set": {
                    "status": SessionStatus.STALE.value,
                    "updateTime": now_local_str(),
                }
            },
        )
        modified = int(getattr(result, "modified_count", 0))
        if modified > 0:
            logger.info(
                "MongoDB批前懒清理TTL 置STALE会话数=%d cutoffMil=%d maxLifetimeMs=%s",
                modified,
                cutoff_mil,
                max_lifetime_ms,
            )
        return modified

    def find_active_and_cooling(
        self,
        platform_key: str,
        group_id: str,
        batch_start_mil: int,
        ttl_ms: int = DEFAULT_SESSION_TTL_MS,
        cooling_ms: int = DEFAULT_COOLING_WINDOW_MS,
        max_lifetime_ms: Optional[int] = DEFAULT_SESSION_MAX_LIFETIME_MS,
    ) -> List[ActiveSession]:
        """查询当前热池内的 OPEN/IN_PROGRESS 会话（未超 TTL 且未超寿命上限）及冷却期内的 RESOLVED 会话。"""
        ttl_cutoff = batch_start_mil - ttl_ms
        cooling_cutoff = batch_start_mil - cooling_ms
        open_branch = {
            "status": {
                "$in": [
                    SessionStatus.OPEN.value,
                    SessionStatus.IN_PROGRESS.value,
                ]
            },
            "lastActiveAtMil": {"$gte": ttl_cutoff},
        }
        if max_lifetime_ms is not None and max_lifetime_ms > 0:
            open_branch["openedAtMil"] = {
                "$gte": batch_start_mil - max_lifetime_ms,
                "$lte": batch_start_mil,
            }
        query_filter = {
            "platformKey": platform_key,
            "groupId": group_id,
            "openedAtMil": {"$lte": batch_start_mil},
            "$or": [
                open_branch,
                {
                    "status": SessionStatus.RESOLVED.value,
                    "lastActiveAtMil": {"$gte": cooling_cutoff},
                    "resolvedAtMil": {"$gte": cooling_cutoff},
                },
            ],
        }
        cursor = self.collection.find(query_filter, {"_id": 0})
        return [ActiveSession.from_mongo(doc) for doc in cursor]

    def find_sessions_by_thread_ids(
        self,
        platform_key: str,
        group_id: str,
        thread_ids: Iterable[int],
    ) -> List[ActiveSession]:
        """按 threadId 列表精准查询会话（用于冷池捞回与池外补读）。"""
        ids = sorted({int(tid) for tid in thread_ids})
        if not ids:
            return []
        cursor = self.collection.find(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "threadId": {"$in": ids},
            },
            {"_id": 0},
        )
        return [ActiveSession.from_mongo(doc) for doc in cursor]

    def delete_sessions_by_date(
        self,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        """单日写库前，按 (platformKey, groupId, date) 精确删除当天新建的旧会话（全索引命中）。"""
        result = self.collection.delete_many(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "date": date,
            }
        )
        deleted = int(getattr(result, "deleted_count", 0))
        logger.info(
            "单日写库前清理 active_sessions groupId=%s date=%s 删除=%d",
            group_id,
            date,
            deleted,
        )
        return deleted

    def upsert_sessions(self, sessions: Iterable[ActiveSession]) -> None:
        """按 (platformKey, groupId, threadId) 幂等批量更新活跃会话池。"""
        operations = []
        for session in sessions:
            doc = session.to_mongo()
            operations.append(
                UpdateOne(
                    {
                        "platformKey": session.platform_key,
                        "groupId": session.group_id,
                        "threadId": session.thread_id,
                    },
                    {"$set": doc},
                    upsert=True,
                )
            )
        if not operations:
            return
        self.collection.bulk_write(operations)

    def create_indexes(self) -> None:
        self.collection.create_index(
            [("platformKey", ASCENDING), ("groupId", ASCENDING), ("threadId", ASCENDING)],
            unique=True,
            name="uq_session_platform_group_thread",
        )
        self.collection.create_index(
            [("platformKey", ASCENDING), ("groupId", ASCENDING), ("date", ASCENDING)],
            name="idx_session_platform_group_date",
        )
        self.collection.create_index(
            [
                ("platformKey", ASCENDING),
                ("groupId", ASCENDING),
                ("status", ASCENDING),
                ("lastActiveAtMil", ASCENDING),
            ],
            name="idx_session_hot_pool",
        )


__all__ = [
    "DEFAULT_COLD_RECALL_MS",
    "DEFAULT_COOLING_WINDOW_MS",
    "DEFAULT_SESSION_TTL_MS",
    "SessionRepository",
]
