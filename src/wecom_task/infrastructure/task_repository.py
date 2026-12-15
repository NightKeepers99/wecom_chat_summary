"""messagetask 的 MongoDB 序列化与幂等写入。"""

from datetime import datetime, timedelta
from typing import Dict, Iterable, List

from pymongo import UpdateOne

from wecom_task.domain.models import TaskRecord


class TaskRepository:
    """持久化 messagetask；创建仓储对象不会操作数据库。"""

    def __init__(self, collection):
        self.collection = collection

    @staticmethod
    def to_document(task: TaskRecord) -> Dict[str, object]:
        return {
            "id": task.id,
            "platformKey": task.platform_key,
            "groupId": task.group_id,
            "fromType": task.from_type,
            "projectName": task.project_name,
            "brandName": task.brand_name,
            "baseInfoCollected": task.base_info_collected,
            "messageIds": list(task.message_ids),
            "sessionIds": list(task.session_ids),
            "sessionGroupIds": list(task.session_group_ids),
            "taskOccurTime": task.task_occur_time,
            "agentResponseTime": task.agent_response_time,
            "taskCompleteTime": task.task_complete_time,
            "handler": task.handler,
            "operator": task.operator,
            "taskContent": task.task_content,
            "taskStatus": task.task_status,
            "taskType": task.task_type,
            "taskInfoJson": task.task_info_json,
            "taskInfoCollected": task.task_info_collected,
            "createDate": task.create_date,
            "createTime": task.create_time,
            "updateDate": task.update_date,
            "updateTime": task.update_time,
        }

    def upsert_tasks(self, tasks: Iterable[TaskRecord]) -> int:
        """按 (platformKey, groupId, id) 幂等写入，保留首次写入的 _id/id/createTime。"""
        documents = [self.to_document(task) for task in tasks]
        if not documents:
            return 0
        keys = [(doc["platformKey"], doc["groupId"], doc["id"]) for doc in documents]
        if len(keys) != len(set(keys)):
            raise ValueError("Duplicate task key detected in batch")

        operations: List[UpdateOne] = []
        for doc in documents:
            set_on_insert = {
                "id": doc["id"],
                "createDate": doc["createDate"],
                "createTime": doc["createTime"],
            }
            mutable_fields = {
                k: v for k, v in doc.items() if k not in set_on_insert
            }
            operations.append(
                UpdateOne(
                    {
                        "platformKey": doc["platformKey"],
                        "groupId": doc["groupId"],
                        "id": doc["id"],
                    },
                    {
                        "$set": mutable_fields,
                        "$setOnInsert": set_on_insert,
                    },
                    upsert=True,
                )
            )
        self.collection.bulk_write(operations)
        return len(operations)

    def delete_tasks_by_occur_date(
        self,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        """按业务发生日期（taskOccurTime 落在 [date 00:00:00, 次日 00:00:00)）联动清理旧工单。"""
        day_start = datetime.strptime(date.strip(), "%Y-%m-%d")
        next_day = day_start + timedelta(days=1)
        result = self.collection.delete_many(
            {
                "platformKey": platform_key,
                "groupId": group_id,
                "taskOccurTime": {
                    "$gte": day_start.strftime("%Y-%m-%d 00:00:00"),
                    "$lt": next_day.strftime("%Y-%m-%d 00:00:00"),
                },
            }
        )
        return int(getattr(result, "deleted_count", 0))
