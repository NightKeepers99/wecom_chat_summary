"""从 messagerelation 到 messagetask 的应用编排（支持在线 MongoDB 与离线 JSONL）。"""

import json
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from wecom_task.domain.models import TaskRecord, ThreadBundle
from wecom_task.infrastructure.relation_reader import RelationReader
from wecom_task.infrastructure.task_repository import TaskRepository
from wecom_task.pipeline.task_extractor import TaskExtractor
from wecom_task.pipeline.thread_aggregator import ThreadAggregator


logger = logging.getLogger(__name__)


@dataclass
class TaskProcessSummary:
    total_threads: int = 0
    valid_tasks: int = 0
    skipped_prefiltered: int = 0
    skipped_invalid: int = 0
    failed_threads: int = 0
    ack_compensated: int = 0
    llm_calls: int = 0
    retries: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    elapsed_ms: int = 0
    written: int = 0
    tasks: List[TaskRecord] = field(default_factory=list)
    bundles: List[ThreadBundle] = field(default_factory=list)
    errors: List[Dict[str, object]] = field(default_factory=list)

    def to_stats_dict(self) -> Dict[str, object]:
        return {
            "totalThreads": self.total_threads,
            "validTasks": self.valid_tasks,
            "skippedPrefiltered": self.skipped_prefiltered,
            "skippedInvalid": self.skipped_invalid,
            "failedThreads": self.failed_threads,
            "ackCompensated": self.ack_compensated,
            "llmCalls": self.llm_calls,
            "retries": self.retries,
            "promptTokens": self.prompt_tokens,
            "completionTokens": self.completion_tokens,
            "totalTokens": self.total_tokens,
            "elapsedMs": self.elapsed_ms,
            "written": self.written,
            "errors": self.errors,
        }


class TaskProcessor:
    """编排单群线程聚合、两段式 LLM 抽取、JSONL 导出与可选写库。"""

    def __init__(
        self,
        reader: RelationReader,
        aggregator: ThreadAggregator,
        extractor: Optional[TaskExtractor] = None,
        repository: Optional[TaskRepository] = None,
    ):
        self.reader = reader
        self.aggregator = aggregator
        self.extractor = extractor
        self.repository = repository

    def run(
        self,
        platform_key: str,
        group_id: str,
        start_create_time: Optional[str] = None,
        end_create_time: Optional[str] = None,
        write: bool = False,
        no_llm: bool = False,
        output_jsonl: Optional[str] = None,
    ) -> TaskProcessSummary:
        start_ts = time.perf_counter()
        summary = TaskProcessSummary()

        thread_ids = self.reader.find_root_thread_ids(
            platform_key=platform_key,
            group_id=group_id,
            start_create_time=start_create_time,
            end_create_time=end_create_time,
        )
        summary.total_threads = len(thread_ids)

        for thread_id in thread_ids:
            bundle = self.aggregator.build_bundle(platform_key, group_id, thread_id)
            if bundle is None:
                continue
            summary.bundles.append(bundle)
            if bundle.compensated_ack_message is not None:
                summary.ack_compensated += 1

            if bundle.is_chitchat_prefiltered:
                summary.skipped_prefiltered += 1
                logger.info(
                    "跳过预过滤闲聊线程 threadId=%d reason=%s",
                    thread_id,
                    bundle.prefilter_reason,
                )
                continue

            if no_llm:
                continue

            if self.extractor is None:
                raise ValueError("TaskExtractor is required unless no_llm=True")

            try:
                outcome = self.extractor.extract(bundle)
            except Exception as exc:  # noqa: BLE001
                summary.failed_threads += 1
                summary.errors.append({"threadId": thread_id, "error": str(exc)})
                logger.exception("线程任务抽取失败 threadId=%d", thread_id)
                continue

            summary.llm_calls += outcome.llm_calls
            summary.retries += outcome.retries
            summary.prompt_tokens += outcome.prompt_tokens
            summary.completion_tokens += outcome.completion_tokens
            summary.total_tokens += outcome.total_tokens

            if outcome.task is None:
                summary.skipped_invalid += 1
                logger.info(
                    "跳过非业务线程 threadId=%d reason=%s",
                    thread_id,
                    outcome.skipped_reason,
                )
                continue

            summary.tasks.append(outcome.task)
            summary.valid_tasks += 1

        if output_jsonl:
            self._write_output_jsonl(output_jsonl, summary, no_llm=no_llm)

        if write and not no_llm and summary.tasks:
            if self.repository is None:
                raise ValueError("TaskRepository is required when write=True")
            summary.written = self.repository.upsert_tasks(summary.tasks)

        summary.elapsed_ms = int((time.perf_counter() - start_ts) * 1000)
        return summary

    @staticmethod
    def _write_output_jsonl(
        path: str, summary: TaskProcessSummary, no_llm: bool
    ) -> None:
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(path, "w", encoding="utf-8") as handle:
            if no_llm:
                for bundle in summary.bundles:
                    item = {
                        "threadId": bundle.thread_id,
                        "messageIds": list(bundle.message_ids),
                        "sessionIds": list(bundle.session_ids),
                        "sessionGroupIds": list(bundle.session_ids),
                        "taskOccurTime": bundle.task_occur_time,
                        "handler": bundle.handler,
                        "agentResponseTime": bundle.agent_response_time,
                        "compensatedAckMessageId": (
                            bundle.compensated_ack_message.message_id
                            if bundle.compensated_ack_message is not None
                            else None
                        ),
                        "prefiltered": bundle.is_chitchat_prefiltered,
                        "taskContent": bundle.task_content,
                    }
                    handle.write(json.dumps(item, ensure_ascii=False) + "\n")
            else:
                for task in summary.tasks:
                    doc = TaskRepository.to_document(task)
                    handle.write(json.dumps(doc, ensure_ascii=False) + "\n")
