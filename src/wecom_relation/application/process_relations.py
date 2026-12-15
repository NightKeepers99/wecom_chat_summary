"""Stage-1 群聊会话解缠主编排入口（支持游标续跑与指定时间窗，默认 dry-run）。"""

import argparse
import json
import logging
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

from openai import OpenAI

from wecom_common.ack_utils import (
    is_bare_compensation_ack,
    is_safe_bare_ack_shape,
)
from wecom_common.llm_trace import (
    DEFAULT_ANALYSIS_LOG_COLLECTION,
    MongoTraceRecorder,
    NullTraceRecorder,
    TraceRecorder,
)
from wecom_relation.domain.models import (
    ActiveSession,
    MessageRecord,
    MessageRelation,
    NormalizedMessage,
    RelationCursor,
    SessionStatus,
    now_local_str,
)
from wecom_relation.domain.schemas import MessageDecision
from wecom_relation.infrastructure.config import MongoSettings
from wecom_relation.infrastructure.cursor_repository import CursorRepository
from wecom_relation.infrastructure.debug_recorder import JsonlDebugRecorder
from wecom_relation.infrastructure.message_repository import MessageRepository
from wecom_relation.infrastructure.mongo_client import MongoConnection
from wecom_relation.infrastructure.relation_repository import RelationRepository
from wecom_relation.infrastructure.session_repository import (
    DEFAULT_COLD_RECALL_MS,
    DEFAULT_COOLING_WINDOW_MS,
    DEFAULT_SESSION_MAX_LIFETIME_MS,
    DEFAULT_SESSION_TTL_MS,
    SessionRepository,
)
from wecom_relation.infrastructure.staff_users import StaffUserDirectory
from wecom_relation.pipeline.ack_backfiller import (
    DEFAULT_ACK_BACKFILL_WINDOW_MS,
    StaffAckBackfiller,
)
from wecom_relation.pipeline.cold_recaller import ColdSessionRecaller
from wecom_relation.pipeline.llm_disentangler import LlmDisentangler
from wecom_relation.pipeline.post_reflector import (
    DEFAULT_REFLECT_LOOKBACK_MS,
    PostRunReflector,
    ReflectRunOutcome,
)
from wecom_relation.pipeline.preprocessor import MessagePreprocessor, SenderAliasRegistry
from wecom_relation.pipeline.review_stage import ReviewStage
from wecom_relation.pipeline.router import BatchRouter
from wecom_relation.pipeline.session_retriever import (
    BM25SessionRetriever,
    MetadataPriorityRetriever,
    SessionRetriever,
)
from wecom_relation.pipeline.session_updater import SessionStateUpdater
from wecom_relation.pipeline.slicer import TimeGapBatchSlicer
from wecom_relation.pipeline.tree_resolver import TreeTopologyResolver
from wecom_relation.pipeline.window_builder import WindowContextBuilder


logger = logging.getLogger(__name__)


def _downgrade_bare_acks_on_resolved_sessions(
    *,
    batch_messages: Sequence[NormalizedMessage],
    decisions: List[MessageDecision],
    known_threads: Dict[int, int],
    sessions_by_thread: Dict[int, ActiveSession],
) -> int:
    """将一轮误挂入已结单（RESOLVED）会话的客服无引用裸短确认降级为 UNRESOLVED，交由回填器精准归属。"""
    if not batch_messages or not decisions:
        return 0

    msg_by_mid = {m.record.message_id: m for m in batch_messages}
    referenced_parents = {
        d.parentMessageId for d in decisions if d.parentMessageId is not None
    }
    resolved_tids = {
        tid
        for tid, sess in sessions_by_thread.items()
        if sess.status == SessionStatus.RESOLVED
    }
    mid_to_tid: Dict[int, int] = dict(known_threads)
    downgraded_count = 0

    for dec in decisions:
        mid = dec.messageId
        msg = msg_by_mid.get(mid)
        if dec.action == "NEW":
            mid_to_tid[mid] = mid
            if dec.closeSignal != "NONE":
                resolved_tids.add(mid)
            continue

        if dec.action != "ATTACH" or dec.parentMessageId is None:
            continue

        target_tid = mid_to_tid.get(dec.parentMessageId)
        if target_tid is None:
            continue

        is_staff = msg is not None and bool(msg.sender_name.strip())
        is_bare_ack = msg is not None and (
            is_bare_compensation_ack(msg.record.content)
            or (dec.isBareAck and is_safe_bare_ack_shape(msg.record.content))
        )
        if (
            is_staff
            and is_bare_ack
            and target_tid in resolved_tids
            and mid not in referenced_parents
        ):
            orig_parent = dec.parentMessageId
            dec.action = "UNRESOLVED"
            dec.relationType = "unresolved"
            dec.parentMessageId = None
            dec.closeSignal = "NONE"
            dec._downgraded = True
            dec._original_action = "ATTACH"
            dec._original_parent_message_id = orig_parent
            downgraded_count += 1
            continue

        mid_to_tid[mid] = target_tid
        if dec.closeSignal != "NONE":
            resolved_tids.add(target_tid)

    if downgraded_count > 0:
        logger.info(
            "拦截无引用裸短确认误挂已结单会话 降级数=%d（交由回填器事后归属）",
            downgraded_count,
        )
    return downgraded_count


def _format_duration_mmss(elapsed_ms: int) -> str:
    """将毫秒耗时格式化为 MM:SS（分:秒）。"""
    total_sec = max(0, int(round(elapsed_ms / 1000)))
    mins, secs = divmod(total_sec, 60)
    return f"{mins:02d}:{secs:02d}"


def _parse_optional_int_env(name: str, default: Optional[int]) -> Optional[int]:
    raw = os.getenv(name)
    if raw is None:
        return default
    cleaned = raw.strip().lower()
    if cleaned in {"", "none", "null"}:
        return None
    return int(cleaned)


def _parse_optional_float_env(name: str, default: Optional[float]) -> Optional[float]:
    raw = os.getenv(name)
    if raw is None:
        return default
    cleaned = raw.strip().lower()
    if cleaned in {"", "none", "null"}:
        return None
    return float(cleaned)


def _parse_optional_bool_env(name: str, default: Optional[bool] = None) -> Optional[bool]:
    raw = os.getenv(name)
    if raw is None:
        return default
    cleaned = raw.strip().lower()
    if cleaned in {"", "none", "null"}:
        return None
    return cleaned in {"1", "true", "yes", "on"}


def parse_date_range(date_expr: str) -> List[str]:
    """解析单日 YYYY-MM-DD 或日期范围 YYYY-MM-DD~YYYY-MM-DD（含首尾）为有序日期列表。"""
    text = (date_expr or "").strip()
    if not text:
        raise ValueError("Empty --date value")
    if "~" not in text:
        day_dt = datetime.strptime(text, "%Y-%m-%d")
        return [day_dt.strftime("%Y-%m-%d")]
    parts = text.split("~")
    if len(parts) != 2:
        raise ValueError(
            f"Invalid --date range (expected YYYY-MM-DD~YYYY-MM-DD): {date_expr}"
        )
    start_dt = datetime.strptime(parts[0].strip(), "%Y-%m-%d")
    end_dt = datetime.strptime(parts[1].strip(), "%Y-%m-%d")
    if end_dt < start_dt:
        raise ValueError(f"--date range end is earlier than start: {date_expr}")
    days = (end_dt - start_dt).days + 1
    return [(start_dt + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]


def _expand_date_to_window(date_str: str) -> Tuple[str, str]:
    """将 YYYY-MM-DD 自动展开为 [YYYY-MM-DD 00:00:00, 次日 00:00:00)。"""
    day_dt = datetime.strptime(date_str.strip(), "%Y-%m-%d")
    next_day = day_dt + timedelta(days=1)
    return (
        day_dt.strftime("%Y-%m-%d 00:00:00"),
        next_day.strftime("%Y-%m-%d 00:00:00"),
    )


def _resolve_single_day_date(start_create_time: str, end_create_time: str) -> str:
    """校验时间窗严格落在单日范围内（如 YYYY-MM-DD 00:00:00 到次日 00:00:00 或当日 23:59:59），返回 YYYY-MM-DD。"""
    fmt = "%Y-%m-%d %H:%M:%S"
    start_dt = datetime.strptime(start_create_time.strip(), fmt)
    end_dt = datetime.strptime(end_create_time.strip(), fmt)
    if end_dt <= start_dt:
        raise ValueError("--end must be later than --start")
    span_seconds = (end_dt - start_dt).total_seconds()
    same_day = start_dt.date() == end_dt.date()
    exact_next_midnight = (
        (end_dt.date() - start_dt.date()).days == 1
        and end_dt.hour == 0
        and end_dt.minute == 0
        and end_dt.second == 0
    )
    if span_seconds > 86400 or not (same_day or exact_next_midnight):
        raise ValueError(
            f"Time-window --write only allows a single day window, got {start_create_time} .. {end_create_time}"
        )
    return start_dt.strftime("%Y-%m-%d")


def timestamped_debug_file(file_path: str) -> Path:
    path = Path(file_path)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return path.with_name(f"{path.stem}_{timestamp}{path.suffix}")


def create_mongo_connection() -> MongoConnection:
    settings = MongoSettings.from_env()
    return MongoConnection.from_settings(settings)


def create_repositories(connection: Optional[MongoConnection] = None):
    from wecom_task.infrastructure.task_repository import TaskRepository

    conn = connection or create_mongo_connection()
    return (
        MessageRepository(conn.db["message"]),
        RelationRepository(conn.db["messagerelation"]),
        CursorRepository(conn.db["relation_cursors"]),
        SessionRepository(conn.db["active_sessions"]),
        MongoTraceRecorder(conn.db[DEFAULT_ANALYSIS_LOG_COLLECTION]),
        TaskRepository(conn.db["messagetask"]),
    )


def create_staff_directory(path: str = "config/staff_users.json") -> StaffUserDirectory:
    return StaffUserDirectory.from_json_file(path)


def create_disentangler() -> LlmDisentangler:
    model = os.getenv("QWEN_MODEL", "qwen3.7-flash")
    client = OpenAI(
        api_key=os.getenv("QWEN_API_KEY"),
        base_url=os.getenv(
            "QWEN_BASE_URL",
            "https://maas.qianwenaiapi.com/compatible-mode/v1",
        ),
    )
    debug_file = os.getenv("LLM_DEBUG_FILE")
    recorder = None
    if debug_file:
        dated_path = timestamped_debug_file(debug_file)
        logger.info("调试日志文件 路径=%s", dated_path)
        recorder = JsonlDebugRecorder(dated_path)

    enable_thinking = _parse_optional_bool_env("LLM_ENABLE_THINKING", False)
    temperature = _parse_optional_float_env("LLM_TEMPERATURE", 0.0)
    if "kimi" in model.lower():
        # Kimi 接口硬性要求：关思考时 temperature 必须为 0.6，开思考时为 1.0
        expected_temp = 1.0 if enable_thinking else 0.6
        if temperature != expected_temp:
            logger.info(
                "检测到 Kimi 模型(%s, enable_thinking=%s)，自动将 temperature 从 %s 适配为 %s",
                model,
                enable_thinking,
                temperature,
                expected_temp,
            )
            temperature = expected_temp

    return LlmDisentangler(
        openai_client=client,
        model=model,
        temperature=temperature,
        max_tokens=_parse_optional_int_env("LLM_MAX_TOKENS", 16384),
        enable_thinking=enable_thinking,
        debug_recorder=recorder,
    )


@dataclass
class PipelineRunResult:
    relations: List[MessageRelation]
    batch_count: int
    stale_expired_count: int
    final_cursor: Optional[RelationCursor]
    active_sessions: List[ActiveSession]
    elapsed_ms: int
    llm_stats: Dict[str, int]
    unconfigured_internal_ids: List[str]
    cold_recalled_count: int = 0
    reflect_stats: Dict[str, Any] = field(default_factory=dict)


class DisentanglePipeline:
    """7 步端到端会话解缠流水线（dry-run 纯内存模拟 / --write 严格顺序落库）。"""

    def __init__(
        self,
        staff_directory: StaffUserDirectory,
        disentangler: LlmDisentangler,
        retriever: Optional[SessionRetriever] = None,
        slicer: Optional[TimeGapBatchSlicer] = None,
        overlap_size: int = 12,
        max_sessions: int = 50,
        ttl_ms: int = DEFAULT_SESSION_TTL_MS,
        cooling_ms: int = DEFAULT_COOLING_WINDOW_MS,
        cold_recall_ms: int = DEFAULT_COLD_RECALL_MS,
        max_lifetime_ms: Optional[int] = DEFAULT_SESSION_MAX_LIFETIME_MS,
        router: Optional[BatchRouter] = None,
        review_stage: Optional[ReviewStage] = None,
        ack_backfiller: Optional[StaffAckBackfiller] = None,
        post_reflector: Optional[PostRunReflector] = None,
    ):
        self.staff_directory = staff_directory
        self.disentangler = disentangler
        self.retriever: SessionRetriever = retriever or BM25SessionRetriever()
        self.slicer = slicer or TimeGapBatchSlicer()
        self.overlap_size = max(0, overlap_size)
        self.max_sessions = max_sessions
        self.ttl_ms = ttl_ms
        self.cooling_ms = cooling_ms
        self.cold_recall_ms = cold_recall_ms
        self.max_lifetime_ms = max_lifetime_ms
        self.router = router or BatchRouter()
        self.review_stage = review_stage
        self.post_reflector = post_reflector

        self.alias_registry = SenderAliasRegistry(staff_directory)
        self.preprocessor = MessagePreprocessor(staff_directory, self.alias_registry)
        self.cold_recaller = ColdSessionRecaller(cold_recall_ms=cold_recall_ms)
        self.window_builder = WindowContextBuilder(self.alias_registry)
        self.tree_resolver = TreeTopologyResolver()
        self.ack_backfiller = ack_backfiller or StaffAckBackfiller(
            ack_window_ms=DEFAULT_ACK_BACKFILL_WINDOW_MS
        )
        self.session_updater = SessionStateUpdater(
            ttl_ms=ttl_ms,
            cooling_ms=cooling_ms,
            max_lifetime_ms=max_lifetime_ms,
        )

    def process(
        self,
        records: Sequence[MessageRecord],
        initial_sessions: Optional[Sequence[ActiveSession]] = None,
        initial_overlap: Optional[Sequence[MessageRelation]] = None,
        write: bool = False,
        relation_repository: Optional[RelationRepository] = None,
        session_repository: Optional[SessionRepository] = None,
        cursor_repository: Optional[CursorRepository] = None,
        trace_recorder: Optional[TraceRecorder] = None,
    ) -> PipelineRunResult:
        started_at = time.perf_counter()
        self.ack_backfiller.reset()
        record_list = list(records)
        for rec in record_list:
            if not rec.platform_key or not rec.group_id:
                raise ValueError("Message platformKey and groupId are required")

        if write and (
            relation_repository is None
            or session_repository is None
            or cursor_repository is None
        ):
            raise ValueError(
                "write=True requires relation_repository, session_repository, and cursor_repository"
            )

        effective_recorder: TraceRecorder = (
            trace_recorder if (write and trace_recorder is not None) else NullTraceRecorder()
        )

        sessions_by_thread: Dict[int, ActiveSession] = {
            s.thread_id: s for s in (initial_sessions or [])
        }
        all_sessions_by_thread: Dict[int, ActiveSession] = dict(sessions_by_thread)
        rolling_overlap: List[MessageRelation] = list(initial_overlap or [])
        if self.overlap_size > 0 and len(rolling_overlap) > self.overlap_size:
            rolling_overlap = rolling_overlap[-self.overlap_size :]
        elif self.overlap_size == 0:
            rolling_overlap = []

        batches = self.slicer.slice_batches(record_list)
        logger.info(
            "滑窗切片完成 总消息=%d 批次数=%d target=%d max=%d write=%s",
            len(record_list),
            len(batches),
            self.slicer.target_batch_size,
            self.slicer.max_batch_size,
            "是" if write else "否",
        )
        all_relations: List[MessageRelation] = []
        total_stale_expired = 0
        total_cold_recalled = 0
        final_cursor: Optional[RelationCursor] = None

        for batch_index, raw_batch in enumerate(batches, start=1):
            batch_started_at = time.perf_counter()
            first_rec = raw_batch[0]
            last_rec = raw_batch[-1]
            batch_start_mil = first_rec.send_time_mil
            platform_key = first_rec.platform_key
            group_id = first_rec.group_id
            logger.info(
                "开始处理批次 %d/%d 消息数=%d messageId=%d..%d 时间=%s..%s",
                batch_index,
                len(batches),
                len(raw_batch),
                first_rec.message_id,
                last_rec.message_id,
                first_rec.send_time,
                last_rec.send_time,
            )

            # Step 2: 极简结构化预处理
            normalized_batch = self.preprocessor.normalize_batch(raw_batch)

            # Step 7(前置) & Step 3: 批前懒清理 TTL + 热池读取与召回
            if write and session_repository is not None:
                expired_now = session_repository.mark_stale_sessions(
                    platform_key=platform_key,
                    group_id=group_id,
                    batch_start_mil=batch_start_mil,
                    ttl_ms=self.ttl_ms,
                    max_lifetime_ms=self.max_lifetime_ms,
                )
                total_stale_expired += expired_now
                hot_sessions = session_repository.find_active_and_cooling(
                    platform_key=platform_key,
                    group_id=group_id,
                    batch_start_mil=batch_start_mil,
                    ttl_ms=self.ttl_ms,
                    cooling_ms=self.cooling_ms,
                    max_lifetime_ms=self.max_lifetime_ms,
                )
                sessions_by_thread = {s.thread_id: s for s in hot_sessions}
            else:
                expired_now = self.session_updater.lazy_expire_in_memory(
                    sessions_by_thread=sessions_by_thread,
                    batch_start_mil=batch_start_mil,
                )
                total_stale_expired += expired_now
                if expired_now > 0:
                    logger.info("内存批前懒清理TTL 置STALE会话数=%d", expired_now)
                hot_sessions = self.session_updater.filter_hot_sessions(
                    sessions_by_thread=sessions_by_thread,
                    batch_start_mil=batch_start_mil,
                )

            overlap_normalized = [
                self.preprocessor.normalize(
                    MessageRecord(
                        message_id=rel.message_id,
                        platform_key=rel.platform_key,
                        group_id=rel.group_id,
                        sender_id=rel.third_user_id,
                        content=rel.content,
                        message_type=rel.message_type,
                        create_time=rel.create_time,
                        send_time=rel.send_time,
                        send_time_mil=rel.send_time_mil,
                        session_id=rel.session_id,
                    )
                )
                for rel in rolling_overlap
            ]

            selected_sessions = self.retriever.select(
                active_sessions=hot_sessions,
                current_batch=normalized_batch,
                overlap_messages=overlap_normalized,
                max_sessions=self.max_sessions,
            )

            # Step 3c: 冷池按需捞回（仅当引用/长单号未命中热池时触发，直接保底加入候选）
            recalled_sessions = self.cold_recaller.recall(
                batch_messages=normalized_batch,
                hot_sessions=hot_sessions,
                overlap_relations=rolling_overlap,
                batch_start_mil=batch_start_mil,
                platform_key=platform_key,
                group_id=group_id,
                all_relations_in_memory=None if write else all_relations,
                sessions_by_thread_in_memory=None if write else sessions_by_thread,
                relation_repository=relation_repository if write else None,
                session_repository=session_repository if write else None,
            )
            cold_recalled_ids = {s.thread_id for s in recalled_sessions}
            if recalled_sessions:
                selected_tids = {s.thread_id for s in selected_sessions}
                for cold_sess in recalled_sessions:
                    if cold_sess.thread_id not in selected_tids:
                        selected_sessions.append(cold_sess)
                        selected_tids.add(cold_sess.thread_id)
                    sessions_by_thread[cold_sess.thread_id] = cold_sess
                total_cold_recalled += len(recalled_sessions)

            # Step 4: 滑窗上下文结构化组装
            window = self.window_builder.build(
                active_sessions=selected_sessions,
                overlap_relations=rolling_overlap,
                batch_messages=normalized_batch,
                cold_recalled_thread_ids=cold_recalled_ids,
                cold_recalled_anchors=getattr(self.cold_recaller, "last_recalled_anchors", None),
            )
            hot_pool_snapshot = [
                {
                    "threadId": item.threadId,
                    "status": item.status,
                    "idleMinutes": item.idleMinutes,
                    "ageMinutes": max(
                        0, int((batch_start_mil - sess.opened_at_mil) // 60_000)
                    ),
                }
                for item, sess in zip(window.payload.activeSessions, selected_sessions)
            ]

            # Step 5: 结构化约束指针推理（内置重试与二分拆批）
            decisions = self.disentangler.disentangle_window(window)

            # Step 5b: 拦截误挂入已结单（RESOLVED）会话的客服无引用裸短确认，交由回填器精准归属
            _downgrade_bare_acks_on_resolved_sessions(
                batch_messages=normalized_batch,
                decisions=decisions,
                known_threads=window.known_threads,
                sessions_by_thread=sessions_by_thread,
            )

            # Step 6: 预解析 + 代码路由 + 按需定向复核 + 最终拓扑推导
            extra_closures: Dict[int, int] = {}
            multi_thread_assignments: Dict[int, List[int]] = {}
            review_meta: Optional[Dict[str, Any]] = None
            route_counts: Optional[Dict[str, int]] = None
            if self.review_stage is not None and self.review_stage.mode != "off":
                pre_relations = self.tree_resolver.resolve(
                    batch_messages=normalized_batch,
                    decisions=decisions,
                    known_threads=window.known_threads,
                    known_send_times=window.known_send_times,
                )
                routes = self.router.route_batch(
                    batch_messages=normalized_batch,
                    decisions=decisions,
                    pre_relations=pre_relations,
                    sessions_by_thread=sessions_by_thread,
                )
                route_counts = dict(Counter(rd.route for rd in routes.values()))
                review_outcome = self.review_stage.apply(
                    window=window,
                    batch_messages=normalized_batch,
                    decisions=decisions,
                    pre_relations=pre_relations,
                    routes=routes,
                    selected_sessions=selected_sessions,
                    sessions_by_thread=sessions_by_thread,
                    rolling_overlap=rolling_overlap,
                    all_relations_in_memory=all_relations,
                )
                decisions = review_outcome.decisions
                extra_closures = review_outcome.extra_closures
                multi_thread_assignments = review_outcome.multi_thread_assignments
                review_meta = review_outcome.meta

            batch_relations = self.tree_resolver.resolve(
                batch_messages=normalized_batch,
                decisions=decisions,
                known_threads=window.known_threads,
                known_send_times=window.known_send_times,
                multi_thread_assignments=multi_thread_assignments,
            )

            # Step 6c: P0-4 裸“稍等”首响回填（方案 A 积木正则 + 方案 B LLM isBareAck 兜底）
            batch_llm_bare_ack_ids = {d.messageId for d in decisions if d.isBareAck}
            self.ack_backfiller.backfill_batch(
                platform_key=platform_key,
                group_id=group_id,
                batch_relations=batch_relations,
                all_relations=all_relations,
                rolling_overlap=rolling_overlap,
                sessions_by_thread=sessions_by_thread,
                relation_repository=relation_repository if write else None,
                write=write,
                llm_bare_ack_ids=batch_llm_bare_ack_ids,
                decisions_by_mid={d.messageId: d for d in decisions},
            )

            # Step 7: 活跃池演化与严格顺序落库
            allowed_hot_ids = {s.thread_id for s in selected_sessions}
            touched_sessions = self.session_updater.apply_batch(
                sessions_by_thread=sessions_by_thread,
                batch_messages=normalized_batch,
                decisions=decisions,
                relations=batch_relations,
                session_repository=session_repository if write else None,
                extra_closures=extra_closures,
                allowed_hot_thread_ids=allowed_hot_ids,
            )
            for sess in touched_sessions:
                all_sessions_by_thread[sess.thread_id] = sess

            last_rec = raw_batch[-1]
            batch_cursor = RelationCursor(
                platform_key=platform_key,
                group_id=group_id,
                last_processed_send_time_mil=last_rec.send_time_mil,
                last_processed_message_id=last_rec.message_id,
                updated_at=now_local_str(),
                create_time=last_rec.create_time,
                date=last_rec.create_time[:10] if len(last_rec.create_time) >= 10 else "",
            )

            if write:
                assert relation_repository is not None
                assert session_repository is not None
                assert cursor_repository is not None
                # 严格写入顺序：1. messagerelation -> 2. active_sessions -> 3. relation_cursors
                relation_repository.upsert_relations(batch_relations)
                session_repository.upsert_sessions(touched_sessions)
                cursor_repository.save_cursor(batch_cursor)
                logger.info(
                    "批次落库完成 批次=%d/%d 写入关系=%d 更新会话=%d 游标=(%d, %d)",
                    batch_index,
                    len(batches),
                    len(batch_relations),
                    len(touched_sessions),
                    batch_cursor.last_processed_send_time_mil,
                    batch_cursor.last_processed_message_id,
                )

            recall_detail = getattr(self.retriever, "last_recall_detail", None) or {
                "hotPoolTotal": len(hot_sessions),
                "hotPoolKeptIds": [s.thread_id for s in selected_sessions if s.thread_id not in cold_recalled_ids],
                "hotPoolDropped": [],
            }
            recall_ctx = {
                "batchIndex": batch_index,
                "batchSize": len(raw_batch),
                "splitCount": getattr(self.disentangler, "last_batch_split_count", 0),
                "ttlExpiredCount": expired_now,
                "coldRecalledIds": sorted(cold_recalled_ids),
                "overlapIds": [r.message_id for r in rolling_overlap],
                "hotPoolSnapshot": hot_pool_snapshot,
                **recall_detail,
            }
            if route_counts is not None:
                recall_ctx["routeCounts"] = route_counts
            tracer = effective_recorder.bind(
                stage="relation",
                step="disentangle",
                platform_key=platform_key,
                group_id=group_id,
            )
            tracer.record(
                batch_relations,
                decisions,
                llm=getattr(self.disentangler, "last_batch_meta", {}),
                review_llm=review_meta,
                context=recall_ctx,
            )

            final_cursor = batch_cursor
            all_relations.extend(batch_relations)

            if self.overlap_size > 0:
                rolling_overlap = (rolling_overlap + batch_relations)[
                    -self.overlap_size :
                ]

            batch_type_counts = Counter(
                item.relation_type.value for item in batch_relations
            )
            batch_elapsed_ms = int((time.perf_counter() - batch_started_at) * 1000)
            logger.info(
                "滑窗批次完成 批次=%d/%d 消息数=%d 召回会话=%d 关系分布=%s 耗时=%dms 已写库=%s",
                batch_index,
                len(batches),
                len(raw_batch),
                len(selected_sessions),
                dict(batch_type_counts),
                batch_elapsed_ms,
                "是" if write else "否",
            )

        # Stage-1b: 日终双向差集 Reflection（全批结束后强制收尾，纯内存对账，Append-only 补漏）
        reflect_stats: Dict[str, Any] = {}
        if self.post_reflector is not None and all_relations:
            reflect_platform_key = all_relations[0].platform_key
            reflect_group_id = all_relations[0].group_id
            reflect_outcome: ReflectRunOutcome = self.post_reflector.reflect(
                all_relations=all_relations,
                sessions_by_thread=all_sessions_by_thread,
                ack_backfiller=self.ack_backfiller,
                platform_key=reflect_platform_key,
                group_id=reflect_group_id,
                relation_repository=relation_repository if write else None,
                write=write,
            )
            if write:
                assert relation_repository is not None
                assert session_repository is not None
                if reflect_outcome.updated_relations:
                    relation_repository.upsert_relations(reflect_outcome.updated_relations)
                if reflect_outcome.touched_sessions:
                    session_repository.upsert_sessions(reflect_outcome.touched_sessions)
                if reflect_outcome.decisions:
                    rel_by_mid = {r.message_id: r for r in all_relations}
                    target_rels = [
                        rel_by_mid[mid]
                        for mid in reflect_outcome.target_ids
                        if mid in rel_by_mid
                    ]
                    reflect_tracer = effective_recorder.bind(
                        stage="relation",
                        step="reflect",
                        platform_key=reflect_platform_key,
                        group_id=reflect_group_id,
                    )
                    reflect_tracer.record(
                        target_rels,
                        reflect_outcome.decisions,
                        llm=reflect_outcome.llm_meta,
                        context={
                            "orphanPoolInitial": reflect_outcome.orphan_pool_initial,
                            "orphanPoolRemaining": reflect_outcome.orphan_pool_remaining,
                            "targetCount": len(reflect_outcome.target_ids),
                            "reconciledCount": reflect_outcome.reconciled_count,
                            "addedLinksCount": reflect_outcome.added_links_count,
                        },
                    )
            reflect_usage = (reflect_outcome.llm_meta or {}).get("usage") or {}
            reflect_stats = {
                "targetCount": len(reflect_outcome.target_ids),
                "reconciledCount": reflect_outcome.reconciled_count,
                "addedLinksCount": reflect_outcome.added_links_count,
                "orphanPoolInitial": reflect_outcome.orphan_pool_initial,
                "orphanPoolRemaining": reflect_outcome.orphan_pool_remaining,
                "callCount": int((reflect_outcome.llm_meta or {}).get("callCount", 0)),
                "errorCount": int((reflect_outcome.llm_meta or {}).get("errorCount", 0)),
                "totalTokens": int(reflect_usage.get("totalTokens", 0)),
                "latencyMs": int((reflect_outcome.llm_meta or {}).get("latencyMs", 0)),
            }

        elapsed_ms = int((time.perf_counter() - started_at) * 1000)
        return PipelineRunResult(
            relations=all_relations,
            batch_count=len(batches),
            stale_expired_count=total_stale_expired,
            final_cursor=final_cursor,
            active_sessions=list(sessions_by_thread.values()),
            elapsed_ms=elapsed_ms,
            llm_stats=self.disentangler.stats.to_dict(),
            unconfigured_internal_ids=list(
                self.staff_directory.unconfigured_internal_ids
            ),
            cold_recalled_count=total_cold_recalled,
            reflect_stats=reflect_stats,
        )


def build_summary(
    result: PipelineRunResult,
    sample_limit: int = 20,
    written: bool = False,
) -> Dict[str, Any]:
    type_counts = Counter(item.relation_type.value for item in result.relations)
    session_status_counts = Counter(s.status.value for s in result.active_sessions)
    return {
        "totalCount": len(result.relations),
        "batchCount": result.batch_count,
        "relationTypeCounts": dict(type_counts),
        "staleExpiredCount": result.stale_expired_count,
        "coldRecalledCount": result.cold_recalled_count,
        "activeSessionCount": len(result.active_sessions),
        "sessionStatusCounts": dict(session_status_counts),
        "elapsedMs": result.elapsed_ms,
        "llm": result.llm_stats,
        "reflect": result.reflect_stats,
        "unconfiguredInternalIds": result.unconfigured_internal_ids,
        "written": written,
        "sample": [
            RelationRepository.to_document(item)
            for item in result.relations[:sample_limit]
        ],
    }


def write_relations_jsonl(
    file_path: str, relations: Iterable[MessageRelation]
) -> None:
    path = Path(file_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        for rel in relations:
            doc = RelationRepository.to_document(rel)
            file.write(json.dumps(doc, ensure_ascii=False) + "\n")


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Stage-1 WeCom group chat disentanglement (LLM sliding window)"
    )
    parser.add_argument("--platform-key", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument(
        "--date",
        dest="target_date",
        default=None,
        help="单日 YYYY-MM-DD 或日期范围 YYYY-MM-DD~YYYY-MM-DD（含首尾，按天串行，与 --start/--end 互斥）",
    )
    parser.add_argument(
        "--start",
        "--start-time",
        dest="start_create_time",
        default=None,
        help="Optional window start createTime (omit for cursor continuation mode)",
    )
    parser.add_argument(
        "--end",
        "--end-time",
        dest="end_create_time",
        default=None,
        help="Optional window end createTime",
    )
    parser.add_argument("--batch-size", type=int, default=25)
    parser.add_argument("--max-batch-size", type=int, default=30)
    parser.add_argument("--overlap-size", type=int, default=12)
    parser.add_argument("--max-sessions", type=int, default=50)
    parser.add_argument("--ttl-hours", type=float, default=1.0)
    parser.add_argument(
        "--max-lifetime-minutes",
        type=float,
        default=120.0,
        help="会话进入无引用热池的最大存活分钟数（0 表示关闭上限）",
    )
    parser.add_argument("--cooling-minutes", type=float, default=10.0)
    parser.add_argument("--cold-recall-hours", type=float, default=24.0)
    parser.add_argument(
        "--review-stage",
        choices=["off", "r1", "r2", "all"],
        default="off",
        help="Phase 2 代码路由定向复核开关（默认 off）",
    )
    parser.add_argument(
        "--review-max-per-batch",
        type=int,
        default=10,
        help="单批送入定向复核的最大消息条数（默认 10）",
    )
    parser.add_argument(
        "--review-thinking",
        choices=["on", "off"],
        default="off",
        help="定向复核轮是否开启思考模式（默认 off）",
    )
    parser.add_argument("--sample-limit", type=int, default=20)
    parser.add_argument(
        "--output-jsonl",
        default=None,
        help="Optional output JSONL path for 14-field relation records",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Persist results to MongoDB (default is dry-run with zero DB writes)",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="单日 --write 时目标日期已有数据，显式允许先联动清理旧关系/会话/分析日志/工单再重跑",
    )
    return parser


def run(
    argv: Optional[Sequence[str]] = None,
    repositories_factory: Callable = create_repositories,
    staff_directory_factory: Callable[[], StaffUserDirectory] = create_staff_directory,
    disentangler_factory: Callable[[], LlmDisentangler] = create_disentangler,
    retriever_factory: Callable[[], SessionRetriever] = BM25SessionRetriever,
    reflector_factory: Optional[Callable[[Any], Optional[PostRunReflector]]] = None,
) -> Dict[str, Any]:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)

    if args.target_date:
        if args.start_create_time or args.end_create_time:
            parser.error("--date cannot be combined with --start / --end")
        try:
            dates = parse_date_range(args.target_date)
        except ValueError as err:
            parser.error(
                f"Invalid --date format (expected YYYY-MM-DD or YYYY-MM-DD~YYYY-MM-DD): {err}"
            )
        if len(dates) > 1:
            day_summaries: List[Dict[str, Any]] = []
            total_messages = 0
            total_tokens = 0
            total_elapsed_ms = 0
            for idx, day in enumerate(dates, 1):
                logger.info(
                    "========== 日期范围进度 %d/%d groupId=%s date=%s ==========",
                    idx,
                    len(dates),
                    args.group_id,
                    day,
                )
                day_args = argparse.Namespace(**vars(args))
                day_args.target_date = day
                day_summary = _run_with_args(
                    day_args,
                    parser=parser,
                    repositories_factory=repositories_factory,
                    staff_directory_factory=staff_directory_factory,
                    disentangler_factory=disentangler_factory,
                    retriever_factory=retriever_factory,
                    reflector_factory=reflector_factory,
                )
                day_summaries.append({"date": day, **day_summary})
                total_messages += int(day_summary.get("totalCount", 0))
                total_elapsed_ms += int(day_summary.get("elapsedMs", 0))
                total_tokens += int((day_summary.get("llm") or {}).get("totalTokens", 0))
                total_tokens += int(
                    (day_summary.get("reflect") or {}).get("totalTokens", 0)
                )
            logger.info(
                "日期范围全部完成 groupId=%s 范围=%s~%s 天数=%d 总消息=%d 总Token=%s 总耗时=%s 已写库=%s",
                args.group_id,
                dates[0],
                dates[-1],
                len(dates),
                total_messages,
                f"{total_tokens:,}",
                _format_duration_mmss(total_elapsed_ms),
                "是" if args.write else "否",
            )
            return {
                "dateRange": f"{dates[0]}~{dates[-1]}",
                "days": day_summaries,
                "totalCount": total_messages,
                "totalTokens": total_tokens,
                "elapsedMs": total_elapsed_ms,
                "written": bool(args.write),
            }
        args.target_date = dates[0]

    return _run_with_args(
        args,
        parser=parser,
        repositories_factory=repositories_factory,
        staff_directory_factory=staff_directory_factory,
        disentangler_factory=disentangler_factory,
        retriever_factory=retriever_factory,
        reflector_factory=reflector_factory,
    )


def _run_with_args(
    args: argparse.Namespace,
    *,
    parser: argparse.ArgumentParser,
    repositories_factory: Callable = create_repositories,
    staff_directory_factory: Callable[[], StaffUserDirectory] = create_staff_directory,
    disentangler_factory: Callable[[], LlmDisentangler] = create_disentangler,
    retriever_factory: Callable[[], SessionRetriever] = BM25SessionRetriever,
    reflector_factory: Optional[Callable[[Any], Optional[PostRunReflector]]] = None,
) -> Dict[str, Any]:
    if args.target_date:
        if args.start_create_time or args.end_create_time:
            parser.error("--date cannot be combined with --start / --end")
        try:
            args.start_create_time, args.end_create_time = _expand_date_to_window(
                args.target_date
            )
        except ValueError:
            parser.error(f"Invalid --date format (expected YYYY-MM-DD): {args.target_date}")

    if args.start_create_time and not args.end_create_time:
        parser.error("--end / --end-time is required when --start / --start-time is set")
    target_window_date: Optional[str] = None
    if args.start_create_time and args.write:
        try:
            target_window_date = _resolve_single_day_date(
                args.start_create_time, args.end_create_time
            )
        except ValueError as err:
            parser.error(str(err))

    repos = repositories_factory()
    task_repo = None
    if len(repos) == 6:
        message_repo, relation_repo, cursor_repo, session_repo, raw_trace_recorder, task_repo = repos
    elif len(repos) == 5:
        message_repo, relation_repo, cursor_repo, session_repo, raw_trace_recorder = repos
    else:
        message_repo, relation_repo, cursor_repo, session_repo = repos
        raw_trace_recorder = None
    active_trace_recorder: TraceRecorder = (
        raw_trace_recorder
        if (args.write and raw_trace_recorder is not None)
        else NullTraceRecorder()
    )

    ttl_ms = int(args.ttl_hours * 3600 * 1000)
    max_lifetime_ms = (
        int(args.max_lifetime_minutes * 60 * 1000)
        if args.max_lifetime_minutes and args.max_lifetime_minutes > 0
        else None
    )
    cooling_ms = int(args.cooling_minutes * 60 * 1000)
    cold_recall_ms = int(args.cold_recall_hours * 3600 * 1000)

    initial_sessions: List[ActiveSession] = []
    initial_overlap: List[MessageRelation] = []

    if args.start_create_time:
        # 指定时间窗模式（dry-run 或 --write 精确区间重跑/分批跑）
        logger.info(
            "启动关系解缠 模式=时间窗 platformKey=%s groupId=%s start=%s end=%s write=%s",
            args.platform_key,
            args.group_id,
            args.start_create_time,
            args.end_create_time,
            "是" if args.write else "否",
        )
        records = list(
            message_repo.find_messages(
                platform_key=args.platform_key,
                group_id=args.group_id,
                start_create_time=args.start_create_time,
                end_create_time=args.end_create_time,
            )
        )
        if args.write and target_window_date is not None:
            count_fn = getattr(relation_repo, "count_relations_by_date", None)
            existing_count = (
                count_fn(
                    platform_key=args.platform_key,
                    group_id=args.group_id,
                    date=target_window_date,
                )
                if callable(count_fn)
                else 0
            )
            if existing_count > 0 and not args.overwrite:
                msg = (
                    f"目标日期已存在 {existing_count} 条 messagerelation 记录"
                    f"（platformKey={args.platform_key}, groupId={args.group_id}, date={target_window_date}），"
                    "已拒绝写入以防误删。如确认清理旧数据并重跑，请显式传入 --overwrite。"
                )
                logger.error(msg)
                raise RuntimeError(msg)

            if args.overwrite:
                deleted_rels = relation_repo.delete_relations_by_date(
                    platform_key=args.platform_key,
                    group_id=args.group_id,
                    date=target_window_date,
                )
                deleted_sess = session_repo.delete_sessions_by_date(
                    platform_key=args.platform_key,
                    group_id=args.group_id,
                    date=target_window_date,
                )
                deleted_logs = active_trace_recorder.delete_by_date(
                    stage=["relation", "task"],
                    platform_key=args.platform_key,
                    group_id=args.group_id,
                    date=target_window_date,
                )
                deleted_tasks = 0
                if task_repo is not None and hasattr(task_repo, "delete_tasks_by_occur_date"):
                    deleted_tasks = task_repo.delete_tasks_by_occur_date(
                        platform_key=args.platform_key,
                        group_id=args.group_id,
                        date=target_window_date,
                    )
                logger.info(
                    "单日 --overwrite 联动预清理完成 date=%s 删除关系=%d 删除会话=%d 删除分析日志=%d 删除工单=%d",
                    target_window_date,
                    deleted_rels,
                    deleted_sess,
                    deleted_logs,
                    deleted_tasks,
                )
        if records and args.write:
            first = records[0]
            initial_overlap = relation_repo.find_recent_relations(
                platform_key=args.platform_key,
                group_id=args.group_id,
                limit=args.overlap_size,
                before_send_time_mil=first.send_time_mil,
                before_message_id=first.message_id,
            )
            initial_sessions = session_repo.find_active_and_cooling(
                platform_key=args.platform_key,
                group_id=args.group_id,
                batch_start_mil=first.send_time_mil,
                ttl_ms=ttl_ms,
                cooling_ms=cooling_ms,
                max_lifetime_ms=max_lifetime_ms,
            )
            logger.info(
                "加载时间窗前文上下文 活跃会话=%d Overlap=%d",
                len(initial_sessions),
                len(initial_overlap),
            )
    else:
        # 默认游标续跑模式
        cursor = cursor_repo.get_cursor(args.platform_key, args.group_id)
        logger.info(
            "启动关系解缠 模式=游标续跑 platformKey=%s groupId=%s 游标=%s end=%s write=%s",
            args.platform_key,
            args.group_id,
            (
                f"({cursor.last_processed_send_time_mil}, {cursor.last_processed_message_id})"
                if cursor is not None
                else "无(首次运行)"
            ),
            args.end_create_time or "最新",
            "是" if args.write else "否",
        )
        records = list(
            message_repo.find_messages_after_cursor(
                platform_key=args.platform_key,
                group_id=args.group_id,
                cursor=cursor,
                end_create_time=args.end_create_time,
            )
        )
        if records:
            first = records[0]
            initial_overlap = relation_repo.find_recent_relations(
                platform_key=args.platform_key,
                group_id=args.group_id,
                limit=args.overlap_size,
                before_send_time_mil=first.send_time_mil,
                before_message_id=first.message_id,
            )
            initial_sessions = session_repo.find_active_and_cooling(
                platform_key=args.platform_key,
                group_id=args.group_id,
                batch_start_mil=first.send_time_mil,
                ttl_ms=ttl_ms,
                cooling_ms=cooling_ms,
                max_lifetime_ms=max_lifetime_ms,
            )
            logger.info(
                "加载续跑状态 活跃会话=%d Overlap=%d",
                len(initial_sessions),
                len(initial_overlap),
            )
        else:
            logger.info("游标之后无新消息，跳过执行")

    # 索引统一由 DBA/运维按 scripts/init_mongo_indexes.js 提前创建，运行时保持纯读写（不执行 DDL）

    disentangler = disentangler_factory()
    review_stage: Optional[ReviewStage] = None
    if args.review_stage != "off":
        review_client = OpenAI(
            api_key=os.getenv("QWEN_API_KEY"),
            base_url=os.getenv(
                "QWEN_BASE_URL",
                "https://maas.qianwenaiapi.com/compatible-mode/v1",
            ),
        )
        review_stage = ReviewStage(
            openai_client=review_client,
            model=disentangler.model,
            mode=args.review_stage,
            max_per_batch=args.review_max_per_batch,
            enable_thinking=(args.review_thinking == "on"),
            temperature=disentangler.temperature,
        )

    post_reflector: Optional[PostRunReflector] = None
    if reflector_factory is not None:
        post_reflector = reflector_factory(disentangler)
    elif disentangler_factory is create_disentangler:
        post_reflector = PostRunReflector.from_env(
            model=disentangler.model,
            temperature=disentangler.temperature,
            lookback_ms=DEFAULT_REFLECT_LOOKBACK_MS,
        )

    pipeline = DisentanglePipeline(
        staff_directory=staff_directory_factory(),
        disentangler=disentangler,
        retriever=retriever_factory(),
        slicer=TimeGapBatchSlicer(
            target_batch_size=args.batch_size,
            max_batch_size=args.max_batch_size,
        ),
        overlap_size=args.overlap_size,
        max_sessions=args.max_sessions,
        ttl_ms=ttl_ms,
        cooling_ms=cooling_ms,
        cold_recall_ms=cold_recall_ms,
        max_lifetime_ms=max_lifetime_ms,
        review_stage=review_stage,
        post_reflector=post_reflector,
    )

    result = pipeline.process(
        records=records,
        initial_sessions=initial_sessions,
        initial_overlap=initial_overlap,
        write=args.write,
        relation_repository=relation_repo if args.write else None,
        session_repository=session_repo if args.write else None,
        cursor_repository=cursor_repo if args.write else None,
        trace_recorder=active_trace_recorder,
    )

    if args.output_jsonl:
        write_relations_jsonl(args.output_jsonl, result.relations)

    summary = build_summary(result, sample_limit=args.sample_limit, written=args.write)
    reflect_info = summary.get("reflect") or {}
    total_tokens_all = int(summary["llm"]["totalTokens"]) + int(
        reflect_info.get("totalTokens", 0)
    )
    reflect_suffix = ""
    if reflect_info.get("callCount", 0) > 0:
        reflect_suffix = (
            f" 反思补漏={reflect_info.get('reconciledCount', 0)}"
            f"(+{reflect_info.get('addedLinksCount', 0)}线)"
        )
    logger.info(
        "关系解缠完成 总消息=%d 批次数=%d 关系分布=%s%s LLM调用=%d Token=%s 耗时=%s 已写库=%s",
        summary["totalCount"],
        summary["batchCount"],
        summary["relationTypeCounts"],
        reflect_suffix,
        int(summary["llm"]["callCount"]) + int(reflect_info.get("callCount", 0)),
        f"{total_tokens_all:,}",
        _format_duration_mmss(summary["elapsedMs"]),
        "是" if summary["written"] else "否",
    )
    return summary


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    run()


__all__ = [
    "DisentanglePipeline",
    "PipelineRunResult",
    "build_summary",
    "create_disentangler",
    "create_repositories",
    "create_staff_directory",
    "main",
    "run",
    "timestamped_debug_file",
    "write_relations_jsonl",
]
