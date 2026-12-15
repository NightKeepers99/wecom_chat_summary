"""Stage-1 / Stage-2 共用的 LLM 分析日志追踪器（Null Object + Facade + .bind()）。

写入集合：message_analysis_logs（不自动建索引，索引由人工在 MongoDB 中创建）。
"""

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Mapping, Optional, Protocol, Sequence, Union


logger = logging.getLogger(__name__)

_LOCAL_TZ = timezone(timedelta(hours=8))

DEFAULT_ANALYSIS_LOG_COLLECTION = "message_analysis_logs"
DEFAULT_TRACE_TTL_DAYS = 15
MAX_REASONING_CHARS = 65536
_TRUNCATED_SUFFIX = "\n...[truncated]"


def now_local_str() -> str:
    """返回东八区当前时间字符串（YYYY-MM-DD HH:MM:SS）。"""
    return datetime.now(_LOCAL_TZ).strftime("%Y-%m-%d %H:%M:%S")


def resolve_trace_ttl_days(default: int = DEFAULT_TRACE_TTL_DAYS) -> int:
    """从环境变量 LLM_TRACE_TTL_DAYS 读取保留天数；<=0 表示不写 expireAt（永久保留）。"""
    raw = os.getenv("LLM_TRACE_TTL_DAYS")
    if raw is None:
        return default
    cleaned = raw.strip()
    if not cleaned:
        return default
    try:
        return max(0, int(cleaned))
    except ValueError:
        logger.warning("无效的 LLM_TRACE_TTL_DAYS=%r，回退默认值 %d", raw, default)
        return default


def extract_token_usage(completion: Any) -> Dict[str, int]:
    """统一提取 OpenAI / Kimi / Qwen 兼容响应体的 Token 统计。"""
    usage = getattr(completion, "usage", None) if completion is not None else None
    if usage is None:
        return {"promptTokens": 0, "completionTokens": 0, "totalTokens": 0}
    prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
    completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
    total_tokens = int(
        getattr(usage, "total_tokens", prompt_tokens + completion_tokens) or 0
    )
    return {
        "promptTokens": prompt_tokens,
        "completionTokens": completion_tokens,
        "totalTokens": total_tokens,
    }


def extract_reasoning_content(
    completion: Any,
    max_chars: int = MAX_REASONING_CHARS,
) -> Optional[str]:
    """兼容提取 OpenAI / Kimi / Qwen 思考链文本；无思考或为空时返回 None。"""
    if completion is None:
        return None
    choices = getattr(completion, "choices", None)
    if not choices:
        return None
    first_choice = choices[0]
    message = getattr(first_choice, "message", None)
    if message is None:
        return None

    raw = getattr(message, "reasoning_content", None)
    if raw is None:
        model_extra = getattr(message, "model_extra", None)
        if isinstance(model_extra, Mapping):
            raw = model_extra.get("reasoning_content")
    if raw is None and isinstance(message, Mapping):
        raw = message.get("reasoning_content")

    if not isinstance(raw, str):
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    return truncate_reasoning_content(cleaned, max_chars=max_chars)


def truncate_reasoning_content(
    text: Optional[str],
    max_chars: int = MAX_REASONING_CHARS,
) -> Optional[str]:
    """对思考链文本做安全长度截断；为空返回 None。"""
    if not text:
        return None
    cleaned = text.strip()
    if not cleaned:
        return None
    if max_chars > 0 and len(cleaned) > max_chars:
        keep = max(0, max_chars - len(_TRUNCATED_SUFFIX))
        return cleaned[:keep] + _TRUNCATED_SUFFIX
    return cleaned


def _extract_date_from_str(value: Any) -> str:
    text = str(value or "").strip()
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    return ""


def _extract_targets_and_date(
    targets: Any,
    explicit_date: Optional[str] = None,
) -> tuple[List[int], str]:
    """从 targets 自动提取 targetIds（int 列表）和业务 date（YYYY-MM-DD）。"""
    target_ids: List[int] = []
    inferred_date = _extract_date_from_str(explicit_date)

    if targets is None:
        return target_ids, inferred_date

    # 支持单个对象（如 Stage-2 的 ThreadBundle：有 thread_id / message_ids / task_occur_time）
    if not isinstance(targets, (list, tuple, set)):
        if isinstance(targets, int):
            return [targets], inferred_date
        tid = getattr(targets, "thread_id", None)
        if tid is not None:
            target_ids.append(int(tid))
        msg_ids = getattr(targets, "message_ids", None)
        if isinstance(msg_ids, Iterable):
            for mid in msg_ids:
                val = int(mid)
                if val not in target_ids:
                    target_ids.append(val)
        elif getattr(targets, "message_id", None) is not None:
            val = int(getattr(targets, "message_id"))
            if val not in target_ids:
                target_ids.append(val)
        if not inferred_date:
            for attr in ("date", "create_time", "task_occur_time", "send_time"):
                candidate = _extract_date_from_str(getattr(targets, attr, None))
                if candidate:
                    inferred_date = candidate
                    break
        return target_ids, inferred_date

    # 支持对象列表或整数列表（如 Stage-1 的 batch_relations 或 batch_ids）
    for item in targets:
        if isinstance(item, int):
            target_ids.append(item)
            continue
        if isinstance(item, Mapping):
            mid = item.get("messageId") or item.get("message_id") or item.get("id")
            if mid is not None:
                target_ids.append(int(mid))
            if not inferred_date:
                for key in ("date", "createTime", "create_time", "sendTime", "send_time"):
                    candidate = _extract_date_from_str(item.get(key))
                    if candidate:
                        inferred_date = candidate
                        break
            continue
        mid = getattr(item, "message_id", None)
        if mid is not None:
            target_ids.append(int(mid))
        if not inferred_date:
            for attr in ("date", "create_time", "send_time"):
                candidate = _extract_date_from_str(getattr(item, attr, None))
                if candidate:
                    inferred_date = candidate
                    break

    return target_ids, inferred_date


def _normalize_decisions(decisions: Any) -> Any:
    """自动调用对象上的 to_trace_dict() 或 model_dump()，生成可落库结构。"""
    if decisions is None:
        return []
    if isinstance(decisions, (list, tuple)):
        return [_normalize_single_decision(item) for item in decisions]
    return _normalize_single_decision(decisions)


def _normalize_single_decision(item: Any) -> Any:
    if hasattr(item, "to_trace_dict") and callable(item.to_trace_dict):
        return item.to_trace_dict()
    if hasattr(item, "model_dump") and callable(item.model_dump):
        return item.model_dump(exclude_none=True)
    if isinstance(item, Mapping):
        return dict(item)
    return item


def _normalize_llm_meta(llm: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """清理 llm JSON 块：自动省略空 reasoningContent 并做安全长度截断。"""
    if not llm:
        return {}
    result = dict(llm)
    reasoning = truncate_reasoning_content(result.get("reasoningContent"))
    if reasoning is None:
        result.pop("reasoningContent", None)
    else:
        result["reasoningContent"] = reasoning
    return result


class TraceRecorder(Protocol):
    """通用 LLM 分析日志记录器协议。"""

    def bind(
        self,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
    ) -> "BoundTraceRecorder":
        ...

    def record(
        self,
        targets: Any,
        decisions: Any,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
        llm: Optional[Mapping[str, Any]] = None,
        context: Optional[Mapping[str, Any]] = None,
        date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        ...

    def delete_by_date(
        self,
        *,
        stage: Optional[Union[str, Sequence[str]]] = None,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        ...

    def find_by_target_id(
        self,
        *,
        stage: str,
        platform_key: str,
        group_id: str,
        target_id: int,
        limit: int = 5,
    ) -> List[Dict[str, Any]]:
        ...


class BoundTraceRecorder:
    """绑定固定上下文（stage / step / platformKey / groupId）的轻量门面，循环内 1 行调用。"""

    def __init__(
        self,
        recorder: TraceRecorder,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
    ):
        self._recorder = recorder
        self.stage = stage
        self.step = step
        self.platform_key = platform_key
        self.group_id = group_id

    def record(
        self,
        targets: Any,
        decisions: Any,
        *,
        llm: Optional[Mapping[str, Any]] = None,
        review_llm: Optional[Mapping[str, Any]] = None,
        context: Optional[Mapping[str, Any]] = None,
        date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        return self._recorder.record(
            targets,
            decisions,
            stage=self.stage,
            step=self.step,
            platform_key=self.platform_key,
            group_id=self.group_id,
            llm=llm,
            review_llm=review_llm,
            context=context,
            date=date,
        )

    def delete_by_date(self, date: str) -> int:
        return self._recorder.delete_by_date(
            stage=self.stage,
            platform_key=self.platform_key,
            group_id=self.group_id,
            date=date,
        )


class NullTraceRecorder:
    """空对象实现（dry-run 或未启用追踪时注入），零写库、零异常。"""

    def bind(
        self,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
    ) -> BoundTraceRecorder:
        return BoundTraceRecorder(
            self,
            stage=stage,
            step=step,
            platform_key=platform_key,
            group_id=group_id,
        )

    def record(
        self,
        targets: Any,
        decisions: Any,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
        llm: Optional[Mapping[str, Any]] = None,
        review_llm: Optional[Mapping[str, Any]] = None,
        context: Optional[Mapping[str, Any]] = None,
        date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        return None

    def delete_by_date(
        self,
        *,
        stage: Optional[Union[str, Sequence[str]]] = None,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        return 0

    def find_by_target_id(
        self,
        *,
        stage: str,
        platform_key: str,
        group_id: str,
        target_id: int,
        limit: int = 5,
    ) -> List[Dict[str, Any]]:
        return []


class MongoTraceRecorder:
    """MongoDB 门面 + 仓储实现（写入 message_analysis_logs，写库失败不阻断主流程）。"""

    def __init__(
        self,
        collection: Any,
        ttl_days: Optional[int] = None,
    ):
        self.collection = collection
        self.ttl_days = (
            resolve_trace_ttl_days() if ttl_days is None else max(0, int(ttl_days))
        )

    def bind(
        self,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
    ) -> BoundTraceRecorder:
        return BoundTraceRecorder(
            self,
            stage=stage,
            step=step,
            platform_key=platform_key,
            group_id=group_id,
        )

    def build_document(
        self,
        targets: Any,
        decisions: Any,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
        llm: Optional[Mapping[str, Any]] = None,
        review_llm: Optional[Mapping[str, Any]] = None,
        context: Optional[Mapping[str, Any]] = None,
        date: Optional[str] = None,
    ) -> Dict[str, Any]:
        target_ids, inferred_date = _extract_targets_and_date(targets, explicit_date=date)
        now_str = now_local_str()
        date_val = inferred_date or now_str[:10]

        doc: Dict[str, Any] = {
            "stage": stage,
            "step": step,
            "platformKey": platform_key,
            "groupId": group_id,
            "date": date_val,
            "createTime": now_str,
            "updateTime": now_str,
            "targetIds": target_ids,
            "llm": _normalize_llm_meta(llm),
            "context": dict(context) if context else {},
            "decisions": _normalize_decisions(decisions),
        }
        if review_llm:
            doc["reviewLlm"] = dict(review_llm)
        if self.ttl_days > 0:
            doc["expireAt"] = datetime.now(timezone.utc) + timedelta(days=self.ttl_days)
        return doc

    def record(
        self,
        targets: Any,
        decisions: Any,
        *,
        stage: str,
        step: str,
        platform_key: str,
        group_id: str,
        llm: Optional[Mapping[str, Any]] = None,
        review_llm: Optional[Mapping[str, Any]] = None,
        context: Optional[Mapping[str, Any]] = None,
        date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        try:
            doc = self.build_document(
                targets,
                decisions,
                stage=stage,
                step=step,
                platform_key=platform_key,
                group_id=group_id,
                llm=llm,
                review_llm=review_llm,
                context=context,
                date=date,
            )
            self.collection.insert_one(doc)
            return doc
        except Exception as error:  # noqa: BLE001
            logger.warning(
                "分析日志写入失败（已忽略，不影响主流程） stage=%s step=%s groupId=%s 原因=%s",
                stage,
                step,
                group_id,
                error,
            )
            return None

    def delete_by_date(
        self,
        *,
        stage: Optional[Union[str, Sequence[str]]] = None,
        platform_key: str,
        group_id: str,
        date: str,
    ) -> int:
        try:
            query: Dict[str, Any] = {
                "platformKey": platform_key,
                "groupId": group_id,
                "date": date,
            }
            if isinstance(stage, str) and stage:
                query["stage"] = stage
            elif stage is not None and not isinstance(stage, str):
                stages = [str(s) for s in stage if s]
                if len(stages) == 1:
                    query["stage"] = stages[0]
                elif len(stages) > 1:
                    query["stage"] = {"$in": stages}
            result = self.collection.delete_many(query)
            return int(getattr(result, "deleted_count", 0))
        except Exception as error:  # noqa: BLE001
            logger.warning(
                "清理旧分析日志失败（已忽略） stage=%s groupId=%s date=%s 原因=%s",
                stage,
                group_id,
                date,
                error,
            )
            return 0

    def find_by_target_id(
        self,
        *,
        stage: str,
        platform_key: str,
        group_id: str,
        target_id: int,
        limit: int = 5,
    ) -> List[Dict[str, Any]]:
        cursor = (
            self.collection.find(
                {
                    "stage": stage,
                    "platformKey": platform_key,
                    "groupId": group_id,
                    "targetIds": int(target_id),
                },
                {"_id": 0},
            )
            .sort([("createTime", -1)])
            .limit(max(1, int(limit)))
        )
        return list(cursor)


def create_trace_recorder(
    collection: Any = None,
    *,
    enabled: bool = True,
    ttl_days: Optional[int] = None,
) -> Union[MongoTraceRecorder, NullTraceRecorder]:
    """工厂函数：enabled=False 或 collection=None 时直接返回 NullTraceRecorder。"""
    if not enabled or collection is None:
        return NullTraceRecorder()
    return MongoTraceRecorder(collection, ttl_days=ttl_days)


__all__ = [
    "BoundTraceRecorder",
    "DEFAULT_ANALYSIS_LOG_COLLECTION",
    "DEFAULT_TRACE_TTL_DAYS",
    "MAX_REASONING_CHARS",
    "MongoTraceRecorder",
    "NullTraceRecorder",
    "TraceRecorder",
    "create_trace_recorder",
    "extract_reasoning_content",
    "extract_token_usage",
    "now_local_str",
    "resolve_trace_ttl_days",
    "truncate_reasoning_content",
]
