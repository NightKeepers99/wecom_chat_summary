"""公共模块包（供 wecom_relation 与 wecom_task 共用）。"""

from wecom_common.llm_trace import (
    DEFAULT_ANALYSIS_LOG_COLLECTION,
    DEFAULT_TRACE_TTL_DAYS,
    MAX_REASONING_CHARS,
    BoundTraceRecorder,
    MongoTraceRecorder,
    NullTraceRecorder,
    TraceRecorder,
    create_trace_recorder,
    extract_reasoning_content,
    extract_token_usage,
    now_local_str,
)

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
]
