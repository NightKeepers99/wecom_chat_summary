"""Step 3c: 冷池按需捞回（仅当本批存在引用块且未命中热池时，在 24h 窗口内按引用正文精准捞回）。"""

import logging
import re
from typing import Any, Dict, List, Optional, Sequence, Set

from wecom_relation.domain.models import (
    ActiveSession,
    MessageRelation,
    NormalizedMessage,
    RelationType,
)
from wecom_relation.infrastructure.session_repository import DEFAULT_COLD_RECALL_MS


logger = logging.getLogger(__name__)

_QUOTE_SPLIT_PATTERN = re.compile(r"\n?-{4,}\n?|\n?—{2,}\n?")
_LEADING_QUOTE_SENDER = re.compile(r'^[“"「][^：:\n]{1,30}[：:]\s*')
_AT_MENTION_WITH_PAREN = re.compile(r"@[^\s@]+(?:\([^\)\s]{1,30}\))?")
_SUBSTANTIVE_CHUNK_PATTERN = re.compile(r"[\u4e00-\u9fffA-Za-z0-9：:]{4,}")


def extract_recall_probes(content: str) -> List[str]:
    """从引用块前文中提取核心正文片段，用于冷池反查（兼容双引用/多层引用，外层为图片时自动回退内层）。"""
    probes: List[str] = []
    if not content:
        return probes

    parts = _QUOTE_SPLIT_PATTERN.split(content)
    if len(parts) < 2:
        return probes

    # 依次扫描所有被引用层（去掉最后一段新回复正文），优先外层原始诉求
    for quoted_layer in parts[:-1]:
        quoted_head = quoted_layer.strip()
        cleaned = _LEADING_QUOTE_SENDER.sub("", quoted_head)
        cleaned = _AT_MENTION_WITH_PAREN.sub(" ", cleaned)
        cleaned = cleaned.strip(' "\'“”「」[]')
        if not cleaned or cleaned in ("[图片]", "图片"):
            continue

        chunks = _SUBSTANTIVE_CHUNK_PATTERN.findall(cleaned)
        if chunks:
            probe = max(chunks, key=len)[:16]
        elif len(cleaned) >= 4:
            probe = cleaned[:16]
        else:
            continue
        if probe not in probes:
            probes.append(probe)
    return probes


class ColdSessionRecaller:
    """在热池之外的 24h 冷数据范围内，按引用片段或长单号精准捞回缺失会话。

    - 平时不触发（0 数据库/内存扫描开销）；
    - 捞回的冷会话直接保底加入本批候选，不参与 BM25 淘汰。
    """

    def __init__(
        self,
        cold_recall_ms: int = DEFAULT_COLD_RECALL_MS,
        max_recalled_per_batch: int = 5,
    ):
        self.cold_recall_ms = max(0, int(cold_recall_ms))
        self.max_recalled_per_batch = max(0, int(max_recalled_per_batch))
        self.last_recalled_anchors: Dict[int, MessageRelation] = {}

    @staticmethod
    def _probe_in_hot_or_overlap(
        probe: str,
        hot_sessions: Sequence[ActiveSession],
        overlap_relations: Sequence[MessageRelation],
    ) -> bool:
        for rel in overlap_relations:
            if rel.relation_type != RelationType.UNRESOLVED and probe in str(rel.content):
                return True
        for session in hot_sessions:
            if probe in session.root_preview or probe in session.last_message_preview:
                return True
            if session.topic_summary and probe in session.topic_summary:
                return True
        return False

    def recall(
        self,
        *,
        batch_messages: Sequence[NormalizedMessage],
        hot_sessions: Sequence[ActiveSession],
        overlap_relations: Sequence[MessageRelation],
        batch_start_mil: int,
        platform_key: str,
        group_id: str,
        all_relations_in_memory: Optional[Sequence[MessageRelation]] = None,
        sessions_by_thread_in_memory: Optional[Dict[int, ActiveSession]] = None,
        relation_repository: Optional[Any] = None,
        session_repository: Optional[Any] = None,
    ) -> List[ActiveSession]:
        self.last_recalled_anchors = {}
        if self.cold_recall_ms <= 0 or self.max_recalled_per_batch <= 0:
            return []

        probes: List[str] = []
        seen_probes: Set[str] = set()
        for msg in batch_messages:
            if msg.msg_type_label == "image":
                continue
            for probe in extract_recall_probes(msg.normalized_content):
                if probe not in seen_probes:
                    seen_probes.add(probe)
                    probes.append(probe)

        if not probes:
            return []

        hot_thread_ids = {s.thread_id for s in hot_sessions}
        min_send_time_mil = batch_start_mil - self.cold_recall_ms
        matched_thread_ids: List[int] = []
        matched_anchors: Dict[int, MessageRelation] = {}
        seen_tids: Set[int] = set()

        for probe in probes:
            if len(matched_thread_ids) >= self.max_recalled_per_batch:
                break
            if self._probe_in_hot_or_overlap(probe, hot_sessions, overlap_relations):
                continue

            matched_rel: Optional[MessageRelation] = None
            if relation_repository is not None:
                matched_rel = relation_repository.find_recent_match_for_recall(
                    platform_key=platform_key,
                    group_id=group_id,
                    snippet=probe,
                    before_send_time_mil=batch_start_mil,
                    min_send_time_mil=min_send_time_mil,
                )
            elif all_relations_in_memory is not None:
                for rel in reversed(all_relations_in_memory):
                    if rel.send_time_mil < min_send_time_mil:
                        break
                    if rel.send_time_mil >= batch_start_mil:
                        continue
                    if rel.relation_type == RelationType.UNRESOLVED:
                        continue
                    if probe in str(rel.content):
                        matched_rel = rel
                        break

            if matched_rel is None or len(matched_rel.thread_ids) != 1:
                continue
            tid = matched_rel.thread_ids[0]
            if tid in hot_thread_ids or tid in seen_tids:
                continue
            seen_tids.add(tid)
            matched_thread_ids.append(tid)
            matched_anchors[tid] = matched_rel

        if not matched_thread_ids:
            return []

        recalled: List[ActiveSession] = []
        if session_repository is not None:
            recalled = session_repository.find_sessions_by_thread_ids(
                platform_key=platform_key,
                group_id=group_id,
                thread_ids=matched_thread_ids,
            )
        elif sessions_by_thread_in_memory is not None:
            for tid in matched_thread_ids:
                sess = sessions_by_thread_in_memory.get(tid)
                if sess is not None:
                    recalled.append(sess)

        recalled = [s for s in recalled if s.opened_at_mil <= batch_start_mil]
        final_recalled = recalled[: self.max_recalled_per_batch]
        final_tids = {s.thread_id for s in final_recalled}
        self.last_recalled_anchors = {
            tid: rel for tid, rel in matched_anchors.items() if tid in final_tids
        }
        if final_recalled:
            logger.info(
                "冷池按需捞回 命中会话=%d threadIds=%s",
                len(final_recalled),
                [s.thread_id for s in final_recalled],
            )
        return final_recalled


__all__ = ["ColdSessionRecaller", "extract_recall_probes"]
