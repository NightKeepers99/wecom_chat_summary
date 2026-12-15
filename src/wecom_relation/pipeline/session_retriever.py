"""Step 3: 活跃会话池召回协议 SessionRetriever、BM25SessionRetriever 与 MetadataPriorityRetriever。"""

import logging
import math
import re
from typing import Any, Dict, List, Protocol, Sequence, Set

from rank_bm25 import BM25Okapi

from wecom_relation.domain.models import ActiveSession, NormalizedMessage


logger = logging.getLogger(__name__)

_LONG_NUM_PATTERN = re.compile(r"\d{6,}")
_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_ALNUM_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9_-]{1,}")
_LN2 = math.log(2.0)


class SessionRetriever(Protocol):
    """从活跃会话池中为当前批次筛选送入 LLM 的候选会话。

    默认实现为 BM25SessionRetriever（零分词库 + 指数时间衰减），
    后续可无侵入替换为 BgeRerankerRetriever 或 HybridVectorRetriever。
    """

    def select(
        self,
        active_sessions: Sequence[ActiveSession],
        current_batch: Sequence[NormalizedMessage],
        overlap_messages: Sequence[NormalizedMessage],
        max_sessions: int = 50,
    ) -> List[ActiveSession]:
        ...


def tokenize_for_bm25(text: str) -> List[str]:
    """零分词库提取 BM25 token：长数字整串 + 英文标识 + 中文 2-gram。"""
    tokens: List[str] = []
    if not text:
        return tokens
    for num in _LONG_NUM_PATTERN.findall(text):
        tokens.append(f"num:{num}")
    for word in _ALNUM_PATTERN.findall(text):
        tokens.append(f"en:{word.lower()}")
    for seg in _CJK_RUN_PATTERN.findall(text):
        if len(seg) <= 2:
            tokens.append(seg)
        else:
            for idx in range(len(seg) - 1):
                tokens.append(seg[idx : idx + 2])
    return tokens


class BM25SessionRetriever:
    """基于 BM25Okapi + 指数时间衰减的热池召回器（零硬编码、零分词库）：
    - 热池总数 <= max_sessions（默认 50）：全量直给，跳过 BM25；
    - 超过 max_sessions 时：
      1. 以会话的 participants / mentionedNames / rootPreview / topicSummary 建库；
      2. 拿本批及 Overlap 的每条消息分别计算 BM25 分，每个会话取最高分（避免大 query 稀释）；
      3. 叠加指数时间衰减分：time_weight * 0.5 ** (idle_hours / half_life_hours)，
         既让 BM25 IDF 自动压制高频客服/模板词，又为无关键词短句兜底最新活跃会话。
    """

    def __init__(
        self,
        time_weight: float = 8.0,
        half_life_hours: float = 1.0,
    ):
        self.time_weight = max(0.0, float(time_weight))
        self.half_life_hours = max(0.05, float(half_life_hours))
        self.last_recall_detail: Dict[str, Any] = {}

    @staticmethod
    def _tokenize_session(session: ActiveSession) -> List[str]:
        tokens: List[str] = []
        seen_uids: Set[str] = set()
        for uid in session.participants:
            if uid and uid not in seen_uids:
                seen_uids.add(uid)
                tokens.append(f"uid:{uid}")
        if session.initiator_id and session.initiator_id not in seen_uids:
            tokens.append(f"uid:{session.initiator_id}")

        seen_names: Set[str] = set()
        for name in session.mentioned_names:
            if name and name not in seen_names:
                seen_names.add(name)
                tokens.append(f"at:{name}")
        if session.initiator_name and session.initiator_name not in seen_names:
            tokens.append(f"at:{session.initiator_name}")

        text = session.root_preview
        if session.topic_summary:
            text = f"{text} {session.topic_summary}"
        tokens.extend(tokenize_for_bm25(text))
        return tokens or ["_empty_"]

    @staticmethod
    def _tokenize_message(msg: NormalizedMessage) -> List[str]:
        tokens: List[str] = []
        if msg.record.sender_id:
            tokens.append(f"uid:{msg.record.sender_id}")
        for mention in msg.mentions:
            if mention:
                tokens.append(f"at:{mention}")
        if msg.msg_type_label != "image":
            tokens.extend(tokenize_for_bm25(msg.normalized_content))
        return tokens

    def select(
        self,
        active_sessions: Sequence[ActiveSession],
        current_batch: Sequence[NormalizedMessage],
        overlap_messages: Sequence[NormalizedMessage],
        max_sessions: int = 50,
    ) -> List[ActiveSession]:
        sessions = list(active_sessions)
        if max_sessions <= 0:
            self.last_recall_detail = {
                "hotPoolTotal": len(sessions),
                "hotPoolKeptIds": [],
                "hotPoolDropped": [
                    {"threadId": s.thread_id, "score": 0.0} for s in sessions
                ],
            }
            return []
        if len(sessions) <= max_sessions:
            selected = sorted(sessions, key=lambda s: s.last_active_at_mil, reverse=True)
            self.last_recall_detail = {
                "hotPoolTotal": len(sessions),
                "hotPoolKeptIds": [s.thread_id for s in selected],
                "hotPoolDropped": [],
            }
            return selected

        corpus = [self._tokenize_session(s) for s in sessions]
        bm25 = BM25Okapi(corpus)

        bm25_max = [0.0] * len(sessions)
        query_messages = list(current_batch) + list(overlap_messages)
        for msg in query_messages:
            query_tokens = self._tokenize_message(msg)
            if not query_tokens:
                continue
            scores = bm25.get_scores(query_tokens)
            for idx, score in enumerate(scores):
                val = float(score)
                if val > bm25_max[idx]:
                    bm25_max[idx] = val

        if current_batch:
            ref_time_mil = current_batch[0].record.send_time_mil
        else:
            ref_time_mil = max(s.last_active_at_mil for s in sessions)

        scored = []
        for idx, session in enumerate(sessions):
            idle_hours = max(0.0, (ref_time_mil - session.last_active_at_mil) / 3_600_000.0)
            time_score = self.time_weight * math.exp(
                -_LN2 * idle_hours / self.half_life_hours
            )
            total_score = bm25_max[idx] + time_score
            scored.append((total_score, session.last_active_at_mil, session))

        scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
        selected = [item[2] for item in scored[:max_sessions]]
        dropped = scored[max_sessions:]
        self.last_recall_detail = {
            "hotPoolTotal": len(sessions),
            "hotPoolKeptIds": [s.thread_id for s in selected],
            "hotPoolDropped": [
                {"threadId": item[2].thread_id, "score": round(item[0], 2)}
                for item in dropped
            ],
        }
        top_score = scored[0][0]
        cutoff_score = scored[max_sessions - 1][0]
        logger.info(
            "BM25热池截断 总数=%d 上限=%d 保留=%d 最高分=%.2f 截断线=%.2f",
            len(sessions),
            max_sessions,
            len(selected),
            top_score,
            cutoff_score,
        )
        return selected


class MetadataPriorityRetriever:
    """旧版三档硬分层召回器（保留用于对照评测与单测回归）。"""

    def select(
        self,
        active_sessions: Sequence[ActiveSession],
        current_batch: Sequence[NormalizedMessage],
        overlap_messages: Sequence[NormalizedMessage],
        max_sessions: int = 50,
    ) -> List[ActiveSession]:
        sessions = list(active_sessions)
        if len(sessions) <= max_sessions:
            return sorted(sessions, key=lambda s: s.last_active_at_mil, reverse=True)

        window_sender_ids: Set[str] = {
            msg.record.sender_id for msg in current_batch
        } | {msg.record.sender_id for msg in overlap_messages}

        batch_mentions: Set[str] = set()
        for msg in current_batch:
            batch_mentions.update(msg.mentions)

        tier1: List[ActiveSession] = []
        tier2: List[ActiveSession] = []
        tier3: List[ActiveSession] = []

        for session in sessions:
            session_participants = set(session.participants)
            if session.initiator_id:
                session_participants.add(session.initiator_id)

            if session_participants & window_sender_ids:
                tier1.append(session)
                continue

            session_names = set(session.mentioned_names)
            if session.initiator_name:
                session_names.add(session.initiator_name)
            if batch_mentions and (session_names & batch_mentions):
                tier2.append(session)
                continue

            tier3.append(session)

        tier1.sort(key=lambda s: s.last_active_at_mil, reverse=True)
        tier2.sort(key=lambda s: s.last_active_at_mil, reverse=True)
        tier3.sort(key=lambda s: s.last_active_at_mil, reverse=True)

        selected = (tier1 + tier2 + tier3)[:max_sessions]
        logger.info(
            "活跃池超限触发分层截断 总数=%d 上限=%d Tier1(参与者)=%d Tier2(@提及)=%d Tier3(时间)=%d 最终保留=%d",
            len(sessions),
            max_sessions,
            len(tier1),
            len(tier2),
            len(tier3),
            len(selected),
        )
        return selected


__all__ = [
    "BM25SessionRetriever",
    "MetadataPriorityRetriever",
    "SessionRetriever",
    "tokenize_for_bm25",
]
