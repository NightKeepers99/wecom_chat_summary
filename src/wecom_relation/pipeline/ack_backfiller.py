"""P0-4: Stage-1 裸“稍等”首响回填器（纯代码、零 LLM Token，收口关系归属至 messagerelation.threadIds）。"""

import logging
from typing import Any, Dict, List, Mapping, Optional, Set, Tuple

from wecom_common.ack_utils import (
    is_bare_compensation_ack,
    is_safe_bare_ack_shape,
    is_short_ack_content,
)
from wecom_relation.domain.models import ActiveSession, MessageRelation, RelationType


logger = logging.getLogger(__name__)

DEFAULT_ACK_BACKFILL_WINDOW_MS = 10 * 60 * 1000


class StaffAckBackfiller:
    """当某线程首次收到客服实质回复/完结时，在安全时间窗内将同客服的未决裸短确认回填进 threadIds。

    不变式：
    - 仅回填原为 UNRESOLVED（或已被本回填器回填过）的同客服裸短确认（稍等/收到/好的，无 @）；
    - 回填后归属 1 条线：[t1], parentMessageId=t1, relationType="reply"；
    - 回填后归属 >=2 条线：[t1, t2, ...], parentMessageId=None, relationType="reply"；
    - 同批直接原地更新 batch_relations；跨批同步更新内存 all_relations/rolling_overlap，
      写库模式调用 relation_repository.attach_thread_to_ack 幂等持久化。
    """

    def __init__(self, ack_window_ms: int = DEFAULT_ACK_BACKFILL_WINDOW_MS):
        self.ack_window_ms = max(0, int(ack_window_ms))
        self._backfilled_ack_ids: Set[int] = set()
        self._llm_bare_ack_ids: Set[int] = set()

    def reset(self) -> None:
        self._backfilled_ack_ids.clear()
        self._llm_bare_ack_ids.clear()

    def backfill_batch(
        self,
        *,
        platform_key: str,
        group_id: str,
        batch_relations: List[MessageRelation],
        all_relations: List[MessageRelation],
        rolling_overlap: List[MessageRelation],
        sessions_by_thread: Mapping[int, ActiveSession],
        relation_repository: Optional[Any] = None,
        write: bool = False,
        llm_bare_ack_ids: Optional[Set[int]] = None,
        decisions_by_mid: Optional[Mapping[int, Any]] = None,
    ) -> int:
        if llm_bare_ack_ids:
            self._llm_bare_ack_ids.update(llm_bare_ack_ids)
        if self.ack_window_ms <= 0 or not batch_relations:
            return 0

        batch_idx_by_mid: Dict[int, int] = {
            r.message_id: i for i, r in enumerate(batch_relations)
        }
        all_idx_by_mid: Dict[int, int] = {
            r.message_id: i for i, r in enumerate(all_relations)
        }
        overlap_idx_by_mid: Dict[int, int] = {
            r.message_id: i for i, r in enumerate(rolling_overlap)
        }
        db_thread_cache: Dict[int, List[MessageRelation]] = {}
        backfilled_count = 0

        for rel in list(batch_relations):
            if not rel.user_name.strip():
                continue
            if rel.relation_type in (RelationType.ROOT, RelationType.UNRESOLVED):
                continue
            if not rel.thread_ids or not rel.third_user_id:
                continue
            if is_short_ack_content(rel.content) or (
                rel.message_id in self._llm_bare_ack_ids
                and is_safe_bare_ack_shape(rel.content)
            ):
                continue

            reply_order = (rel.send_time_mil, rel.message_id)
            for tid in rel.thread_ids:
                thread_msgs = self._collect_prior_thread_messages(
                    platform_key=platform_key,
                    group_id=group_id,
                    thread_id=tid,
                    before_order=reply_order,
                    all_relations=all_relations,
                    batch_relations=batch_relations,
                    relation_repository=relation_repository if write else None,
                    db_thread_cache=db_thread_cache,
                )

                # 若该线程此前已有任意客服回复（含已有短确认），无需重复回填
                has_prior_staff = any(
                    m.message_id != tid and bool(m.user_name.strip())
                    for m in thread_msgs
                )
                if has_prior_staff:
                    continue

                anchor_start_mil = self._resolve_anchor_start_mil(
                    thread_id=tid,
                    thread_msgs=thread_msgs,
                    sessions_by_thread=sessions_by_thread,
                )
                if anchor_start_mil is None or anchor_start_mil >= rel.send_time_mil:
                    continue

                window_start = max(
                    anchor_start_mil, rel.send_time_mil - self.ack_window_ms
                )
                if window_start >= rel.send_time_mil:
                    continue

                ack = self._find_earliest_candidate_ack(
                    platform_key=platform_key,
                    group_id=group_id,
                    third_user_id=rel.third_user_id,
                    window_start=window_start,
                    window_end=rel.send_time_mil,
                    all_relations=all_relations,
                    batch_relations=batch_relations,
                    relation_repository=relation_repository if write else None,
                )
                if ack is None or tid in ack.thread_ids:
                    continue

                new_tids = tuple(dict.fromkeys([*ack.thread_ids, tid]))
                new_parent = new_tids[0] if len(new_tids) == 1 else None
                updated_ack = MessageRelation(
                    platform_key=ack.platform_key,
                    group_id=ack.group_id,
                    message_id=ack.message_id,
                    thread_ids=new_tids,
                    parent_message_id=new_parent,
                    relation_type=RelationType.REPLY,
                    session_id=ack.session_id,
                    third_user_id=ack.third_user_id,
                    user_name=ack.user_name,
                    message_type=ack.message_type,
                    content=ack.content,
                    create_time=ack.create_time,
                    send_time=ack.send_time,
                    send_time_mil=ack.send_time_mil,
                )
                self._backfilled_ack_ids.add(ack.message_id)

                if ack.message_id in batch_idx_by_mid:
                    batch_relations[batch_idx_by_mid[ack.message_id]] = updated_ack
                    if decisions_by_mid and ack.message_id in decisions_by_mid:
                        dec = decisions_by_mid[ack.message_id]
                        prev_bf = getattr(dec, "_ack_backfill_info", None) or {}
                        triggers = list(prev_bf.get("triggerMessageIds") or [])
                        if rel.message_id not in triggers:
                            triggers.append(rel.message_id)
                        dec._ack_backfill_info = {
                            "applied": True,
                            "triggerMessageId": triggers[0],
                            "triggerMessageIds": triggers,
                            "parentMessageId": new_parent,
                            "threadIds": list(new_tids),
                        }
                else:
                    if ack.message_id in all_idx_by_mid:
                        all_relations[all_idx_by_mid[ack.message_id]] = updated_ack
                    if ack.message_id in overlap_idx_by_mid:
                        rolling_overlap[overlap_idx_by_mid[ack.message_id]] = updated_ack
                    if (
                        write
                        and relation_repository is not None
                        and hasattr(relation_repository, "attach_thread_to_ack")
                    ):
                        db_updated = relation_repository.attach_thread_to_ack(
                            platform_key=platform_key,
                            group_id=group_id,
                            ack_message_id=ack.message_id,
                            thread_id=tid,
                        )
                        if db_updated is not None:
                            if ack.message_id in all_idx_by_mid:
                                all_relations[all_idx_by_mid[ack.message_id]] = db_updated
                            if ack.message_id in overlap_idx_by_mid:
                                rolling_overlap[overlap_idx_by_mid[ack.message_id]] = db_updated

                backfilled_count += 1
                logger.debug(
                    "Stage-1 裸稍等首响回填 ackMessageId=%d threadId=%d threadIds=%s",
                    ack.message_id,
                    tid,
                    list(new_tids),
                )

        if backfilled_count > 0:
            logger.info("Stage-1 裸稍等首响回填完成 命中回填数=%d", backfilled_count)
        return backfilled_count

    @staticmethod
    def _collect_prior_thread_messages(
        *,
        platform_key: str,
        group_id: str,
        thread_id: int,
        before_order: Tuple[int, int],
        all_relations: List[MessageRelation],
        batch_relations: List[MessageRelation],
        relation_repository: Optional[Any],
        db_thread_cache: Dict[int, List[MessageRelation]],
    ) -> List[MessageRelation]:
        by_mid: Dict[int, MessageRelation] = {}
        has_root = False
        for source in (all_relations, batch_relations):
            for m in source:
                if thread_id in m.thread_ids and (m.send_time_mil, m.message_id) < before_order:
                    by_mid[m.message_id] = m
                    if m.message_id == thread_id or m.relation_type == RelationType.ROOT:
                        has_root = True

        if (
            not has_root
            and relation_repository is not None
            and hasattr(relation_repository, "find_thread_relations")
        ):
            if thread_id not in db_thread_cache:
                db_thread_cache[thread_id] = relation_repository.find_thread_relations(
                    platform_key=platform_key,
                    group_id=group_id,
                    thread_id=thread_id,
                )
            for m in db_thread_cache[thread_id]:
                if (m.send_time_mil, m.message_id) < before_order and m.message_id not in by_mid:
                    by_mid[m.message_id] = m

        return sorted(by_mid.values(), key=lambda m: (m.send_time_mil, m.message_id))

    @staticmethod
    def _resolve_anchor_start_mil(
        *,
        thread_id: int,
        thread_msgs: List[MessageRelation],
        sessions_by_thread: Mapping[int, ActiveSession],
    ) -> Optional[int]:
        root: Optional[MessageRelation] = None
        for m in thread_msgs:
            if m.message_id == thread_id or m.relation_type == RelationType.ROOT:
                root = m
                break
        if root is not None:
            if not root.user_name.strip():
                return root.send_time_mil
            for m in thread_msgs:
                if m.message_id != root.message_id and not m.user_name.strip():
                    return m.send_time_mil
            return None

        sess = sessions_by_thread.get(thread_id)
        if sess is not None and sess.initiator_role != "staff":
            return sess.opened_at_mil
        return None

    def _is_eligible_ack(self, msg: MessageRelation) -> bool:
        if not msg.user_name.strip():
            return False
        is_ack_text = is_bare_compensation_ack(msg.content) or (
            msg.message_id in self._llm_bare_ack_ids
            and is_safe_bare_ack_shape(msg.content)
        )
        if not is_ack_text:
            return False
        if msg.relation_type == RelationType.UNRESOLVED:
            return True
        if msg.message_id in self._backfilled_ack_ids:
            return True
        # 跨日运行从 DB 读出的历史已多归属裸短确认也允许继续幂等追加
        if msg.relation_type == RelationType.REPLY and msg.parent_message_id is None:
            return True
        return False

    def _find_earliest_candidate_ack(
        self,
        *,
        platform_key: str,
        group_id: str,
        third_user_id: str,
        window_start: int,
        window_end: int,
        all_relations: List[MessageRelation],
        batch_relations: List[MessageRelation],
        relation_repository: Optional[Any],
    ) -> Optional[MessageRelation]:
        candidates_by_mid: Dict[int, MessageRelation] = {}

        for source in (all_relations, batch_relations):
            for msg in source:
                if (
                    msg.third_user_id == third_user_id
                    and window_start < msg.send_time_mil < window_end
                    and self._is_eligible_ack(msg)
                ):
                    candidates_by_mid[msg.message_id] = msg

        if (
            relation_repository is not None
            and hasattr(relation_repository, "find_candidate_acks_in_window")
        ):
            db_candidates = relation_repository.find_candidate_acks_in_window(
                platform_key=platform_key,
                group_id=group_id,
                third_user_id=third_user_id,
                start_send_time_mil=window_start,
                end_send_time_mil=window_end,
            )
            for msg in db_candidates:
                if msg.message_id not in candidates_by_mid and self._is_eligible_ack(msg):
                    candidates_by_mid[msg.message_id] = msg

        if not candidates_by_mid:
            return None
        return min(
            candidates_by_mid.values(), key=lambda m: (m.send_time_mil, m.message_id)
        )


__all__ = ["DEFAULT_ACK_BACKFILL_WINDOW_MS", "StaffAckBackfiller"]
