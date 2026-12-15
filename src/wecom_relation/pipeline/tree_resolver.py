"""Step 6: 原生 Python dict 环路防御与 threadId 确定性推导。"""

import logging
from typing import Dict, List, Mapping, Optional, Sequence, Set, Tuple

from wecom_relation.domain.models import (
    MessageRelation,
    NormalizedMessage,
    RelationType,
)
from wecom_relation.domain.schemas import MessageDecision


logger = logging.getLogger(__name__)


class TopologyError(ValueError):
    """父指针拓扑非法（环路、孤立根、挂载 unresolved 或时间倒挂）。"""


class TreeTopologyResolver:
    """基于单父节点森林的原生 Python dict 父链回溯与拓扑守卫。"""

    def resolve(
        self,
        batch_messages: Sequence[NormalizedMessage],
        decisions: Sequence[MessageDecision],
        known_threads: Optional[Mapping[int, int]] = None,
        known_send_times: Optional[Mapping[int, Tuple[int, int]]] = None,
        multi_thread_assignments: Optional[Mapping[int, Sequence[int]]] = None,
    ) -> List[MessageRelation]:
        known_threads_map: Dict[int, int] = dict(known_threads or {})
        known_times_map: Dict[int, Tuple[int, int]] = dict(known_send_times or {})
        multi_map: Dict[int, Tuple[int, ...]] = {}
        for mid_k, tids_v in (multi_thread_assignments or {}).items():
            deduped = tuple(dict.fromkeys(int(t) for t in tids_v))
            if len(deduped) >= 1:
                multi_map[int(mid_k)] = deduped

        msg_map: Dict[int, NormalizedMessage] = {
            msg.record.message_id: msg for msg in batch_messages
        }
        decision_map: Dict[int, MessageDecision] = {
            dec.messageId: dec for dec in decisions
        }

        if set(msg_map.keys()) != set(decision_map.keys()):
            raise TopologyError(
                "Decisions messageId set does not match batch_messages"
            )

        parent_map: Dict[int, Optional[int]] = {}
        for mid, dec in decision_map.items():
            if dec.action in ("NEW", "UNRESOLVED"):
                if dec.parentMessageId is not None:
                    raise TopologyError(
                        f"messageId={mid} ({dec.action}) must not have parentMessageId"
                    )
                parent_map[mid] = None
            elif dec.action == "ATTACH":
                if dec.parentMessageId is None:
                    raise TopologyError(
                        f"messageId={mid} (ATTACH) missing parentMessageId"
                    )
                parent_map[mid] = dec.parentMessageId
            else:
                raise TopologyError(f"Unknown action: {dec.action}")

        resolved_threads: Dict[int, int] = {}

        def _derive_thread_id(start_mid: int) -> int:
            if start_mid in resolved_threads:
                return resolved_threads[start_mid]

            dec = decision_map[start_mid]
            if dec.action in ("NEW", "UNRESOLVED"):
                resolved_threads[start_mid] = start_mid
                return start_mid

            visited: Set[int] = set()
            path: List[int] = []
            current: Optional[int] = start_mid
            derived_tid: Optional[int] = None

            while current is not None:
                if current in visited:
                    logger.error(
                        "拓扑校验失败：检测到父链环路 startMessageId=%d loopMessageId=%d",
                        start_mid,
                        current,
                    )
                    raise TopologyError(
                        f"Cycle detected in parent chain involving messageId={current}"
                    )
                visited.add(current)

                if current in resolved_threads:
                    derived_tid = resolved_threads[current]
                    break

                if current in known_threads_map and current not in decision_map:
                    derived_tid = known_threads_map[current]
                    break

                if current not in decision_map:
                    raise TopologyError(
                        f"Parent messageId={current} not found in batch or known_threads"
                    )

                cur_dec = decision_map[current]
                path.append(current)
                if cur_dec.action == "NEW":
                    derived_tid = current
                    break
                if cur_dec.action == "UNRESOLVED":
                    raise TopologyError(
                        f"messageId={start_mid} parent chain leads to UNRESOLVED messageId={current}"
                    )
                current = parent_map[current]

            if derived_tid is None:
                raise TopologyError(
                    f"Unable to derive threadId for messageId={start_mid}"
                )

            for node in path:
                resolved_threads[node] = derived_tid
            return derived_tid

        # 确定性推导所有 threadId
        for msg in batch_messages:
            _derive_thread_id(msg.record.message_id)

        # 最终拓扑守卫：校验父子时间严格递增，且非 root/unresolved 的根必为 root 或已知活跃线程
        valid_external_threads = set(known_threads_map.values())
        relations: List[MessageRelation] = []
        for msg in batch_messages:
            record = msg.record
            mid = record.message_id
            dec = decision_map[mid]
            tid = resolved_threads[mid]
            pid = dec.parentMessageId

            if dec.action == "ATTACH":
                assert pid is not None
                if tid in decision_map:
                    if decision_map[tid].action != "NEW":
                        raise TopologyError(
                            f"messageId={mid} resolved threadId={tid} is not a root"
                        )
                elif tid not in valid_external_threads:
                    raise TopologyError(
                        f"messageId={mid} resolved threadId={tid} does not exist"
                    )

                child_order = (record.send_time_mil, mid)
                if pid in msg_map:
                    parent_rec = msg_map[pid].record
                    parent_order = (parent_rec.send_time_mil, pid)
                    if parent_order >= child_order:
                        raise TopologyError(
                            f"Parent messageId={pid} ({parent_order}) does not precede "
                            f"child messageId={mid} ({child_order})"
                        )
                elif pid in known_times_map:
                    parent_order = known_times_map[pid]
                    if parent_order >= child_order:
                        raise TopologyError(
                            f"External parent messageId={pid} ({parent_order}) does not precede "
                            f"child messageId={mid} ({child_order})"
                        )

            if mid in multi_map:
                assigned_tids = multi_map[mid]
                for target_tid in assigned_tids:
                    if target_tid in decision_map:
                        if decision_map[target_tid].action != "NEW":
                            raise TopologyError(
                                f"messageId={mid} multi-thread target threadId={target_tid} is not a root"
                            )
                    elif target_tid not in valid_external_threads:
                        raise TopologyError(
                            f"messageId={mid} multi-thread target threadId={target_tid} does not exist"
                        )
                relations.append(
                    MessageRelation(
                        platform_key=record.platform_key,
                        group_id=record.group_id,
                        message_id=mid,
                        thread_ids=assigned_tids,
                        parent_message_id=assigned_tids[0] if len(assigned_tids) == 1 else None,
                        relation_type=RelationType.REPLY,
                        session_id=record.session_id,
                        third_user_id=record.sender_id,
                        user_name=msg.sender_name,
                        message_type=record.message_type,
                        content=record.content,
                        create_time=record.create_time,
                        send_time=record.send_time,
                        send_time_mil=record.send_time_mil,
                    )
                )
                continue

            if dec.action == "UNRESOLVED":
                relations.append(
                    MessageRelation(
                        platform_key=record.platform_key,
                        group_id=record.group_id,
                        message_id=mid,
                        thread_ids=(),
                        parent_message_id=None,
                        relation_type=RelationType.UNRESOLVED,
                        session_id=record.session_id,
                        third_user_id=record.sender_id,
                        user_name=msg.sender_name,
                        message_type=record.message_type,
                        content=record.content,
                        create_time=record.create_time,
                        send_time=record.send_time,
                        send_time_mil=record.send_time_mil,
                    )
                )
                continue

            relations.append(
                MessageRelation(
                    platform_key=record.platform_key,
                    group_id=record.group_id,
                    message_id=mid,
                    thread_ids=(tid,),
                    parent_message_id=pid,
                    relation_type=RelationType(dec.relationType),
                    session_id=record.session_id,
                    third_user_id=record.sender_id,
                    user_name=msg.sender_name,
                    message_type=record.message_type,
                    content=record.content,
                    create_time=record.create_time,
                    send_time=record.send_time,
                    send_time_mil=record.send_time_mil,
                )
            )

        return relations


__all__ = ["TopologyError", "TreeTopologyResolver"]
