"""Step 6b: 纯代码结构路由器（R0 直通 / R1 新诉求vs补充 / R2 批量完结 / R3 已熔断）。"""

from dataclasses import dataclass
from typing import Dict, Literal, Mapping, Optional, Sequence, Set

from wecom_relation.domain.models import (
    ActiveSession,
    MessageRelation,
    NormalizedMessage,
)
from wecom_relation.domain.schemas import MessageDecision
from wecom_relation.pipeline.cold_recaller import extract_recall_probes


RouteCode = Literal["R0", "R1", "R2", "R3"]

DEFAULT_T1_GAP_MINUTES = 10.0


@dataclass(frozen=True)
class RouteDecision:
    message_id: int
    route: RouteCode
    reason: str
    gap_minutes: Optional[float] = None


def calc_gap_from_thread_prev_msg(
    thread_id: int,
    current_msg: NormalizedMessage,
    pre_relations: Sequence[MessageRelation],
    sessions_by_thread: Mapping[int, ActiveSession],
) -> float:
    """计算当前消息距离预解析线程上一条消息的间隔分钟数（纯内存，首次空库同样适用）。"""
    cur_mid = current_msg.record.message_id
    cur_mil = current_msg.record.send_time_mil
    prev_mil: Optional[int] = None

    # 1. 先查热池会话的最近活跃时间（需早于当前消息）
    sess = sessions_by_thread.get(thread_id)
    if sess is not None and sess.last_active_at_mil <= cur_mil:
        prev_mil = sess.last_active_at_mil

    # 2. 再查本批排在当前消息之前的同线程消息，取更近者
    for rel in pre_relations:
        if rel.message_id == cur_mid:
            break
        if thread_id in rel.thread_ids and rel.send_time_mil <= cur_mil:
            if prev_mil is None or rel.send_time_mil > prev_mil:
                prev_mil = rel.send_time_mil

    if prev_mil is None:
        return 0.0
    return max(0.0, (cur_mil - prev_mil) / 60_000.0)


class BatchRouter:
    """按固定优先级对本批第一轮决策进行结构路由，只看通用聊天结构字段与模型置信度。"""

    def __init__(self, t1_gap_minutes: float = DEFAULT_T1_GAP_MINUTES):
        self.t1_gap_minutes = max(0.0, float(t1_gap_minutes))

    def route_batch(
        self,
        batch_messages: Sequence[NormalizedMessage],
        decisions: Sequence[MessageDecision],
        pre_relations: Sequence[MessageRelation],
        sessions_by_thread: Mapping[int, ActiveSession],
    ) -> Dict[int, RouteDecision]:
        dec_map = {d.messageId: d for d in decisions}
        rel_map = {r.message_id: r for r in pre_relations}
        result: Dict[int, RouteDecision] = {}

        # 预扫描：找出被同批后续消息显式引用、或引发下游级联熔断的 UNRESOLVED 消息及其下游链
        quoted_unresolved_mids: Set[int] = set()
        unresolved_msgs = [
            m for m in batch_messages if dec_map[m.record.message_id].action == "UNRESOLVED"
        ]
        if unresolved_msgs:
            unresolved_by_pos = [
                (idx, m)
                for idx, m in enumerate(batch_messages)
                if dec_map[m.record.message_id].action == "UNRESOLVED"
            ]
            for later_idx, later_msg in enumerate(batch_messages):
                later_mid = later_msg.record.message_id
                later_dec = dec_map[later_mid]
                probes = extract_recall_probes(later_msg.record.content)
                orig_pid = getattr(later_dec, "_original_parent_message_id", None)
                for earlier_idx, earlier_msg in unresolved_by_pos:
                    if earlier_idx >= later_idx:
                        break
                    earlier_mid = earlier_msg.record.message_id
                    hit_quote = bool(
                        probes
                        and any(p and p in earlier_msg.normalized_content for p in probes)
                    )
                    hit_cascade = orig_pid == earlier_mid
                    if hit_quote or hit_cascade:
                        quoted_unresolved_mids.add(earlier_mid)
                        if later_dec.action == "UNRESOLVED":
                            quoted_unresolved_mids.add(later_mid)

        for msg in batch_messages:
            mid = msg.record.message_id
            dec = dec_map[mid]
            rel = rel_map[mid]

            # 1. R2 批量完结（T2）：客服消息正文 @ >= 2 人，且给了完结信号或判 UNRESOLVED
            is_staff_multi_at = (
                (msg.sender_role or "").lower() == "staff" and len(msg.mentions) >= 2
            )
            if is_staff_multi_at and (
                dec.closeSignal != "NONE" or dec.action == "UNRESOLVED"
            ):
                result[mid] = RouteDecision(
                    message_id=mid,
                    route="R2",
                    reason="T2_BATCH_CLOSE",
                )
                continue

            # 2. R3 已熔断/未决：被同批后续显式引用或触发级联者送 R3 复核，其余保持现状
            if dec.action == "UNRESOLVED":
                result[mid] = RouteDecision(
                    message_id=mid,
                    route="R3",
                    reason=(
                        "QUOTED_UNRESOLVED"
                        if mid in quoted_unresolved_mids
                        else "UNRESOLVED_OR_LOW"
                    ),
                )
                continue

            # 3. R1 新诉求 vs 补充：仅限 ATTACH，满足 MEDIUM 或 T1（无引用 + supplement/related + 间隔>=10m）
            if dec.action == "ATTACH" and rel.primary_thread_id is not None:
                has_quote = bool(extract_recall_probes(msg.record.content))
                gap_min = calc_gap_from_thread_prev_msg(
                    thread_id=rel.primary_thread_id,
                    current_msg=msg,
                    pre_relations=pre_relations,
                    sessions_by_thread=sessions_by_thread,
                )
                hit_medium = dec.confidence == "MEDIUM"
                hit_t1 = (
                    (not has_quote)
                    and (dec.relationType in ("supplement", "related"))
                    and (gap_min >= self.t1_gap_minutes)
                )
                if hit_medium or hit_t1:
                    if hit_medium and hit_t1:
                        reason = "MEDIUM+T1"
                    elif hit_t1:
                        reason = "T1"
                    else:
                        reason = "MEDIUM"
                    result[mid] = RouteDecision(
                        message_id=mid,
                        route="R1",
                        reason=reason,
                        gap_minutes=round(gap_min, 1),
                    )
                    continue

            # 4. R0 直通
            result[mid] = RouteDecision(
                message_id=mid,
                route="R0",
                reason="PASS",
            )

        return result


__all__ = ["BatchRouter", "DEFAULT_T1_GAP_MINUTES", "RouteCode", "RouteDecision", "calc_gap_from_thread_prev_msg"]
