"""滑窗输入与 LLM 指针推理输出的强类型 Pydantic v2 Schema 及拓扑校验器。"""

import logging
from typing import Any, Dict, List, Literal, Optional, Set

from pydantic import BaseModel, Field, PrivateAttr, ValidationInfo, model_validator


logger = logging.getLogger(__name__)


class ActiveSessionItem(BaseModel):
    threadId: int
    status: Literal["OPEN", "IN_PROGRESS", "RESOLVED_COOLING", "COLD_RECALLED"]
    initiator: str
    participants: List[str] = Field(default_factory=list)
    mentionedNames: List[str] = Field(default_factory=list)
    rootMessageId: int
    rootPreview: str
    lastMessageId: int
    lastMessagePreview: str
    topicSummary: Optional[str] = None
    lastActiveTime: Optional[str] = None
    idleMinutes: Optional[int] = None
    recalledMessageId: Optional[int] = None
    recalledPreview: Optional[str] = None


class OverlapMessageItem(BaseModel):
    messageId: int
    sendTime: str
    sender: str
    msgType: Literal["text", "image"]
    content: str
    threadId: Optional[int] = None
    attachable: bool


class BatchMessageItem(BaseModel):
    messageId: int
    sendTime: str
    sender: str
    msgType: Literal["text", "image"]
    content: str


class WindowInputPayload(BaseModel):
    activeSessions: List[ActiveSessionItem] = Field(default_factory=list)
    overlapMessages: List[OverlapMessageItem] = Field(default_factory=list)
    batchMessages: List[BatchMessageItem] = Field(default_factory=list)


class MessageDecision(BaseModel):
    messageId: int
    reason: Optional[str] = Field(
        default=None, description="先写不超过50字的简明判断依据，再决定归属动作"
    )
    action: Literal["NEW", "ATTACH", "UNRESOLVED"]
    relationType: Literal["root", "reply", "supplement", "related", "unresolved"]
    parentMessageId: Optional[int] = None
    closeSignal: Literal[
        "NONE", "STAFF_COMPLETED", "USER_CONFIRMED", "REJECTED_CANCELLED"
    ] = "NONE"
    confidence: Literal["HIGH", "MEDIUM", "LOW"] = "HIGH"
    isBareAck: bool = Field(
        default=False,
        description="仅当本条是客服发出的无@纯等待/安抚短确认（不含任何业务操作、追问或完结信息）时为 true",
    )
    summaryUpdate: Optional[str] = None

    _downgraded: bool = PrivateAttr(default=False)
    _original_action: Optional[str] = PrivateAttr(default=None)
    _original_parent_message_id: Optional[int] = PrivateAttr(default=None)
    _route: Optional[str] = PrivateAttr(default=None)
    _route_reason: Optional[str] = PrivateAttr(default=None)
    _review_info: Optional[Dict[str, Any]] = PrivateAttr(default=None)
    _ack_backfill_info: Optional[Dict[str, Any]] = PrivateAttr(default=None)

    def to_trace_dict(self) -> Dict[str, Any]:
        """导出供 message_analysis_logs 使用的精简决策字典（含熔断与复核元数据）。"""
        data: Dict[str, Any] = {
            "messageId": self.messageId,
            "action": self.action,
            "relationType": self.relationType,
            "parentMessageId": self.parentMessageId,
            "closeSignal": self.closeSignal,
            "confidence": self.confidence,
            "reason": self.reason,
            "downgraded": self._downgraded,
        }
        if self.isBareAck:
            data["isBareAck"] = True
        if self._downgraded:
            data["originalAction"] = self._original_action
            data["originalParentMessageId"] = self._original_parent_message_id
        if self._route is not None:
            data["route"] = self._route
            if self._route_reason:
                data["routeReason"] = self._route_reason
        if self._review_info is not None:
            data["review"] = dict(self._review_info)
        if self._ack_backfill_info is not None:
            data["ackBackfill"] = dict(self._ack_backfill_info)
        return data


_ATTACH_RELATION_TYPES = frozenset({"reply", "supplement", "related"})


class BatchDisentangleResult(BaseModel):
    """LLM 批量指针推理结果，内嵌 5 条业务与拓扑硬校验。"""

    decisions: List[MessageDecision]

    @model_validator(mode="after")
    def validate_topology_and_business_rules(
        self, info: ValidationInfo
    ) -> "BatchDisentangleResult":
        context = info.context if isinstance(info.context, dict) else {}
        batch_ids: Optional[List[int]] = context.get("batch_ids")
        valid_anchor_ids: Optional[Set[int]] = context.get("valid_anchor_ids")
        order_index: Optional[Dict[int, int]] = context.get("order_index")

        # 1. 完整性校验：无遗漏、无重复、无多编
        decision_ids = [item.messageId for item in self.decisions]
        if len(decision_ids) != len(set(decision_ids)):
            seen: Set[int] = set()
            duplicates = []
            for mid in decision_ids:
                if mid in seen:
                    duplicates.append(mid)
                seen.add(mid)
            raise ValueError(f"Duplicate messageId in decisions: {duplicates}")

        if batch_ids is not None:
            expected_set = set(batch_ids)
            actual_set = set(decision_ids)
            missing = sorted(expected_set - actual_set)
            extra = sorted(actual_set - expected_set)
            if missing or extra:
                raise ValueError(
                    f"Decisions messageId mismatch: missing={missing}, extra={extra}"
                )

        # 2. 动作、关系类型与 parentMessageId 一致性校验
        decision_map: Dict[int, MessageDecision] = {}
        for item in self.decisions:
            decision_map[item.messageId] = item
            if item.action == "NEW":
                if item.relationType != "root" or item.parentMessageId is not None:
                    raise ValueError(
                        f"messageId={item.messageId}: NEW must have "
                        f"relationType='root' and parentMessageId=None"
                    )
            elif item.action == "UNRESOLVED":
                if (
                    item.relationType != "unresolved"
                    or item.parentMessageId is not None
                ):
                    raise ValueError(
                        f"messageId={item.messageId}: UNRESOLVED must have "
                        f"relationType='unresolved' and parentMessageId=None"
                    )
            elif item.action == "ATTACH":
                if (
                    item.relationType not in _ATTACH_RELATION_TYPES
                    or item.parentMessageId is None
                ):
                    raise ValueError(
                        f"messageId={item.messageId}: ATTACH must have "
                        f"relationType in {sorted(_ATTACH_RELATION_TYPES)} "
                        f"and non-null parentMessageId"
                    )

        # 3. 防幻觉与防未来指针校验
        for item in self.decisions:
            if item.action != "ATTACH":
                continue
            parent_id = item.parentMessageId
            assert parent_id is not None
            if parent_id == item.messageId:
                raise ValueError(
                    f"messageId={item.messageId}: cannot attach to itself"
                )
            if valid_anchor_ids is not None and parent_id not in valid_anchor_ids:
                raise ValueError(
                    f"messageId={item.messageId}: parentMessageId={parent_id} "
                    f"is not in valid_anchor_ids"
                )
            if (
                order_index is not None
                and item.messageId in order_index
                and parent_id in order_index
                and order_index[parent_id] >= order_index[item.messageId]
            ):
                raise ValueError(
                    f"messageId={item.messageId}: parentMessageId={parent_id} "
                    f"must precede current message in batch order"
                )

        # 4. 防挂载本批内 UNRESOLVED 消息
        for item in self.decisions:
            if item.action != "ATTACH":
                continue
            parent_id = item.parentMessageId
            if parent_id in decision_map and decision_map[parent_id].action == "UNRESOLVED":
                raise ValueError(
                    f"messageId={item.messageId}: cannot attach to "
                    f"UNRESOLVED messageId={parent_id}"
                )

        # 5. 低置信度熔断（后处理硬守卫）：ATTACH + LOW 自动降级为 UNRESOLVED
        # 按时间顺序遍历，若前置消息被熔断，后续挂在其上的同批消息级联降级，确保拓扑零违规
        ordered_decisions = (
            sorted(self.decisions, key=lambda d: order_index.get(d.messageId, 0))
            if order_index is not None
            else list(self.decisions)
        )
        downgraded_ids: Set[int] = set()
        for item in ordered_decisions:
            if item.action != "ATTACH":
                continue
            if item.confidence == "LOW" or item.parentMessageId in downgraded_ids:
                item._downgraded = True
                item._original_action = item.action
                item._original_parent_message_id = item.parentMessageId
                item.action = "UNRESOLVED"
                item.relationType = "unresolved"
                item.parentMessageId = None
                item.closeSignal = "NONE"
                downgraded_ids.add(item.messageId)

        if downgraded_ids:
            logger.warning(
                "低置信度熔断触发 自动降级为UNRESOLVED messageIds=%s",
                sorted(downgraded_ids),
            )

        return self


class ReviewVerdict(BaseModel):
    """定向复核轮的单条裁决输出（仅用于 Phase 2 复核请求，不修改主 MessageDecision）。"""

    messageId: int
    reason: str = Field(default="", description="不超过50字的复核判断依据")
    verdict: Literal["KEEP", "NEW", "REATTACH", "UNRESOLVED"] = "KEEP"
    newParentMessageId: Optional[int] = None
    closedThreadIds: List[int] = Field(default_factory=list)


class ReviewResult(BaseModel):
    """单批定向复核的结构化输出集合。"""

    items: List[ReviewVerdict] = Field(default_factory=list)


__all__ = [
    "ActiveSessionItem",
    "BatchDisentangleResult",
    "BatchMessageItem",
    "MessageDecision",
    "OverlapMessageItem",
    "ReviewResult",
    "ReviewVerdict",
    "WindowInputPayload",
]
