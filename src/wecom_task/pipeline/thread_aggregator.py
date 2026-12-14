"""基于 messagerelation 的确定性线程聚合、闲聊预过滤与未决稍等补偿。"""

import re
from typing import List, Optional, Tuple

from wecom_task.domain.models import RelationMessage, ThreadBundle
from wecom_task.infrastructure.relation_reader import (
    RelationReader,
    is_short_ack_content,
)


_PURE_MENTION_RE = re.compile(r"^(?:@[^\s@]+(?:\s+|$))+$")
_CHITCHAT_SINGLE_WORDS = {
    "稍等",
    "好的",
    "好",
    "收到",
    "嗯",
    "嗯嗯",
    "ok",
    "谢谢",
    "感谢",
    "好的谢谢",
    "好了谢谢",
    "辛苦了",
}
_EMOJI_ONLY_RE = re.compile(r"^(?:\[[^\]]{1,8}\]|\s)+$")


class ThreadAggregator:
    """将单个有效 threadId 聚合为结构化 ThreadBundle，不调用 LLM。"""

    def __init__(
        self,
        reader: RelationReader,
        ack_window_ms: int = 5 * 60 * 1000,
    ):
        self.reader = reader
        self.ack_window_ms = ack_window_ms

    def build_bundle(
        self, platform_key: str, group_id: str, thread_id: int
    ) -> Optional[ThreadBundle]:
        messages = self.reader.find_thread_messages(platform_key, group_id, thread_id)
        if not messages:
            return None

        root = self._find_root(messages, thread_id)
        prefiltered, prefilter_reason = self._check_chitchat_prefilter(messages)

        followup_staff = tuple(
            msg for msg in messages if msg.message_id != root.message_id and msg.is_staff
        )
        first_followup_staff = followup_staff[0] if followup_staff else None

        compensated_ack: Optional[RelationMessage] = None
        if first_followup_staff is not None:
            handler = first_followup_staff.user_name
            agent_response_time = first_followup_staff.send_time
            if (
                not is_short_ack_content(first_followup_staff.content)
                and first_followup_staff.third_user_id
            ):
                anchor_start_mil = self._compensation_anchor_start_mil(root, messages)
                if (
                    anchor_start_mil is not None
                    and anchor_start_mil < first_followup_staff.send_time_mil
                ):
                    window_start = max(
                        anchor_start_mil,
                        first_followup_staff.send_time_mil - self.ack_window_ms,
                    )
                    acks = self.reader.find_unresolved_staff_acks(
                        platform_key=platform_key,
                        group_id=group_id,
                        staff_third_user_ids={first_followup_staff.third_user_id},
                        start_send_time_mil=window_start,
                        end_send_time_mil=first_followup_staff.send_time_mil,
                    )
                    if acks:
                        compensated_ack = acks[0]
                        handler = compensated_ack.user_name
                        agent_response_time = compensated_ack.send_time
        elif root.is_staff:
            handler = root.user_name
            agent_response_time = ""
        else:
            handler = ""
            agent_response_time = ""

        # 仅将命中的未决稍等按时间序并入 message_ids/session_ids，不污染发给 LLM 的 bundle.messages
        id_messages = list(messages)
        if compensated_ack is not None and compensated_ack.message_id not in {
            msg.message_id for msg in messages
        }:
            id_messages.append(compensated_ack)
            id_messages.sort(key=lambda msg: (msg.send_time_mil, msg.message_id))
        message_ids = tuple(msg.message_id for msg in id_messages)
        session_ids = self._unique_session_ids(id_messages)

        task_content = self._build_task_content(root, messages, first_followup_staff)

        return ThreadBundle(
            platform_key=platform_key,
            group_id=group_id,
            thread_id=thread_id,
            root_message=root,
            messages=tuple(messages),
            message_ids=message_ids,
            session_ids=session_ids,
            task_occur_time=root.send_time,
            task_content=task_content,
            handler=handler,
            agent_response_time=agent_response_time,
            compensated_ack_message=compensated_ack,
            followup_staff_messages=followup_staff,
            is_chitchat_prefiltered=prefiltered,
            prefilter_reason=prefilter_reason,
        )

    @staticmethod
    def _compensation_anchor_start_mil(
        root: RelationMessage, messages: List[RelationMessage]
    ) -> Optional[int]:
        """确定未决稍等补偿时间窗的下界：门店发起取 root，客服主动发起取门店首条回复。"""
        if not root.is_staff:
            return root.send_time_mil
        for msg in messages:
            if msg.message_id != root.message_id and not msg.is_staff:
                return msg.send_time_mil
        return None

    @staticmethod
    def _find_root(messages: List[RelationMessage], thread_id: int) -> RelationMessage:
        for msg in messages:
            if msg.message_id == thread_id or msg.relation_type == "root":
                return msg
        return messages[0]

    @staticmethod
    def _unique_session_ids(messages: List[RelationMessage]) -> Tuple[int, ...]:
        seen = set()
        result: List[int] = []
        for msg in messages:
            if msg.session_id is not None and msg.session_id not in seen:
                seen.add(msg.session_id)
                result.append(msg.session_id)
        return tuple(result)

    @staticmethod
    def _build_task_content(
        root: RelationMessage,
        messages: List[RelationMessage],
        first_followup_staff: Optional[RelationMessage],
    ) -> str:
        parts: List[str] = []
        if root.content.strip():
            parts.append(root.content.strip())
        cutoff = (
            first_followup_staff.send_time_mil
            if first_followup_staff is not None
            else None
        )
        for msg in messages:
            if msg.message_id == root.message_id:
                continue
            if cutoff is not None and msg.send_time_mil >= cutoff:
                break
            if (
                msg.third_user_id == root.third_user_id
                and msg.message_type == 1
                and msg.content.strip()
            ):
                parts.append(msg.content.strip())
        return "\n".join(parts)

    @staticmethod
    def _check_chitchat_prefilter(
        messages: List[RelationMessage],
    ) -> Tuple[bool, str]:
        if len(messages) != 1:
            return False, ""
        msg = messages[0]
        if msg.message_type != 1:
            return False, ""
        text = msg.content.strip()
        if not text:
            return True, "empty_single_message"
        if _PURE_MENTION_RE.match(text):
            return True, "pure_mention_only"
        if _EMOJI_ONLY_RE.match(text):
            return True, "emoji_only"
        plain = text.strip(" 。！!，,.")
        if plain.casefold() in _CHITCHAT_SINGLE_WORDS:
            return True, "single_ack_chitchat"
        return False, ""
