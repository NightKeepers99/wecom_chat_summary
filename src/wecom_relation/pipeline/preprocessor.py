"""Step 2: 极简结构化预处理（无语义分类、无内容阉割、双重保险身份标定）。"""

import re
from typing import Dict, List, Optional, Tuple

from wecom_relation.domain.models import MessageRecord, NormalizedMessage
from wecom_relation.infrastructure.staff_users import StaffUserDirectory

_MENTION_PATTERN = re.compile(r"@([^\s@]+)")
_ABNORMAL_SPACE_PATTERN = re.compile(r"[\u2005\u00a0\u2000-\u200b]+")
_HMS_PATTERN = re.compile(r"(\d{2}:\d{2}:\d{2})")


class SenderAliasRegistry:
    """为门店用户分配本运行内一致的短匿名代号（如 store:U01），减少长 ID 干扰。"""

    def __init__(self, staff_directory: StaffUserDirectory):
        self.staff_directory = staff_directory
        self._store_aliases: Dict[str, str] = {}
        self._counter = 0

    def label_for(self, sender_id: str) -> str:
        identity = self.staff_directory.resolve(sender_id)
        if identity.role == "staff":
            return f"staff:{identity.user_name}"
        uid = str(sender_id).strip()
        if uid not in self._store_aliases:
            self._counter += 1
            self._store_aliases[uid] = f"store:U{self._counter:02d}"
        return self._store_aliases[uid]


class MessagePreprocessor:
    """极简预处理：规范化空白与图片占位、双重保险身份标定、弱 @提及 索引提取。"""

    def __init__(
        self,
        staff_directory: StaffUserDirectory,
        alias_registry: Optional[SenderAliasRegistry] = None,
    ):
        self.staff_directory = staff_directory
        self.alias_registry = alias_registry or SenderAliasRegistry(staff_directory)

    @staticmethod
    def normalize_text(content: str, message_type: int) -> Tuple[str, str]:
        if message_type == 2:
            return "[图片]", "image"
        text = str(content).replace("\r\n", "\n").replace("\r", "\n")
        text = _ABNORMAL_SPACE_PATTERN.sub(" ", text).strip()
        return text, "text"

    @staticmethod
    def extract_mentions(text: str) -> Tuple[str, ...]:
        raw_mentions = _MENTION_PATTERN.findall(text)
        return tuple(dict.fromkeys(m.strip() for m in raw_mentions if m.strip()))

    @staticmethod
    def extract_hms(send_time: str) -> str:
        match = _HMS_PATTERN.search(str(send_time))
        return match.group(1) if match else str(send_time)

    def normalize(self, record: MessageRecord) -> NormalizedMessage:
        identity = self.staff_directory.resolve(record.sender_id)
        sender_label = self.alias_registry.label_for(record.sender_id)
        normalized_content, msg_type_label = self.normalize_text(
            record.content, record.message_type
        )
        mentions: Tuple[str, ...] = (
            () if msg_type_label == "image" else self.extract_mentions(normalized_content)
        )
        return NormalizedMessage(
            record=record,
            sender_role=identity.role,
            sender_name=identity.user_name,
            sender_label=sender_label,
            msg_type_label=msg_type_label,
            normalized_content=normalized_content,
            mentions=mentions,
            send_time_hms=self.extract_hms(record.send_time),
        )

    def normalize_batch(
        self, records: List[MessageRecord]
    ) -> List[NormalizedMessage]:
        return [self.normalize(record) for record in records]


__all__ = ["MessagePreprocessor", "SenderAliasRegistry"]
