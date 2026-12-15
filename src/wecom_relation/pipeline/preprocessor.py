"""Step 2: 极简结构化预处理（无语义分类、无内容阉割、双重保险身份标定）。"""

import re
from typing import Dict, List, Optional, Tuple

from wecom_relation.domain.models import MessageRecord, NormalizedMessage
from wecom_relation.infrastructure.staff_users import StaffUserDirectory

_MENTION_AT_TRIGGER = re.compile(r"(?<![A-Za-z0-9._%+-])@")
_MENTION_U2005_PREFIX = re.compile(r"([^\n@\u2005。！？：；;:]{1,30})\u2005")
_MENTION_PLAIN_PREFIX = re.compile(r"([^\s@。！？：；;:]{1,25})")
_QUOTE_SPLIT_PATTERN = re.compile(r"\n?-{4,}\n?|\n?—{2,}\n?")
_ABNORMAL_SPACE_PATTERN = re.compile(r"[\u2005\u00a0\u2000-\u200b]+")
_HMS_PATTERN = re.compile(r"(\d{2}:\d{2}:\d{2})")
_MD_HMS_PATTERN = re.compile(r"(\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})")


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
    def strip_quote_header(text: str) -> str:
        """若消息包含引用分隔线（------ / ——），只保留最后的回复正文，避免引用头污染 @提及。"""
        if not text:
            return ""
        parts = _QUOTE_SPLIT_PATTERN.split(text)
        if len(parts) >= 2:
            return parts[-1].strip()
        return text

    @classmethod
    def extract_mentions(
        cls,
        text: str,
        known_names: Tuple[str, ...] = (),
    ) -> Tuple[str, ...]:
        """提取正文 @ 提及（去除引用头、排除邮箱、优先企微 \\u2005 硬边界、无 \\u2005 时先匹配已知员工名前缀再空白兜底）。"""
        body = cls.strip_quote_header(
            str(text or "").replace("\r\n", "\n").replace("\r", "\n")
        )
        sorted_known = (
            tuple(sorted({n for n in known_names if n}, key=len, reverse=True))
            if known_names
            else ()
        )
        extracted: List[str] = []
        for at_match in _MENTION_AT_TRIGGER.finditer(body):
            tail = body[at_match.end() :]
            if not tail:
                continue
            m_u2005 = _MENTION_U2005_PREFIX.match(tail)
            if m_u2005:
                raw = m_u2005.group(1)
            else:
                matched_known = None
                for name in sorted_known:
                    if tail.startswith(name):
                        matched_known = name
                        break
                if matched_known is not None:
                    raw = matched_known
                else:
                    m_plain = _MENTION_PLAIN_PREFIX.match(tail)
                    if not m_plain:
                        continue
                    raw = m_plain.group(1)
            cleaned = re.sub(r"[\u00a0\u2000-\u200b\s]+", " ", raw).strip()
            if cleaned:
                extracted.append(cleaned)
        return tuple(dict.fromkeys(extracted))

    @staticmethod
    def extract_hms(send_time: str) -> str:
        match = _HMS_PATTERN.search(str(send_time))
        return match.group(1) if match else str(send_time)

    @staticmethod
    def extract_md_hms(send_time: str) -> str:
        text = str(send_time or "")
        match = _MD_HMS_PATTERN.search(text)
        if match:
            return re.sub(r"\s+", " ", match.group(1))
        hms = _HMS_PATTERN.search(text)
        return hms.group(1) if hms else text

    def normalize(self, record: MessageRecord) -> NormalizedMessage:
        identity = self.staff_directory.resolve(record.sender_id)
        sender_label = self.alias_registry.label_for(record.sender_id)
        normalized_content, msg_type_label = self.normalize_text(
            record.content, record.message_type
        )
        # 在替换 \\u2005 之前基于原文提取 @提及，保留企微带空格的完整昵称并支持已知员工名前缀匹配
        mentions: Tuple[str, ...] = (
            ()
            if msg_type_label == "image"
            else self.extract_mentions(
                record.content,
                known_names=self.staff_directory.staff_names,
            )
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
