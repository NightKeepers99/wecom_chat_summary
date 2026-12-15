"""根据客服用户目录与企微外部联系人号段特征识别发送人身份。"""

import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Mapping, Optional, Set, Tuple, Union


logger = logging.getLogger(__name__)

# 企微外部联系人 thirdUserId 号段特征（例如 woY0JWBwAAEYlJlwcB2xRgHGwdXn68Ug）
EXTERNAL_USER_ID_PATTERN = re.compile(r"^w[om][A-Za-z0-9_-]{24,}$")


@dataclass(frozen=True)
class SenderIdentity:
    role: str
    user_name: str
    is_unconfigured_internal: bool = False


class StaffUserDirectory:
    """双重保险身份标定：
    1. 优先精准匹配 staff_users.json（覆盖内部工号及少数使用外部号段的特例客服）；
    2. 未命中时，符合企微外部号段默认判定为 store；否则保守按 store 落库并记录漏配告警。
    """

    def __init__(self, staff_names: Mapping[str, str]):
        self._staff_names: Dict[str, str] = {
            str(uid).strip(): str(name).strip()
            for uid, name in staff_names.items()
            if str(uid).strip()
        }
        self._warned_unconfigured_ids: Set[str] = set()

    @classmethod
    def from_json_file(cls, path: Union[str, Path]) -> "StaffUserDirectory":
        with open(path, "r", encoding="utf-8") as file:
            payload = json.load(file)

        staff_names: Dict[str, str] = {}
        for item in payload.get("staffUsers", []):
            user_id = str(item["userId"]).strip()
            user_name = str(item["userName"]).strip()
            if user_id:
                staff_names[user_id] = user_name
        return cls(staff_names)

    @staticmethod
    def is_external_user_id(user_id: str) -> bool:
        return bool(EXTERNAL_USER_ID_PATTERN.match(user_id.strip()))

    def resolve(self, sender_id: str) -> SenderIdentity:
        user_id = str(sender_id).strip()
        if user_id in self._staff_names:
            return SenderIdentity(
                role="staff",
                user_name=self._staff_names[user_id],
                is_unconfigured_internal=False,
            )
        if self.is_external_user_id(user_id):
            return SenderIdentity(
                role="store",
                user_name="",
                is_unconfigured_internal=False,
            )
        if user_id and user_id not in self._warned_unconfigured_ids:
            self._warned_unconfigured_ids.add(user_id)
            logger.warning(
                "检测到未在 staff_users.json 配置的疑似内部工号 thirdUserId=%s，已保守按 store 处理，请及时核对补录",
                user_id,
            )
        return SenderIdentity(
            role="store",
            user_name="",
            is_unconfigured_internal=bool(user_id),
        )

    @property
    def staff_names(self) -> Tuple[str, ...]:
        """返回按长度降序排列的已知客服名称列表，用于无空格 @ 提及前缀匹配。"""
        return tuple(
            sorted(
                {name for name in self._staff_names.values() if name},
                key=len,
                reverse=True,
            )
        )

    @property
    def unconfigured_internal_ids(self) -> Tuple[str, ...]:
        """返回本次运行中检测到的所有未配置疑似内部工号（有序去重）。"""
        return tuple(sorted(self._warned_unconfigured_ids))


__all__ = ["EXTERNAL_USER_ID_PATTERN", "SenderIdentity", "StaffUserDirectory"]
