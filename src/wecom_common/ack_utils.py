"""Stage-1 / Stage-2 共用的客服短确认（稍等/收到/好的等）判定工具。

方案 A（积木正则全覆盖）+ 方案 B 安全守卫：
- 裸短确认（is_bare_compensation_ack）：无 @、无换行、无数字/问号、长度 <= 12，且整句 100% 由确认原子词 + 礼貌助词构成；
- 宽松短确认（is_short_ack_content）：复用同一套积木正则，允许剥离前导 @昵称，并额外放行“嗯/ok”；
- LLM 长尾安全守卫（is_safe_bare_ack_shape）：为 Stage-1 一轮 LLM 标出的 isBareAck=True 提供确定性硬护栏，防止业务句误放行。
"""

import re


_MENTION_PREFIX_RE = re.compile(r"^(?:@[^\s@]{1,20}(?:\s+[^\s@]{1,20}){0,2}\s+)+")
_PUNCT_SPACE_RE = re.compile(r"[\s，,。\.！!~～、;；:：]+")
_QUOTE_DIVIDER_RE = re.compile(r"-{4,}|—{2,}")

# 核心确认原子词（用于严格裸短确认跨线程回填）
_CORE_BARE_ACK = (
    r"(?:收到|稍等|等一下|等下|好的|好哒|好滴|好嘞|好|"
    r"我看看|我看下|帮您看下|帮我看下|马上看|处理中)"
)
# 仅在宽松短确认（已归属线程内判定）额外放行的极短应答词
_CORE_SHORT_EXTRA = r"(?:okay|ok|嗯)"
# 可与核心确认词自由组合的礼貌/过渡助词（单独出现不算确认）
_FILLER_ACK = r"(?:请|您|一下|马上|立刻|这就|哦|哈|呀|呢|啦|啊)"

_BARE_ACK_FULL_RE = re.compile(rf"^(?:{_CORE_BARE_ACK}|{_FILLER_ACK})+$", re.IGNORECASE)
_CORE_BARE_ACK_RE = re.compile(_CORE_BARE_ACK, re.IGNORECASE)

_SHORT_ACK_FULL_RE = re.compile(
    rf"^(?:{_CORE_BARE_ACK}|{_CORE_SHORT_EXTRA}|{_FILLER_ACK})+$", re.IGNORECASE
)
_CORE_SHORT_ACK_RE = re.compile(
    rf"(?:{_CORE_BARE_ACK}|{_CORE_SHORT_EXTRA})", re.IGNORECASE
)


def is_safe_bare_ack_shape(content: str, *, max_len: int = 16) -> bool:
    """硬守卫：校验消息外形是否可能是无 @ 纯短确认（无换行/无@/无问号/无数字/无引用线/短文本）。"""
    text = (content or "").strip()
    if not text or "\n" in text or "@" in text:
        return False
    if "?" in text or "？" in text or _QUOTE_DIVIDER_RE.search(text):
        return False
    if any(ch.isdigit() for ch in text):
        return False
    cleaned = _PUNCT_SPACE_RE.sub("", text)
    return bool(cleaned) and len(cleaned) <= max_len


def is_bare_compensation_ack(content: str) -> bool:
    """方案 A：判断消息是否为可用于跨线程首响回填的裸短确认（不含 @ 提及，整句由确认积木全覆盖）。"""
    if not is_safe_bare_ack_shape(content, max_len=12):
        return False
    cleaned = _PUNCT_SPACE_RE.sub("", (content or "").strip())
    return bool(_BARE_ACK_FULL_RE.fullmatch(cleaned) and _CORE_BARE_ACK_RE.search(cleaned))


def is_short_ack_content(content: str) -> bool:
    """判断消息正文是否为短确认（支持前导 @昵称，用于识别会话内已有短确认、排除非实质回复）。"""
    text = (content or "").strip()
    if not text or "\n" in text or "?" in text or "？" in text:
        return False
    if _QUOTE_DIVIDER_RE.search(text):
        return False
    stripped = _MENTION_PREFIX_RE.sub("", text).strip()
    if not stripped or "@" in stripped or any(ch.isdigit() for ch in stripped):
        return False
    cleaned = _PUNCT_SPACE_RE.sub("", stripped)
    if not cleaned or len(cleaned) > 12:
        return False
    return bool(_SHORT_ACK_FULL_RE.fullmatch(cleaned) and _CORE_SHORT_ACK_RE.search(cleaned))


__all__ = [
    "is_bare_compensation_ack",
    "is_safe_bare_ack_shape",
    "is_short_ack_content",
]
