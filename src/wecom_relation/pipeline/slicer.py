"""Step 1: 物理时间空隙切片器（防劈断同秒连发，零语义判断）。"""

import logging
from typing import List, Sequence

from wecom_relation.domain.models import MessageRecord


logger = logging.getLogger(__name__)


class TimeGapBatchSlicer:
    """按目标批大小与物理时间空隙顺序切片。

    当第 target_batch_size 条与下一条的物理时间间隔 <= gap_threshold_ms（默认 15s）
    或同发送人间隔 <= same_sender_gap_ms（默认 30s）时，自动顺延切点至多到 max_batch_size（默认 30），
    避免将同秒连发（如 @门店 + [图片] + 文本）从中间劈断。
    """

    def __init__(
        self,
        target_batch_size: int = 25,
        max_batch_size: int = 30,
        gap_threshold_ms: int = 15_000,
        same_sender_gap_ms: int = 30_000,
    ):
        if target_batch_size < 1:
            raise ValueError("target_batch_size must be >= 1")
        if max_batch_size < target_batch_size:
            raise ValueError("max_batch_size must be >= target_batch_size")
        self.target_batch_size = target_batch_size
        self.max_batch_size = max_batch_size
        self.gap_threshold_ms = gap_threshold_ms
        self.same_sender_gap_ms = same_sender_gap_ms

    def slice_batches(
        self, records: Sequence[MessageRecord]
    ) -> List[List[MessageRecord]]:
        total = len(records)
        if total == 0:
            return []

        batches: List[List[MessageRecord]] = []
        start = 0
        while start < total:
            cut = min(start + self.target_batch_size, total)
            max_cut = min(start + self.max_batch_size, total)
            while cut < max_cut:
                prev_msg = records[cut - 1]
                next_msg = records[cut]
                delta_ms = next_msg.send_time_mil - prev_msg.send_time_mil
                is_close_gap = delta_ms <= self.gap_threshold_ms
                is_same_sender_burst = (
                    next_msg.sender_id == prev_msg.sender_id
                    and delta_ms <= self.same_sender_gap_ms
                )
                if is_close_gap or is_same_sender_burst:
                    cut += 1
                else:
                    break
            if cut > start + self.target_batch_size:
                logger.debug(
                    "物理时间空隙顺延切点 起始索引=%d 顺延条数=%d 批大小=%d",
                    start,
                    cut - (start + self.target_batch_size),
                    cut - start,
                )
            batches.append(list(records[start:cut]))
            start = cut
        return batches


__all__ = ["TimeGapBatchSlicer"]
