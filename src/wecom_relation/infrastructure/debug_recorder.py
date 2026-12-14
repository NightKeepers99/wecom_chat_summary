"""以JSON Lines追加LLM调试记录，写入失败不阻断主流程。"""

import json
import logging
from pathlib import Path


logger = logging.getLogger(__name__)


class JsonlDebugRecorder:
    """每个payload独占一行，调用方负责脱敏和字段契约。"""

    def __init__(self, file_path):
        self.file_path = Path(file_path)

    def record(self, payload):
        try:
            self.file_path.parent.mkdir(parents=True, exist_ok=True)
            with self.file_path.open("a", encoding="utf-8") as file:
                file.write(json.dumps(payload, ensure_ascii=False) + "\n")
        except (OSError, TypeError, ValueError) as error:
            logger.warning("调试日志写入失败 路径=%s 原因=%s", self.file_path, error)


__all__ = ["JsonlDebugRecorder"]
