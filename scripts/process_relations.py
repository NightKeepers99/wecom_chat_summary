#!/usr/bin/env python3
"""Stage-1 群聊会话解缠统一 CLI 入口（默认 dry-run，显式 --write 才写库）。"""

from wecom_relation.application.process_relations import main


if __name__ == "__main__":
    main()
