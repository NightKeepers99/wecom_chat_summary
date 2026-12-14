"""提供原始消息查询的命令行用例。"""

import argparse
import json
import logging
from dataclasses import asdict
from typing import Iterable

from wecom_relation.infrastructure.config import MongoSettings
from wecom_relation.infrastructure.message_repository import MessageRepository
from wecom_relation.infrastructure.mongo_client import MongoConnection


def create_repository():
    settings = MongoSettings.from_env()
    connection = MongoConnection.from_settings(settings)
    return MessageRepository(connection.db["message"])


def build_summary(records: Iterable, sample_limit: int):
    sample = []
    total_count = 0
    for record in records:
        if total_count < sample_limit:
            sample.append(asdict(record))
        total_count += 1
    return {"totalCount": total_count, "sample": sample}


def run(argv=None, repository_factory=create_repository):
    parser = argparse.ArgumentParser(description="Fetch WeCom message records")
    parser.add_argument("--platform-key", required=True)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--start", required=True, dest="start_create_time")
    parser.add_argument("--end", required=True, dest="end_create_time")
    parser.add_argument("--sample-limit", type=int, default=5)
    args = parser.parse_args(argv)

    repository = repository_factory()
    records = repository.find_messages(
        platform_key=args.platform_key,
        group_id=args.group_id,
        start_create_time=args.start_create_time,
        end_create_time=args.end_create_time,
    )
    return build_summary(records, args.sample_limit)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    print(json.dumps(run(), ensure_ascii=False))
