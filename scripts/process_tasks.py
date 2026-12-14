"""从 messagerelation 同步生成 messagetask 的命令行入口（默认 dry-run）。"""

import argparse
import json
import logging
import sys

from wecom_relation.infrastructure.config import MongoSettings
from wecom_relation.infrastructure.mongo_client import MongoConnection
from wecom_task.application.process_tasks import TaskProcessor
from wecom_task.infrastructure.llm_task_client import (
    StructuredLlmClient,
    create_openai_client_from_env,
    default_llm_enable_thinking,
    default_llm_model,
    default_llm_temperature,
)
from wecom_task.infrastructure.relation_reader import (
    JsonlRelationReader,
    MongoRelationReader,
)
from wecom_task.infrastructure.task_repository import TaskRepository
from wecom_task.pipeline.task_extractor import TaskExtractor
from wecom_task.pipeline.thread_aggregator import ThreadAggregator


def parse_args(argv=None):
    parser = argparse.ArgumentParser(
        description="将 messagerelation 线程同步转换为 messagetask（默认 dry-run，不写库）。"
    )
    parser.add_argument(
        "--input-jsonl",
        default=None,
        help="离线模式：读取本地 messagerelation JSONL 文件（无需连接 MongoDB）。",
    )
    parser.add_argument("--platform-key", default=None, help="运营商 platformKey")
    parser.add_argument("--group-id", default=None, help="企微群 groupId")
    parser.add_argument("--start-time", default=None, help="开始 createTime（含）")
    parser.add_argument("--end-time", default=None, help="结束 createTime（不含）")
    parser.add_argument(
        "--relation-collection",
        default="messagerelation",
        help="读取的关系集合名（默认 messagerelation）",
    )
    parser.add_argument(
        "--task-collection",
        default="messagetask_v2",
        help="写入的任务集合名（默认 messagetask_v2，仅 --write 生效）",
    )
    parser.add_argument(
        "--ack-window-seconds",
        type=int,
        default=300,
        help="同客服未决稍等补偿时间窗秒数（默认 300 秒）",
    )
    parser.add_argument("--model", default=None, help="覆盖 LLM_MODEL")
    parser.add_argument("--no-llm", action="store_true", help="仅做确定性线程聚合，不调用 LLM")
    parser.add_argument("--write", action="store_true", help="显式开启写库（默认 dry-run）")
    parser.add_argument("--output-jsonl", default=None, help="导出结果 JSONL 路径")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)

    mongo_client = None
    repository = None
    scopes = []

    if args.input_jsonl:
        reader = JsonlRelationReader(jsonl_path=args.input_jsonl)
        if args.platform_key and args.group_id:
            scopes = [(args.platform_key, args.group_id)]
        else:
            scopes = reader.list_scopes()
        if args.write:
            raise ValueError("离线 --input-jsonl 模式不支持 --write，请先 dry-run 验证。")
    else:
        if not args.platform_key or not args.group_id:
            raise ValueError("在线模式必须指定 --platform-key 和 --group-id")
        settings = MongoSettings.from_env()
        conn = MongoConnection.from_settings(settings)
        mongo_client = conn.client
        db = conn.db
        reader = MongoRelationReader(db[args.relation_collection])
        if args.write:
            repository = TaskRepository(db[args.task_collection])
            repository.create_indexes()
        scopes = [(args.platform_key, args.group_id)]

    extractor = None
    if not args.no_llm:
        llm_client = StructuredLlmClient(
            client=create_openai_client_from_env(),
            model=args.model or default_llm_model(),
            temperature=default_llm_temperature(),
            enable_thinking=default_llm_enable_thinking(),
        )
        extractor = TaskExtractor(llm_client=llm_client)

    aggregator = ThreadAggregator(
        reader=reader, ack_window_ms=args.ack_window_seconds * 1000
    )
    processor = TaskProcessor(
        reader=reader,
        aggregator=aggregator,
        extractor=extractor,
        repository=repository,
    )

    try:
        all_stats = []
        for platform_key, group_id in scopes:
            summary = processor.run(
                platform_key=platform_key,
                group_id=group_id,
                start_create_time=args.start_time,
                end_create_time=args.end_time,
                write=args.write,
                no_llm=args.no_llm,
                output_jsonl=args.output_jsonl,
            )
            stats = summary.to_stats_dict()
            stats["platformKey"] = platform_key
            stats["groupId"] = group_id
            stats["mode"] = "write" if args.write else "dry-run"
            all_stats.append(stats)
        print(json.dumps(all_stats if len(all_stats) > 1 else all_stats[0], ensure_ascii=False, indent=2))
        return 0
    finally:
        if mongo_client is not None:
            mongo_client.close()


if __name__ == "__main__":
    sys.exit(main())
