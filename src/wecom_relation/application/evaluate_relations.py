"""读取脱敏黄金窗口并生成只读、可追溯的关系评估结果。"""

import argparse
import json
import math
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from wecom_relation.application.process_relations import (
    DisentanglePipeline,
    create_disentangler,
)
from wecom_relation.domain.models import MessageRecord
from wecom_relation.infrastructure.relation_repository import RelationRepository
from wecom_relation.infrastructure.staff_users import StaffUserDirectory


def load_cases(file_path):
    cases = []
    with Path(file_path).open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            if not line.strip():
                continue
            case = json.loads(line)
            if not isinstance(case, dict):
                raise ValueError(f"Golden case line {line_number} must be an object")
            cases.append(case)
    return cases


def evaluate_cases(cases, disentangler, debug_records=None):
    started_at = time.perf_counter()
    all_expectations = []
    all_predictions = {}
    tagged_rows = {}
    prediction_groups = []
    dataset_versions = set()

    for case in cases:
        dataset_versions.add(case["datasetVersion"])
        records = [MessageRecord.from_mongo(item) for item in case["messages"]]
        if "staffDirectory" in case:
            staff_names = {
                str(user_id): str(user_name)
                for user_id, user_name in case["staffDirectory"].items()
            }
        else:
            staff_names = {
                item["thirdUserId"]: item["thirdUserId"]
                for item in case["messages"]
                if item.get("senderRole") == "staff"
            }
        pipeline = DisentanglePipeline(
            staff_directory=StaffUserDirectory(staff_names),
            disentangler=disentangler,
        )
        run_result = pipeline.process(records, write=False)
        documents = [
            RelationRepository.to_document(item) for item in run_result.relations
        ]
        prediction_map = {item["messageId"]: item for item in documents}
        prediction_groups.append({"caseId": case["caseId"], "relations": documents})

        for expectation in case["expectations"]:
            message_id = expectation["messageId"]
            prediction = prediction_map[message_id]
            all_expectations.append(expectation)
            all_predictions[message_id] = prediction
            for tag in case.get("tags", []):
                rows = tagged_rows.setdefault(
                    tag, {"expectations": [], "predictions": {}}
                )
                rows["expectations"].append(expectation)
                rows["predictions"][message_id] = prediction

    if len(dataset_versions) > 1:
        raise ValueError("All golden cases must use one dataset version")

    return {
        "datasetVersion": next(iter(dataset_versions), None),
        "caseCount": len(cases),
        "metrics": calculate_metrics(all_expectations, all_predictions),
        "byTag": {
            tag: calculate_metrics(rows["expectations"], rows["predictions"])
            for tag, rows in sorted(tagged_rows.items())
        },
        "predictions": prediction_groups,
        "latencyMs": int((time.perf_counter() - started_at) * 1000),
        "llm": summarize_debug(debug_records or []),
    }


def calculate_metrics(expectations, predictions):
    parent_rows = [
        item
        for item in expectations
        if item.get("scoreParent", True) and item["parentMessageId"] is not None
    ]
    parent_correct = sum(
        predictions[item["messageId"]]["parentMessageId"] == item["parentMessageId"]
        for item in parent_rows
    )

    type_rows = [
        item
        for item in expectations
        if item.get("scoreThread", True) or item.get("scoreParent", True)
    ]
    type_correct = sum(
        predictions[item["messageId"]]["relationType"] == item["relationType"]
        for item in type_rows
    )

    unresolved_rows = [
        item for item in type_rows if item["relationType"] == "unresolved"
    ]
    unresolved_correct = sum(
        predictions[item["messageId"]]["relationType"] == "unresolved"
        for item in unresolved_rows
    )

    thread_rows = [item for item in expectations if item.get("scoreThread", True)]
    same_thread_total = 0
    same_thread_wrong = 0
    different_thread_total = 0
    different_thread_wrong = 0
    def _extract_tids(row):
        raw_tids = row.get("threadIds")
        if isinstance(raw_tids, (list, tuple)):
            return set(raw_tids)
        tid = row.get("threadId")
        return {tid} if tid is not None else set()

    for index, left in enumerate(thread_rows):
        for right in thread_rows[index + 1 :]:
            expected_same = bool(_extract_tids(left) & _extract_tids(right))
            predicted_same = bool(
                _extract_tids(predictions[left["messageId"]])
                & _extract_tids(predictions[right["messageId"]])
            )
            if expected_same:
                same_thread_total += 1
                same_thread_wrong += not predicted_same
            else:
                different_thread_total += 1
                different_thread_wrong += predicted_same

    return {
        "parentAccuracy": _metric("correct", parent_correct, len(parent_rows)),
        "relationTypeAccuracy": _metric("correct", type_correct, len(type_rows)),
        "unresolvedAccuracy": _metric(
            "correct", unresolved_correct, len(unresolved_rows)
        ),
        "wrongMergeRate": _metric(
            "wrong", different_thread_wrong, different_thread_total
        ),
        "wrongSplitRate": _metric("wrong", same_thread_wrong, same_thread_total),
        "unresolvedCount": sum(
            prediction["relationType"] == "unresolved"
            for prediction in predictions.values()
        ),
    }


def summarize_debug(records):
    records = list(records)
    batch_records = [r for r in records if r.get("event") == "disentangle_batch"]
    latencies = sorted(item.get("latencyMs", 0) for item in batch_records)
    token_totals = {"prompt": 0, "completion": 0, "total": 0}
    for item in batch_records:
        usage = item.get("usage") or {}
        token_totals["prompt"] += usage.get("promptTokens", 0)
        token_totals["completion"] += usage.get("completionTokens", 0)
        token_totals["total"] += usage.get("totalTokens", 0)
    failures = [
        {
            "batchIds": item.get("batchIds"),
            "error": item.get("error"),
        }
        for item in records
        if item.get("event") in {"disentangle_failed", "disentangle_api_error"}
    ]
    return {
        "callCount": len(batch_records),
        "errorCount": len(failures),
        "failures": failures,
        "latencyMs": {
            "total": sum(latencies),
            "p50": statistics.median(latencies) if latencies else None,
            "p95": (
                latencies[math.ceil(len(latencies) * 0.95) - 1] if latencies else None
            ),
        },
        "tokens": token_totals,
    }


def write_report(file_path, report):
    path = Path(file_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as file:
        json.dump(report, file, ensure_ascii=False, indent=2)
        file.write("\n")


class DebugCollector:
    def __init__(self):
        self.records = []

    def record(self, payload):
        self.records.append(payload)


def run(argv=None, disentangler_factory=create_disentangler):
    parser = argparse.ArgumentParser(description="Evaluate message relations offline")
    parser.add_argument("--golden", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--source-version", required=True)
    parser.add_argument("--prompt-version", required=True)
    args = parser.parse_args(argv)
    if args.repeat < 1:
        parser.error("--repeat must be at least 1")

    cases = load_cases(args.golden)
    runs = []
    models = set()
    for run_index in range(1, args.repeat + 1):
        collector = DebugCollector()
        disentangler = disentangler_factory()
        disentangler.debug_recorder = collector
        models.add(disentangler.model)
        result = evaluate_cases(
            cases, disentangler=disentangler, debug_records=collector.records
        )
        result["runIndex"] = run_index
        runs.append(result)

    report = {
        "datasetVersion": runs[0]["datasetVersion"] if runs else None,
        "goldenFile": str(args.golden),
        "sourceVersion": args.source_version,
        "promptVersion": args.prompt_version,
        "createdAt": datetime.now(timezone.utc).isoformat(),
        "repeatCount": args.repeat,
        "model": next(iter(models)) if len(models) == 1 else None,
        "runs": runs,
    }
    write_report(args.output, report)
    return report


def main():
    print(json.dumps(run(), ensure_ascii=False))


def _metric(numerator_name, numerator, denominator):
    return {
        numerator_name: numerator,
        "total": denominator,
        "value": numerator / denominator if denominator else None,
    }


__all__ = [
    "calculate_metrics",
    "evaluate_cases",
    "load_cases",
    "run",
    "summarize_debug",
    "write_report",
]
