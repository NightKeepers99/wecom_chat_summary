#!/usr/bin/env python3
"""只读回归对比脚本：对比两次 Stage-1 运行在 P0 回归集、合法 supplement 与带引用挂载集上的差异。"""

import argparse
import json
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


FULL_FORM_RE = re.compile(r"门店[：:\s].*(渠道|全渠道|所有平台|小程序|美团|饿了么)", re.S)


def load_relations(source: str, date_filter: Optional[str] = None) -> List[Dict[str, Any]]:
    """从 JSONL / JSON / 核对台 HTML / mongo:platform:group:date 读取 messagerelation 列表。"""
    if source.startswith("mongo:"):
        parts = source.split(":")
        if len(parts) < 4:
            raise ValueError("mongo 源格式需为 mongo:<platformKey>:<groupId>:<YYYY-MM-DD>")
        _, platform_key, group_id, date_val = parts[0], parts[1], parts[2], parts[3]
        load_dotenv(".env")
        from wecom_relation.infrastructure.config import MongoSettings
        from wecom_relation.infrastructure.mongo_client import MongoConnection

        conn = MongoConnection.from_settings(MongoSettings.from_env())
        try:
            query: Dict[str, Any] = {"platformKey": platform_key, "groupId": group_id}
            if date_val and date_val != "*":
                query["date"] = date_val
            rows = list(
                conn.db["messagerelation"]
                .find(query, {"_id": 0})
                .sort([("sendTimeMil", 1), ("messageId", 1)])
            )
        finally:
            conn.client.close()
    else:
        path = Path(source)
        text = path.read_text(encoding="utf-8")
        if path.suffix.lower() == ".html":
            marker = "window.__INITIAL_DATA__ = "
            idx = text.find(marker)
            if idx < 0:
                raise ValueError(f"HTML 中未找到内嵌数据: {source}")
            payload, _ = json.JSONDecoder().raw_decode(text[idx + len(marker) :])
            rows = list(payload.get("relations", []))
        elif path.suffix.lower() == ".jsonl":
            rows = [json.loads(line) for line in text.splitlines() if line.strip()]
        else:
            parsed = json.loads(text)
            rows = parsed.get("relations", parsed) if isinstance(parsed, dict) else parsed

    if date_filter:
        rows = [
            r
            for r in rows
            if (r.get("date") or str(r.get("createTime") or "")[:10]) == date_filter
        ]
    return rows


def load_qc_marks(qc_path: Optional[str]) -> Dict[int, Dict[str, Any]]:
    if not qc_path:
        return {}
    raw = json.loads(Path(qc_path).read_text(encoding="utf-8"))
    marks = raw.get("marks", raw) if isinstance(raw, dict) else {}
    return {int(k): v for k, v in marks.items() if isinstance(v, dict)}


def _is_full_form(content: str) -> bool:
    return bool(FULL_FORM_RE.search(content or ""))


def compare_runs(
    baseline_rows: Sequence[Dict[str, Any]],
    candidate_rows: Sequence[Dict[str, Any]],
    qc_marks: Optional[Dict[int, Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    marks = qc_marks or {}
    base_by_mid = {int(r["messageId"]): r for r in baseline_rows}
    cand_by_mid = {int(r["messageId"]): r for r in candidate_rows}
    common_mids = sorted(set(base_by_mid.keys()) & set(cand_by_mid.keys()))

    base_types = Counter(base_by_mid[m].get("relationType", "") for m in common_mids)
    cand_types = Counter(cand_by_mid[m].get("relationType", "") for m in common_mids)

    same_thread = 0
    same_parent = 0
    same_rel_type = 0

    p0_total = 0
    p0_changed_thread = 0
    p0_became_root = 0

    legit_supp_total = 0
    legit_supp_kept = 0
    legit_fullform_supp_total = 0
    legit_fullform_supp_kept = 0

    quoted_total = 0
    quoted_changed = 0
    quoted_parent_changed = 0

    for mid in common_mids:
        b = base_by_mid[mid]
        c = cand_by_mid[mid]
        def _tids(row):
            raw = row.get("threadIds")
            if isinstance(raw, (list, tuple)):
                return tuple(int(x) for x in raw)
            tid = row.get("threadId")
            return (int(tid),) if tid is not None and row.get("relationType") != "unresolved" else ()

        b_tid, c_tid = _tids(b), _tids(c)
        b_rt, c_rt = b.get("relationType"), c.get("relationType")
        if b_tid == c_tid:
            same_thread += 1
        if b.get("parentMessageId") == c.get("parentMessageId"):
            same_parent += 1
        if b_rt == c_rt:
            same_rel_type += 1

        content = str(b.get("content") or c.get("content") or "")
        cats = marks.get(mid, {}).get("cats", [])

        # 1) P0 回归集
        if "跨店/跨单误合并" in cats:
            p0_total += 1
            if c_tid != b_tid:
                p0_changed_thread += 1
            if c_rt == "root":
                p0_became_root += 1

        # 2) 合法 supplement 保留集（未在 QC 中报错的 baseline supplement）
        if b_rt == "supplement" and mid not in marks:
            legit_supp_total += 1
            kept = (c_tid == b_tid) and (c_rt != "root")
            if kept:
                legit_supp_kept += 1
            if _is_full_form(content):
                legit_fullform_supp_total += 1
                if kept:
                    legit_fullform_supp_kept += 1

        # 3) 带引用挂载集
        if "------" in content and b_rt not in ("root", "unresolved"):
            quoted_total += 1
            if c_tid != b_tid or c_rt != b_rt:
                quoted_changed += 1
            if c.get("parentMessageId") != b.get("parentMessageId") or c_rt != b_rt:
                quoted_parent_changed += 1

    n = len(common_mids)
    root_delta = cand_types["root"] - base_types["root"]
    root_delta_pct = (root_delta / base_types["root"] * 100.0) if base_types["root"] else 0.0

    return {
        "commonMessages": n,
        "baselineOnly": len(base_by_mid) - n,
        "candidateOnly": len(cand_by_mid) - n,
        "threadAgreementPct": round(same_thread / n * 100.0, 2) if n else 0.0,
        "parentAgreementPct": round(same_parent / n * 100.0, 2) if n else 0.0,
        "relationTypeAgreementPct": round(same_rel_type / n * 100.0, 2) if n else 0.0,
        "baselineTypes": dict(base_types),
        "candidateTypes": dict(cand_types),
        "rootDelta": root_delta,
        "rootDeltaPct": round(root_delta_pct, 2),
        "unresolvedDelta": cand_types["unresolved"] - base_types["unresolved"],
        "p0Regression": {
            "total": p0_total,
            "changedThread": p0_changed_thread,
            "changedThreadPct": round(p0_changed_thread / p0_total * 100.0, 2) if p0_total else 0.0,
            "becameRoot": p0_became_root,
            "becameRootPct": round(p0_became_root / p0_total * 100.0, 2) if p0_total else 0.0,
        },
        "legitSupplementRetention": {
            "allTotal": legit_supp_total,
            "allKept": legit_supp_kept,
            "allKeptPct": round(legit_supp_kept / legit_supp_total * 100.0, 2) if legit_supp_total else 0.0,
            "fullFormTotal": legit_fullform_supp_total,
            "fullFormKept": legit_fullform_supp_kept,
            "fullFormKeptPct": round(
                legit_fullform_supp_kept / legit_fullform_supp_total * 100.0, 2
            )
            if legit_fullform_supp_total
            else 0.0,
        },
        "quotedAttach": {
            "total": quoted_total,
            "changed": quoted_changed,
            "changedPct": round(quoted_changed / quoted_total * 100.0, 2) if quoted_total else 0.0,
            "parentChanged": quoted_parent_changed,
            "parentChangedPct": round(quoted_parent_changed / quoted_total * 100.0, 2) if quoted_total else 0.0,
        },
    }


def _print_report(report: Dict[str, Any]) -> None:
    print("=== Stage-1 回归对比报告 ===")
    print(
        f"对齐消息: {report['commonMessages']} 条 "
        f"(thread一致率 {report['threadAgreementPct']}%, parent一致率 {report['parentAgreementPct']}%)"
    )
    print(
        f"root 变化: {report['baselineTypes'].get('root', 0)} -> {report['candidateTypes'].get('root', 0)} "
        f"({report['rootDelta']:+d}, {report['rootDeltaPct']:+.2f}%)"
    )
    print(
        f"unresolved 变化: {report['baselineTypes'].get('unresolved', 0)} -> "
        f"{report['candidateTypes'].get('unresolved', 0)} ({report['unresolvedDelta']:+d})"
    )
    p0 = report["p0Regression"]
    if p0["total"]:
        print(
            f"[P0 回归集] 共 {p0['total']} 条: 脱离原误合并线程 {p0['changedThread']} 条 ({p0['changedThreadPct']}%), "
            f"转为独立 root {p0['becameRoot']} 条 ({p0['becameRootPct']}%)"
        )
    sup = report["legitSupplementRetention"]
    if sup["allTotal"]:
        print(
            f"[合法 supplement 保留率] 全部 {sup['allKept']}/{sup['allTotal']} ({sup['allKeptPct']}%), "
            f"完整表单 {sup['fullFormKept']}/{sup['fullFormTotal']} ({sup['fullFormKeptPct']}%)"
        )
    q = report["quotedAttach"]
    if q["total"]:
        print(
            f"[带引用挂载变化率] thread变动 {q['changed']}/{q['total']} ({q['changedPct']}%), "
            f"直接父指针变动 {q['parentChanged']}/{q['total']} ({q['parentChangedPct']}%)"
        )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="对比两次 Stage-1 运行结果的只读回归脚本")
    parser.add_argument("--baseline", required=True, help="基线源 (.jsonl/.json/.html/mongo:p:g:date)")
    parser.add_argument("--candidate", required=True, help="对比源 (.jsonl/.json/.html/mongo:p:g:date)")
    parser.add_argument("--qc", default=None, help="可选 QC 质检标记 JSON 路径")
    parser.add_argument("--date", default=None, help="可选单日过滤 YYYY-MM-DD")
    parser.add_argument("--out-json", default=None, help="可选保存 JSON 报告路径")
    args = parser.parse_args(argv)

    base_rows = load_relations(args.baseline, date_filter=args.date)
    cand_rows = load_relations(args.candidate, date_filter=args.date)
    marks = load_qc_marks(args.qc)
    report = compare_runs(base_rows, cand_rows, marks)
    _print_report(report)
    if args.out_json:
        Path(args.out_json).write_text(
            json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
