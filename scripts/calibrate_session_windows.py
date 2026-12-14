#!/usr/bin/env python3
"""只读参数校准脚本：基于历史 messagerelation 与质检标记，推荐空闲 TTL 与会话最大寿命上限。"""

import argparse
import bisect
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from compare_relation_runs import load_qc_marks, load_relations  # noqa: E402


GAP_BUCKETS: List[Tuple[float, str]] = [
    (2.0, "<2m"),
    (10.0, "2-10m"),
    (30.0, "10-30m"),
    (60.0, "30-60m"),
    (120.0, "60-120m"),
    (180.0, "120-180m"),
]
BUCKET_ORDER = [label for _, label in GAP_BUCKETS] + [">=180m"]


def _bucket(minutes: float) -> str:
    for limit, label in GAP_BUCKETS:
        if minutes < limit:
            return label
    return ">=180m"


def calibrate(
    relations: Sequence[Dict[str, Any]],
    qc_marks: Optional[Dict[int, Dict[str, Any]]] = None,
    max_ok_cut_pct: float = 2.0,
) -> Dict[str, Any]:
    marks = qc_marks or {}
    ordered = sorted(relations, key=lambda r: (int(r["sendTimeMil"]), int(r["messageId"])))

    # 预计算哪些线程已被 P0 污染（雪球线程内未单独打标的子消息不应算作“误伤正常”）
    p0_threads = {
        int(r["threadId"])
        for r in ordered
        if "跨店/跨单误合并" in marks.get(int(r["messageId"]), {}).get("cats", [])
    }

    thread_msgs: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
    gap_table: Dict[str, Counter] = defaultdict(Counter)
    unquoted_attach_events: List[Tuple[float, float, str]] = []  # (gap_prev_min, age_root_min, label)

    for r in ordered:
        mid = int(r["messageId"])
        tid = int(r["threadId"])
        rt = str(r.get("relationType") or "")
        if rt in ("root", "unresolved"):
            thread_msgs[tid].append(r)
            continue

        prev = thread_msgs[tid][-1] if thread_msgs[tid] else None
        root = thread_msgs[tid][0] if thread_msgs[tid] else None
        gap_min = (int(r["sendTimeMil"]) - int(prev["sendTimeMil"])) / 60_000.0 if prev else 0.0
        age_min = (int(r["sendTimeMil"]) - int(root["sendTimeMil"])) / 60_000.0 if root else 0.0

        has_quote = "------" in str(r.get("content") or "")
        cats = marks.get(mid, {}).get("cats", [])
        if "跨店/跨单误合并" in cats:
            label = "P0"
        elif cats:
            label = "err"
        elif tid in p0_threads:
            label = "p0_child"
        else:
            label = "ok"
        key = f"{'quote' if has_quote else 'noquote'}:{rt}"
        gap_table[key][(_bucket(gap_min), label)] += 1

        if not has_quote:
            unquoted_attach_events.append((gap_min, age_min, label))

        thread_msgs[tid].append(r)

    # 线程总时长分布
    thread_durations: Dict[str, Counter] = defaultdict(Counter)
    for tid, ms in thread_msgs.items():
        if len(ms) < 2:
            continue
        dur_min = (int(ms[-1]["sendTimeMil"]) - int(ms[0]["sendTimeMil"])) / 60_000.0
        has_p0 = any("跨店/跨单误合并" in marks.get(int(m["messageId"]), {}).get("cats", []) for m in ms)
        has_flag = any(int(m["messageId"]) in marks for m in ms)
        group = "P0" if has_p0 else ("flag" if has_flag else "clean")
        thread_durations[group][_bucket(dur_min)] += 1

    # 模拟不同 (idle_ttl, max_lifetime) 组合
    total_ok_unquoted = sum(1 for _, _, lbl in unquoted_attach_events if lbl == "ok")
    total_p0_unquoted = sum(1 for _, _, lbl in unquoted_attach_events if lbl == "P0")

    # 按 25 条近似批次起点模拟热池规模
    batch_starts = [int(ordered[i]["sendTimeMil"]) for i in range(0, len(ordered), 25)]
    thread_timelines = [
        (int(ms[0]["sendTimeMil"]), [int(m["sendTimeMil"]) for m in ms])
        for ms in thread_msgs.values()
        if ms
    ]

    grid = [
        (120, None),
        (90, 180),
        (60, 120),
        (60, 90),
        (45, 120),
        (45, 90),
        (30, 90),
    ]
    simulations: List[Dict[str, Any]] = []
    best_rec: Optional[Dict[str, Any]] = None

    for ttl, life in grid:
        ok_cut = 0
        p0_cut = 0
        for gap_min, age_min, lbl in unquoted_attach_events:
            cut = (gap_min >= ttl) or (life is not None and age_min >= life)
            if cut:
                if lbl == "ok":
                    ok_cut += 1
                elif lbl == "P0":
                    p0_cut += 1

        pool_sizes: List[int] = []
        for b in batch_starts:
            cnt = 0
            for opened, ts in thread_timelines:
                if opened > b:
                    continue
                idx = bisect.bisect_right(ts, b) - 1
                if idx < 0:
                    continue
                last = ts[idx]
                if last >= b - ttl * 60_000 and (life is None or opened >= b - life * 60_000):
                    cnt += 1
            pool_sizes.append(cnt)

        ok_cut_pct = round(ok_cut / total_ok_unquoted * 100.0, 2) if total_ok_unquoted else 0.0
        p0_cut_pct = round(p0_cut / total_p0_unquoted * 100.0, 2) if total_p0_unquoted else 0.0
        sim = {
            "idleTtlMin": ttl,
            "maxLifetimeMin": life,
            "okCut": ok_cut,
            "okCutPct": ok_cut_pct,
            "p0Cut": p0_cut,
            "p0CutPct": p0_cut_pct,
            "poolMax": max(pool_sizes) if pool_sizes else 0,
            "poolAvg": round(sum(pool_sizes) / len(pool_sizes), 1) if pool_sizes else 0.0,
        }
        simulations.append(sim)

        if ok_cut_pct <= max_ok_cut_pct:
            if best_rec is None or (sim["p0Cut"], -sim["okCut"], -sim["poolAvg"]) > (
                best_rec["p0Cut"],
                -best_rec["okCut"],
                -best_rec["poolAvg"],
            ):
                best_rec = sim

    return {
        "totalMessages": len(ordered),
        "unquotedAttachStats": {
            "okTotal": total_ok_unquoted,
            "p0Total": total_p0_unquoted,
        },
        "threadDurations": {
            k: {b: v[b] for b in BUCKET_ORDER if v[b]} for k, v in thread_durations.items()
        },
        "simulations": simulations,
        "recommended": best_rec,
    }


def _print_report(res: Dict[str, Any]) -> None:
    print(f"=== 会话时间窗参数校准报告 (总消息 {res['totalMessages']} 条) ===")
    print("线程总时长分布:", json.dumps(res["threadDurations"], ensure_ascii=False))
    print("\n不同 (idleTTL, maxLifetime) 组合模拟（仅统计无引用挂载；带引用走 24h 冷池不受影响）:")
    print(f"{'TTL(m)':>7} {'寿命(m)':>8} {'截断P0':>12} {'误伤正常':>12} {'热池max/avg':>14}")
    for s in res["simulations"]:
        life_str = str(s["maxLifetimeMin"]) if s["maxLifetimeMin"] is not None else "不限"
        print(
            f"{s['idleTtlMin']:>7} {life_str:>8} "
            f"{s['p0Cut']:>4} ({s['p0CutPct']:>5.1f}%) "
            f"{s['okCut']:>4} ({s['okCutPct']:>4.1f}%) "
            f"{s['poolMax']:>6}/{s['poolAvg']:<5.1f}"
        )
    rec = res.get("recommended")
    if rec:
        print(
            f"\n推荐组合（正常误伤 ≤ 2%）: --ttl-hours {rec['idleTtlMin']/60:.2f} "
            f"--max-lifetime-minutes {rec['maxLifetimeMin']} "
            f"(预计截断无引用 P0 {rec['p0CutPct']}%, 误伤正常 {rec['okCutPct']}%)"
        )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="根据历史数据校准空闲 TTL 与会话寿命上限")
    parser.add_argument("--source", required=True, help="数据源 (.html/.jsonl/.json/mongo:p:g:date)")
    parser.add_argument("--qc", default=None, help="QC 质检标记 JSON 路径")
    parser.add_argument("--date", default=None, help="可选单日过滤 YYYY-MM-DD")
    parser.add_argument("--max-ok-cut-pct", type=float, default=2.0, help="允许误伤正常无引用挂载的最大百分比")
    args = parser.parse_args(argv)

    rows = load_relations(args.source, date_filter=args.date)
    marks = load_qc_marks(args.qc)
    res = calibrate(rows, marks, max_ok_cut_pct=args.max_ok_cut_pct)
    _print_report(res)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
