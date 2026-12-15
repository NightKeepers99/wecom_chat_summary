#!/usr/bin/env python3
"""只读离线切片工具：直接从 relation_inspector_*.html 提取紧凑语义质检切片。

支持三种模式（零外部 LLM Token）：
1. full  : 全量消息按 ~300 条/片（重叠 12 条）导出单行紧凑文本；
2. focus : 仅提取高风险消息（unresolved / supplement / 无引用 reply / R1-R3 / 多@ / 同人短间隔 root）
           及其前后 ±3 条上下文，跳过明显的单店显式引用闭环，省 ~50%-60% Token；
3. diff  : 对比 --old-html 与 --html，输出定量指标对比，并仅将判定发生变动的消息（带前后 ±3 条上下文）
           导出切片供增量复审，省 ~75%-85% Token。
"""

import argparse
import json
import re
import shutil
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUT_DIR = PROJECT_ROOT / "logs" / "qa_tmp"
QUOTE_SPLIT_RE = re.compile(r"\n?-{4,}\n?|\n?—{2,}\n?")


def load_inspector_html(html_path: Path) -> Dict[str, Any]:
    """从离线核对台 HTML 的 window.__INITIAL_DATA__ 提取 relations 与 logs。"""
    text = html_path.read_text(encoding="utf-8")
    prefix = "window.__INITIAL_DATA__ = "
    for line in text.splitlines():
        if line.startswith(prefix):
            raw = line[len(prefix) :].rstrip(";").replace("<\\/", "</")
            return json.loads(raw)
    raise ValueError(f"未在 {html_path} 中找到 window.__INITIAL_DATA__ 嵌入数据")


def find_latest_inspector_html() -> Path:
    logs_dir = PROJECT_ROOT / "logs"
    candidates = sorted(
        logs_dir.glob("relation_inspector_*.html"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if not candidates:
        raise FileNotFoundError("logs/ 目录下未找到 relation_inspector_*.html，请显式传入 --html")
    return candidates[0]


def _has_quote(content: str) -> bool:
    return bool(QUOTE_SPLIT_RE.search(content))


def _body_part(content: str) -> str:
    parts = QUOTE_SPLIT_RE.split(content)
    return parts[-1].strip() if len(parts) >= 2 else content.strip()


def _extract_tid(item: Any) -> Optional[int]:
    if isinstance(item, dict):
        return item.get("threadId") or item.get("messageId") or item.get("id")
    return item if isinstance(item, int) else None


def _index_logs(
    logs: Sequence[Dict[str, Any]],
) -> Tuple[Dict[int, Dict[str, Any]], Dict[int, Dict[str, Any]], Dict[int, Dict[str, Any]]]:
    dec_by_mid: Dict[int, Dict[str, Any]] = {}
    batch_by_mid: Dict[int, Dict[str, Any]] = {}
    reflect_by_mid: Dict[int, Dict[str, Any]] = {}
    for log in logs:
        if log.get("step") == "reflect":
            for d in log.get("decisions") or []:
                mid = d.get("messageId")
                if mid is not None:
                    reflect_by_mid[mid] = d
            continue
        ctx = log.get("context") or {}
        b_summary = {
            "batchIndex": ctx.get("batchIndex"),
            "date": log.get("date"),
            "hotPoolTotal": ctx.get("hotPoolTotal", 0),
            "hotPoolDropped": ctx.get("hotPoolDropped") or [],
            "coldRecalledIds": ctx.get("coldRecalledIds") or [],
            "ttlExpiredCount": ctx.get("ttlExpiredCount", 0),
        }
        for d in log.get("decisions") or []:
            mid = d.get("messageId")
            if mid is not None:
                dec_by_mid[mid] = d
                batch_by_mid[mid] = b_summary
    return dec_by_mid, batch_by_mid, reflect_by_mid


def _brief(msg_by_mid: Dict[int, Dict[str, Any]], mid: Optional[int], max_len: int = 60) -> str:
    if mid is None:
        return ""
    m = msg_by_mid.get(mid)
    if not m:
        return f"mid={mid}"
    txt = str(m.get("content") or "").replace("\n", " / ")
    if len(txt) > max_len:
        txt = txt[:max_len] + "…"
    t = str(m.get("createTime") or "")[5:16]
    u = m.get("userName") or str(m.get("thirdUserId") or "")[:6]
    return f"{t} {u}: {txt}"


def _extract_tids(r: Dict[str, Any]) -> List[int]:
    raw = r.get("threadIds")
    if isinstance(raw, (list, tuple)):
        return [int(x) for x in raw if x is not None]
    tid = r.get("threadId")
    if tid is not None and r.get("relationType") != "unresolved":
        return [int(tid)]
    return []


def _format_tids(tids: Sequence[int]) -> str:
    if not tids:
        return "[]"
    if len(tids) == 1:
        return str(tids[0])
    return "[" + ",".join(str(x) for x in tids) + "]"


def _format_compact_line(
    pos: int,
    r: Dict[str, Any],
    dec: Dict[str, Any],
    chunk_mids: Set[int],
    msg_by_mid: Dict[int, Dict[str, Any]],
    tag: str = "",
    old_rel: Optional[Dict[str, Any]] = None,
    reflect_dec: Optional[Dict[str, Any]] = None,
    is_orphan_root: bool = False,
) -> str:
    mid = r["messageId"]
    t = str(r.get("createTime") or "")[5:]
    u = r.get("userName") or f"U:{str(r.get('thirdUserId') or '')[-4:]}"
    mtype = "IMG" if r.get("type") == 2 else ""
    rel_type = r.get("relationType", "")
    tids = _extract_tids(r)
    tid = tids[0] if len(tids) == 1 else None
    tid_str = _format_tids(tids)
    pid = r.get("parentMessageId")
    conf = dec.get("confidence", "")
    reason = str(dec.get("reason") or "").replace("\n", " ")[:70]
    content = str(r.get("content") or "").replace("\n", " / ")
    if len(content) > 200:
        content = content[:200] + "…"

    extras: List[str] = []
    if tag:
        extras.append(tag)
    if mtype:
        extras.append(mtype)
    if old_rel is not None:
        extras.append(f"OLD={old_rel.get('relationType')}(tid={_format_tids(_extract_tids(old_rel))})")
    if dec.get("downgraded"):
        extras.append(f"DG(orig={dec.get('originalParentMessageId')})")
    rt = dec.get("route", "")
    if rt and rt != "R0":
        rv = dec.get("review") or {}
        rv_s = f"->{rv.get('verdict')}" if rv.get("verdict") else ""
        extras.append(f"{rt}{rv_s}")
    if reflect_dec and reflect_dec.get("applied"):
        added = reflect_dec.get("addedThreadIds") or []
        extras.append(f"R4·REFLECT(+{_format_tids(added)})")
    if is_orphan_root:
        extras.append("ORPHAN_ROOT")
    if tid and tid != mid and tid not in chunk_mids:
        extras.append(f"ROOT({tid})=[{_brief(msg_by_mid, tid, 50)}]")
    if pid and pid != tid and pid not in chunk_mids:
        extras.append(f"PID({pid})=[{_brief(msg_by_mid, pid, 50)}]")

    flag_str = (" [" + " | ".join(extras) + "]") if extras else ""
    return (
        f"#{pos} [{mid}] {t} {u} | {rel_type} T={tid_str} P={pid} {conf}{flag_str}\n"
        f"  C: {content}\n"
        f"  R: {reason}"
    )


def _find_orphan_root_ids(relations: Sequence[Dict[str, Any]]) -> Set[int]:
    """找出尚无任何非 root 回复的悬空 root ID（不区分门店/客服发起）。"""
    reply_count_by_tid: Counter = Counter()
    for r in relations:
        mid = r["messageId"]
        for tid in _extract_tids(r):
            if mid != tid:
                reply_count_by_tid[tid] += 1
    return {
        r["messageId"]
        for r in relations
        if r.get("relationType") == "root" and reply_count_by_tid[r["messageId"]] == 0
    }


def _select_focus_indices(
    relations: Sequence[Dict[str, Any]],
    dec_by_mid: Dict[int, Dict[str, Any]],
    reflect_by_mid: Optional[Dict[int, Dict[str, Any]]] = None,
    orphan_root_ids: Optional[Set[int]] = None,
    context_radius: int = 3,
) -> Tuple[List[int], Set[int]]:
    """筛出高风险消息索引，并向外扩展 ±context_radius 条上下文。"""
    flagged: Set[int] = set()
    last_root_by_user: Dict[str, int] = {}
    ref_map = reflect_by_mid or {}
    orphans = orphan_root_ids or set()

    for idx, r in enumerate(relations):
        mid = r["messageId"]
        dec = dec_by_mid.get(mid) or {}
        rel_type = r.get("relationType", "")
        content = str(r.get("content") or "")
        body = _body_part(content)
        quoted = _has_quote(content)
        is_staff = bool(r.get("userName"))
        route = dec.get("route", "R0")

        is_risk = False
        if rel_type in ("unresolved", "supplement", "related"):
            is_risk = True
        elif rel_type == "reply" and not quoted:
            is_risk = True
        elif is_staff and body.count("@") >= 2:
            is_risk = True
        elif route in ("R1", "R2", "R3") or dec.get("downgraded"):
            is_risk = True
        elif mid in ref_map and ref_map[mid].get("applied"):
            is_risk = True
        elif rel_type == "root":
            if mid in orphans:
                is_risk = True
            uid = str(r.get("thirdUserId") or "")
            prev_t = last_root_by_user.get(uid)
            cur_t = int(r.get("sendTimeMil") or 0)
            if prev_t is not None and (cur_t - prev_t) <= 15 * 60 * 1000:
                is_risk = True
            last_root_by_user[uid] = cur_t

        if is_risk:
            flagged.add(idx)

    selected: Set[int] = set()
    n = len(relations)
    for idx in flagged:
        for j in range(max(0, idx - context_radius), min(n, idx + context_radius + 1)):
            selected.add(j)

    return sorted(selected), flagged


def _summarize_html(label: str, data: Dict[str, Any]) -> Dict[str, Any]:
    rels = data["relations"]
    logs = data["logs"]
    rt_cnt = Counter(r.get("relationType") for r in rels)
    rel_map = {r["messageId"]: r for r in rels}
    main_tok = rev_tok = reflect_tok = main_lat = rev_lat = reflect_lat = 0
    r1 = r1_chg = r2 = r2_false = r2_closed = r2_unres = r3_q = r3_rec = 0
    reflect_rec = reflect_links = 0
    hot_trunc = 0
    disentangle_batches = 0
    for l in logs:
        if l.get("step") == "reflect":
            llm = l.get("llm") or {}
            reflect_tok += (llm.get("usage") or {}).get("totalTokens", 0)
            reflect_lat += llm.get("latencyMs", 0)
            for d in l.get("decisions") or []:
                if d.get("applied"):
                    reflect_rec += 1
                    reflect_links += len(d.get("addedThreadIds") or [])
            continue
        disentangle_batches += 1
        ctx = l.get("context") or {}
        if ctx.get("hotPoolDropped"):
            hot_trunc += 1
        llm = l.get("llm") or {}
        main_tok += (llm.get("usage") or {}).get("totalTokens", 0)
        main_lat += llm.get("latencyMs", 0)
        rllm = l.get("reviewLlm") or {}
        rev_tok += rllm.get("totalTokens", 0)
        rev_lat += rllm.get("latencyMs", 0)
        for d in l.get("decisions") or []:
            rt = d.get("route", "")
            rv = d.get("review") or {}
            if rt == "R1":
                r1 += 1
                if rv.get("verdict") and rv.get("verdict") != "KEEP" and rv.get("applied"):
                    r1_chg += 1
            elif rt == "R2":
                r2 += 1
                b = _body_part(str(rel_map.get(d["messageId"], {}).get("content") or ""))
                if b.count("@") < 2:
                    r2_false += 1
                if rv.get("closedThreadIds"):
                    r2_closed += 1
                if rv.get("verdict") == "UNRESOLVED" and rv.get("applied"):
                    r2_unres += 1
            elif rt == "R3" and d.get("routeReason") == "QUOTED_UNRESOLVED":
                r3_q += 1
                if rv.get("verdict") and rv.get("verdict") != "KEEP" and rv.get("applied"):
                    r3_rec += 1
    orphan_roots = _find_orphan_root_ids(rels)
    multi_thread_cnt = sum(1 for r in rels if len(_extract_tids(r)) >= 2)
    return {
        "label": label,
        "total": len(rels),
        "batches": disentangle_batches,
        "relTypes": dict(rt_cnt),
        "multiThreadCount": multi_thread_cnt,
        "orphanRootCount": len(orphan_roots),
        "reflect": {
            "reconciled": reflect_rec,
            "addedLinks": reflect_links,
            "tokens": reflect_tok,
            "latencyMs": reflect_lat,
        },
        "unresolvedRate": round(rt_cnt.get("unresolved", 0) / max(len(rels), 1) * 100, 2),
        "mainTokens": main_tok,
        "reviewTokens": rev_tok,
        "totalTokens": main_tok + rev_tok,
        "mainLatencySec": round(main_lat / 1000, 1),
        "reviewLatencySec": round(rev_lat / 1000, 1),
        "hotTruncatedBatches": hot_trunc,
        "R1": {"total": r1, "changed": r1_chg},
        "R2": {"total": r2, "falseAt": r2_false, "closed": r2_closed, "toUnresolved": r2_unres},
        "R3": {"quoted": r3_q, "recovered": r3_rec},
    }


def _write_slices(
    *,
    out_dir: Path,
    relations: Sequence[Dict[str, Any]],
    indices: Sequence[int],
    flagged_indices: Optional[Set[int]],
    dec_by_mid: Dict[int, Dict[str, Any]],
    batch_by_mid: Dict[int, Dict[str, Any]],
    msg_by_mid: Dict[int, Dict[str, Any]],
    old_rel_by_mid: Optional[Dict[int, Dict[str, Any]]],
    reflect_by_mid: Optional[Dict[int, Dict[str, Any]]] = None,
    orphan_root_ids: Optional[Set[int]] = None,
    slice_size: int,
    overlap: int,
    mode: str,
) -> List[Dict[str, Any]]:
    step = max(1, slice_size - overlap)
    slices_meta: List[Dict[str, Any]] = []
    pos_cursor = 0
    slice_num = 0

    while pos_cursor < len(indices):
        slice_num += 1
        chunk_indices = list(indices[pos_cursor : pos_cursor + slice_size])
        chunk_mids = {relations[i]["messageId"] for i in chunk_indices}
        t_start = relations[chunk_indices[0]].get("createTime", "")
        t_end = relations[chunk_indices[-1]].get("createTime", "")

        lines = [
            f"=== SLICE {slice_num:02d} ({mode}) | {len(chunk_indices)} msgs | {t_start} ~ {t_end} ==="
        ]
        seen_batches: Set[Tuple[Any, Any]] = set()
        prev_idx: Optional[int] = None

        for i in chunk_indices:
            if prev_idx is not None and i > prev_idx + 1:
                lines.append(f"--- [跳过 {i - prev_idx - 1} 条常规消息] ---")
            prev_idx = i

            r = relations[i]
            mid = r["messageId"]
            dec = dec_by_mid.get(mid) or {}
            bmeta = batch_by_mid.get(mid) or {}
            bkey = (bmeta.get("date"), bmeta.get("batchIndex"))
            if bkey not in seen_batches and bmeta:
                seen_batches.add(bkey)
                dropped = bmeta.get("hotPoolDropped") or []
                recalled = bmeta.get("coldRecalledIds") or []
                if dropped or recalled:
                    dtids = [_extract_tid(x) for x in dropped]
                    d_str = ",".join(str(x) for x in dtids[:6])
                    if len(dtids) > 6:
                        d_str += f"+{len(dtids)-6}"
                    lines.append(
                        f"--- [Batch {bmeta.get('date')}#{bmeta.get('batchIndex')} hot={bmeta.get('hotPoolTotal')} recalled={recalled} dropped={d_str}] ---"
                    )

            tag = ""
            if flagged_indices is not None:
                tag = "CHECK" if i in flagged_indices else "CTX"
            old_r = (
                old_rel_by_mid.get(mid)
                if (old_rel_by_mid and flagged_indices and i in flagged_indices)
                else None
            )
            lines.append(
                _format_compact_line(
                    pos=i + 1,
                    r=r,
                    dec=dec,
                    chunk_mids=chunk_mids,
                    msg_by_mid=msg_by_mid,
                    tag=tag,
                    old_rel=old_r,
                    reflect_dec=(reflect_by_mid or {}).get(mid),
                    is_orphan_root=(mid in (orphan_root_ids or set())),
                )
            )

        fpath = out_dir / f"slice_{slice_num:02d}.txt"
        fpath.write_text("\n".join(lines), encoding="utf-8")
        slices_meta.append(
            {
                "slice": slice_num,
                "file": str(fpath.resolve()),
                "count": len(chunk_indices),
                "checkCount": (
                    sum(1 for i in chunk_indices if i in flagged_indices)
                    if flagged_indices is not None
                    else len(chunk_indices)
                ),
                "timeRange": f"{t_start} ~ {t_end}",
            }
        )
        if pos_cursor + slice_size >= len(indices):
            break
        pos_cursor += step

    return slices_meta


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="从离线核对台 HTML 生成精简质检切片")
    parser.add_argument("--html", type=str, default=None, help="新版离线核对台 .html 路径（默认取 logs/ 最新）")
    parser.add_argument("--old-html", type=str, default=None, help="旧版 .html 路径（传入则自动进入 diff 模式）")
    parser.add_argument("--mode", choices=["full", "focus", "diff"], default="focus", help="切片模式（默认 focus）")
    parser.add_argument("--slice-size", type=int, default=300, help="每片消息数（默认 300）")
    parser.add_argument("--overlap", type=int, default=12, help="相邻片重叠条数（默认 12）")
    parser.add_argument("--context-radius", type=int, default=3, help="focus/diff 模式下前后上下文条数（默认 3）")
    parser.add_argument("--out-dir", type=str, default=str(DEFAULT_OUT_DIR), help="切片输出目录")
    args = parser.parse_args(argv)

    html_path = Path(args.html).expanduser().resolve() if args.html else find_latest_inspector_html()
    mode = "diff" if args.old_html else args.mode

    new_data = load_inspector_html(html_path)
    relations = sorted(
        new_data["relations"], key=lambda r: (r.get("sendTimeMil", 0), r.get("messageId", 0))
    )
    dec_by_mid, batch_by_mid, reflect_by_mid = _index_logs(new_data.get("logs") or [])
    orphan_root_ids = _find_orphan_root_ids(relations)
    msg_by_mid = {r["messageId"]: r for r in relations}

    out_dir = Path(args.out_dir)
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary: Dict[str, Any] = {
        "mode": mode,
        "html": str(html_path),
        "newStats": _summarize_html("NEW", new_data),
    }

    old_rel_by_mid: Optional[Dict[int, Dict[str, Any]]] = None
    flagged_indices: Optional[Set[int]] = None

    if mode == "diff":
        if not args.old_html:
            parser.error("diff 模式必须提供 --old-html")
        old_path = Path(args.old_html).expanduser().resolve()
        old_data = load_inspector_html(old_path)
        old_rel_by_mid = {r["messageId"]: r for r in old_data["relations"]}
        summary["oldHtml"] = str(old_path)
        summary["oldStats"] = _summarize_html("OLD", old_data)

        changed_indices: Set[int] = set()
        trans = Counter()
        for idx, r in enumerate(relations):
            mid = r["messageId"]
            o = old_rel_by_mid.get(mid)
            if o is None or o.get("relationType") != r.get("relationType") or _extract_tids(o) != _extract_tids(r):
                changed_indices.add(idx)
                trans[f"{o.get('relationType') if o else 'NONE'}->{r.get('relationType')}"] += 1

        selected_set: Set[int] = set()
        n = len(relations)
        for idx in changed_indices:
            for j in range(max(0, idx - args.context_radius), min(n, idx + args.context_radius + 1)):
                selected_set.add(j)

        indices = sorted(selected_set)
        flagged_indices = changed_indices
        summary["diff"] = {
            "changedCount": len(changed_indices),
            "withContextCount": len(indices),
            "transitions": dict(trans.most_common(15)),
        }
    elif mode == "focus":
        indices, flagged_indices = _select_focus_indices(
            relations,
            dec_by_mid,
            reflect_by_mid=reflect_by_mid,
            orphan_root_ids=orphan_root_ids,
            context_radius=args.context_radius,
        )
        summary["focus"] = {
            "flaggedCount": len(flagged_indices),
            "withContextCount": len(indices),
            "skippedCount": len(relations) - len(indices),
        }
    else:
        indices = list(range(len(relations)))

    slices_meta = _write_slices(
        out_dir=out_dir,
        relations=relations,
        indices=indices,
        flagged_indices=flagged_indices,
        dec_by_mid=dec_by_mid,
        batch_by_mid=batch_by_mid,
        msg_by_mid=msg_by_mid,
        old_rel_by_mid=old_rel_by_mid,
        reflect_by_mid=reflect_by_mid,
        orphan_root_ids=orphan_root_ids,
        slice_size=args.slice_size,
        overlap=args.overlap,
        mode=mode,
    )

    by_date = Counter(r.get("date", "") for r in relations)
    summary["byDate"] = dict(by_date)
    summary["slices"] = slices_meta
    summary["midToDate"] = {str(r["messageId"]): r.get("date", "") for r in relations}

    (out_dir / "meta.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(
        json.dumps(
            {k: v for k, v in summary.items() if k != "midToDate"},
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
