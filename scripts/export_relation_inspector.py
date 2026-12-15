#!/usr/bin/env python3
"""独立只读导出脚本：一次性从 MongoDB 拉取 messagerelation 与 message_analysis_logs，
内嵌注入 tools/relation_inspector.html 生成可双击打开的离线核对台。
"""

import argparse
import json
import sys
import webbrowser
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from wecom_common.llm_trace import DEFAULT_ANALYSIS_LOG_COLLECTION  # noqa: E402
from wecom_relation.application.process_relations import parse_date_range  # noqa: E402
from wecom_relation.infrastructure.config import MongoSettings  # noqa: E402
from wecom_relation.infrastructure.mongo_client import MongoConnection  # noqa: E402


TEMPLATE_PATH = PROJECT_ROOT / "tools" / "relation_inspector.html"
INJECT_PLACEHOLDER = "/*__INITIAL_DATA__*/null/*__END_INITIAL_DATA__*/"


def _json_default(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    return str(obj)


def _safe_inline_json(payload: Dict[str, Any]) -> str:
    """序列化并转义 </ 防止聊天内容里的 </script> 提前闭合脚本标签。"""
    raw = json.dumps(payload, ensure_ascii=False, default=_json_default)
    return raw.replace("</", "<\\/")


def fetch_relation_and_logs(
    db: Any,
    *,
    platform_key: str,
    group_id: Optional[str] = None,
    group_ids: Optional[Sequence[str]] = None,
    date: Optional[str] = None,
    dates: Optional[Sequence[str]] = None,
    start_create_time: Optional[str] = None,
    end_create_time: Optional[str] = None,
) -> Dict[str, List[Dict[str, Any]]]:
    """纯只读查询 messagerelation 与 message_analysis_logs（支持单群/多群、单日/多日与时间窗）。"""
    gid_list = [g.strip() for g in (group_ids or []) if g and g.strip()]
    if group_id and group_id.strip() and group_id.strip() not in gid_list:
        gid_list.insert(0, group_id.strip())

    date_list = [d.strip() for d in (dates or []) if d and d.strip()]
    if date and date.strip() and date.strip() not in date_list:
        date_list.insert(0, date.strip())

    rel_filter: Dict[str, Any] = {
        "platformKey": platform_key,
    }
    if len(gid_list) == 1:
        rel_filter["groupId"] = gid_list[0]
    elif len(gid_list) > 1:
        rel_filter["groupId"] = {"$in": gid_list}
    if len(date_list) == 1:
        rel_filter["date"] = date_list[0]
    elif len(date_list) > 1:
        rel_filter["date"] = {"$in": date_list}
    elif start_create_time or end_create_time:
        time_cond: Dict[str, str] = {}
        if start_create_time:
            time_cond["$gte"] = start_create_time
        if end_create_time:
            time_cond["$lt"] = end_create_time
        rel_filter["createTime"] = time_cond

    relations = list(
        db["messagerelation"]
        .find(rel_filter, {"_id": 0})
        .sort([("sendTimeMil", 1), ("messageId", 1)])
    )

    log_filter: Dict[str, Any] = {
        "stage": "relation",
        "platformKey": platform_key,
    }
    if len(gid_list) == 1:
        log_filter["groupId"] = gid_list[0]
    elif len(gid_list) > 1:
        log_filter["groupId"] = {"$in": gid_list}
    if len(date_list) == 1:
        log_filter["date"] = date_list[0]
    elif len(date_list) > 1:
        log_filter["date"] = {"$in": date_list}
    elif relations:
        inferred = sorted(
            {
                str(r.get("date") or str(r.get("createTime") or "")[:10])
                for r in relations
                if r.get("date") or r.get("createTime")
            }
        )
        if len(inferred) == 1:
            log_filter["date"] = inferred[0]
        elif len(inferred) > 1:
            log_filter["date"] = {"$in": inferred}

    logs = list(
        db[DEFAULT_ANALYSIS_LOG_COLLECTION]
        .find(log_filter, {"_id": 0})
        .sort([("createTime", 1)])
    )
    return {"relations": relations, "logs": logs}


def render_inspector_html(
    relations: Sequence[Dict[str, Any]],
    logs: Sequence[Dict[str, Any]],
    template_path: Path = TEMPLATE_PATH,
) -> str:
    """将两张表数据安全内嵌进 tools/relation_inspector.html 模板。"""
    template = template_path.read_text(encoding="utf-8")
    if INJECT_PLACEHOLDER not in template:
        raise ValueError(f"Template {template_path} missing placeholder {INJECT_PLACEHOLDER}")
    inline_json = _safe_inline_json({"relations": list(relations), "logs": list(logs)})
    return template.replace(INJECT_PLACEHOLDER, inline_json, 1)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="只读导出 messagerelation 与 message_analysis_logs 为离线核对台 HTML"
    )
    parser.add_argument("--platform-key", required=True, help="platformKey")
    parser.add_argument(
        "--group-id",
        required=True,
        help="单群 groupId、逗号分隔多群（如 g1,g2）或 all（导出该日期范围所有已跑完的群）",
    )
    parser.add_argument(
        "--date",
        default=None,
        help="单日 YYYY-MM-DD 或日期范围 YYYY-MM-DD~YYYY-MM-DD（含首尾）",
    )
    parser.add_argument(
        "--dates",
        default=None,
        help="多日过滤（逗号分隔，如 2026-12-05,2026-12-06），前端自动按日期分大组",
    )
    parser.add_argument("--start", dest="start_create_time", default=None, help="起始 createTime")
    parser.add_argument("--end", dest="end_create_time", default=None, help="结束 createTime")
    parser.add_argument(
        "--out",
        default=None,
        help="输出 HTML 路径（默认 logs/relation_inspector_<groupId>_<date>.html）",
    )
    parser.add_argument(
        "--open",
        dest="open_browser",
        action="store_true",
        help="生成后自动用默认浏览器打开",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    load_dotenv()
    parser = _build_parser()
    args = parser.parse_args(argv)

    if not args.date and not args.dates and not args.start_create_time:
        parser.error("必须指定 --date、--dates 或 --start")

    date_list: List[str] = []
    if args.date:
        try:
            for d in parse_date_range(args.date):
                if d not in date_list:
                    date_list.append(d)
        except ValueError as err:
            parser.error(str(err))
    if args.dates:
        for d in (x.strip() for x in args.dates.split(",") if x.strip()):
            if d not in date_list:
                date_list.append(d)

    raw_gid = args.group_id.strip()
    gid_list = (
        []
        if raw_gid.lower() == "all"
        else [g.strip() for g in raw_gid.split(",") if g.strip()]
    )

    settings = MongoSettings.from_env()
    conn = MongoConnection.from_settings(settings)
    try:
        data = fetch_relation_and_logs(
            conn.db,
            platform_key=args.platform_key,
            group_ids=gid_list,
            dates=date_list,
            start_create_time=args.start_create_time,
            end_create_time=args.end_create_time,
        )
    finally:
        conn.client.close()

    if date_list:
        tag = f"{date_list[0]}_to_{date_list[-1]}" if len(date_list) > 1 else date_list[0]
    else:
        tag = args.date or (args.start_create_time[:10] if args.start_create_time else "export")
    if len(gid_list) == 1:
        safe_group = "".join(c if c.isalnum() or c in "-_" else "_" for c in gid_list[0])
    elif len(gid_list) > 1:
        safe_group = f"{len(gid_list)}groups"
    else:
        found_groups = {str(r.get("groupId") or "") for r in data["relations"] if r.get("groupId")}
        safe_group = f"all_{len(found_groups)}groups"
    out_path = Path(args.out) if args.out else (
        PROJECT_ROOT / "logs" / f"relation_inspector_{safe_group}_{tag}.html"
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)

    html = render_inspector_html(data["relations"], data["logs"])
    out_path.write_text(html, encoding="utf-8")

    print(
        json.dumps(
            {
                "output": str(out_path),
                "relationsCount": len(data["relations"]),
                "logsCount": len(data["logs"]),
            },
            ensure_ascii=False,
        )
    )
    if args.open_browser:
        webbrowser.open(out_path.resolve().as_uri())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
