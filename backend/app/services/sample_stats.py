"""有效样本聚合：分组分配器与样本量核对共用的同组统计口径与取数留痕。

数据链路位置：样本治理共享层。分组分配器登记核对批次、样本量核对执行核对时，
都经过这里的同一次完整聚合取得分子与分母；每次真实取数留痕并与核对批次编号
关联，分配与核对两页凭办理记录（核对批次）查到的是同一份取数。
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.store import store

# 取数记录登记表：两模块共享的留痕层，不写入 store，避免影响运营概览的模块计数。
_FETCH_RECORDS: list[dict[str, Any]] = []


def aggregate_valid_samples(exp_code: str) -> dict[str, Any]:
    """按指定实验对有效分组样本做一次完整聚合（已剔除不计）。

    分子（实验组数）与分母（有效总数）在同一趟扫描中产生，保证一次核对的
    分子和分母由完整的同组统计产生，不会跨两次读取拼接。
    """
    rows = [
        row
        for row in store.rows("variant_assign")
        if row.get("实验编码") == exp_code and row.get("status") != "已剔除"
    ]
    exp_count = sum(1 for row in rows if row.get("分组名称") == "实验组")
    total = len(rows)
    return {
        "实验编码": exp_code,
        "分子": exp_count,
        "分母": total,
        "对照组数": total - exp_count,
        "实验组占比": round(exp_count / total, 4) if total else 0.0,
    }


def record_fetch(stats: dict[str, Any], batch_no: str, usage: str) -> dict[str, Any]:
    """把一次真实取数留痕，与核对批次编号关联，供两页凭办理记录查询。"""
    record = {
        "取数编号": f"SS-{len(_FETCH_RECORDS) + 1:04d}",
        "核对批次": batch_no,
        "用途": usage,
        "取数时间": datetime.now(timezone.utc).isoformat(),
        **stats,
    }
    _FETCH_RECORDS.append(record)
    return record


def fetch_records_for_batch(batch_no: str) -> list[dict[str, Any]]:
    """按核对批次编号查出全部取数记录，分配页与核对页读到同一次真实取数。"""
    return [dict(record) for record in _FETCH_RECORDS if record.get("核对批次") == batch_no]


def member_change_events(exp_code: str) -> list[dict[str, Any]]:
    """列出实验成员的分组变更事件（登记/重新分配/剔除）及发生时间。

    补录的晚到成员以登记时间入列，剔除以剔除时间入列，可与核对取数时间对照，
    查出剔除或补录发生在何时。
    """
    events: list[dict[str, Any]] = []
    for row in store.rows("variant_assign"):
        if row.get("实验编码") != exp_code:
            continue
        events.append({
            "用户标识": row.get("用户标识", ""),
            "变更类型": "重新分配" if row.get("变更历史") else "登记分组",
            "分组名称": row.get("分组名称", ""),
            "时间": row.get("分配时间", ""),
        })
        if row.get("剔除时间"):
            events.append({
                "用户标识": row.get("用户标识", ""),
                "变更类型": "剔除",
                "分组名称": row.get("分组名称", ""),
                "时间": row.get("剔除时间", ""),
            })
    return events
