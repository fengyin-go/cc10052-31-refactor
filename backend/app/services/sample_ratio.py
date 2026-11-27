"""样本量核对领域服务：管理实验分组比例的计划与实际核对、偏移告警与阈值判定。

数据链路位置：样本治理层，消费分组分配器的实际分配结果与实验设计的计划比例，
核对偏移量并告警，保证实验分组的统计有效性。有效样本统计统一走
app.services.sample_stats，与分组分配器共用同一次完整聚合与取数留痕。
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from app.services.base import BaseModuleService
from app.services.sample_stats import (
    aggregate_valid_samples,
    fetch_records_for_batch,
    member_change_events,
    record_fetch,
)
from app.store import store


class SampleRatioService(BaseModuleService):
    MODULE = "sample_ratio"
    ENTITY = "核对结果"
    OPERATION_TERM = "校验"
    LIST_FIELDS = ["核对批次", "实验编码", "计划比例", "实际比例", "偏移量"]
    REQUIRED_FIELDS = ["核对批次", "实验编码", "计划比例"]
    STATUS_ORDER = ["待核对", "已核对", "偏移超标"]
    ACTION_RULES = {"执行核对": "已核对", "告警偏移": "偏移超标"}
    NEGATIVE_ACTIONS = []

    # ---- 业务扩展：比例核对与偏移告警 ----

    def run_check(self, entry_id: int) -> dict[str, Any]:
        """执行比例核对：同一次完整聚合取得分子分母，按阈值判定偏移状态。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") != "待核对":
            return {"ok": False, "message": "仅待核对批次可执行"}
        exp_code = str(entry.get("实验编码", ""))
        stats = aggregate_valid_samples(exp_code)
        if stats["分母"] == 0:
            entry["status"] = "偏移超标"
            entry["abnormal"] = True
            return {"ok": False, "message": "实验无有效分组，核对失败"}
        fetch = record_fetch(stats, str(entry.get("核对批次", "")), "执行核对")
        actual = stats["实验组占比"]
        try:
            planned = float(entry.get("计划比例", "0.5"))
        except ValueError:
            planned = 0.5
        offset = round(abs(actual - planned), 4)
        entry["实际比例"] = str(actual)
        entry["偏移量"] = str(offset)
        entry["核对时间"] = datetime.now(timezone.utc).isoformat()
        # 办结留痕：分子分母与取数记录同源，之后可按原依据复现本次核对
        entry["分子"] = str(stats["分子"])
        entry["分母"] = str(stats["分母"])
        entry["取数时间"] = fetch["取数时间"]
        entry["样本依据"] = fetch["取数编号"]
        if offset > 0.05:
            entry["status"] = "偏移超标"
            entry["pending"] = True
            entry["abnormal"] = True
            return {"ok": True, "message": f"偏移 {offset} 超阈值 0.05，已告警"}
        entry["status"] = "已核对"
        entry["pending"] = False
        return {"ok": True, "message": f"核对通过，偏移 {offset} 在阈值内"}

    def alert_offset(self, entry_id: int) -> dict[str, Any]:
        """把偏移超标批次登记为异常事件，进入质量处置流程。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") != "偏移超标":
            return {"ok": False, "message": "仅偏移超标批次可告警"}
        anomaly_rows = store.rows("anomaly_metric")
        anomaly_rows.append({
            "id": max((int(r.get("id", 0)) for r in anomaly_rows), default=0) + 1,
            "异常编号": f"AN-SR-{entry_id}",
            "指标编码": str(entry.get("实验编码", "")),
            "基线区间": str(entry.get("计划比例", "")),
            "观测值": str(entry.get("实际比例", "")),
            "异常评分": "0.7",
            "status": "待确认",
            "pending": True,
            "abnormal": False,
        })
        entry["pending"] = True
        return {"ok": True, "message": f"偏移告警已登记（偏移量 {entry.get('偏移量', '0')}）"}

    def batch_run_pending(self) -> dict[str, Any]:
        """批量执行待核对批次。"""
        pending = [r for r in store.rows(self.MODULE) if r.get("status") == "待核对"]
        passed, alarmed = 0, 0
        for row in pending:
            result = self.run_check(int(row.get("id", 0)))
            if result.get("ok"):
                if "超阈值" in str(result.get("message", "")):
                    alarmed += 1
                else:
                    passed += 1
        return {"ok": True, "message": f"批量核对完成：通过 {passed}，告警 {alarmed}"}

    def consume_from_variant_assign(self, exp_code: str) -> dict[str, Any]:
        """读取分组分配器的分布统计，作为核对输入。"""
        rows = [r for r in store.rows("variant_assign") if r.get("实验编码") == exp_code]
        if not rows:
            return {"ok": False, "message": "实验无分组数据"}
        stats = aggregate_valid_samples(exp_code)
        return {
            "ok": True,
            "总分配数": len(rows),
            "有效分配数": stats["分母"],
            "实验组占比": stats["实验组占比"],
        }

    def consume_from_exp_design(self, exp_code: str) -> dict[str, Any]:
        """读取实验设计层流量比例作为计划比例。"""
        exp = next((r for r in store.rows("exp_design") if r.get("实验编码") == exp_code), None)
        if exp is None:
            return {"ok": False, "message": "实验方案不存在"}
        ratio = str(exp.get("流量比例", "0.5"))
        try:
            planned = float(ratio) / 100.0 if float(ratio) > 1 else float(ratio)
        except ValueError:
            planned = 0.5
        return {"ok": True, "计划比例": str(planned), "分组策略": exp.get("分组策略", "")}

    def export_offset_trend(self, exp_code: str) -> list[dict[str, Any]]:
        """导出实验偏移趋势，供报告生成器写入样本健康度章节。"""
        return [
            {
                "核对批次": r.get("核对批次", ""),
                "计划比例": r.get("计划比例", ""),
                "实际比例": r.get("实际比例", ""),
                "偏移量": r.get("偏移量", ""),
            }
            for r in store.rows(self.MODULE) if r.get("实验编码") == exp_code
        ]

    def check_basis(self, entry_id: int) -> dict[str, Any]:
        """查看一次核对的样本依据：办结留存的分子分母与同批次取数记录。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None:
            return {"ok": False, "message": f"核对结果 {entry_id} 不存在或已归档"}
        batch_no = str(entry.get("核对批次", ""))
        basis: dict[str, Any] = {
            "ok": True,
            "核对批次": batch_no,
            "实验编码": str(entry.get("实验编码", "")),
            "取数记录": fetch_records_for_batch(batch_no),
            "成员变更": member_change_events(str(entry.get("实验编码", ""))),
            "对账记录": [dict(r) for r in entry.get("对账记录", [])],
        }
        if entry.get("样本依据"):
            basis["样本依据"] = entry["样本依据"]
            basis["分子"] = entry.get("分子", "")
            basis["分母"] = entry.get("分母", "")
            basis["取数时间"] = entry.get("取数时间", "")
        return basis

    def reconcile_members(
        self, entry_id: int, corrections: list[dict[str, str]] | None
    ) -> dict[str, Any]:
        """对已办结核对登记成员更正对账。

        对账独立于原核对结论：按办结时留存的分子分母复现原比例，登记各组
        受影响用户，并给出更正后相对原比例的差值；确有差异的对账才能提出复核。
        """
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") not in ("已核对", "偏移超标"):
            return {"ok": False, "message": "仅已办结的核对可登记成员对账"}
        if not entry.get("样本依据"):
            return {"ok": False, "message": "原核对未留存样本依据，无法登记对账"}
        base_num = int(entry.get("分子", "0") or 0)
        base_den = int(entry.get("分母", "0") or 0)
        affected: dict[str, list[str]] = {"实验组": [], "对照组": []}
        adj_num, adj_den = base_num, base_den
        for item in corrections or []:
            uid = str(item.get("用户标识", "")).strip()
            group = str(item.get("分组名称", "")).strip()
            kind = str(item.get("更正类型", "")).strip()
            if not uid or group not in ("实验组", "对照组") or kind not in ("剔除", "补录"):
                return {"ok": False, "message": "成员更正需包含用户标识、分组名称（实验组/对照组）与更正类型（剔除/补录）"}
            affected[group].append(uid)
            if kind == "剔除":
                adj_den -= 1
                if group == "实验组":
                    adj_num -= 1
            else:
                adj_den += 1
                if group == "实验组":
                    adj_num += 1
        try:
            original = float(entry.get("实际比例", "0") or 0)
        except ValueError:
            original = 0.0
        adjusted = round(adj_num / adj_den, 4) if adj_den > 0 else 0.0
        diff = round(adjusted - original, 4)
        records = entry.setdefault("对账记录", [])
        record = {
            "对账编号": f"RC-{entry_id}-{len(records) + 1}",
            "核对批次": entry.get("核对批次", ""),
            "实验编码": entry.get("实验编码", ""),
            "影响用户": affected,
            "原比例": entry.get("实际比例", ""),
            "原分子": entry.get("分子", ""),
            "原分母": entry.get("分母", ""),
            "更正后比例": str(adjusted),
            "比例差值": str(diff),
            "有差异": any(affected.values()),
            "登记时间": datetime.now(timezone.utc).isoformat(),
        }
        records.append(record)
        total_affected = len(affected["实验组"]) + len(affected["对照组"])
        return {
            "ok": True,
            "message": f"对账已登记：影响 {total_affected} 人，相对原比例差值 {diff}",
            "对账": record,
        }

    def request_recheck(self, entry_id: int, reconcile_id: str) -> dict[str, Any]:
        """依据确有差异的对账提出复核：登记新的待核对批次并与原结果关联。"""
        entry = store.find(self.MODULE, entry_id)
        if entry is None or entry.get("status") not in ("已核对", "偏移超标"):
            return {"ok": False, "message": "仅已办结的核对可提出复核"}
        reconcile = next(
            (r for r in entry.get("对账记录", []) if r.get("对账编号") == reconcile_id),
            None,
        )
        if reconcile is None:
            return {"ok": False, "message": f"对账 {reconcile_id} 不存在"}
        if not reconcile.get("有差异"):
            return {"ok": False, "message": "对账无成员差异，不能提出复核"}
        ratio_rows = store.rows(self.MODULE)
        existing = next((r for r in ratio_rows if r.get("对账编号") == reconcile_id), None)
        if existing is not None:
            return {"ok": False, "message": f"对账 {reconcile_id} 已关联复核批次 {existing.get('核对批次', '')}"}
        base_batch = str(entry.get("核对批次", ""))
        seq = sum(1 for r in ratio_rows if r.get("复核来源") == base_batch) + 1
        new_batch = f"{base_batch}-RV{seq}"
        new_row = {
            "id": max((int(r.get("id", 0)) for r in ratio_rows), default=0) + 1,
            "核对批次": new_batch,
            "实验编码": entry.get("实验编码", ""),
            "计划比例": entry.get("计划比例", ""),
            "实际比例": "",
            "偏移量": "",
            "status": "待核对",
            "pending": True,
            "abnormal": False,
            "复核来源": base_batch,
            "对账编号": reconcile_id,
        }
        ratio_rows.append(new_row)
        return {"ok": True, "message": f"复核批次 {new_batch} 已登记，与原结果分别查看", "entry": new_row}
