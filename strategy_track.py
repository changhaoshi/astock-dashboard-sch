# -*- coding: utf-8 -*-
"""strategy_track.py —— 策略池命中标的的「模拟买入 + 7 交易日收益」旁挂跟踪。

设计边界（非常重要）：
  · 不修改 S01/S02 的选股口径、不修改既有 watchlist / watch_verify 的官方胜率；
    这里算的是**模拟口径**：以策略形态推导出的限价为基准，观察 T+1~T+7 收益。
  · 不复权日K为准；收益基准是模拟买入价，不是选股日收盘价。
  · 数据落用户数据目录，与 watchlist / watch_results 同级，互不覆盖。
  · 可移除：仅限 tracking 状态（remove_positions）；已 completed 的不可删。
  · 无历史行情的日期留空（pending），不造数；7 日走完后 status=completed，
    非 force 不再覆盖已完成结果。
"""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Dict, List, Optional

import data_sources as ds
import watch_verify as wv

HOLD_DAYS = 7
_LOCK = threading.Lock()
_STATUSES = ("tracking", "completed", "unfilled")


# ---------------------------------------------------------------- 存储

def _dir() -> str:
    d = os.path.join(ds.CACHE_DIR, "strategy_track")
    os.makedirs(d, exist_ok=True)
    return d


def positions_path() -> str:
    return os.path.join(_dir(), "positions.json")


def results_dir() -> str:
    d = os.path.join(_dir(), "results")
    os.makedirs(d, exist_ok=True)
    return d


def result_path(signal_date: str) -> str:
    return os.path.join(results_dir(), "%s.json" % signal_date)


def load_positions() -> List[Dict[str, Any]]:
    p = positions_path()
    if not os.path.exists(p):
        return []
    try:
        with open(p, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_positions(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    with _LOCK:
        p = positions_path()
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(rows, f, ensure_ascii=False, indent=2)
        os.replace(tmp, p)
    return rows


def load_result(signal_date: str) -> Optional[Dict[str, Any]]:
    p = result_path(signal_date)
    if not os.path.exists(p):
        return None
    try:
        with open(p, "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def save_result(signal_date: str, data: Dict[str, Any],
                force: bool = False) -> Dict[str, Any]:
    with _LOCK:
        cur = load_result(signal_date)
        if cur and cur.get("status") == "completed" and not force:
            return cur
        p = result_path(signal_date)
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, p)
    return data


# ---------------------------------------------------------------- 买点推导

def _limit_pct(code: str) -> float:
    """与策略池口径一致：主板 9.5%、创业/科创 19.4%、北交所 29%。"""
    c = str(code or "")
    if c.startswith(("300", "301", "688", "689")):
        return 19.4
    if c.startswith(("8", "4", "9")):
        return 29.0
    return 9.5


def _trade_bars(code: str, signal_date: str):
    bars = wv._bars(wv._market(code))
    dates = [d for d in wv.index_trade_dates() if d in bars and d <= signal_date]
    return bars, dates


def suggest_entry(code: str, strategy_id: str,
                  signal_date: str) -> Optional[Dict[str, Any]]:
    """按策略形态推导模拟买入限价；只用于跟踪收益，不改变策略本身。"""
    bars, dates = _trade_bars(code, signal_date)
    if signal_date not in dates or len(dates) < 4:
        return None
    sid = str(strategy_id or "").upper()
    last3 = dates[-3:]
    lows3 = [bars[d]["low"] for d in last3]

    if sid == "S01":
        # 近 7 日恰好一次涨停：用窗口内唯一涨停日的最低价为支撑锚
        win_start = max(1, len(dates) - 7)
        zd = None
        for i in range(len(dates) - 1, win_start - 1, -1):
            prev = bars.get(dates[i - 1], {}).get("close")
            cur = bars.get(dates[i], {}).get("close")
            if prev and cur and (cur - prev) / prev * 100 >= _limit_pct(code):
                zd = dates[i]
                break
        if not zd:
            return None
        zl = bars[zd]["low"]
        zh = bars[zd]["high"]
        price = round(max(zl * 1.02, min(lows3)), 2)
        return {
            "entryPrice": price,
            "entryRule": "S01 贴底不破：max(涨停日最低价×1.02, 最近3日最低价)",
            "detail": {
                "ztDate": zd, "ztLow": round(zl, 2), "ztHigh": round(zh, 2),
                "recent3Low": round(min(lows3), 2),
                "bufferPct": round((min(lows3) - zl) / zl * 100, 2),
            },
        }

    if sid in ("S02", "S02W"):
        # 近 3~50 根内涨停，后续至少 3 根整理；买点贴涨停收盘价，不破锚。
        # S02W 是「形态成立但尚未放量」的预警，不是买点；跟踪它只是为了
        # 观察后续表现，沿用同源的贴价不破口径，不拿收盘价硬顶一个假基准。
        end = len(dates) - 3
        start = max(1, len(dates) - 50)
        zd = None
        for i in range(end, start - 1, -1):
            prev = bars.get(dates[i - 1], {}).get("close")
            cur = bars.get(dates[i], {}).get("close")
            if prev and cur and (cur - prev) / prev * 100 >= _limit_pct(code):
                zd = dates[i]
                break
        if not zd:
            return None
        zc = bars[zd]["close"]
        price = round(max(zc, min(lows3)), 2)
        rule = ("S02W 预警贴价不破（未放量确认，非买点，仅观察）"
                if sid == "S02W" else "S02 贴价不破")
        return {
            "entryPrice": price,
            "entryRule": rule + "：max(涨停收盘价, 最近3日最低价)",
            "detail": {
                "ztDate": zd, "ztClose": round(zc, 2),
                "recent3Low": round(min(lows3), 2),
                "lowRatio": round(min(lows3) / zc, 3),
                "watchOnly": sid == "S02W",
            },
        }

    if sid == "S03":
        # 回踩均线获支撑：形态要求信号日收盘已站回均线上方，
        # 所以「挂单价」就是信号日收盘价（回踩后拉回的位置），不额外往下压。
        closes = [bars[d]["close"] for d in dates]
        if len(closes) < 20:
            return None
        ma5 = sum(closes[-5:]) / 5
        ma10 = sum(closes[-10:]) / 10
        ma20 = sum(closes[-20:]) / 20
        c = closes[-1]
        if c <= ma20:
            return None
        side = "MA5" if abs(c / ma5 - 1) <= abs(c / ma10 - 1) else "MA10"
        support = ma5 if side == "MA5" else ma10
        return {
            "entryPrice": round(c, 2),
            "entryRule": "S03 回踩到位：信号日收盘价（形态要求收盘已站回均线上方）",
            "detail": {
                "support": side,
                "supportPrice": round(support, 2),
                "ma5": round(ma5, 2), "ma10": round(ma10, 2),
                "ma20": round(ma20, 2),
                "distMa20Pct": round((c / ma20 - 1) * 100, 2),
                "recent3Low": round(min(lows3), 2),
            },
        }
    if sid == "S04":
        # 三破七入：形态要求信号日放量突破5日均量线、收盘确认，
        # 挂单价取信号日收盘价（与 S03 同理，不再往下压）。
        # 涨停日最低价只用于破位判定，不作为买点锚。
        closes = [bars[d]["close"] for d in dates]
        c = closes[-1]
        # _bars 只提供 OHLC、不含成交量，故 detail 不写 volRatio（避免显示 None 误导）；
        # 放量判定已在 pool_screen.sig_s04 完成，跟踪只用它的信号日收盘价。
        return {
            "entryPrice": round(c, 2),
            "entryRule": "S04 三破七入：信号日收盘价（放量突破5日均量线当日确认）",
            "detail": {
                "signalClose": round(c, 2),
                "recent3Low": round(min(lows3), 2),
            },
        }
    return None


def entry_open_price(code: str, signal_date: str) -> Optional[float]:
    """信号日后第一个交易日的开盘价（与回测「次日开盘买入」同口径）。

    这个值在信号日收盘时还不存在，所以不写进 positions，而是在每次
    收益重算时从日K现取——避免建仓时记一个空值、之后还得回填。

    注意不能复用 _trade_bars：它的 dates 已截断到 signal_date（判定形态用），
    这里需要 signal_date 之后的交易日。
    """
    bars = wv._bars(wv._market(code))
    later = [d for d in wv.index_trade_dates() if d in bars and d > signal_date]
    if not later:
        return None
    op = bars.get(later[0], {}).get("open")
    return round(op, 2) if op else None


# ---------------------------------------------------------------- 新增跟踪

_NAME_CACHE: Dict[str, Any] = {"ts": 0.0, "map": {}}


def _strategy_names() -> Dict[str, str]:
    """策略 id → 中文名。优先读 strategies/pool.json，读不到用内置兜底。"""
    now = time.time()
    if _NAME_CACHE["map"] and now - _NAME_CACHE["ts"] < 600:
        return _NAME_CACHE["map"]
    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(base, "strategies", "pool.json")
    out: Dict[str, str] = {"S01": "单板深蹲守底", "S02": "涨停空中加油",
                           "S03": "缩量回踩续攻", "S04": "三破七入",
                           "S02W": "空中加油预警（未确认）"}
    try:
        with open(path, "r", encoding="utf-8") as f:
            d = json.load(f)
        for x in d.get("strategies") or []:
            if x.get("id") and x.get("name"):
                out[str(x["id"])] = str(x["name"])
    except Exception:
        pass
    _NAME_CACHE.update({"ts": now, "map": out})
    return out


def add_positions(items: List[Dict[str, Any]]) -> Dict[str, Any]:
    """从策略池命中新增跟踪标的（幂等，**不修改任何已有记录**）。

    items: [{code, name, strategyId, signalDate, thesis}]
    入场价由 suggest_entry 按策略口径推导；推不出就跳过并给出原因，
    绝不拿收盘价硬顶一个假基准。
    """
    added: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []
    failed: List[Dict[str, Any]] = []
    names = _strategy_names()

    cur = load_positions()
    byid = {str(p.get("id")): p for p in cur}
    now = time.strftime("%Y-%m-%d %H:%M:%S")

    for it in items or []:
        if not isinstance(it, dict):
            continue
        code = str(it.get("code") or "").strip()
        sid = str(it.get("strategyId") or "").strip().upper()
        sd = str(it.get("signalDate") or "").strip()
        if not (code and sid and sd):
            failed.append({"code": code,
                           "reason": "缺少 code / strategyId / signalDate"})
            continue
        # 预警与正式信号用不同前缀：同一只票若先以 S02W 进入观察，
        # 之后放量确认为 S02 时仍可单独入跟踪，不会被「已在跟踪」挡掉。
        pid = "%s-%s-%s" % ("STW" if sid == "S02W" else "ST", sd, code)
        if pid in byid:
            skipped.append({"code": code, "name": it.get("name"),
                            "id": pid, "reason": "已在跟踪"})
            continue
        sug = suggest_entry(code, sid, sd)
        if not sug:
            failed.append({"code": code, "name": it.get("name"),
                           "reason": "该策略在此日期推导不出入场价"
                                     "（形态不成立或日K不足）"})
            continue
        row = {
            "id": pid, "code": code,
            "name": str(it.get("name") or ""),
            "strategyId": sid, "strategyName": names.get(sid, sid),
            "signalDate": sd,
            "thesis": str(it.get("thesis") or "")[:300],
            "entryPrice": sug["entryPrice"], "entryRule": sug["entryRule"],
            "entryDetail": sug["detail"],
            "holdDays": HOLD_DAYS, "createdAt": now, "status": "tracking",
        }
        cur.append(row)
        byid[pid] = row
        added.append(row)

    if added:
        save_positions(cur)
        for sd in sorted({p["signalDate"] for p in added}):
            try:
                recalculate(sd)
            except Exception:
                pass          # 算不出来不影响已入库，后台归档线程会补

    return {"added": added, "skipped": skipped, "failed": failed,
            "count": len(added),
            "snapshot": snapshot() if added else None}


def _drop_from_result(signal_date: str, codes: set) -> None:
    """把已移除的标的从该日的测算结果里摘掉。

    positions 删掉后，result 文件里的 items 还留着那只票 —— snapshot 是按 signalDate
    载入整个文件的，不清理就会「删了还在列表里」。全删空时直接删文件。
    """
    r = load_result(signal_date)
    if not r:
        return
    items = [it for it in (r.get("items") or [])
             if str(it.get("code")) not in codes]
    if not items:
        try:
            os.remove(result_path(signal_date))
        except Exception:
            pass
        return
    r["items"] = items
    all_done = all((i.get("summary") or {}).get("status") == "completed"
                   for i in items)
    r["status"] = "completed" if all_done else "tracking"
    try:
        save_result(signal_date, r, force=True)
    except Exception:
        pass


def remove_positions(ids: List[str]) -> Dict[str, Any]:
    """移除跟踪标的。**只允许删 tracking 状态的**，已定格（completed）的拒绝。

    已走完 7 日的记录属于「已发生的事实」，留着才不破坏样本；想清掉只能手工改文件。
    """
    want = {str(x).strip() for x in (ids or []) if str(x).strip()}
    if not want:
        return {"removed": [], "refused": [],
                "reason": "未提供 id", "snapshot": snapshot()}

    cur = load_positions()
    keep: List[Dict[str, Any]] = []
    removed: List[Dict[str, Any]] = []
    refused: List[Dict[str, Any]] = []
    for p in cur:
        pid = str(p.get("id") or "")
        if pid not in want:
            keep.append(p)
            continue
        if str(p.get("status")) == "completed":
            refused.append({"id": pid, "code": p.get("code"),
                            "name": p.get("name"),
                            "reason": "已完成 7 日测算，不可移除"})
            keep.append(p)
            continue
        removed.append(p)

    if removed:
        save_positions(keep)
        by_date: Dict[str, set] = {}
        for p in removed:
            by_date.setdefault(str(p.get("signalDate")), set()).add(str(p.get("code")))
        for sd, codes in by_date.items():
            _drop_from_result(sd, codes)

    missing = want - {str(p.get("id")) for p in cur}
    return {
        "removed": removed,
        "refused": refused,
        "missing": sorted(missing),
        "count": len(removed),
        "snapshot": snapshot(),
    }


# ---------------------------------------------------------------- 收益测算

def _day_row(t: int, date: str, bar: Optional[Dict[str, float]],
             base: Optional[float], idx_pct: Optional[float]) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        "t": t, "date": date, "status": "pending",
        "open": None, "close": None, "high": None, "low": None,
        "openPct": None, "closePct": None, "mfePct": None,
        "maePct": None, "excessPct": None,
    }
    if not bar or not base:
        return row
    row.update({
        "status": "final",
        "open": round(bar["open"], 2), "close": round(bar["close"], 2),
        "high": round(bar["high"], 2), "low": round(bar["low"], 2),
        "openPct": wv._pct(bar["open"], base),
        "closePct": wv._pct(bar["close"], base),
        "mfePct": wv._pct(bar["high"], base),
        "maePct": wv._pct(bar["low"], base),
        "excessPct": (round(row["closePct"] - idx_pct, 2)
                      if row["closePct"] is not None and idx_pct is not None else None),
    })
    return row


def _summarize(days: List[Dict[str, Any]], status: str) -> Dict[str, Any]:
    valid = [d for d in days if d.get("status") == "final"]
    closes = [d["closePct"] for d in valid if d.get("closePct") is not None]
    highs = [d["mfePct"] for d in valid if d.get("mfePct") is not None]
    lows = [d["maePct"] for d in valid if d.get("maePct") is not None]
    exc = [d["excessPct"] for d in valid if d.get("excessPct") is not None]
    last = valid[-1] if valid else None

    def avg(vals):
        return round(sum(vals) / len(vals), 2) if vals else None

    return {
        "status": status,
        "validDays": len(valid),
        "lastDate": last.get("date") if last else None,
        "lastClosePct": last.get("closePct") if last else None,
        "finalPct": days[-1].get("closePct") if status == "completed" else None,
        "avgClosePct": avg(closes),
        "avgExcessPct": avg(exc),
        "maxClosePct": max(closes) if closes else None,
        "minClosePct": min(closes) if closes else None,
        "maxMfePct": max(highs) if highs else None,
        "maxMaePct": min(lows) if lows else None,
        "winDays": sum(1 for v in closes if v > 0),
        "loseDays": sum(1 for v in closes if v < 0),
    }


def recalculate(signal_date: str, force: bool = False) -> Optional[Dict[str, Any]]:
    """重算某信号日的全部跟踪标的；7 日未走完可反复刷新，完成后锁定。"""
    positions = [p for p in load_positions()
                 if str(p.get("signalDate")) == signal_date]
    if not positions:
        return None
    existing = load_result(signal_date)
    if existing and existing.get("status") == "completed" and not force:
        return existing

    dates = wv.index_trade_dates()
    if signal_date not in dates:
        return existing
    after = [d for d in dates if d > signal_date][:HOLD_DAYS]
    idx_bars = wv._bars(wv.INDEX_SYMBOL)
    idx_base = idx_bars.get(signal_date, {}).get("close")

    items = []
    for p in positions:
        code = str(p.get("code") or "")
        base = p.get("entryPrice")
        bars = wv._bars(wv._market(code))
        idx_pcts = {d: wv._pct(idx_bars.get(d, {}).get("close"), idx_base)
                    for d in after}
        days = [_day_row(t, d, bars.get(d), base, idx_pcts[d])
                for t, d in enumerate(after, 1)]
        # 7 个交易日全部有日K才定格；否则保持 tracking，后续自动补
        complete = (len(after) == HOLD_DAYS
                    and all(x.get("status") == "final" for x in days))
        status = "completed" if complete else "tracking"
        s = _summarize(days, status)

        # 第二口径：信号日次日开盘价买入（与三年回测完全同口径）。
        # 这个价在建仓当时不存在，所以不存进 positions，每次重算现取。
        open_base = entry_open_price(code, signal_date)
        if open_base:
            days_open = [_day_row(t, d, bars.get(d), open_base, idx_pcts[d])
                         for t, d in enumerate(after, 1)]
            summary_open = _summarize(days_open, status)
        else:
            days_open, summary_open = [], {"status": status, "validDays": 0}

        items.append({
            # 前端「移除」必须用这条记录自己的 id：S02W 预警是 STW- 前缀，
            # 按 ST- 硬拼会删不掉（预警与正式信号同票同日时尤其明显）
            "id": str(p.get("id") or ""),
            "code": code, "name": p.get("name"),
            "strategyId": p.get("strategyId"), "strategyName": p.get("strategyName"),
            "signalDate": signal_date, "holdDays": HOLD_DAYS,
            "entryPrice": base, "entryRule": p.get("entryRule"),
            "entryDetail": p.get("entryDetail"),
            "fillAssumption": "假设以模拟限价成交；不计手续费与滑点",
            "thesis": p.get("thesis") or "",
            "days": days, "summary": s,
            # 次日开盘口径（回测同口径），供横向对照
            "entryPriceOpen": open_base,
            "openRule": "信号日次日开盘价（与回测「次日开盘买入」同口径）",
            "daysOpen": days_open, "summaryOpen": summary_open,
        })

    all_done = all(i["summary"]["status"] == "completed" for i in items)
    result = {
        "date": signal_date,
        "holdDays": HOLD_DAYS,
        "status": "completed" if all_done else "tracking",
        "method": "kline",
        "priceBasis": "不复权；主口径=模拟限价，副口径=信号日次日开盘（与回测同口径）",
        "benchmark": {"index": wv.INDEX_SYMBOL, "baseDate": signal_date,
                      "baseClose": idx_bars.get(signal_date, {}).get("close")},
        "computedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "note": ("模拟口径，两套基准并存：summary 以策略推导的限价为基准，"
                 "summaryOpen 以信号日次日开盘价为基准（与三年回测同口径，可直接对照）。"
                 "统计 T+1~T+7 收盘收益 / 开盘溢价 / MFE / MAE / 超额（减上证同期）。"
                 "不代表实盘成交，不改变原策略判定。"),
        "items": items,
    }
    return save_result(signal_date, result, force=force)


def backfill_missing(closed: bool, today: str,
                     force: bool = False) -> int:
    """供后台归档线程调用：对所有跟踪标的按真实交易日补算。"""
    positions = load_positions()
    if not positions:
        return 0
    dates = sorted({str(p.get("signalDate")) for p in positions if p.get("signalDate")})
    done = 0
    for sd in dates:
        if sd > today:
            continue
        cur = load_result(sd)
        if cur and cur.get("status") == "completed" and not force:
            continue
        if recalculate(sd, force=force):
            done += 1
    return done


def snapshot() -> Dict[str, Any]:
    """给 API / 前端的一体化快照。"""
    positions = load_positions()
    results = []
    for sd in sorted({str(p.get("signalDate")) for p in positions if p.get("signalDate")}):
        r = load_result(sd)
        if r:
            results.append(r)
    # 汇总：只看每只票各自最后一天的有效收益，样本少不下结论
    finals = []
    opens = []
    for r in results:
        for it in r.get("items") or []:
            s = it.get("summary") or {}
            if s.get("lastClosePct") is not None:
                finals.append({
                    "code": it.get("code"), "name": it.get("name"),
                    "strategyId": it.get("strategyId"),
                    "pct": s.get("lastClosePct"),
                    "validDays": s.get("validDays"),
                })
            so = it.get("summaryOpen") or {}
            if so.get("lastClosePct") is not None:
                opens.append({"code": it.get("code"), "pct": so["lastClosePct"]})
    summary = {
        "positionCount": len(positions),
        "trackedCount": len(finals),
        "avgLastPct": (round(sum(x["pct"] for x in finals) / len(finals), 2)
                       if finals else None),
        # 与回测同口径的聚合，样本少时同样不给结论
        "trackedCountOpen": len(opens),
        "avgLastPctOpen": (round(sum(x["pct"] for x in opens) / len(opens), 2)
                           if opens else None),
        "sampleNote": "样本不足 5 只，仅展示原始测算，不给出策略有效性结论",
        "basisNote": "限价口径=策略推导的挂单价；开盘口径=信号日次日开盘价（与回测一致）",
    }
    return {
        "positions": positions,
        "results": results,
        "summary": summary,
        "updatedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
