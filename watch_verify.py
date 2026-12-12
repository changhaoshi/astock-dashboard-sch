# -*- coding: utf-8 -*-
"""watch_verify.py —— 重点自选「次日验证」的计算与落盘。

设计要点（对应 P1：把「当时的判断」与「后来的结果」连起来）：
  · 结果按「选股日」归档到 watch_results/<date>.json，与决策单 watchlist/<date>.json 一一对应。
  · 双口径胜率并存：
      closeWinRate = 次日收盘 > 选股日收盘 的比例（隔日持有口径）
      openWinRate  = 次日开盘 > 选股日收盘 的比例（打板/接力溢价口径）
    另输出超额收益（减上证同期）、MFE/MAE、涨跌停、horizon 持有收益。
  · 基准价一律用日K收盘价（可回溯、不可篡改）；实时价只用于盘中 partial 预览。
  · 状态机：pending → partial（盘中实时，可刷新）→ final（日K定格，永不覆盖）。
  · 验证日以指数日K里实际存在的下一个交易日为准，不用日历跳周末推算，
    因此能正确处理法定节假日与调休。
  · final 一旦落盘不可被 partial 或重复计算覆盖；只有显式 force=True 才重算。

收益口径：选股日收盘 → 验证日收盘；超额 = 收益 − 上证同期涨跌。
停牌/无数据的票标 suspended，不计入胜率分母；未勾选的日子不产生结果文件。
"""
from __future__ import annotations

import json
import os
import threading
import time
from typing import Any, Dict, List, Optional

import data_sources as ds

INDEX_SYMBOL = "sh000001"
_LOCK = threading.Lock()
_BARS_CACHE: Dict[str, Any] = {}          # symbol -> (ts, bars)
_BARS_TTL = 600
_DATE_CACHE: Dict[str, Any] = {"ts": 0.0, "dates": []}
_DATE_TTL = 300


# ---------------------------------------------------------------- 存储

def _result_dir() -> str:
    d = os.path.join(ds.CACHE_DIR, "watch_results")
    os.makedirs(d, exist_ok=True)
    return d


def result_path(date: str) -> str:
    return os.path.join(_result_dir(), "%s.json" % date)


def load_result(date: str) -> Optional[Dict[str, Any]]:
    """读取某选股日的验证结果；不存在或损坏返回 None。"""
    p = result_path(date)
    if not os.path.exists(p):
        return None
    try:
        with open(p, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def save_result(date: str, data: Dict[str, Any], force: bool = False) -> Dict[str, Any]:
    """幂等写入：final 不被 partial / 重复计算覆盖，除非显式 force。"""
    with _LOCK:
        cur = load_result(date)
        if cur and cur.get("status") == "final" and not force:
            return cur
        if cur and cur.get("status") == "final" and data.get("status") != "final":
            return cur
        p = result_path(date)
        tmp = p + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, p)
        except Exception:
            return cur or data
    return data


def list_results(days: int = 60) -> List[Dict[str, Any]]:
    """列出所有已落盘的验证结果（按日期升序），供统计/导出。"""
    d = _result_dir()
    out = []
    if not os.path.isdir(d):
        return out
    for f in sorted(os.listdir(d)):
        if not (f.endswith(".json") and len(f) == 13):
            continue
        r = load_result(f[:8])
        if r:
            out.append(r)
    out.sort(key=lambda x: x.get("date") or "")
    return out[-days:] if days > 0 else out


# ---------------------------------------------------------------- 日K数据

def _market(code: str) -> str:
    c = str(code or "").strip()
    if c.startswith(("sh", "sz", "bj")):
        return c
    if c.startswith(("6", "9")):
        return "sh" + c
    if c.startswith(("8", "4")):
        return "bj" + c
    return "sz" + c


def _bars(symbol: str) -> Dict[str, Dict[str, float]]:
    """腾讯日K → {YYYYMMDD: {open, close, high, low}}，不复权口径。"""
    now = time.time()
    hit = _BARS_CACHE.get(symbol)
    if hit and now - hit[0] < _BARS_TTL:
        return hit[1]
    out: Dict[str, Dict[str, float]] = {}
    try:
        url = ("https://web.ifzq.gtimg.cn/appstock/app/kline/kline"
               "?param=%s,day,,,60" % symbol)
        raw = ds.http_get(url, referer="https://gu.qq.com/")
        j = json.loads(raw)
        node = (j.get("data") or {}).get(symbol) or {}
        rows = node.get("day") or node.get("qfqday") or []
        for r in rows:
            if not isinstance(r, (list, tuple)) or len(r) < 5:
                continue
            try:
                key = str(r[0]).replace("-", "")
                out[key] = {
                    "open": float(r[1]), "close": float(r[2]),
                    "high": float(r[3]), "low": float(r[4]),
                }
            except (ValueError, TypeError):
                continue
    except Exception:
        return {}
    _BARS_CACHE[symbol] = (now, out)
    return out


def index_trade_dates() -> List[str]:
    """上证指数日K里的真实交易日（升序），作为验证日的唯一依据。

    复用 data_sources.index_trade_dates()——全系统交易日只有一个真相源，
    避免验证日与归档缺口检测用两套日期序列。
    """
    dates = ds.index_trade_dates()
    if dates:
        return dates
    # 极端兜底：日K接口不可用时用本地已缓存的 60 根 bars
    return sorted(_bars(INDEX_SYMBOL).keys())


def _limit_threshold(code: str) -> float:
    c = str(code or "")
    if c.startswith(("300", "301", "688", "689")):
        return 19.8
    if c.startswith(("8", "4")):
        return 29.8
    return 9.8


def _pct(a: Optional[float], b: Optional[float]):
    """(a-b)/b*100，保留 2 位；缺数据返回 None。"""
    if a is None or b is None or not b:
        return None
    return round((a - b) / b * 100, 2)


def _empty_result(date: str, status: str, note: str) -> Dict[str, Any]:
    return {
        "date": date, "verifyDate": None, "status": status,
        "method": None, "provisional": False,
        "computedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "benchmark": {"index": INDEX_SYMBOL, "pct": None},
        "items": [], "summary": {}, "note": note,
    }


# ---------------------------------------------------------------- 板块跟随

def _load_snapshot(date: str) -> Optional[Dict[str, Any]]:
    """读取选股日复盘快照（拿当日板块成分股代码）。

    这里直接读文件而不 import server，避免循环依赖；快照缺失时返回 None，
    板块跟随结论标 N/A，绝不用「今天的板块成分」去替代「选股日的板块」。
    """
    p = os.path.join(ds.CACHE_DIR, "review_snapshots", "%s.json" % date)
    if not os.path.exists(p):
        return None
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _sector_members(pick_date: str, industry: str,
                    self_code: str) -> List[str]:
    """选股日快照里，同板块成员的代码（不含自己）。

    板块名按 industry 精确匹配；口径不一致或旧快照没存 code 时返回空，
    由调用方标 N/A —— 不允许跨日、跨口径拼接成分股。
    """
    snap = _load_snapshot(pick_date)
    if not snap or not industry:
        return []
    for s in snap.get("sectorStructure") or []:
        if s.get("name") != industry:
            continue
        codes = [str(x.get("code")) for x in (s.get("stocks") or [])
                 if x.get("code")]
        return [c for c in codes if c != self_code]
    return []


def _sector_follow(item: Dict[str, Any], pick_date: str, vdate: str,
                   idx_pct: Optional[float]) -> Dict[str, Any]:
    """计算单只自选的板块跟随结论（四态 + N/A）。"""
    base = {
        "sectorMembers": 0, "sectorPeers": 0,
        "sectorAvgPct": None, "sectorUpRatio": None,
        "sectorExcess": None, "sectorFollow": "N/A",
        "sectorConfidence": "N/A",
    }
    if item.get("closePct") is None:
        return base
    peers = _sector_members(pick_date, item.get("industry") or "",
                            item.get("code") or "")
    # 板块成员含自己；总成员 < 2（即没有同伴）标 N/A
    if len(peers) < 1:
        base["sectorMembers"] = 1
        return base
    pcts = []
    for c in peers:
        b = _bars(_market(c))
        pb, pc = b.get(pick_date), b.get(vdate)
        if pb and pc and pb["close"]:
            pcts.append((pc["close"] - pb["close"]) / pb["close"] * 100)
    if not pcts:
        base["sectorMembers"] = len(peers) + 1
        return base
    avg = round(sum(pcts) / len(pcts), 2)
    up_ratio = round(sum(1 for x in pcts if x > 0) / len(pcts) * 100, 1)
    stock_up = item["closePct"] > 0
    sector_up = avg > 0
    if stock_up and sector_up:
        verdict = "板块共振"
    elif stock_up:
        verdict = "独立走强"
    elif sector_up:
        verdict = "个股掉队"
    else:
        verdict = "板块拖累"
    return {
        "sectorMembers": len(peers) + 1,
        "sectorPeers": len(pcts),
        "sectorAvgPct": avg,
        "sectorUpRatio": up_ratio,
        "sectorExcess": round(avg - idx_pct, 2) if idx_pct is not None else None,
        "sectorFollow": verdict,
        "sectorConfidence": "推导",
    }


# ---------------------------------------------------------------- 汇总

def _summarize(items: List[Dict[str, Any]], provisional: bool) -> Dict[str, Any]:
    def _rate(vals):
        return round(sum(1 for v in vals if v > 0) / len(vals) * 100, 1) if vals else None

    def _avg(vals):
        return round(sum(vals) / len(vals), 2) if vals else None

    close_vals = [i["closePct"] for i in items if i.get("closePct") is not None]
    open_vals = [i["openPct"] for i in items if i.get("openPct") is not None]
    excess_vals = [i["excessPct"] for i in items if i.get("excessPct") is not None]
    hold_vals = [i["holdPct"] for i in items if i.get("holdPct") is not None]
    scored = [i for i in items if i.get("closePct") is not None]
    best = max(scored, key=lambda x: x["closePct"]) if scored else None
    worst = min(scored, key=lambda x: x["closePct"]) if scored else None

    def _one(i):
        return ({"code": i.get("code"), "name": i.get("name"),
                 "pct": i.get("closePct")} if i else None)

    follow = [i for i in items if i.get("sectorFollow")
              and i["sectorFollow"] != "N/A"]

    return {
        # 板块跟随（四态结论，N/A 不入统计）
        "sectorFollowCount": len(follow),
        "avgSectorPct": _avg([i["sectorAvgPct"] for i in follow
                             if i.get("sectorAvgPct") is not None]),
        "sectorResonanceCount": sum(1 for i in follow
                                    if i["sectorFollow"] == "板块共振"),
        "count": len(items),
        "valid": len(close_vals),
        "suspended": sum(1 for i in items if i.get("suspended")),
        "closeWinRate": _rate(close_vals),        # 收盘口径胜率
        "openWinRate": _rate(open_vals),          # 开盘溢价口径胜率
        "avgClosePct": _avg(close_vals),
        "avgOpenPct": _avg(open_vals),
        "avgExcess": _avg(excess_vals),
        "avgHoldPct": _avg(hold_vals),
        "holdWinRate": _rate(hold_vals),
        "limitUpCount": sum(1 for i in items if i.get("limitUp")),
        "limitDownCount": sum(1 for i in items if i.get("limitDown")),
        "best": _one(best), "worst": _one(worst),
        "provisional": provisional,
    }


# ---------------------------------------------------------------- 计算

def compute_result(pick_date: str, stocks: List[Dict[str, Any]],
                   mode: str = "final", force: bool = False) -> Optional[Dict[str, Any]]:
    """计算并落盘某选股日的验证结果。

    mode='final'   日K定格（收盘后）；mode='partial' 实时行情临时预览（盘中）。
    返回落盘后的结果 dict；无自选返回 None。
    """
    stocks = [s for s in (stocks or []) if s.get("code")]
    if not stocks:
        return None
    if mode not in ("final", "partial"):
        mode = "final"

    if mode == "partial":
        return _compute_partial(pick_date, stocks, force)

    dates = index_trade_dates()
    if pick_date not in dates:
        return save_result(pick_date, _empty_result(
            pick_date, "unavailable",
            "选股日超出日K回溯范围（约 60 个交易日），无法事后重算"), force)
    after = [d for d in dates if d > pick_date]
    if not after:
        return save_result(pick_date, _empty_result(
            pick_date, "pending", "下一交易日行情尚未生成，收盘后自动定格"), force)

    vdate = after[0]
    idx = _bars(INDEX_SYMBOL)
    idx_pct = _pct(idx.get(vdate, {}).get("close"), idx.get(pick_date, {}).get("close"))

    items = []
    for s in stocks:
        code = str(s.get("code"))
        bars = _bars(_market(code))
        base = bars.get(pick_date)
        cur = bars.get(vdate)
        item = {
            "code": code, "name": s.get("name"), "type": s.get("type"),
            "industry": s.get("industry"), "thesis": s.get("thesis") or "",
            "bias": s.get("bias") or "观察", "horizon": int(s.get("horizon") or 1),
            "baseClose": base["close"] if base else None,
            "open": cur["open"] if cur else None,
            "close": cur["close"] if cur else None,
            "high": cur["high"] if cur else None,
            "low": cur["low"] if cur else None,
            "suspended": not (base and cur),
            "openPct": None, "closePct": None, "excessPct": None,
            "mfePct": None, "maePct": None, "holdPct": None,
            "limitUp": False, "limitDown": False,
        }
        if base and cur:
            b = base["close"]
            item["openPct"] = _pct(cur["open"], b)
            item["closePct"] = _pct(cur["close"], b)
            item["mfePct"] = _pct(cur["high"], b)
            item["maePct"] = _pct(cur["low"], b)
            if item["closePct"] is not None and idx_pct is not None:
                item["excessPct"] = round(item["closePct"] - idx_pct, 2)
            th = _limit_threshold(code)
            item["limitUp"] = item["closePct"] is not None and item["closePct"] >= th
            item["limitDown"] = item["closePct"] is not None and item["closePct"] <= -th
            h = max(1, min(int(s.get("horizon") or 1), 5))
            if h > 1 and len(after) >= h and bars.get(after[h - 1]):
                item["holdPct"] = _pct(bars[after[h - 1]]["close"], b)
        # 板块跟随：按「选股日快照」里的同板块成分股算，绝不用验证日的成分
        item.update(_sector_follow(item, pick_date, vdate, idx_pct))
        items.append(item)

    valid = any(i.get("closePct") is not None for i in items)
    result = {
        "date": pick_date, "verifyDate": vdate,
        "status": "final" if valid else "unavailable",
        "method": "kline", "provisional": False,
        "computedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "benchmark": {"index": INDEX_SYMBOL, "pct": idx_pct},
        "items": items,
        "summary": _summarize(items, False),
        "note": ("口径：收益 = 选股日收盘 → %s 收盘；超额 = 收益 − 上证同期涨跌；"
                 "双口径胜率 = 收盘>0 / 开盘>0 的占比；停牌不计入分母。" % vdate)
                 if valid else "全部标的无可用日K数据（停牌或数据源缺失）",
    }
    return save_result(pick_date, result, force)


def _compute_partial(pick_date: str, stocks: List[Dict[str, Any]],
                     force: bool) -> Dict[str, Any]:
    """盘中临时预览：实时行情，写入 partial（收盘后会被 final 覆盖）。"""
    try:
        rows = ds.fetch_watchlist_verify(stocks)
    except Exception:
        rows = []
    by_code = {str(r.get("code")): r for r in rows}
    items = []
    for s in stocks:
        code = str(s.get("code"))
        q = by_code.get(code) or {}
        now_pct = q.get("nowPct")
        items.append({
            "code": code, "name": s.get("name"), "type": s.get("type"),
            "industry": s.get("industry"), "thesis": s.get("thesis") or "",
            "bias": s.get("bias") or "观察", "horizon": int(s.get("horizon") or 1),
            "openPct": q.get("openPct"), "closePct": now_pct,
            "hold": q.get("hold"), "excessPct": None,
            "mfePct": None, "maePct": None, "holdPct": None,
            "suspended": now_pct is None,
            "limitUp": False, "limitDown": False,
            # 盘中不算板块跟随（同伴行情需日K定格），保持字段结构一致
            "sectorMembers": 0, "sectorPeers": 0,
            "sectorAvgPct": None, "sectorUpRatio": None,
            "sectorExcess": None, "sectorFollow": "N/A",
            "sectorConfidence": "N/A",
        })
    result = {
        "date": pick_date, "verifyDate": ds.resolve_trade_date(),
        "status": "partial", "method": "realtime", "provisional": True,
        "computedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "benchmark": {"index": INDEX_SYMBOL, "pct": None},
        "items": items,
        "summary": _summarize(items, True),
        "note": "盘中临时数据（现价代替收盘价），收盘后由日K定格，不作为最终战绩。",
    }
    return save_result(pick_date, result, force)


def backfill_missing(closed: bool, today: str, force: bool = False) -> int:
    """扫描所有选股日，补齐尚未定格的结果；返回本次计算条数。

    收盘后（closed=True）用日K算 final；盘中只给「上一交易日」的选股算 partial。
    服务隔几天才开也能补上，不依赖当天是否在线。
    """
    wl_dir = os.path.join(ds.CACHE_DIR, "watchlist")
    if not os.path.isdir(wl_dir):
        return 0
    dates = index_trade_dates()
    if not dates:
        return 0
    prev_list = [d for d in dates if d < today]
    prev = prev_list[-1] if prev_list else None
    done = 0
    for f in sorted(os.listdir(wl_dir)):
        if not (f.endswith(".json") and len(f) == 13):
            continue
        d = f[:8]
        try:
            with open(os.path.join(wl_dir, f), "r", encoding="utf-8") as fp:
                wl = json.load(fp)
        except Exception:
            continue
        stocks = wl.get("stocks") or []
        if not stocks:
            continue
        cur = load_result(d)
        if cur and cur.get("status") == "final" and not force:
            continue
        # unavailable 且是老数据：不再反复打上游
        if cur and cur.get("status") == "unavailable" and not force:
            continue
        after = [x for x in dates if x > d]
        if not after:
            continue
        vdate = after[0]
        if vdate > today:
            continue
        if vdate == today and not closed:
            if d != prev:
                continue
            res = compute_result(d, stocks, mode="partial", force=force)
        else:
            res = compute_result(d, stocks, mode="final", force=force)
        if res:
            done += 1
    return done


def result_to_legacy_verify(result: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """兼容旧版前端表格：把 result.items 映射成 verify 数组。"""
    if not result or not result.get("items"):
        return []
    out = []
    for i in result["items"]:
        out.append({
            "code": i.get("code"), "name": i.get("name"), "type": i.get("type"),
            "openPct": i.get("openPct"), "nowPct": i.get("closePct"),
            "hold": i.get("hold"),
        })
    return out
