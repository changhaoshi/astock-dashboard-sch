# -*- coding: utf-8 -*-
"""review_backfill.py —— 历史复盘快照的「分级精确回补」。

底线：**不造数**。只回补上游能按日期精确重建的字段；没有历史源的字段
一律保持原样（空值），登记到 missingFields，由前端显示「该日未存档」灰条，
绝不用实时数据、成交量×均价、或任何近似值冒充历史。

可精确回补（上游原生支持 date 参数 / 日K）：
  · indices            腾讯日K四大指数的历史 OHLC 与涨跌幅
  · zt.pool / dt.pool  东财涨停池 / 跌停池按日期
  · breadth            东财涨跌家数分布按日期
  · boardPromote       当日与前一交易日涨停池连板分布
  · sectorStructure    按当日涨停池的 name→code 精确回填成分股代码
  · lhb                东财龙虎榜 filter=(TRADE_DATE='...')
  · 口径元信息         source / confidence

明确不回补（无历史源，写入 missingFields）：
  · amountRank   成交额 TOP20（腾讯日K第 6 项是成交量不是成交额）
  · sectorRank   板块资金净流入（东财不提供历史快照）
  · concept      概念涨幅榜（东财 push2 clist 限流且无历史）
  · topZtConcept 涨停题材分布（需当日概念榜，只能推导，不做近似）

用法：
  python3 review_backfill.py 20261112
  python3 review_backfill.py 20261112 --force
或在服务内：
  import review_backfill
  review_backfill.backfill_date("20261112")
"""
from __future__ import annotations

import json
import os
import sys
import time
from typing import Any, Dict, List, Optional

import data_sources as ds

# 无历史源的字段 —— 前端据此渲染「该日未存档」灰条
UNAVAILABLE_FIELDS = [
    {"key": "amountRank", "label": "成交额 TOP20", "module": "资金流向",
     "reason": "日K只有成交量（手），没有成交额明细，无法按历史日期重建"},
    {"key": "sectorRank", "label": "板块资金净流向", "module": "资金流向",
     "reason": "上游不提供历史板块资金流快照"},
    {"key": "concept", "label": "题材概念榜", "module": "题材概念",
     "reason": "概念涨幅榜无历史接口；当前实时口径已降级为行业板块"},
    {"key": "topZtConcept", "label": "涨停题材分布", "module": "题材概念",
     "reason": "需当日概念榜才能推导，不用近似值补历史"},
]

_INDEX_KLINE_CACHE: Dict[str, Dict[str, Dict[str, float]]] = {}


# ---------------------------------------------------------------- 存储

def _snapshot_path(date: str) -> str:
    d = os.path.join(ds.CACHE_DIR, "review_snapshots")
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "%s.json" % date)


def _load(date: str) -> Optional[Dict[str, Any]]:
    p = _snapshot_path(date)
    if not os.path.exists(p):
        return None
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _save(date: str, data: Dict[str, Any]) -> bool:
    p = _snapshot_path(date)
    tmp = p + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, p)
        return True
    except Exception:
        return False


# ---------------------------------------------------------------- 指数日K

def _kline(symbol: str) -> Dict[str, Dict[str, float]]:
    if symbol in _INDEX_KLINE_CACHE:
        return _INDEX_KLINE_CACHE[symbol]
    out: Dict[str, Dict[str, float]] = {}
    try:
        raw = ds.http_get("https://web.ifzq.gtimg.cn/appstock/app/kline/kline"
                          "?param=%s,day,,,80" % symbol,
                          referer="https://gu.qq.com/")
        j = json.loads(raw)
        node = (j.get("data") or {}).get(symbol) or {}
        rows = node.get("day") or node.get("qfqday") or []
        for r in rows:
            if not isinstance(r, (list, tuple)) or len(r) < 5:
                continue
            try:
                out[str(r[0]).replace("-", "")] = {
                    "open": float(r[1]), "close": float(r[2]),
                    "high": float(r[3]), "low": float(r[4]),
                }
            except (ValueError, TypeError):
                continue
    except Exception:
        return {}
    _INDEX_KLINE_CACHE[symbol] = out
    return out


def _history_indices(date: str) -> List[Dict[str, Any]]:
    """按日K精确重建四大指数快照（收盘价、涨跌幅、OHLC）。"""
    out = []
    for it in ds.INDICES:
        bars = _kline(it["tx"])
        if date not in bars:
            continue
        prev = [d for d in bars if d < date]
        if not prev:
            continue
        cur, pre = bars[date], bars[max(prev)]
        pct = round((cur["close"] - pre["close"]) / pre["close"] * 100, 2) \
            if pre["close"] else None
        out.append({
            "key": it["key"], "name": it["name"],
            "price": cur["close"], "preClose": pre["close"],
            "open": cur["open"], "high": cur["high"], "low": cur["low"],
            "change": round(cur["close"] - pre["close"], 2),
            "changePct": pct,
            "volume": None, "amount": None, "time": date,
            "source": "腾讯日K · 历史回补", "confidence": "精确",
        })
    return out


# ---------------------------------------------------------------- 成分股 code

def _fill_sector_codes(snap: Dict[str, Any], name_to_code: Dict[str, str]) -> int:
    """给板块结构里的成员补回 code（板块退潮/板块跟随的数据前提）。"""
    filled = 0

    def _one(x):
        nonlocal filled
        if not isinstance(x, dict) or x.get("code"):
            return
        c = name_to_code.get(str(x.get("name") or "").strip())
        if c:
            x["code"] = c
            filled += 1

    for s in snap.get("sectorStructure") or []:
        if not s.get("source"):
            s["source"] = "涨停池 · 行业聚合"
            s["confidence"] = "推导"
        for x in (s.get("stocks") or []):
            _one(x)
        for x in (s.get("followers") or []):
            _one(x)
        _one(s.get("leader"))
        if s.get("midArmy") and not s["midArmy"].get("confidence"):
            s["midArmy"]["confidence"] = "近似"
            s["midArmy"]["source"] = "概念涨幅榜领涨股"
    return filled


# ---------------------------------------------------------------- 主流程

def backfill_date(date: str, force: bool = False) -> Dict[str, Any]:
    """分级回补某日快照；返回回补报告（同时也是幂等记录）。"""
    if not (isinstance(date, str) and len(date) == 8 and date.isdigit()):
        return {"date": date, "ok": False, "error": "日期格式须为 YYYYMMDD"}
    snap = _load(date)
    if snap is None:
        return {"date": date, "ok": False, "error": "该日期无复盘快照"}

    meta = snap.get("archiveMeta") or {}
    if (meta.get("mode") == "targeted-backfill"
            and meta.get("version") == 2 and not force):
        return {"date": date, "ok": True, "skipped": True,
                "precise": meta.get("precise") or [],
                "missing": meta.get("missing") or [],
                "reason": "已完成定向回补（如需重算加 --force）"}

    updated: List[str] = []
    failed: List[str] = []

    # ---- 1. 大盘指数（日K精确） ----
    try:
        idx = _history_indices(date)
        if idx:
            snap["indices"] = idx
            updated.append("大盘指数（腾讯日K精确回补，%d 个）" % len(idx))
        else:
            failed.append("大盘指数")
    except Exception:
        failed.append("大盘指数")

    # ---- 2. 涨停 / 跌停池明细（东财按日期） ----
    name_to_code: Dict[str, str] = {}
    cur_dist: Dict[int, int] = {}
    try:
        zt = ds.fetch_zt_pool(date)
        pool = zt.get("pool") or []
        if pool:
            z = snap.get("zt") or {}
            z["pool"] = pool
            z.setdefault("total", zt.get("total") or len(pool))
            z["source"] = zt.get("source") or "东方财富"
            z["confidence"] = "精确"
            snap["zt"] = z
            name_to_code = {str(p.get("name") or "").strip(): str(p.get("code") or "")
                            for p in pool if p.get("name") and p.get("code")}
            for p in pool:
                b = int(p.get("boards") or 1)
                cur_dist[b] = cur_dist.get(b, 0) + 1
            updated.append("涨停池明细（%d 只）" % len(pool))
        else:
            failed.append("涨停池明细")
    except Exception:
        failed.append("涨停池明细")

    try:
        dtp = ds.fetch_dt_pool(date)
        pool = dtp.get("pool") or []
        if pool:
            d = snap.get("dt") or {}
            d["pool"] = pool
            d.setdefault("total", dtp.get("total") or len(pool))
            d["source"] = dtp.get("source") or "东方财富"
            d["confidence"] = "精确"
            snap["dt"] = d
            updated.append("跌停池明细（%d 只）" % len(pool))
        else:
            failed.append("跌停池明细")
    except Exception:
        failed.append("跌停池明细")

    # ---- 3. 市场广度（东财涨跌分布按日期；已有值不覆盖） ----
    try:
        br = ds.fetch_market_breadth(date)
        if br.get("total"):
            cur = snap.get("breadth") or {}
            if not cur.get("up") and not cur.get("down"):
                snap["breadth"] = {"up": br["up"], "down": br["down"],
                                   "flat": br["flat"]}
                updated.append("市场广度")
            cur["source"] = "东方财富 · 历史分布"
            cur["confidence"] = "精确"
            snap["breadth"] = cur
    except Exception:
        pass

    # ---- 4. 板块成分股代码（解锁板块退潮 / 板块跟随） ----
    if snap.get("sectorStructure"):
        n = _fill_sector_codes(snap, name_to_code)
        if n:
            updated.append("板块成分股代码（%d 处）" % n)
            updated.append("板块口径标注")

    # ---- 5. 连板晋级率（当日 + 前一交易日涨停池分布） ----
    try:
        prev_dates = [d for d in ds.index_trade_dates() if d < date]
        if prev_dates and cur_dist:
            prev_dist = ds.fetch_prev_board_dist(prev_dates[-1])
            bp: Dict[str, Any] = {}
            for b in sorted(cur_dist):
                if b < 2:
                    continue
                base = prev_dist.get(b - 1, 0)
                if base > 0:
                    bp["%s板" % b] = {
                        "from": base, "to": cur_dist[b],
                        "rate": round(cur_dist[b] / base * 100, 1),
                    }
            if bp:
                snap["boardPromote"] = bp
                updated.append("连板晋级率")
    except Exception:
        failed.append("连板晋级率")

    # ---- 6. 龙虎榜口径（已有明细不覆盖，只补 source/confidence） ----
    try:
        lhb = snap.get("lhb") or {}
        if not (lhb.get("list") or []):
            fresh = ds.fetch_lhb(date)
            if fresh.get("list"):
                lhb = fresh
                updated.append("龙虎榜明细（%d 条）" % len(fresh["list"]))
        lhb["source"] = "东方财富 · 龙虎榜"
        lhb["confidence"] = "精确"
        snap["lhb"] = lhb
    except Exception:
        pass

    # ---- 7. 明确未存档字段：保持原样，登记灰条 ----
    missing = []
    for x in UNAVAILABLE_FIELDS:
        v = snap.get(x["key"])
        if not v:                        # 空 list / 空 dict / None
            missing.append(x)
    snap["missingFields"] = [x["key"] for x in missing]
    snap["missingDetail"] = missing

    # ---- 8. 回补标记（幂等依据） ----
    snap["archiveMeta"] = {
        "mode": "targeted-backfill",
        "version": 2,
        "label": "部分补档",
        "targetDate": date,
        "builtAt": meta.get("builtAt") or time.strftime("%Y-%m-%d %H:%M:%S"),
        "backfilledAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "precise": updated,
        "missing": [x["label"] for x in missing],
        "failed": failed,
        "note": "仅回补上游可按日期精确重建的字段；"
                "无历史源的字段保持未存档状态，页面显示灰条，不以近似值替代。",
    }
    snap.pop("_note", None)             # 移除旧降级说明，避免与新元信息冲突

    ok = _save(date, snap)
    return {
        "date": date, "ok": ok, "skipped": False,
        "precise": updated, "missing": [x["label"] for x in missing],
        "failed": failed,
        "missingFields": snap["missingFields"],
    }


def _cli() -> None:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    force = "--force" in sys.argv
    date = args[0] if args else "20261112"
    r = backfill_date(date, force=force)
    print(json.dumps(r, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    _cli()
