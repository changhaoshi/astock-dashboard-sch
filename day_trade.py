"""日内做T信号监控（研究辅助工具，不构成投资建议）。

设计口径（2026-12-04 用户拍板）：
- 标的：用户手动指定的几只，独立于自选股；落盘 daytrade/watchlist.json。
- 周期：5 分钟算 MACD 背离 + 量价形态；1 分钟做入场确认。
- 3% 定位：目标追踪 + 达标提醒，不作为信号触发门槛、不承诺收益。
- 提醒：页内弹窗 + 声音 + 浏览器桌面通知（前端实现）；后端只产出提醒事件。
- T+1 制度：做T基于底仓高抛低吸，本模块只提示信号与追踪价差，不代操作。

信号算法（纯技术、滞后指标，务必当"观察信号"而非"精准买卖点"）：
- MACD(12,26,9)：对 m5 连续收盘序列算 DIF / DEA / 柱。
- 底背离买点：最近两个摆动低点，价格创新低而 DIF 抬高 + 缩量配合。
- 顶背离卖点：最近两个摆动高点，价格创新高而 DIF 走低 + 放量滞涨/量能背离。
- 1 分钟确认：m1 末段方向与信号方向一致才标记 confirm1m=True 并加分。
- 强度：背离幅度 + 量能配合 + 1m 确认 + 当日相对位置 → strong/medium/weak。

数据源：腾讯 ifzq m5/m1 K线（无限流），实时价用 data_sources 批量行情。
所有落盘集中在 ds.data_root()/daytrade/，与网页版/桌面版共享。
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

import data_sources as ds

DATA_SUB = "daytrade"
TARGET_DEFAULT = 3.0
SIGNAL_TTL = 60          # 盘中信号缓存秒数
KLINE_TTL = 12           # m5/m1 短缓存秒数：scan 与 chart 共用，避免同一根K线重复取
_SCAN_MAX_STALE = 180    # 陈旧快照最多再用 3 分钟，超时必须同步重建
DIVERGE_WINDOW = 180     # 背离检测回看 m5 根数（约 3.7 日，MACD背离需足够结构）
PIVOT_W = 2              # 摆动点局部极值的左右窗口
MIN_GAP = 3              # 两个摆动点最小间隔（根）
PRICE_THRESH = 0.003     # 价格创新低/新高门槛 0.3%（5分钟级，0.5%过严）

_LOCK = threading.RLock()
# 腾讯 ifzq 无限流，K线请求可并发；不复用 server 的 0.45s 全局节流池。
_KLINE_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="dtkline")
_SCAN_BUILD_LOCK = threading.Lock()
_SCAN_BUILDING = False


# ---------------------------------------------------------------- 落盘工具
def _dir() -> str:
    p = os.path.join(ds.data_root(), DATA_SUB)
    os.makedirs(p, exist_ok=True)
    return p


def _load(name: str, default: Any) -> Any:
    fp = os.path.join(_dir(), name)
    try:
        with open(fp, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def _save(name: str, obj: Any) -> None:
    """原子写，避免并发读时读到半截 JSON。"""
    fp = os.path.join(_dir(), name)
    tmp = fp + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=2)
    os.replace(tmp, fp)


# ---------------------------------------------------------------- 监控列表
def list_stocks() -> Dict[str, Any]:
    with _LOCK:
        d = _load("watchlist.json", {"stocks": [], "updatedAt": ""})
    return {"stocks": d.get("stocks") or [], "updatedAt": d.get("updatedAt") or ""}


def add_stock(code: str, name: str = "", cost: float = 0.0,
              shares: int = 0) -> Dict[str, Any]:
    sym = ds.normalize_stock_code(code)
    if not sym:
        return {"ok": False, "error": "代码格式不正确"}
    with _LOCK:
        d = _load("watchlist.json", {"stocks": [], "updatedAt": ""})
        stocks = d.setdefault("stocks", [])
        six = sym[-6:]
        for s in stocks:
            if ds.normalize_stock_code(s.get("code")) == sym:
                # 已存在则更新底仓信息
                if name:
                    s["name"] = name
                if cost:
                    s["cost"] = float(cost)
                if shares:
                    s["shares"] = int(shares)
                d["updatedAt"] = time.strftime("%Y-%m-%d %H:%M:%S")
                _save("watchlist.json", d)
                ds.cache_delete("daytrade:scan")
                return {"ok": True, "stocks": stocks, "action": "updated"}
        if not name:
            name = ds.cache_get("stockname:%s" % six, 600) or six
        stocks.append({
            "code": six, "symbol": sym, "name": name,
            "cost": float(cost or 0), "shares": int(shares or 0),
            "addedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        })
        d["updatedAt"] = time.strftime("%Y-%m-%d %H:%M:%S")
        _save("watchlist.json", d)
        ds.cache_delete("daytrade:scan")
        return {"ok": True, "stocks": stocks, "action": "added"}


def remove_stock(code: str) -> Dict[str, Any]:
    sym = ds.normalize_stock_code(code)
    with _LOCK:
        d = _load("watchlist.json", {"stocks": [], "updatedAt": ""})
        stocks = [s for s in (d.get("stocks") or [])
                  if ds.normalize_stock_code(s.get("code")) != sym]
        d["stocks"] = stocks
        d["updatedAt"] = time.strftime("%Y-%m-%d %H:%M:%S")
        _save("watchlist.json", d)
        ds.cache_delete("daytrade:scan")
        return {"ok": True, "stocks": stocks}


# ---------------------------------------------------------------- 取数 / 指标
def _fetch_kline(code: str, period: str, force: bool = False) -> List[List[Any]]:
    """腾讯 ifzq m5/m1 K线 → [[time, open, close, high, low, vol], ...]。

    m5/m1 走 ifzq.gtimg.cn（不带 web. 前缀）才通；web. 前缀域名对 mkline 502。
    提速（2026-12-09）：走腾讯直连绕过全局 0.45s 节流（该域名无限流），
    并加 12s 短缓存，让 scan 与 chart 共用同一份 K线，不重复向取数端要数据。
    force=True 只用于用户主动「重新扫描」，跳过缓存拿最新一根。
    """
    sym = ds.normalize_stock_code(code)
    if not sym or period not in ("m5", "m1"):
        return []
    ck = "daytrade:kline:%s:%s" % (sym, period)
    if not force:
        hit = ds.cache_get(ck, KLINE_TTL)
        if hit is not None:
            return hit
    url = ("https://ifzq.gtimg.cn/appstock/app/kline/mkline"
           "?param=%s,%s,,320" % (sym, period))
    try:
        txt = ds._tencent_fast_get(url, timeout=8)
        j = json.loads(txt)
        node = ((j.get("data") or {}).get(sym) or {})
        raw = node.get(period) or []
        out: List[List[Any]] = []
        for r in raw:
            if not isinstance(r, (list, tuple)) or len(r) < 6:
                continue
            try:
                out.append([str(r[0]), float(r[1]), float(r[2]),
                            float(r[3]), float(r[4]), float(r[5])])
            except (ValueError, TypeError):
                continue
        ds.cache_set(ck, out)
        return out
    except Exception:
        return []


def _fetch_klines_parallel(items: List[Tuple[str, str]],
                           force: bool = False) -> Dict[Tuple[str, str], List[List[Any]]]:
    """并行取 (code, period) → K线。空结果也是合法值（记失败用），不抛异常。"""
    if not items:
        return {}
    futures = {}
    for code, period in items:
        key = (code, period)
        futures[_KLINE_POOL.submit(_fetch_kline, code, period, force)] = key
    out: Dict[Tuple[str, str], List[List[Any]]] = {}
    for fut in as_completed(futures):
        key = futures[fut]
        try:
            out[key] = fut.result() or []
        except Exception:
            out[key] = []
    return out


def _ema(vals: List[float], n: int) -> List[float]:
    if not vals:
        return []
    k = 2.0 / (n + 1)
    out = [vals[0]]
    for v in vals[1:]:
        out.append(v * k + out[-1] * (1 - k))
    return out


def _macd(closes: List[float]) -> Tuple[List[float], List[float], List[float]]:
    """返回 (dif, dea, hist)，hist = 2*(dif-dea)（国内常用口径）。"""
    if len(closes) < 2:
        z = [0.0] * len(closes)
        return z, z[:], z[:]
    ef, es = _ema(closes, 12), _ema(closes, 26)
    dif = [f - s for f, s in zip(ef, es)]
    dea = _ema(dif, 9)
    hist = [2 * (d - e) for d, e in zip(dif, dea)]
    return dif, dea, hist


def _pivots(vals: List[float], w: int = PIVOT_W,
            kind: str = "both") -> List[Dict[str, Any]]:
    """严格局部极值：某点是左右各 w 根内的最高（high）/最低（low）。

    返回 [{i, v}, ...]；用严格大于/小于避免平台区相邻点都被标记。
    """
    out: List[Dict[str, Any]] = []
    for i in range(w, len(vals) - w):
        left, right = vals[i - w:i], vals[i + 1:i + w + 1]
        if kind in ("both", "low") and vals[i] < min(left + right):
            out.append({"i": i, "v": vals[i], "kind": "low"})
        elif kind in ("both", "high") and vals[i] > max(left + right):
            out.append({"i": i, "v": vals[i], "kind": "high"})
    return out


def _to_float(x: Any) -> Optional[float]:
    try:
        return float(x)
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------- 背离信号
def _detect_divergence(rows: List[List[Any]], side: str) -> Optional[Dict[str, Any]]:
    """在最近 DIVERGE_WINDOW 根 m5 上检测一个方向的背离。

    side="buy"  → 底背离（价格新低、DIF 抬高、缩量）
    side="sell" → 顶背离（价格新高、DIF 走低、放量滞涨）
    """
    win = rows[-DIVERGE_WINDOW:]
    if len(win) < 30:
        return None
    # 方案A（用户2026-12-05拍板）：背离 pivot 必须落在当日交易时段。
    # 原先在跨日 180 根窗口里找 pivot，前日旧结构会被当成当日信号（600776 实测把
    # 12-02 的 11.08 旧价当 12-04 卖点）。MACD 仍用完整窗口算（保持跨日连续口径），
    # 但参与配对的 pivot1/pivot2 都限定在当日，信号时间也用结构实际时刻。
    day = str(rows[-1][0])[:8]
    day_start = 0
    for i, r in enumerate(win):
        if str(r[0])[:8] == day:
            day_start = i
            break
    closes = [float(r[2]) for r in win]
    vols = [float(r[5]) for r in win]
    dif, dea, hist = _macd(closes)
    want = "low" if side == "buy" else "high"
    pivs = [p for p in _pivots(closes, PIVOT_W, want) if p["i"] >= day_start]
    if len(pivs) < 2:
        return None

    # 从最近往前找满足背离的摆动点对：后者价格更极端、DIF 反向 → 背离成立。
    # 取最近成立的一对，且第二个点不能太靠近末尾（留至少 2 根确认）。
    pair = None
    for j in range(len(pivs) - 1, 0, -1):
        p2, p1 = pivs[j]["i"], pivs[j - 1]["i"]
        if p2 - p1 < MIN_GAP:
            continue
        if side == "buy" and closes[p2] < closes[p1] * (1 - PRICE_THRESH) and dif[p2] > dif[p1]:
            pair = (p1, p2)
            break
        if side == "sell" and closes[p2] > closes[p1] * (1 + PRICE_THRESH) and dif[p2] < dif[p1]:
            pair = (p1, p2)
            break
    if not pair:
        return None
    p1, p2 = pair

    # 量能配合：买点缩量、卖点放量滞涨
    v1 = sum(vols[max(0, p1 - 1):p1 + 2]) / 3.0
    v2 = sum(vols[max(0, p2 - 1):p2 + 2]) / 3.0
    vol_ratio = v2 / v1 if v1 > 0 else 1.0
    if side == "buy":
        vol_ok = vol_ratio < 0.9           # 新低缩量 = 抛压衰竭
        vol_desc = "缩量创新低"
    else:
        vol_ok = vol_ratio > 1.05 or hist[p2] < hist[p1]  # 放量滞涨 / 柱背离
        vol_desc = "放量滞涨" if vol_ratio > 1.05 else "量能背离"

    price_gap = abs(closes[p2] - closes[p1]) / closes[p1] * 100
    dif_gap = abs(dif[p2] - dif[p1])
    # 当日相对位置（买点偏低、卖点偏高加分）
    today = [r for r in rows if str(r[0])[:8] == str(rows[-1][0])[:8]]
    lo = min(float(r[4]) for r in today) if today else min(closes)
    hi = max(float(r[3]) for r in today) if today else max(closes)
    pos = (closes[-1] - lo) / (hi - lo) if hi > lo else 0.5
    pos_bonus = (1 - pos) if side == "buy" else pos

    score = 30 + min(price_gap, 3) * 5 + min(dif_gap, 0.05) * 400
    if vol_ok:
        score += 15
    score += pos_bonus * 15
    score = round(min(score, 100), 1)
    strength = "strong" if score >= 70 else ("medium" if score >= 52 else "weak")

    return {
        "side": side, "kind": ("底背离+" if side == "buy" else "顶背离+") + vol_desc,
        "strength": strength, "score": score,
        "price": round(closes[-1], 3), "signalPrice": round(closes[p2], 3),
        "pivot1": {"time": win[p1][0], "price": round(closes[p1], 3), "dif": round(dif[p1], 5)},
        "pivot2": {"time": win[p2][0], "price": round(closes[p2], 3), "dif": round(dif[p2], 5)},
        "dif": round(dif[-1], 5), "dea": round(dea[-1], 5), "hist": round(hist[-1], 5),
        "volRatio": round(vol_ratio, 2), "volOk": vol_ok,
        "position": round(pos, 2),
        # 信号时间 = 结构实际发生时刻（pivot2），不再是扫描时刻；
        # 告警去重键、信号卡显示、图表标注由此统一到同一时刻。
        "time": str(win[p2][0]),
        "scanTime": str(rows[-1][0]),
    }


def _detect_volume_price(rows: List[List[Any]]) -> Optional[Dict[str, Any]]:
    """当日尾段量价关系信号（独立于背离，体现"量价关系"诉求）。

    放量上攻：最近 3 根均价 > 前段均价且量能明显放大 → 买方向关注。
    缩量回踩：最近 3 根均价 < 前段均价且量能萎缩 → 卖压减轻关注（低吸观察）。
    只取当日数据，避免跨日量能不可比。
    """
    day = str(rows[-1][0])[:8]
    today = [r for r in rows if str(r[0])[:8] == day]
    if len(today) < 24:
        return None
    cl = [float(r[2]) for r in today]
    vol = [float(r[5]) for r in today]
    tail = 3
    recent_px = sum(cl[-tail:]) / tail
    base_px = sum(cl[max(0, -15):-tail]) / max(1, len(cl[max(0, -15):-tail]))
    recent_v = sum(vol[-tail:]) / tail
    base_v = sum(vol[max(0, -15):-tail]) / max(1, len(vol[max(0, -15):-tail]))
    if base_v <= 0:
        return None
    vr = recent_v / base_v
    pchg = (recent_px - base_px) / base_px * 100
    signal = None
    if pchg > 0.4 and vr > 1.6:
        signal = {
            "side": "buy", "kind": "放量上攻", "strength": "medium",
            "score": round(min(58 + pchg * 3 + vr * 2, 72), 1),
        }
    elif pchg < -0.4 and vr < 0.7:
        signal = {
            "side": "buy", "kind": "缩量回踩", "strength": "weak",
            "score": round(min(50 + abs(pchg) * 2 + (1 - vr) * 10, 66), 1),
        }
    elif pchg > 0.5 and vr < 0.6:
        signal = {
            "side": "sell", "kind": "缩量滞涨", "strength": "weak",
            "score": round(min(50 + pchg * 2 + (1 - vr) * 8, 66), 1),
        }
    if not signal:
        return None
    signal.update({
        "price": round(cl[-1], 3), "signalPrice": round(cl[-1], 3),
        "dif": None, "dea": None, "hist": None,
        "volRatio": round(vr, 2), "volOk": True,
        "position": round((cl[-1] - min(float(r[4]) for r in today)) /
                          max(0.01, max(float(r[3]) for r in today) - min(float(r[4]) for r in today)), 2),
        "time": str(rows[-1][0]), "source": "量价关系",
    })
    return signal


def _confirm_1m(side: str, m1: List[List[Any]]) -> bool:
    """1 分钟末段方向与信号方向一致才算确认。"""
    if len(m1) < 6:
        return False
    tail = m1[-6:]
    cl = [float(r[2]) for r in tail]
    dif, dea, hist = _macd(cl)
    if side == "buy":
        return cl[-1] >= cl[-2] and hist[-1] > hist[-2]
    return cl[-1] <= cl[-2] and hist[-1] < hist[-2]


# ---------------------------------------------------------------- 扫描
def _build_scan(force: bool = False) -> Dict[str, Any]:
    """真正取数并计算信号；K线并行拉取，口径与串行版完全一致。"""
    stocks = list_stocks()["stocks"]
    codes = [s.get("code") for s in stocks]
    # K线与批量行情互不依赖，同时发起；行情走腾讯直连，不再等全局 0.45s 节流。
    f_k = _KLINE_POOL.submit(_fetch_klines_parallel,
                             [(s.get("code"), p) for s in stocks
                              for p in ("m5", "m1")], force)
    f_q = _KLINE_POOL.submit(ds._batch_stock_quotes, codes, True)
    kmap = f_k.result()
    signals: List[Dict[str, Any]] = []
    errors: List[Dict[str, str]] = []
    for s in stocks:
        code = s.get("code")
        m5 = kmap.get((code, "m5")) or []
        if not m5:
            errors.append({"code": code, "error": "m5取数失败"})
            continue
        m1 = kmap.get((code, "m1")) or []
        found: List[Dict[str, Any]] = []
        for side in ("buy", "sell"):
            sig = _detect_divergence(m5, side)
            if sig:
                sig["source"] = "MACD背离+量价"
                sig["code"] = code
                sig["name"] = s.get("name") or code
                sig["confirm1m"] = _confirm_1m(side, m1)
                if sig["confirm1m"]:
                    sig["score"] = round(min(sig["score"] + 8, 100), 1)
                    if sig["score"] >= 70:
                        sig["strength"] = "strong"
                found.append(sig)
        # 无背离信号时用当日量价关系补位（量价也是用户明确要的维度）
        if not found:
            vp = _detect_volume_price(m5)
            if vp:
                vp["code"] = code
                vp["name"] = s.get("name") or code
                vp["confirm1m"] = _confirm_1m(vp["side"], m1)
                if vp["confirm1m"]:
                    vp["score"] = round(min(vp["score"] + 5, 100), 1)
                found.append(vp)
        signals.extend(found)

    # 每只最多保留最新的一条主信号（买卖都出时取分高者，避免刷屏）
    best: Dict[str, Dict[str, Any]] = {}
    for sig in signals:
        c = sig["code"]
        if c not in best or sig["score"] > best[c]["score"]:
            best[c] = sig
    signals = sorted(best.values(), key=lambda x: -x["score"])

    # 实时价，用于价差追踪 mark-to-market
    quotes = {}
    try:
        raw = f_q.result() if codes else {}
        for c in codes:
            q = raw.get(c) if isinstance(raw, dict) else None
            p = _to_float(q.get("price")) if isinstance(q, dict) else None
            if p:
                quotes[c] = p
    except Exception:
        pass

    trades = mark_to_market(quotes)
    alerts = build_alerts(signals, trades)

    out = {
        "date": ds.resolve_trade_date(),
        "time": time.strftime("%Y-%m-%d %H:%M:%S"),
        "watchStocks": stocks,
        "signals": signals, "errors": errors,
        "trades": trades["trades"], "alerts": alerts,
        "targetPct": TARGET_DEFAULT,
        "meta": {
            "source": "腾讯 ifzq m5/m1（无限流）",
            "caliber": "5分钟MACD(12,26,9)背离+量价形态，1分钟确认；信号为观察提示，非买卖点",
            "watchCount": len(stocks),
        },
    }
    ds.cache_set("daytrade:scan", out)
    return out


def _trigger_bg_scan() -> None:
    """后台单飞重建：多个请求同时发现过期时只开一个线程。"""
    global _SCAN_BUILDING
    with _SCAN_BUILD_LOCK:
        if _SCAN_BUILDING:
            return
        _SCAN_BUILDING = True

    def run() -> None:
        global _SCAN_BUILDING
        try:
            _build_scan(False)
        except Exception:
            pass
        finally:
            with _SCAN_BUILD_LOCK:
                _SCAN_BUILDING = False

    threading.Thread(target=run, daemon=True, name="dt-scan-refresh").start()


def scan(force: bool = False) -> Dict[str, Any]:
    """返回扫描结果；缓存期内直接给，过期先给陈旧快照并后台刷新。

    2026-12-09 提速：进入做T页不再被串行 K线请求堵住。
    stale/ageSec 如实标注数据年龄，超过 _SCAN_MAX_STALE 才强制同步重建。
    force=1（用户主动重新扫描 / 开平T后）仍同步取数，保证拿到最新一根。
    """
    hit = ds.cache_get("daytrade:scan", 10 ** 9)
    if hit and not force:
        age = int((ds.cache_meta("daytrade:scan") or {}).get("ageSec") or 0)
        out = dict(hit)
        out["ageSec"] = age
        out["stale"] = age > SIGNAL_TTL
        if age > _SCAN_MAX_STALE:
            return _build_scan(False)
        if out["stale"]:
            _trigger_bg_scan()
        return out
    return _build_scan(force)


# ---------------------------------------------------------------- T 价差追踪
def list_trades() -> Dict[str, Any]:
    with _LOCK:
        d = _load("trades.json", {"trades": []})
    return {"trades": d.get("trades") or []}


_SEQ = 0


def _new_id() -> str:
    """全局唯一ID：时间前缀 + 毫秒 + 进程内自增序号。

    此前仅用「秒+毫秒后三位」，快速连续开两笔（如脚本批量写入）会落在同一毫秒
    而撞号，导致前端按 id 删除/平仓时同时误操作多笔。加序号彻底去重。
    """
    global _SEQ
    with _LOCK:
        _SEQ = (_SEQ + 1) % 10000
        return (time.strftime("%Y%m%d%H%M%S")
                + str(int(time.time() * 1000) % 1000).zfill(3)
                + str(_SEQ).zfill(4))


def open_trade(code: str, direction: str, price: float,
               time_str: str = "", target: float = TARGET_DEFAULT) -> Dict[str, Any]:
    """开一笔 T。direction=正T(先买后卖) / 反T(先卖后买)。price 为首腿成交价。"""
    sym = ds.normalize_stock_code(code)
    if not sym or direction not in ("正T", "反T") or not price:
        return {"ok": False, "error": "参数不完整"}
    t = {
        "id": _new_id(), "code": sym[-6:], "direction": direction,
        "targetPct": float(target),
        "firstLeg": {"side": "buy" if direction == "正T" else "sell",
                     "price": float(price), "time": time_str or time.strftime("%H:%M")},
        "closeLeg": None, "status": "open",
        "maxFavorable": 0.0, "targetHit": False,
        "createdAt": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    with _LOCK:
        d = _load("trades.json", {"trades": []})
        d.setdefault("trades", []).insert(0, t)
        _save("trades.json", d)
    ds.cache_delete("daytrade:scan")
    return {"ok": True, "trade": t}


def close_trade(trade_id: str, price: float,
                time_str: str = "") -> Dict[str, Any]:
    """平掉一笔 T，记录第二腿价并算实际价差。"""
    p = _to_float(price)
    if not p:
        return {"ok": False, "error": "价格无效"}
    with _LOCK:
        d = _load("trades.json", {"trades": []})
        found = None
        for t in d.get("trades") or []:
            if t.get("id") == trade_id:
                found = t
                break
        if not found:
            return {"ok": False, "error": "未找到该笔T"}
        if found.get("status") == "closed":
            return {"ok": False, "error": "该笔T已平"}
        first = found["firstLeg"]["price"]
        second = {"side": "sell" if found["direction"] == "正T" else "buy",
                  "price": p, "time": time_str or time.strftime("%H:%M")}
        found["closeLeg"] = second
        found["status"] = "closed"
        spread = (p - first) / first * 100 if found["direction"] == "正T" \
            else (first - p) / first * 100
        found["spreadPct"] = round(spread, 2)
        found["targetHit"] = spread >= float(found.get("targetPct", TARGET_DEFAULT))
        found["closedAt"] = time.strftime("%Y-%m-%d %H:%M:%S")
        _save("trades.json", d)
    ds.cache_delete("daytrade:scan")
    return {"ok": True, "trade": found}


def remove_trade(trade_id: str) -> Dict[str, Any]:
    with _LOCK:
        d = _load("trades.json", {"trades": []})
        d["trades"] = [t for t in (d.get("trades") or []) if t.get("id") != trade_id]
        _save("trades.json", d)
    ds.cache_delete("daytrade:scan")
    return {"ok": True}


def mark_to_market(quotes: Dict[str, float]) -> Dict[str, Any]:
    """用现价更新未平 T 的浮动价差与最大有利价差，判定是否达标。"""
    with _LOCK:
        d = _load("trades.json", {"trades": []})
        trades = d.get("trades") or []
        changed = False
        for t in trades:
            if t.get("status") != "open":
                continue
            px = quotes.get(t.get("code"))
            if not px:
                continue
            first = t["firstLeg"]["price"]
            fav = (px - first) / first * 100 if t["direction"] == "正T" \
                else (first - px) / first * 100
            t["floatPct"] = round(fav, 2)
            t["lastPrice"] = px
            if fav > float(t.get("maxFavorable") or 0):
                t["maxFavorable"] = round(fav, 2)
                changed = True
            if not t.get("targetHit") and fav >= float(t.get("targetPct", TARGET_DEFAULT)):
                t["targetHit"] = True
                changed = True
        if changed:
            _save("trades.json", d)
        return {"trades": trades}


# ---------------------------------------------------------------- 提醒事件
def build_alerts(signals: List[Dict[str, Any]],
                 trades_data: Dict[str, Any]) -> List[Dict[str, Any]]:
    """产出提醒事件；用 alerts.json 去重，避免刷新页面反复提醒。"""
    with _LOCK:
        seen = _load("alerts.json", {"keys": []})
        keys = set(seen.get("keys") or [])
        new_keys: List[str] = []
        alerts: List[Dict[str, Any]] = []
        for sig in signals:
            k = "sig|%s|%s|%s" % (sig["code"], sig["time"], sig["side"])
            if k in keys:
                continue
            keys.add(k)
            new_keys.append(k)
            alerts.append({
                "type": "signal", "code": sig["code"], "name": sig["name"],
                "side": sig["side"], "strength": sig["strength"],
                "score": sig["score"], "kind": sig["kind"],
                "price": sig["price"], "time": sig["time"],
                "message": "%s %s · %s（%s，评分%.0f，非买卖点）" % (
                    sig["name"], "买点关注" if sig["side"] == "buy" else "卖点关注",
                    sig["kind"], sig["strength"], sig["score"]),
            })
        for t in trades_data.get("trades") or []:
            if t.get("status") != "open" or not t.get("targetHit"):
                continue
            k = "target|%s" % t.get("id")
            if k in keys:
                continue
            keys.add(k)
            new_keys.append(k)
            alerts.append({
                "type": "target", "code": t.get("code"), "tradeId": t.get("id"),
                "message": "%s 这笔%s最大有利价差已达 %.2f%%（目标 %.0f%%），可考虑平T" % (
                    t.get("code"), t.get("direction"),
                    float(t.get("maxFavorable") or 0),
                    float(t.get("targetPct", TARGET_DEFAULT))),
            })
        if new_keys:
            # 只保留最近 500 个键，防止无限增长
            all_keys = list(keys)[-500:]
            seen["keys"] = all_keys
            seen["updatedAt"] = time.strftime("%Y-%m-%d %H:%M:%S")
            _save("alerts.json", seen)
        return alerts


def _leg_date(trade: Dict[str, Any], leg_key: str, fallback_key: str) -> str:
    """取一条 T 腿成交记录所属交易日，返回 'YYYYMMDD'（取不到返回空串）。

    用途：分时图只标注**当日**成交 —— 历史上那笔 T 的成交价画到今天的
    分时图上会误导；横轴固定到全天交易时段后，更容易被误读成今天的成交。
    """
    leg = trade.get(leg_key) or {}
    raw = ""
    for k in ("date", "tradeDate", "day"):
        v = _digits8(leg.get(k))
        if v:
            raw = v
            break
    if not raw:
        for k in (fallback_key, "createdAt", "closedAt"):
            v = _digits8(trade.get(k))
            if v:
                raw = v
                break
    return raw


def _digits8(v: Any) -> str:
    """从 '2026-12-04 23:06:10' / '20261204' 之类取值里抽出 'YYYYMMDD'。"""
    digits = "".join(ch for ch in str(v or "") if ch.isdigit())
    return digits[:8] if len(digits) >= 8 else ""


def _fetch_preclose(sym: str) -> Optional[float]:
    """昨收：腾讯原始行情串索引4。ETF 批量接口无 preClose，故单独取。"""
    try:
        txt = ds._tencent_fast_get("https://qt.gtimg.cn/q=%s" % sym, timeout=6)
        parts = txt.split("~")
        if len(parts) > 4:
            return _to_float(parts[4])
    except Exception:
        pass
    return None


def _fetch_daily_macd(sym: str, c6: str) -> Dict[str, Any]:
    """日线 MACD(12,26,9)：前复权日K递推，缓存 300s。"""
    ck = "daytrade:daily:%s" % c6
    cached = ds.cache_get(ck, 300)
    if cached:
        return cached
    daily: Dict[str, Any] = {"dates": [], "close": [], "dif": [], "dea": [],
                             "hist": [], "source": "", "ok": False}
    try:
        dch = ds.fetch_stock_chart(sym, "day", fast=True) or {}
        drows = dch.get("rows") or []
        if len(drows) >= 40:
            dclose = [float(r[2]) for r in drows]
            ddif, ddea, dhist = _macd(dclose)
            tail = 60
            s0 = max(0, len(drows) - tail)
            daily = {
                "dates": [str(r[0])[:10] for r in drows[s0:]],
                "close": [round(float(r[2]), 3) for r in drows[s0:]],
                "dif": [round(v, 5) for v in ddif[s0:]],
                "dea": [round(v, 5) for v in ddea[s0:]],
                "hist": [round(v, 5) for v in dhist[s0:]],
                "source": dch.get("source") or "腾讯 fqkline 日K（前复权）",
                "ok": True,
            }
            ds.cache_set(ck, daily)
    except Exception:
        pass
    return daily


def chart_data(code: str) -> Dict[str, Any]:
    """个股当日 m5 分时图数据：收盘价 + 均价线 + 成交量 + MACD(12,26,9)，
    并汇总买卖点标注（底仓价 / 信号价 / T 首腿与平仓价）。

    MACD 用完整 m5 序列计算（跨日连续），展示只截当日，保证数值口径与扫描一致。
    均价线用 (高+低+收)/3 按量加权累计近似 VWAP（腾讯 m5 第6列是量、无额字段）。
    """
    sym = ds.normalize_stock_code(code)
    if not sym:
        return {"error": "代码无效"}
    c6 = sym[-6:]
    # 三路互不依赖的取数并行：m5 / 昨收 / 日线MACD（日线多为缓存命中）。
    # 2026-12-09 前是串行 m5 → 昨收 → 日K，弹窗要等 1.1~1.3s。
    f_m5 = _KLINE_POOL.submit(_fetch_kline, c6, "m5", False)
    f_pre = _KLINE_POOL.submit(_fetch_preclose, sym)
    f_daily = _KLINE_POOL.submit(_fetch_daily_macd, sym, c6)
    try:
        allrows = f_m5.result() or []
    except Exception:
        allrows = []
    if not allrows:
        return {"error": "分钟数据取数失败"}
    day = str(allrows[-1][0])[:8]

    # MACD 用全序列算，再按当日下标切片
    closes_all = [float(r[2]) for r in allrows]
    dif, dea, hist = _macd(closes_all)
    rows = [r for r in allrows if str(r[0])[:8] == day]
    offset = len(allrows) - len(rows)   # 当日首根在全序列中的下标
    if not rows:
        return {"error": "当日无分钟数据"}

    # 均价线：典型价按量加权累计
    pts = []
    cum_pv = 0.0
    cum_v = 0.0
    for i, r in enumerate(rows):
        t = str(r[0])
        o, cl, hi, lo, vol = float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[5])
        typ = (hi + lo + cl) / 3.0
        cum_pv += typ * vol
        cum_v += vol
        avg = round(cum_pv / cum_v, 3) if cum_v > 0 else round(cl, 3)
        gi = offset + i
        pts.append({
            "t": t[8:12], "open": round(o, 3), "close": round(cl, 3),
            "avg": avg, "vol": vol,
            "dif": round(dif[gi], 5), "dea": round(dea[gi], 5),
            "hist": round(hist[gi], 5),
        })

    # ---- 标注 ----（watchlist / trades 各只读一次盘，原先重复读三遍）
    with _LOCK:
        _watch = _load("watchlist.json", {"stocks": []}).get("stocks") or []
        _trades = _load("trades.json", {"trades": []}).get("trades") or []
    marks: List[Dict[str, Any]] = []
    # 底仓价（水平线）
    cost = 0.0
    for s in _watch:
        if s.get("code") == c6:
            cost = _to_float(s.get("cost")) or 0.0
            break
    if cost > 0:
        marks.append({"kind": "cost", "label": "底仓价", "price": round(cost, 3),
                      "side": "cost"})

    # 当日信号价（来自扫描缓存，不强制重扫，避免弹窗触发限流）
    scan_data = ds.cache_get("daytrade:scan", 600) or {}
    for sig in scan_data.get("signals") or []:
        if sig.get("code") != c6:
            continue
        st = str(sig.get("time") or "")
        if st[:8] != day:
            continue
        sp = _to_float(sig.get("signalPrice")) or _to_float(sig.get("price"))
        if sp:
            # 标记时刻用背离结构实际发生的 pivot2 时间，而非扫描时刻，
            # 否则菱形画在最右侧、价格却是几小时前的，视觉上误导（用户2026-12-04反馈）。
            p2 = sig.get("pivot2") or {}
            p2t = str(p2.get("time") or "")
            # 跨日结构：背离 pivot 若非当日形成，其价格是旧日价格，
            # 画到今日图上任意时点都会「标注与当日价格对不上」（用户多次要求修掉）。
            # 标记为 stale：前端不画菱形，只在明细表注明「非当日形态」，不动策略口径。
            cross_day = bool(p2t) and p2t[:8] != day
            mark_time = p2t[8:12] if len(p2t) >= 12 and p2t[:8] == day else st[8:12]
            # 扫描时刻单独取 scanTime 字段（sig.time 已改为结构时刻），保证
            # 明细表"扫描时现价 xx(HH:MM)"附注的时间是真实的扫描时刻。
            st_scan = str(sig.get("scanTime") or st)
            m = {"kind": "signal", "label": ("买点" if sig.get("side") == "buy"
                                             else "卖点") + "·" + str(sig.get("kind") or ""),
                 "price": round(sp, 3), "time": mark_time,
                 "side": sig.get("side"), "score": sig.get("score"),
                 "scanTime": st_scan[8:12] if len(st_scan) >= 12 else st[8:12]}
            if cross_day:
                m["stale"] = True
                m["structureDate"] = p2t[:8]
            # 信号发出时的现价作为附属字段，不再单独成 marker（避免图上/表里多一个卖向点）
            mp = _to_float(sig.get("price"))
            if mp and abs(mp - sp) > 0.001:
                m["nowPrice"] = round(mp, 3)
            marks.append(m)

    # T 交易首腿 / 平仓价
    for t in _trades:
        if t.get("code") != c6:
            continue
        fl = t.get("firstLeg") or {}
        fp = _to_float(fl.get("price"))
        if fp:
            fd = _leg_date(t, "firstLeg", "createdAt")
            marks.append({"kind": "first", "label": ("开T·买" if fl.get("side") == "buy"
                                                    else "开T·卖") + " " + t.get("direction", ""),
                          "price": round(fp, 3), "time": str(fl.get("time") or "")[:5],
                          "side": fl.get("side"),
                          "stale": bool(fd and fd != day), "structureDate": fd})
        cl2 = t.get("closeLeg") or {}
        cp = _to_float(cl2.get("price"))
        if cp:
            cd = _leg_date(t, "closeLeg", "closedAt")
            marks.append({"kind": "close", "label": ("平T·卖" if cl2.get("side") == "sell"
                                                    else "平T·买"),
                          "price": round(cp, 3), "time": str(cl2.get("time") or "")[:5],
                          "side": cl2.get("side"),
                          "stale": bool(cd and cd != day), "structureDate": cd})

    name = ""
    for s in _watch:
        if s.get("code") == c6:
            name = s.get("name") or ""
            break
    # 昨收与日线 MACD 已与 m5 并行取回，这里只收结果、不再发请求。
    # 昨收口径不变：腾讯 qt 原始串索引4（批量行情对 ETF 无 preClose）。
    # 日线 MACD 口径不变：前复权日K递推，与交易软件「日线图」副图一致（用户 12-05 拍板）。
    try:
        pre_close = f_pre.result()
    except Exception:
        pre_close = None
    try:
        daily = f_daily.result() or {"dates": [], "close": [], "dif": [],
                                     "dea": [], "hist": [], "source": "", "ok": False}
    except Exception:
        daily = {"dates": [], "close": [], "dif": [], "dea": [],
                 "hist": [], "source": "", "ok": False}

    return {
        "code": c6, "name": name, "date": day, "points": pts,
        "marks": marks, "cost": cost, "preClose": pre_close,
        "daily": daily,
        "meta": {
            "source": "分时/成交量：腾讯 ifzq m5（连续序列算MACD，仅展示当日）；日线MACD：腾讯 fqkline 日K 前复权",
            "caliber": "分时窗格 MACD(12,26,9) 为分钟级；副图已按用户拍板改用**日线 MACD**（前复权日K递推，与交易软件日线图同口径）；均价为典型价按量加权的近似VWAP；标注为信号提示价与手动记录的T成交价，非精确买卖点",
        },
    }


if __name__ == "__main__":
    import pprint
    pprint.pprint(scan(force=True))
