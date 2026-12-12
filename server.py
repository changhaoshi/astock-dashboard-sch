# -*- coding: utf-8 -*-
"""
server.py —— 股票交易工作台 后端服务

职责：
  · 提供静态页面（index.html）
  · 聚合多数据源，输出统一 JSON 到 /api/dashboard
  · 分层缓存：内存 TTL（实时块）+ 磁盘缓存（历史序列）
  · 单飞（single-flight）合并，避免并发请求打爆上游限流

运行：
  python3 server.py [--port 8770]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import socket
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict

import auction as auc
import backfill_history
import data_sources as ds
import day_trade as dtr
import limit_extra as le

# 涨跌停家数是否把 ST 股算进去。用户 2026-12-02 明确「不考虑 ST」→ False。
# 东财涨跌停池本身就不含 ST，所以 False 时直接用池子数，前端会标注「不含ST」。
# 改成 True 会在池子数上叠加 ST 涨跌停（limit_extra 模块已就绪、可用），
# 但那时前端文案要同步改成「含ST」，否则会出现标题与数字对不上的错觉。
USE_ST_LIMIT = False
import limit_minute as lm
import pool_screen as ps
import review_backfill as rb
import strategy_track as st
import utf8_stdout  # noqa: F401  (导入即生效：保证 Windows 控制台可输出中文)
import watch_verify as wv

BASE_DIR = ds.BASE_DIR          # 打包环境下指向 PyInstaller 解包目录
PORT = 8770

# 缓存 TTL（秒）—— 交易时段刷新快，非交易时段放慢
TTL_LIVE = 8          # 实时行情快照
TTL_POOL = 20         # 涨停跌停池（变动没那么快）
TTL_RANK = 30         # 板块排行
TTL_MINUTE = 45       # 分时走势

_locks: Dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


def _key_lock(key: str) -> threading.Lock:
    with _locks_guard:
        if key not in _locks:
            _locks[key] = threading.Lock()
        return _locks[key]


_DATE_RE = re.compile(r"^\d{8}$")

# 导出 CSV 的固定列顺序（稳定键名，便于外部统计/回测直接读取）
EXPORT_COLUMNS = [
    "date", "zt", "dt", "ztOpen", "sealRate", "brokenRate", "maxBoard", "topName",
    "sentimentScore", "sentimentLevel", "cyclePhase", "cyclePercentile", "cycleMomentum",
    "upCount", "downCount", "upRatio", "turnover", "turnoverChange",
    "marketEnv", "position", "lossUpRatio", "lossAvgPct",
    "bigMood", "instBuy", "instSell", "strongSectorCount", "strongSectors",
    "watchCount", "watchSavedAt", "verifyStatus", "verifyDate",
    "closeWinRate", "openWinRate", "avgClosePct", "avgOpenPct",
    "avgExcess", "avgHoldPct", "bestPct", "limitUpCount",
    "sectorFollowCount", "avgSectorPct", "sectorResonanceCount",
    "noteChars", "archivedAt",
]


def _safe_date(value: str | None):
    """校验日期参数：只接受 YYYYMMDD。

    date 会被直接拼进笔记/自选/快照的文件名，必须挡掉路径穿越与脏参数。
    非法值返回 None，调用方回落到「当前交易日」。
    """
    if value and _DATE_RE.fullmatch(value):
        return value
    return None


def cached_fetch(key: str, ttl: float, fn):
    """带 TTL 的记忆缓存 + 单飞合并。"""
    hit = ds.cache_get(key, ttl)
    if hit is not None:
        return hit
    lock = _key_lock(key)
    with lock:  # 并发时只有一个线程真正去拉
        hit = ds.cache_get(key, ttl)
        if hit is not None:
            return hit
        val = fn()
        ds.cache_set(key, val)
        return val


# 外部数据源彼此独立、且 data_sources.THROTTLE 仍会限制发起间隔，
# 这里只让 4 个取数同时在飞：冷启动从「串行累加」变成「最长的一块 + 节流间隔」。
# 不调 THROTTLE 的间隔，避免上游 IP 级限流。
_DASH_POOL = ThreadPoolExecutor(max_workers=4, thread_name_prefix="dashfetch")


def cached_fetch_many(jobs):
    """并行取多个互不依赖的缓存块，返回 {key: value}。

    异常语义与逐个 cached_fetch 一致：任一取数失败就让调用方捕获到 500，
    不静默用空值替代真实数据。
    """
    out = {}
    if not jobs:
        return out
    if len(jobs) == 1:
        key, ttl, fn = jobs[0]
        out[key] = cached_fetch(key, ttl, fn)
        return out
    futures = [(key, _DASH_POOL.submit(cached_fetch, key, ttl, fn))
               for key, ttl, fn in jobs]
    for key, fut in futures:
        out[key] = fut.result()
    return out


# ------------------------------------------------------- 看盘快照（陈旧即刷新）
# 首屏与定时刷新都只读已构建好的 JSON 字节：缓存期内直接返回，
# 过期后后台重建、期间仍返回上一份真实快照（freshness 会如实标注取数时刻）。
# 这样页面不再被上游 20+ 次串行请求堵住，也不会为了提速编造任何数据。
_DASH_SNAP = {"body": b"", "builtAt": 0.0, "building": False, "error": ""}
_DASH_SNAP_LOCK = threading.Lock()
_DASH_SNAP_MAX_STALE = 180.0   # 超过 3 分钟不再用陈旧快照，强制同步重建


def _age_snapshot(body: bytes, built_at: float) -> bytes:
    """陈旧快照发出前如实刷新新鲜度字段，避免把 2 分钟前的数据标成 live。"""
    try:
        delta = int(time.time() - built_at)
        if delta <= 0:
            return body
        data = json.loads(body)
        blocks = ((data.get("freshness") or {}).get("blocks") or {})
        for v in blocks.values():
            if not isinstance(v, dict) or v.get("ageSec") is None:
                continue
            v["ageSec"] = int(v["ageSec"]) + delta
            if not v.get("stale") and v.get("state") != "unknown":
                v["state"] = "live" if v["ageSec"] <= 90 else "cached"
        summary = (data.get("freshness") or {}).get("summary") or {}
        if summary.get("maxAgeSec") is not None:
            summary["maxAgeSec"] = int(summary["maxAgeSec"]) + delta
        data["cacheServedAt"] = time.strftime("%Y-%m-%d %H:%M:%S")
        return json.dumps(data, ensure_ascii=False).encode("utf-8")
    except Exception:
        return body


def _dash_snapshot_get():
    """返回 (JSON 字节, 快照年龄)；需要刷新时顺手启动单飞后台重建。"""
    now = time.time()
    with _DASH_SNAP_LOCK:
        body = _DASH_SNAP["body"]
        built = _DASH_SNAP["builtAt"]
        building = _DASH_SNAP["building"]
    if not body:
        return None
    age = now - built
    if age > _DASH_SNAP_MAX_STALE:
        return None   # 太旧（含上游长时间失败）→ 同步重建，不拿老数据糊弄
    if age > TTL_LIVE and not building:
        with _DASH_SNAP_LOCK:
            if not _DASH_SNAP["building"]:
                _DASH_SNAP["building"] = True
                threading.Thread(target=_dash_snapshot_rebuild,
                                 daemon=True, name="dashsnap").start()
    return body, age


def _dash_snapshot_set(data):
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")
    with _DASH_SNAP_LOCK:
        _DASH_SNAP["body"] = body
        _DASH_SNAP["builtAt"] = time.time()
        _DASH_SNAP["error"] = ""
    return body


def _dash_snapshot_rebuild():
    try:
        _dash_snapshot_set(build_dashboard())
    except Exception as e:
        with _DASH_SNAP_LOCK:
            _DASH_SNAP["error"] = str(e)
    finally:
        with _DASH_SNAP_LOCK:
            _DASH_SNAP["building"] = False


def dashboard_data_cached():
    """供复盘等非看盘路由复用已构建的看盘数据，不再重复拉全量外部接口。

    返回的是独立解析出来的字典，调用方可以安全改动；交易状态按当前时刻重算，
    避免收盘前构建的快照在 15:00 后仍被当作盘中口径。
    """
    snap = _dash_snapshot_get()
    if snap is not None:
        body, age = snap
        if age > TTL_LIVE:
            body = _age_snapshot(body, time.time() - age)
        data = json.loads(body)
    else:
        data = json.loads(_dash_snapshot_set(build_dashboard()))
    data["inSession"], data["phase"] = _market_phase()
    return data


def warm_dashboard():
    """启动后台预热：用户打开页面前就有一份真实快照可立即返回。"""
    try:
        _dash_snapshot_set(build_dashboard())
    except Exception as e:
        with _DASH_SNAP_LOCK:
            _DASH_SNAP["error"] = str(e)


# 独立小接口（资金博弈/板块资金）同样适用陈旧即刷新：
# 缓存期内直接回上一份真实数据，过期后台重建；失败结果不缓存，下次仍立即重试。
_SWR_BODIES: Dict[str, Dict[str, Any]] = {}
_SWR_LOCK = threading.Lock()
_SWR_MAX_STALE = 180.0


def _swr_rebuild(key: str, builder):
    try:
        data = builder()
        if not data.get("error"):
            with _SWR_LOCK:
                _SWR_BODIES[key] = {
                    "body": json.dumps(data, ensure_ascii=False).encode("utf-8"),
                    "ts": time.time(), "building": False,
                }
                return
    except Exception:
        pass
    with _SWR_LOCK:
        entry = _SWR_BODIES.get(key)
        if entry:
            entry["building"] = False


def swr_route(key: str, builder):
    """返回 (JSON 字节, HTTP 状态码)。builder 只做取数与真实数据加工。"""
    now = time.time()
    with _SWR_LOCK:
        entry = _SWR_BODIES.get(key)
    if entry and now - entry["ts"] <= _SWR_MAX_STALE:
        if now - entry["ts"] > 60 and not entry["building"]:
            with _SWR_LOCK:
                if not entry["building"]:
                    entry["building"] = True
                    threading.Thread(target=_swr_rebuild, args=(key, builder),
                                     daemon=True, name="swr-" + key[:24]).start()
        return entry["body"], 200
    data = builder()
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")
    if data.get("error"):
        return body, 502
    with _SWR_LOCK:
        _SWR_BODIES[key] = {"body": body, "ts": time.time(), "building": False}
    return body, 200


# ---------------------------------------------------------------- 数据新鲜度
# 只描述「这份数据什么时候取的、放了多久、是否降级」，不改任何数据口径。
# key = 前端模块标识；value = (缓存 key, 实际数据对象)
def _freshness_of(cache_key: str, payload: Any, label: str = "") -> Dict[str, Any]:
    meta = ds.cache_meta(cache_key) or {}
    ts = meta.get("ts")
    age = meta.get("ageSec")
    stale = bool(isinstance(payload, dict) and payload.get("stale"))
    stale_reason = ""
    if isinstance(payload, dict):
        source = payload.get("source") or ""
        confidence = payload.get("confidence") or ""
        data_date = payload.get("date") or ""
        stale_reason = payload.get("staleReason") or ""
        own_time = payload.get("fetchedAt") or ""
    elif isinstance(payload, list) and payload:
        first = payload[0] if isinstance(payload[0], dict) else {}
        source = first.get("source") or ""
        confidence = first.get("confidence") or ""
        data_date = first.get("date") or ""
        own_time = first.get("fetchedAt") or ""
    else:
        source = confidence = data_date = own_time = ""

    if stale:
        state = "stale"
    elif ts is None:
        state = "unknown"
    elif age is not None and age <= 90:
        state = "live"
    else:
        state = "cached"

    return {
        "label": label,
        "state": state,
        "stale": stale,
        "staleReason": stale_reason,
        "fetchedAt": own_time or meta.get("fetchedAt") or "",
        "date": meta.get("date") or "",
        "dataDate": data_date,
        "ageSec": age,
        "source": str(source),
        "confidence": str(confidence),
        "_ts": ts,
    }


def build_freshness(items: Dict[str, tuple]) -> Dict[str, Any]:
    """为看盘页各数据块生成统一新鲜度元数据 + 顶部总览。

    items: {模块标识: (缓存 key, 数据对象)}。派生模块不单独取数，
    继承上游模块的取数时刻并标 derived，避免把「由已取数据算出」误标为实时直连。
    """
    out: Dict[str, Dict[str, Any]] = {}
    for name, (cache_key, payload) in items.items():
        out[name] = _freshness_of(cache_key, payload, name)

    def derive(name: str, label: str, *base_keys: str):
        bases = [out[k] for k in base_keys if out.get(k)]
        with_ts = [b for b in bases if b.get("_ts")]
        newest = max(with_ts, key=lambda x: x["_ts"]) if with_ts else None
        stale = any(b.get("stale") for b in bases)
        out[name] = {
            "label": label,
            "state": "stale" if stale else (newest["state"] if newest else "unknown"),
            "stale": stale,
            "staleReason": "；".join(
                b["staleReason"] for b in bases
                if b.get("staleReason")) or "",
            "fetchedAt": (newest or {}).get("fetchedAt", ""),
            "date": (newest or {}).get("date", ""),
            "dataDate": "",
            "ageSec": (newest or {}).get("ageSec"),
            "source": "由已取数据派生",
            "confidence": "派生",
            "derived": True,
            "basedOn": list(base_keys),
            "_ts": (newest or {}).get("_ts"),
        }

    derive("sentiment", "大盘情绪指数", "breadth", "zt", "dt")
    derive("ladder", "连板梯队", "zt")
    derive("conceptZt", "板块涨停数排行", "conceptRank", "zt")
    derive("sectorStructure", "板块结构", "sectorRank", "zt")
    derive("history", "多日走势", "zt", "dt")

    real = {k: v for k, v in out.items() if not v.get("derived")}
    with_ts = [v for v in real.values() if v.get("_ts")]
    newest = max(with_ts, key=lambda x: x["_ts"]) if with_ts else None
    oldest = min(with_ts, key=lambda x: x["_ts"]) if with_ts else None
    stale_names = [v["label"] for v in real.values() if v.get("stale")]
    summary = {
        "blockCount": len(real),
        "newest": (newest or {}).get("fetchedAt", ""),
        "oldest": (oldest or {}).get("fetchedAt", ""),
        "maxAgeSec": (oldest or {}).get("ageSec"),
        "staleCount": len(stale_names),
        "staleNames": stale_names,
        "unknownCount": sum(1 for v in real.values() if v.get("state") == "unknown"),
    }
    # _ts 仅供内部排序，不下发前端
    for v in out.values():
        v.pop("_ts", None)
    return {"blocks": out, "summary": summary}


def _stock_name(code: str) -> str:
    """按代码取个股真实名称，走腾讯行情（不受东财限流）。带 10 分钟缓存。

    供资金博弈接口在资金数据降级时补全名称，实现「名称与资金数据解耦」：
    即使东财 fflow 限流，切换个股时也能立即显示中文股票名而非代码。
    """
    code = (code or "").strip()
    if not code:
        return ""
    return ds.cache_get("stockname:%s" % code, 600) or _fetch_name_uncached(code)


def _fetch_name_uncached(code: str) -> str:
    try:
        digits = code[2:] if code[:2] in ("sh", "sz") else code
        quotes = ds._batch_stock_quotes([digits])
        row = quotes.get(digits) or {}
        name = (row.get("name") or "").strip()
        if name:
            ds.cache_set("stockname:%s" % code, name)
        return name
    except Exception:
        return ""


# 涨跌停播报：记录上一轮涨跌停代码集合，用于检测新封板/新跌停。
# {date, zt:set, dt:set}；跨日自动重置。仅内存态，服务重启后首轮重建基线。
_ALERT_STATE: Dict[str, Any] = {"date": "", "zt": set(), "dt": set()}
_ALERT_LOCK = threading.Lock()


def _diff_limit_alerts(zt: Dict[str, Any], dt: Dict[str, Any],
                       trade_date: str) -> Dict[str, Any]:
    """对比上一轮涨跌停池，输出本轮新增封板 / 新增跌停个股。

    返回 {ztNew:[...], dtNew:[...], first:bool}
    first=True 表示首轮或跨日，仅建立基线不播报。
    """
    out: Dict[str, Any] = {"ztNew": [], "dtNew": [], "first": False}
    zt_pool = zt.get("pool") or []
    dt_pool = dt.get("pool") or []
    zt_codes = {p.get("code") for p in zt_pool if p.get("code")}
    dt_codes = {p.get("code") for p in dt_pool if p.get("code")}

    with _ALERT_LOCK:
        if _ALERT_STATE.get("date") != trade_date:
            # 跨日 / 首轮：重置基线，只记录不播报
            _ALERT_STATE.update({"date": trade_date, "zt": zt_codes, "dt": dt_codes})
            out["first"] = True
            return out
        zt_new = zt_codes - _ALERT_STATE.get("zt", set())
        dt_new = dt_codes - _ALERT_STATE.get("dt", set())
        _ALERT_STATE["zt"] = zt_codes
        _ALERT_STATE["dt"] = dt_codes

    def slim(pool, new_codes):
        rows = []
        for p in pool:
            if p.get("code") not in new_codes:
                continue
            rows.append({
                "code": p.get("code"), "name": p.get("name"),
                "price": p.get("price"), "changePct": p.get("changePct"),
                "firstSeal": p.get("firstSeal"), "amount": p.get("amount"),
                "turnover": p.get("turnover"), "industry": p.get("industry"),
                "boards": p.get("boards"),
            })
        return rows

    out["ztNew"] = slim(zt_pool, zt_new)
    out["dtNew"] = slim(dt_pool, dt_new)
    return out


# ---------------------------------------------------------------- 数据聚合

def _market_phase(now=None):
    """按当前时刻返回 (inSession, phase)。看盘与复盘共用，避免复用快照后日期状态滞后。"""
    now = now or time.localtime()
    hhmm = time.strftime("%H%M", now)
    hm = int(hhmm[:2]) * 60 + int(hhmm[2:])
    is_weekday = now.tm_wday < 5
    in_session = is_weekday and (
        (570 <= hm <= 690) or (780 <= hm <= 900))  # 9:30-11:30 / 13:00-15:00
    if not is_weekday:
        phase = "休市（周末）"
    elif hm < 570:
        phase = "盘前"
    elif hm <= 690:
        phase = "交易中"
    elif hm < 780:
        phase = "午间休市"
    elif hm <= 900:
        phase = "交易中"
    else:
        phase = "已收盘"
    return in_session, phase


def build_dashboard() -> Dict[str, Any]:
    t0 = time.time()

    # 取数分两层：先并行拉互不依赖的数据块，再用结果做派生计算。
    # 上游 THROTTLE 仍限制发起间隔，这里只提高在飞请求数，不绕过限流。
    jobs = [("indices", TTL_LIVE, ds.fetch_index_quotes)]
    for meta in ds.INDICES:          # 4 指数分时
        jobs.append(("min_" + meta["key"], TTL_MINUTE,
                     lambda m=meta: ds.fetch_minute(m, "index")))
    for meta in ds.SECTORS:          # 3 板块分时
        jobs.append(("min_" + meta["key"], TTL_MINUTE,
                     lambda m=meta: ds.fetch_minute(m, "sector")))
    jobs += [
        ("zt_pool", TTL_POOL, ds.fetch_zt_pool),
        ("dt_pool", TTL_POOL, ds.fetch_dt_pool),
        ("zt_open_count", TTL_POOL, ds.fetch_zt_open_count),
        ("sector_rank", TTL_RANK, ds.fetch_sector_rank),
        ("amount_rank", TTL_RANK, lambda: ds.fetch_amount_rank(20)),
        ("multi_rank", TTL_RANK, lambda: ds.fetch_multi_rank(20)),
        ("speed_rank", TTL_LIVE, lambda: ds.fetch_speed_rank(12)),
        ("lhb", TTL_RANK, ds.fetch_lhb),
        ("market_turnover", TTL_LIVE, ds.fetch_market_turnover),
        ("concept_rank", TTL_RANK, ds.fetch_concept_rank),
        ("announcements", TTL_RANK, ds.fetch_announcements),
        ("fast_news", TTL_LIVE, ds.fetch_fast_news),
        ("global_markets", TTL_LIVE, ds.fetch_global_markets),
        ("breadth", TTL_LIVE, ds.fetch_market_breadth),
        ("prev_board_dist", TTL_POOL, ds.fetch_prev_board_dist),
        ("loss_effect", TTL_POOL, ds.fetch_loss_effect),
    ]
    got = cached_fetch_many(jobs)
    indices = got["indices"]
    # jobs 里缓存键带 min_ 前缀（如 min_sh），但对外的 minutes 数据键必须去掉前缀，
    # 前端按 M['sh']/M['sec'] 取、freshness 按 minutes.get('sh') 取——
    # 2026-12-08 并行改造曾误用缓存键当数据键，导致四个指数分时全空。
    minutes = {k[4:]: got[k] for k in got if k.startswith("min_")}
    zt, dt = got["zt_pool"], got["dt_pool"]
    zt_open, rank = got["zt_open_count"], got["sector_rank"]
    amount_rank = got["amount_rank"]
    multi_rank = got["multi_rank"]
    speed_rank = got["speed_rank"]
    lhb = got["lhb"]
    turnover, concept_rank = got["market_turnover"], got["concept_rank"]
    announcements = got["announcements"]
    fast_news, global_markets = got["fast_news"], got["global_markets"]
    breadth = got["breadth"]
    prev_dist, loss_effect = got["prev_board_dist"], got["loss_effect"]

    # 涨跌停播报：与上一轮快照对比，找出「新封板 / 新跌停」个股。
    # 首次加载或跨交易日时只建立基线、不播报（避免盘中刷新整批重复弹窗）。
    trade_date_now = ds.resolve_trade_date()
    alerts = _diff_limit_alerts(zt, dt, trade_date_now)

    # 今日炸板家数、板块排行、多维榜、涨速榜、龙虎榜、成交额/概念/公告等
    # 已在上面并行取回（zt_open / rank / amount_rank / multi_rank / speed_rank /
    # lhb / turnover / concept_rank / announcements / fast_news / global_markets）。
    # 题材/行业补充：涨速榜活跃股多为涨跌停票，用涨跌停池的行业字段尽力映射，
    # 覆盖不到的保留空值由前端显示「—」，不编造。
    if speed_rank:
        ind_map = {}
        for p in (zt.get("pool") or []) + (dt.get("pool") or []):
            if p.get("code") and p.get("industry"):
                ind_map[p["code"]] = p["industry"]
        # 板块领涨股名称 → 板块名（涨速榜活跃票常是题材领涨股）
        name_ind = {}
        for c in (rank or []):
            if c.get("leader") and c.get("name"):
                name_ind.setdefault(c["leader"], c["name"])
        for side in ("up", "down"):
            for s in (speed_rank.get(side) or []):
                if s.get("industry"):
                    continue
                if s.get("code") in ind_map:
                    s["industry"] = ind_map[s["code"]]
                elif s.get("name") in name_ind:
                    s["industry"] = name_ind[s["name"]]
    concept_zt = ds.fetch_concept_zt_count(zt)       # 由涨停池派生，随池缓存
    sector_structure = ds.fetch_sector_structure(zt, concept_rank)  # 板块结构（涨停潮+龙头/跟风）

    # 当日涨跌停家数分时曲线（由封板时间重建，末值与池总数一致）
    intraday_limit = cached_fetch(
        "limit_intraday", TTL_POOL,
        lambda: ds.fetch_limit_intraday(zt, dt))

    # 全市场涨跌家数 breadth 已在并行取数阶段取得（情绪指数分项用）。

    # 历史序列：磁盘缓存，回填线程后台维护
    hist = backfill_history.load()
    hist_list = backfill_history.series_list(hist)

    # 「今天」用实时涨停/跌停数覆盖 —— 磁盘缓存里的今日项可能是早盘旧快照
    # （后台回填线程每 10 分钟才跑一次），盘中柱状图当日数据会滞后。
    # 这里直接用实时池总数覆盖，保证柱状图与情绪分位始终准确。
    today = ds.resolve_trade_date()
    if hist_list and hist_list[-1].get("date") == today:
        hist_list[-1]["zt"] = zt.get("total", 0)
        hist_list[-1]["dt"] = dt.get("total", 0)

    sentiment = ds.calc_sentiment(
        zt.get("total", 0), dt.get("total", 0),
        zt.get("pool", []), dt.get("pool", []),
        rank, indices, hist_list, breadth)

    # 连板梯队：一板 → N 板
    ladder: Dict[str, list] = {}
    for p in zt.get("pool", []):
        b = p.get("boards") or 1
        ladder.setdefault(str(b), []).append(p)
    for k in ladder:
        ladder[k].sort(key=lambda x: -(x.get("sealFund") or 0))
    ladder_out = []
    for b in sorted(ladder.keys(), key=lambda x: int(x)):
        tier = "首板" if b == "1" else "%s板" % b
        ladder_out.append({
            "boards": int(b),
            "label": tier,
            "count": len(ladder[b]),
            "stocks": [{
                "code": s.get("code"), "name": s.get("name"),
                "price": s.get("price"), "changePct": s.get("changePct"),
                "sealFund": s.get("sealFund"), "firstSeal": s.get("firstSeal"),
                "broken": s.get("broken"), "industry": s.get("industry"),
            } for s in ladder[b]],
        })

    # 封板率：当前封住涨停 / 曾涨停总数（含炸板）
    zt_total = zt.get("total", 0)
    zt_ever = zt_total + (zt_open or 0)
    seal_rate = round(zt_total / zt_ever * 100, 1) if zt_ever else None

    # 连板晋级率：今日 N 板 / 昨日 (N-1) 板（prev_dist 已并行取得）
    board_promote = {}
    if prev_dist and ladder_out:
        for tier in ladder_out:
            b = tier["boards"]
            if b >= 2:  # 2板及以上才有「晋级」概念（昨日 b-1 板 → 今日 b 板）
                base = prev_dist.get(b - 1, 0)
                if base > 0:
                    board_promote["%s板" % b] = {
                        "from": base, "to": tier["count"],
                        "rate": round(tier["count"] / base * 100, 1),
                    }

    # 亏钱效应：昨日涨停股今日表现 + 高位补跌（已在并行取数阶段取得）

    # 效应判定：扩散 / 收敛 / 中性
    loss_verdict = "中性"
    if loss_effect.get("upRatio") is not None:
        ur = loss_effect["upRatio"]
        big = len(loss_effect.get("bigLoss") or [])
        avg = loss_effect.get("avgPct")
        if ur <= 35 or big >= 10 or (avg is not None and avg <= -2):
            loss_verdict = "扩散"   # 亏钱效应扩散，追高风险大
        elif ur >= 65 and big <= 3:
            loss_verdict = "收敛"   # 赚钱效应占优，亏钱收敛
    loss_effect["verdict"] = loss_verdict

    # 板块退潮：昨日涨停潮板块的成员股今日是否集体退潮（必须剔除大盘涨跌）
    try:
        mkt_pct = indices[0].get("changePct") if indices else None
        loss_effect["sectorEbb"] = cached_fetch(
            "sector_ebb", TTL_POOL,
            lambda: ds.fetch_sector_ebb(market_pct=mkt_pct))
    except Exception:
        loss_effect["sectorEbb"] = {
            "list": [], "marketPct": None, "na": True,
            "note": "板块退潮数据暂不可用", "confidence": "未存档"}

    # 交易日历状态
    in_session, phase = _market_phase()

    trade_date = ds.resolve_trade_date()

    sources = set()
    for q in indices:
        if q.get("source"):
            sources.add(q["source"])
    for v in minutes.values():
        if v.get("source"):
            sources.add(v["source"])
    if zt.get("source") and zt["source"] != "无":
        sources.add(zt["source"])
    if dt.get("source") and dt["source"] != "无":
        sources.add(dt["source"])

    # 统一数据新鲜度：只描述取数时刻 / 缓存时长 / 降级状态，不改任何数据本身。
    freshness = build_freshness({
        "indices": ("indices", indices),
        "minute": ("min_sh", minutes.get("sh")),
        "minuteSec": ("min_sec", minutes.get("sec")),
        "zt": ("zt_pool", zt),
        "dt": ("dt_pool", dt),
        "ztOpen": ("zt_open_count", zt_open),
        "sectorRank": ("sector_rank", rank),
        "amountRank": ("amount_rank", amount_rank),
        "multiRank": ("multi_rank", multi_rank),
        "speedRank": ("speed_rank", speed_rank),
        "lhb": ("lhb", lhb),
        "turnover": ("market_turnover", turnover),
        "conceptRank": ("concept_rank", concept_rank),
        "limitIntraday": ("limit_intraday", intraday_limit),
        "breadth": ("breadth", breadth),
        "lossEffect": ("loss_effect", loss_effect),
        "sectorEbb": ("sector_ebb", loss_effect.get("sectorEbb") or {}),
        "prevBoardDist": ("prev_board_dist", prev_dist),
        "globalMarkets": ("global_markets", global_markets),
        "fastNews": ("fast_news", fast_news),
    })

    # 采样当前封板家数（仅交易时段；失败不影响看板）
    limit_realtime, limit_realtime_sum = None, None
    try:
        if in_session:
            lm.record(trade_date, time.strftime("%H%M"),
                      zt.get("total") or 0, dt.get("total") or 0, zt_open or 0)
        _lr = lm.load(trade_date)
        if (_lr or {}).get("points"):
            limit_realtime = _lr
            limit_realtime_sum = lm.summary(trade_date)
            # 前端 renderLimitIntraday(data) 收到的是 limitIntraday 对象，
            # 把逐分钟点并进去，避免前端再单独取一次顶层字段。
            if isinstance(intraday_limit, dict):
                intraday_limit = dict(intraday_limit)
                intraday_limit["points"] = _lr["points"]
                intraday_limit["realtimeSum"] = limit_realtime_sum
    except Exception:
        limit_realtime, limit_realtime_sum = None, None

    # 池子（东财 getTopicZTPool/DTPool）**不含 ST**，会系统性少算几个家数：
    # 2026-12-02 实测涨停池 44 家，而 ST科蓝一字跌停 -19.95% 时跌停池返回 0 家。
    # 这里用交易所涨跌停价补 ST 那一段，并把「池子数 / 含ST数」都留在返回里，前端可自选口径。
    st_extra = None
    try:
        if USE_ST_LIMIT:
            st_extra = le.st_limits()
        if st_extra and isinstance(intraday_limit, dict):
            zt_pool = intraday_limit.get("ztTotal") or 0
            dt_pool = intraday_limit.get("dtTotal") or 0
            intraday_limit = dict(intraday_limit)
            intraday_limit["ztPoolTotal"] = zt_pool
            intraday_limit["dtPoolTotal"] = dt_pool
            intraday_limit["ztST"] = st_extra["ztST"]
            intraday_limit["dtST"] = st_extra["dtST"]
            intraday_limit["ztTotalAll"] = zt_pool + st_extra["ztST"]
            intraday_limit["dtTotalAll"] = dt_pool + st_extra["dtST"]
            intraday_limit["stCheckedAt"] = st_extra["checkedAt"]
    except Exception:
        st_extra = None

    return {
        "generatedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "tradeDate": trade_date,
        "phase": phase,
        "inSession": in_session,
        "elapsed": round(time.time() - t0, 2),
        "sources": sorted(sources),
        "freshness": freshness,
        "indices": indices,
        "minutes": minutes,
        "zt": zt,
        "dt": dt,
        # 口径补充：今日炸板家数。
        # 「曾涨停」= 当前涨停 + 炸板，与同花顺/通达信的 history_num 口径一致；
        # 行情软件显示的数字若与此不同，是口径差异而非数据错误。
        "ztOpen": zt_open,
        "ztEver": (zt.get("total") or 0) + (zt_open or 0),
        "limitIntraday": intraday_limit,
        # 逐分钟「当前封板家数」采样：limitIntraday 是累计口径只升不降，
        # 这条才是可升可降的（炸板会掉），用来判断情绪拐点。
        "limitRealtime": limit_realtime,
        "limitRealtimeSum": limit_realtime_sum,
        "stLimitExtra": st_extra,
        "breadth": breadth,
        "sectorRank": rank,
        "amountRank": amount_rank,
        "multiRank": multi_rank,
        "speedRank": speed_rank,
        "lhb": lhb,
        "ladder": ladder_out,
        "sealRate": seal_rate,
        "boardPromote": board_promote,
        "limitAlerts": alerts,
        "lossEffect": loss_effect,
        "history": hist_list,
        "sentiment": sentiment,
        "turnover": turnover,
        "conceptRank": concept_rank,
        "conceptZt": concept_zt,
        "sectorStructure": sector_structure,
        "announcements": announcements,
        "fastNews": fast_news,
        "globalMarkets": global_markets,
        "meta": {
            "indexCount": len(indices),
            "sectorCount": len(rank),
            # 涨跌停家数：USE_ST_LIMIT=False 时就是池子数（不含 ST），与前端标题口径一致
            "ztTotal": zt.get("total", 0) + (st_extra["ztST"] if st_extra else 0),
            "dtTotal": dt.get("total", 0) + (st_extra["dtST"] if st_extra else 0),
            "ztPoolTotal": zt.get("total", 0),
            "dtPoolTotal": dt.get("total", 0),
            "histDays": len(hist_list),
        },
    }


# ---------------------------------------------------------------- 复盘分析

def _analyze_ladder_gaps(ladder: list) -> Dict[str, Any]:
    """连板梯队断层分析：检查 1 板 → 最高板之间是否有空档。

    梯队完整 = 每一档（2板、3板…N板）都有股票，说明资金敢于逐级接力；
    出现空档 = 中间某档断掉（如无 3 板却有 4 板），说明中间力量缺失、接力断层。

    返回 {
        boards: [1..max] 每档家数（缺失档为 0）,
        gaps: [缺失的连板数],
        complete: bool,
        verdict: str,
        maxBoard: int,
        top: 最高板龙头信息 {name, boards, sealFund} 或 None,
    }
    """
    if not ladder:
        return {"boards": [], "gaps": [], "complete": False,
                "verdict": "暂无连板数据", "maxBoard": 1, "top": None}

    dist = {int(x.get("boards", 1)): x.get("count", 0) for x in ladder}
    max_board = max(dist.keys(), default=1)

    # 每档家数（1 板到 max 板，缺失档记 0）
    boards_series = [dist.get(b, 0) for b in range(1, max_board + 1)]

    # 空档 = 2 板及以上档位中出现 0 的连板数
    gaps = [b for b in range(2, max_board + 1) if dist.get(b, 0) == 0]
    complete = (len(gaps) == 0)

    if complete:
        verdict = "梯队完整，资金敢于逐级接力"
    else:
        verdict = "中间力量缺失（%s断层）" % "、".join("%d板" % g for g in gaps)

    # 最高板龙头：取 max_board 档内封单最大的那只
    top = None
    for x in ladder:
        if int(x.get("boards", 1)) == max_board and x.get("stocks"):
            best = max(x["stocks"], key=lambda s: s.get("sealFund") or 0)
            top = {"name": best.get("name"), "boards": max_board,
                   "sealFund": best.get("sealFund"),
                   "changePct": best.get("changePct")}
            break

    return {
        "boards": boards_series,
        "gaps": gaps,
        "complete": complete,
        "verdict": verdict,
        "maxBoard": max_board,
        "top": top,
    }


def _review_sentiment_cycle(hist: list) -> Dict[str, Any]:
    """情绪周期分析：基于历史涨停序列算分位、动量、阶段。

    分位：今日涨停数在近 N 日中的排名分位（0~1）。
    动量：今日 vs 近 5 日均值的偏离。
    阶段：冰点 / 修复 / 发酵 / 高潮 / 退潮 / 震荡（分位 + 动量组合判定）。

    判定阈值经 20261015~20261112 共 21 个交易日回测校准：
    - 高潮：分位 ≥0.75 且动量 >+8%（极热且仍走强）
    - 发酵：分位 ≥0.60 且动量 >+8%（偏热且走强）
    - 修复：动量 >+8% 且分位 <0.60（低位反弹，短线最关键的进场信号）
    - 退潮：动量 <-12% 且分位 >0.20（从高位回落）
    - 冰点：分位 ≤0.25（已处低位）
    - 震荡：其余
    """
    if not hist:
        return {"phase": "数据不足", "percentile": None, "momentum": None}

    zts = [h.get("zt", 0) for h in hist]
    cur = zts[-1]
    n = len(zts)

    # 分位：严格小于今日的值占比（越高越热）
    below = sum(1 for v in zts[:-1] if v < cur)
    percentile = round(below / max(n - 1, 1), 3)

    # 动量：近 5 日均值（不足 5 则取全部历史）
    window = zts[-6:-1] if n >= 6 else zts[:-1]
    avg5 = sum(window) / len(window) if window else cur
    momentum = round((cur - avg5) / avg5 * 100, 1) if avg5 else None

    # 阶段判定（回测校准后的阈值）
    if momentum is None:
        phase = "数据不足"
    elif percentile >= 0.75 and momentum > 8:
        phase = "高潮"
    elif percentile >= 0.60 and momentum > 8:
        phase = "发酵"
    elif momentum > 8 and percentile < 0.60:
        phase = "修复"
    elif momentum < -12 and percentile > 0.20:
        phase = "退潮"
    elif percentile <= 0.25:
        phase = "冰点"
    else:
        phase = "震荡"

    return {
        "phase": phase,
        "percentile": percentile,
        "momentum": momentum,
        "cur": cur,
        "avg5": round(avg5, 1),
    }


def _review_market_env(d: Dict[str, Any]) -> str:
    """大盘环境分类：普涨 / 结构市 / 普跌 / 冰点。"""
    b = d.get("breadth") or {}
    up = b.get("up", 0)
    down = b.get("down", 0)
    total = up + down + (b.get("flat", 0) or 0)
    up_ratio = up / total if total else 0

    zt = (d.get("zt") or {}).get("total", 0)
    dt = (d.get("dt") or {}).get("total", 0)

    if up_ratio >= 0.6 and zt >= 50:
        return "普涨"
    if up_ratio <= 0.25 or dt >= 30:
        return "普跌"
    return "结构市"


def _review_position(env: str, cycle_phase: str) -> Dict[str, Any]:
    """仓位建议查表（可解释规则）。"""
    table = {
        ("普涨", "发酵"): ("6-8 成", "积极做多主线"),
        ("普涨", "高潮"): ("5-7 成", "顺势但防高潮退潮"),
        ("普涨", "修复"): ("5-7 成", "情绪修复，可积极布局主线"),
        ("普涨", "震荡"): ("5-6 成", "主线内轮动"),
        ("结构市", "发酵"): ("3-5 成", "只做最强主线"),
        ("结构市", "修复"): ("3-5 成", "修复初期，试探性做多"),
        ("结构市", "震荡"): ("3-4 成", "轻仓试主线"),
        ("结构市", "冰点"): ("1-3 成", "观望等冰点修复"),
        ("普跌", "退潮"): ("0-3 成", "空仓防守，等情绪修复"),
        ("普跌", "冰点"): ("0-2 成", "极端防守，不抄底"),
        ("普跌", "修复"): ("2-4 成", "情绪回暖，轻仓试探主线"),
        ("普跌", "震荡"): ("0-3 成", "防守为主"),
        ("普跌", "发酵"): ("2-4 成", "逆势谨慎，只做龙头"),
        ("普跌", "高潮"): ("2-4 成", "退潮前减仓"),
        ("普涨", "退潮"): ("3-5 成", "止盈兑现，防退潮"),
        ("普涨", "冰点"): ("2-4 成", "冰点修复中，轻仓试探"),
        ("结构市", "退潮"): ("1-3 成", "退潮期防守"),
        ("结构市", "高潮"): ("4-6 成", "顺势但随时止盈"),
    }
    pos, note = table.get((env, cycle_phase), ("3-4 成", "中性观望"))
    return {"position": pos, "note": note}


def _next_trade_date(base_date: str) -> str:
    """给定交易日（YYYYMMDD），返回下一个**真实**交易日。

    优先查上证日K日期序列（自动处理法定节假日/调休）；日K里还没有
    下一天（例如当日就是最后一根）时才回落到「跳周末」的日历推算。
    """
    try:
        dates = ds.index_trade_dates()
        after = [x for x in dates if x > base_date]
        if after:
            return after[0]
    except Exception:
        pass
    import datetime as _dt
    cur = _dt.datetime.strptime(base_date, "%Y%m%d").date()
    cur += _dt.timedelta(days=1)
    while cur.weekday() >= 5:
        cur += _dt.timedelta(days=1)
    return cur.strftime("%Y%m%d")


def _review_strategy(d: Dict[str, Any], env: str, cycle: Dict[str, Any],
                     pos: Dict[str, Any],
                     watchlist: list | None = None) -> Dict[str, Any]:
    """生成复盘结论 + 明日交易计划（观察清单，从回顾走向推演）。

    基于前六步结论（情绪周期/连板梯队/板块结构/资金流向/亏钱效应/龙虎榜）
    生成一份「带计划看盘」的清单：
      - 跟踪板块：今日涨停潮板块，明日是否延续
      - 盯盘个股：最高板龙头 + 昨日高位票，明日开盘怎么走
      - 加仓/关注信号：出现什么可多看两眼
      - 谨慎/减仓信号：出现什么要更谨慎
    """
    b = d.get("breadth") or {}
    up = b.get("up", 0)
    down = b.get("down", 0)
    total = up + down + (b.get("flat", 0) or 0)
    up_ratio = round(up / total * 100, 1) if total else 0

    t = d.get("turnover") or {}
    amt = t.get("amount")
    chg = t.get("changePct")
    vol_note = ""
    if chg is not None:
        vol_note = "放量" if chg > 5 else ("缩量" if chg < -5 else "量能平稳")

    s = d.get("sentiment") or {}
    score = s.get("score")
    level = s.get("level", "")

    zt = (d.get("zt") or {}).get("total", 0)
    dt = (d.get("dt") or {}).get("total", 0)
    zt_open = d.get("ztOpen", 0)

    concl = "情绪%s（%.0f分）、涨%d跌%d、%s" % (level, score or 0, up, down, vol_note)
    concl += "，涨停%d家/跌停%d家（炸板%d）" % (zt, dt, zt_open)
    concl += "，处于「%s」阶段" % cycle.get("phase", "震荡")

    # ---- 明日观察清单数据抽取 ----
    sector_structure = d.get("sectorStructure") or []
    ladder = d.get("ladder") or []
    ladder_gaps = d.get("ladderGaps") or {}
    loss_effect = d.get("lossEffect") or {}
    amount_rank = d.get("amountRank") or []
    lhb = d.get("lhb") or {}

    # 1. 跟踪板块：涨停潮（≥3）板块 + 结构完整的板块
    track_sectors = []
    for sc in sector_structure:
        if sc.get("strong") or sc.get("structure") == "完整":
            track_sectors.append({
                "name": sc.get("name"),
                "ztCount": sc.get("ztCount", 0),
                "maxBoard": sc.get("maxBoard", 1),
                "nature": sc.get("nature", ""),
                "structure": sc.get("structure", ""),
                "leader": (sc.get("leader") or {}).get("name"),
            })
    # 涨停潮优先，最多取 5 个
    track_sectors.sort(key=lambda x: (-x["ztCount"], -x["maxBoard"]))
    track_sectors = track_sectors[:5]

    # 2. 盯盘个股：优先「用户自己勾的自选」，其后才是系统推荐的龙头/高位票。
    #    这样明日计划与次日验证针对同一批对象，复盘才能闭环。
    watch_stocks = []
    for s in (watchlist or [])[:8]:
        watch_stocks.append({
            "name": s.get("name"), "code": s.get("code"), "tag": "自选",
            "source": "watchlist", "boards": None,
            "note": s.get("thesis") or ("按自选跟踪 · " + (s.get("type") or "")),
        })
    top = ladder_gaps.get("top")
    if top:
        watch_stocks.append({
            "name": top.get("name"), "tag": "最高板", "source": "system",
            "boards": top.get("boards"), "note": "明日能否晋级",
        })
    high_board = loss_effect.get("highBoard") or []
    # 昨日高位票里，取晋级（续强）和跌停（崩盘）两类关键票
    for hb in high_board:
        if hb.get("status") == "晋级" or hb.get("status") == "跌停":
            watch_stocks.append({
                "name": hb.get("name"), "tag": "昨%s" % hb.get("status"),
                "source": "system", "boards": hb.get("boards"),
                "note": "开盘看%s能否延续/反包" % ("强势" if hb.get("status") == "晋级" else "跌停"),
            })
    # 去重 + 限 10 只（自选优先，系统推荐补位）
    seen = set()
    watch_stocks = [x for x in watch_stocks
                    if not (x["name"] in seen or seen.add(x["name"]))][:10]

    # 3. 大票态度（成交额榜）→ 定调
    up_big = sum(1 for x in amount_rank if (x.get("changePct") or 0) > 0)
    down_big = sum(1 for x in amount_rank if (x.get("changePct") or 0) < 0)
    if len(amount_rank) >= 10:
        big_mood = "普涨" if up_big >= len(amount_rank) * 0.6 else (
            "普跌" if down_big >= len(amount_rank) * 0.6 else "分化")
    else:
        big_mood = ""  # 数据不足，不显示大票态度

    # 4. 龙虎榜机构动向
    inst_buy = lhb.get("instBuy", 0)
    inst_sell = lhb.get("instSell", 0)

    # ---- 加仓/关注信号 ----
    top_name = top.get("name") if top else ""
    focus_signals = [
        "高开 + 量能延续 → 可关注主线低吸",
        "最高板%s晋级 → 情绪发酵，可看高一线" % (("（%s）" % top_name) if top_name else ""),
        "涨停潮板块延续（开盘封板家数不减）→ 主线确立",
    ]
    # ---- 谨慎/减仓信号 ----
    caution_signals = [
        "高开低走 + 炸板率上升 → 减仓观望",
        "跌停家数扩大 → 空仓等情绪修复",
        "最高板断板 → 情绪退潮，高位股回避",
        "止损纪律：单笔 -5% 无条件离场",
    ]

    # 组装策略行（保留旧的 strategy_lines 兼容 + 新增结构化字段）
    strategy_lines = [
        "仓位建议：%s（%s）" % (pos["position"], pos["note"]),
    ] + focus_signals + caution_signals

    return {
        "conclusion": concl,
        "position": pos["position"],
        "positionNote": pos["note"],
        "upRatio": up_ratio,
        "strategy": strategy_lines,
        # 明日计划结构化数据
        "nextDate": _next_trade_date(d.get("tradeDate") or ds.resolve_trade_date()),
        "trackSectors": track_sectors,          # 跟踪板块
        "watchStocks": watch_stocks,            # 盯盘个股
        "bigMood": big_mood,                    # 大票态度
        "instBuy": inst_buy, "instSell": inst_sell,  # 龙虎榜机构动向
        "focusSignals": focus_signals,          # 加仓/关注信号
        "cautionSignals": caution_signals,      # 谨慎/减仓信号
    }


def _index_shape(q: Dict[str, Any]) -> str:
    """指数日内形态：冲高回落 / 低开高走 / 单边下跌 / 单边上涨 / 震荡。"""
    o = q.get("open")
    h = q.get("high")
    lo = q.get("low")
    c = q.get("price")
    if o is None or h is None or lo is None or c is None:
        return "震荡"
    rng = (h - lo) or 0
    if rng <= 0:
        return "震荡"
    # 收盘相对当日振幅的位置
    close_pos = (c - lo) / rng
    # 开盘相对位置
    open_pos = (o - lo) / rng
    if close_pos < 0.35 and open_pos > 0.6:
        return "冲高回落"
    if close_pos > 0.65 and open_pos < 0.4:
        return "低开高走"
    if c < o and close_pos < 0.3:
        return "单边下跌"
    if c > o and close_pos > 0.7:
        return "单边上涨"
    return "震荡"


def _review_summary(d: Dict[str, Any], env: str, cycle: Dict[str, Any],
                    max_board: int = 1) -> str:
    """盘面综述：一段专业的当日盘面点评（规则模板 + 实时数据）。"""
    indices = d.get("indices") or []
    sh = indices[0] if indices else {}
    sh_pct = sh.get("changePct")
    sh_shape = _index_shape(sh)

    # 涨跌家数与广度
    b = d.get("breadth") or {}
    up = b.get("up", 0)
    down = b.get("down", 0)
    flat = b.get("flat", 0)
    total = up + down + flat
    up_ratio = (up / total * 100) if total else 0

    # 炸板率
    zt_total = (d.get("zt") or {}).get("total", 0)
    zt_open = d.get("ztOpen", 0)
    zt_ever = d.get("ztEver", zt_total + zt_open)
    broken_rate = (zt_open / zt_ever * 100) if zt_ever else 0

    # 资金流向：板块净流入/流出（netInflow 可能为字符串）
    rank = d.get("sectorRank") or []
    def _flow(x):
        try:
            return float(x.get("netInflow") or 0)
        except (TypeError, ValueError):
            return 0.0
    ranked = sorted(rank, key=lambda x: -_flow(x))
    inflow_top = ranked[:3] if ranked else []
    outflow_top = ranked[-3:] if ranked else []
    inflow_names = [x.get("name") for x in inflow_top if _flow(x) > 0]
    outflow_names = [x.get("name") for x in outflow_top if _flow(x) < 0]

    # 题材分化：概念涨跌（changePct 可能是字符串，需转 float）
    concept = d.get("conceptRank") or []
    def _pct(v):
        try:
            return float(v)
        except (TypeError, ValueError):
            return 0.0
    up_concepts = [c.get("name") for c in concept if _pct(c.get("changePct")) > 0]
    down_concepts = [c.get("name") for c in concept if _pct(c.get("changePct")) < 0]

    # 情绪
    s = d.get("sentiment") or {}
    level = s.get("level", "")
    phase = cycle.get("phase", "震荡")

    # ---- 拼装句子 ----
    parts = []

    # 指数形态
    idx_desc = "上证指数%+.2f%%" % sh_pct if sh_pct is not None else "指数"
    if sh_shape == "冲高回落":
        parts.append("今日%s，%s" % (idx_desc, "冲高回落"))
    elif sh_shape == "低开高走":
        parts.append("今日%s，%s" % (idx_desc, "低开高走"))
    elif sh_shape == "单边下跌":
        parts.append("今日%s，%s" % (idx_desc, "单边下行"))
    else:
        parts.append("今日%s，日内震荡" % idx_desc)

    # 市场广度
    if up_ratio >= 55:
        parts.append("个股普涨（上涨%d家/下跌%d家）" % (up, down))
    elif up_ratio <= 25:
        parts.append("个股普跌（上涨%d家/下跌%d家）" % (up, down))
    else:
        parts.append("个股分化（上涨%d家/下跌%d家）" % (up, down))

    # 情绪 + 炸板率
    emo = "短线情绪%s" % phase
    if broken_rate >= 40:
        emo += "，炸板率高达%.0f%%" % broken_rate
    elif broken_rate >= 20:
        emo += "，炸板率%.0f%%" % broken_rate
    parts.append(emo + "，市场处于「%s」阶段" % level)

    # 资金流向
    if inflow_names:
        parts.append("资金流向%s" % "、".join(inflow_names[:2]))
    elif outflow_names:
        parts.append("资金整体流出，%s遭抛压较重" % "、".join(outflow_names[:2]))
    else:
        parts.append("资金面均衡")

    # 题材分化
    if up_concepts and down_concepts:
        parts.append("%s等相对活跃，%s等走弱" %
                     ("、".join(up_concepts[:2]), "、".join(down_concepts[:2])))
    elif up_concepts:
        parts.append("%s等题材活跃" % "、".join(up_concepts[:3]))
    elif down_concepts:
        parts.append("题材整体走弱，%s等跌幅居前" % "、".join(down_concepts[:2]))
    # concept 为空时不输出题材描述（盘后接口可能无数据，避免误导）

    # 空间板 + 展望
    parts.append("连板高度%d板" % max_board)
    if phase in ("退潮", "冰点"):
        parts.append("短期进入震荡整理，等待情绪修复后再寻新一轮机会")
    elif phase == "修复":
        parts.append("情绪自低位回暖，关注反弹的持续性")
    elif phase in ("高潮", "发酵"):
        parts.append("情绪升温，关注主线持续性")

    return "，".join(parts) + "。"


def build_review(d: Dict[str, Any]) -> Dict[str, Any]:
    """基于 dashboard 数据生成「今日复盘」结构化分析。"""
    hist = d.get("history") or []
    # 盘中保护：交易时段内今日涨停数仍在累积，尚未收盘，
    # 若直接参与阶段判定会导致分位/动量失真（盘中涨停数偏低 → 误判退潮/冰点）。
    # 盘中时用「上一完整交易日」作为当前值做阶段判定，避免误导。
    intraday = bool(d.get("inSession"))
    if intraday and len(hist) >= 2:
        cycle = _review_sentiment_cycle(hist[:-1])
    else:
        cycle = _review_sentiment_cycle(hist)
    env = _review_market_env(d)
    pos = _review_position(env, cycle.get("phase", "震荡"))
    # 明日计划的盯盘个股优先取当日用户勾选的自选（历史快照已存的不改写）
    _wl_date = d.get("tradeDate") or ds.resolve_trade_date()
    strat = _review_strategy(d, env, cycle, pos,
                             _load_watchlist(_wl_date).get("stocks"))

    # 主线题材：概念板块前 3 + 涨停家数最多的题材
    concept = (d.get("conceptRank") or [])[:5]
    concept_zt = d.get("conceptZt") or {}
    top_zt_concept = sorted(concept_zt.items(), key=lambda x: -x[1])[:5] if concept_zt else []

    # 板块结构（资金阵地分析）：涨停潮 + 龙头/跟风/中军 + 板块性质
    sector_structure = d.get("sectorStructure") or []

    # 空间板高度（连板梯队最高板）
    ladder = d.get("ladder") or []
    max_board = max((x.get("boards", 1) for x in ladder), default=1)

    # 连板梯队断层分析：从 1 板到最高板逐档检查是否有空档。
    # 存在空档（如无 3 板但有 4 板）→ 中间力量缺失，接力不完整。
    ladder_gaps = _analyze_ladder_gaps(ladder)

    # 盘面综述（规则模板生成）—— max_board 单独传入
    summary = _review_summary(d, env, cycle, max_board)

    # 炸板率（用于盘面综述与展示）
    zt_total = (d.get("zt") or {}).get("total", 0)
    zt_open = d.get("ztOpen", 0)
    zt_ever = d.get("ztEver", zt_total + zt_open)
    broken_rate = round(zt_open / zt_ever * 100, 1) if zt_ever else 0.0

    return {
        "date": d.get("tradeDate"),
        "intraday": intraday,
        "env": env,
        "cycle": cycle,
        "position": pos,
        "strategy": strat,
        "summary": summary,
        "brokenRate": broken_rate,
        "ztOpen": zt_open,
        "concept": concept,
        "topZtConcept": top_zt_concept,
        "sectorStructure": sector_structure,
        "maxBoard": max_board,
        "ladder": ladder,
        "ladderGaps": ladder_gaps,
        "global": d.get("globalMarkets") or [],
        "announcements": d.get("announcements") or [],
        "fastNews": d.get("fastNews") or [],
        "turnover": d.get("turnover"),
        "breadth": d.get("breadth"),
        "sentiment": d.get("sentiment"),
        "indices": d.get("indices") or [],
        "sectorRank": d.get("sectorRank") or [],
        "amountRank": d.get("amountRank") or [],
        "multiRank": d.get("multiRank") or {},
        "lhb": d.get("lhb") or {},
        "lossEffect": d.get("lossEffect") or {},
        "zt": d.get("zt") or {},
        "dt": d.get("dt") or {},
        "sealRate": d.get("sealRate"),
        "boardPromote": d.get("boardPromote") or {},
    }


# ---------------------------------------------------------------- 复盘笔记

def _review_note_path(date: str) -> str:
    """复盘笔记文件路径（按交易日存，磁盘持久化）。"""
    d = os.path.join(ds.CACHE_DIR, "review_notes")
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "%s.json" % date)


def _load_review_note(date: str) -> Dict[str, Any]:
    """读取某交易日的复盘笔记。"""
    path = _review_note_path(date)
    if not os.path.exists(path):
        return {"date": date, "content": ""}
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"date": date, "content": ""}


def _save_review_note(date: str, content: str) -> Dict[str, Any]:
    """保存某交易日的复盘笔记。"""
    data = {"date": date, "content": content}
    path = _review_note_path(date)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False)
    os.replace(tmp, path)
    return data


# ---------------------------------------------------------------- 自选股观察池

def _watchlist_path(date: str) -> str:
    """自选股文件路径（按交易日存）。"""
    d = os.path.join(ds.CACHE_DIR, "watchlist")
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "%s.json" % date)


def _normalize_watch_stocks(stocks: list) -> list:
    """自选决策单 v2：字段规整 + 兼容 v1（旧文件没 thesis/bias 等字段）。

    thesis  = 选它的理由（选填）
    bias    = 观察 / 计划买入 / 回避
    entryRef= 记录时参考价（仅展示，收益计算一律用日K收盘价）
    horizon = 期望验证周期（1~5 个交易日）
    """
    def _ref(v):
        try:
            return float(v) if v not in (None, "") else None
        except (ValueError, TypeError):
            return None

    out = []
    for s in stocks or []:
        if not isinstance(s, dict) or not s.get("code"):
            continue
        try:
            h = int(s.get("horizon") or 1)
        except (ValueError, TypeError):
            h = 1
        out.append({
            "code": str(s.get("code")),
            "name": s.get("name") or "",
            "type": s.get("type") or "自选",
            "industry": s.get("industry") or "",
            "thesis": str(s.get("thesis") or "")[:200],
            "bias": s.get("bias") if s.get("bias") in ("观察", "计划买入", "回避") else "观察",
            "entryRef": _ref(s.get("entryRef")),
            "horizon": max(1, min(h, 5)),
        })
        if len(out) >= 8:
            break
    return out


def _load_watchlist(date: str) -> Dict[str, Any]:
    """读取某交易日的自选决策单；v1 文件读取时自动补齐缺失字段（不改磁盘）。"""
    path = _watchlist_path(date)
    if not os.path.exists(path):
        return {"date": date, "version": 1, "savedAt": "", "stocks": []}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if not isinstance(data, dict):
            raise ValueError("bad watchlist")
    except Exception:
        return {"date": date, "version": 1, "savedAt": "", "stocks": []}
    data["date"] = date
    data.setdefault("version", 1)
    data.setdefault("savedAt", "")
    data["stocks"] = _normalize_watch_stocks(data.get("stocks"))
    return data


def _save_watchlist(date: str, stocks: list) -> Dict[str, Any]:
    """保存某交易日的自选决策单。

    不可篡改原则：该日验证结果已 final 定格后，禁止再改写当时的选股，
    否则胜率会被事后「补选」美化。
    """
    cur = wv.load_result(date)
    if cur and cur.get("status") == "final":
        raise ValueError("该交易日自选已定格验证，不可修改")
    data = {
        "date": date, "version": 2,
        "savedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "stocks": _normalize_watch_stocks(stocks),
    }
    path = _watchlist_path(date)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)
    # 清空自选时，未定格的临时结果不再代表当时的决策，直接作废等待重算
    if not data["stocks"]:
        r = wv.load_result(date)
        if r and r.get("status") != "final":
            try:
                os.remove(wv.result_path(date))
            except OSError:
                pass
    return data


# ---------------------------------------------------------------- 复盘快照存档

def _review_snapshot_path(date: str) -> str:
    """复盘快照文件路径（收盘后生成的完整复盘结果存档）。"""
    d = os.path.join(ds.CACHE_DIR, "review_snapshots")
    os.makedirs(d, exist_ok=True)
    return os.path.join(d, "%s.json" % date)


def _load_review_snapshot(date: str):
    """读取某交易日的复盘快照；不存在返回 None。"""
    path = _review_snapshot_path(date)
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _save_review_snapshot(date: str, data: Dict[str, Any]) -> None:
    """保存某交易日的复盘快照。"""
    path = _review_snapshot_path(date)
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception:
        pass


def _list_review_dates() -> list:
    """列出所有已存档的复盘日期（降序，供历史查询下拉）。"""
    d = os.path.join(ds.CACHE_DIR, "review_snapshots")
    if not os.path.isdir(d):
        return []
    dates = []
    for f in os.listdir(d):
        if f.endswith(".json") and len(f) == 13:  # YYYYMMDD.json
            dates.append(f[:8])
    return sorted(dates, reverse=True)


# ---------------------------------------------------------------- 复盘统计索引

def _review_index_path() -> str:
    """复盘统计索引文件路径：每交易日一行核心指标，便于后期统计。"""
    return os.path.join(ds.CACHE_DIR, "review_index.json")


def _build_review_index_row(review: Dict[str, Any]) -> Dict[str, Any]:
    """从完整复盘数据提取一行规整的核心指标（供跨日统计）。

    与 review_snapshots/<date>.json（展示型完整数据）不同，这里是
    字段规整、数值化的轻量索引，可直接用于趋势统计、回测等。
    """
    def _num(v):
        try:
            return float(v) if v is not None else None
        except (ValueError, TypeError):
            return None

    zt = review.get("zt") or {}
    dt = review.get("dt") or {}
    breadth = review.get("breadth") or {}
    sentiment = review.get("sentiment") or {}
    cycle = review.get("cycle") or {}
    turnover = review.get("turnover") or {}
    loss = review.get("lossEffect") or {}
    env = review.get("env") or ""
    strat = review.get("strategy") or {}
    pos = review.get("position") or {}
    lhb = review.get("lhb") or {}
    amount = review.get("amountRank") or []

    up = breadth.get("up", 0)
    down = breadth.get("down", 0)
    total = up + down + (breadth.get("flat", 0) or 0)

    # 大票态度：成交额榜涨跌占比
    big_up = sum(1 for x in amount if (x.get("changePct") or 0) > 0)
    big_down = sum(1 for x in amount if (x.get("changePct") or 0) < 0)
    big_mood = "普涨" if big_up >= len(amount) * 0.6 else (
        "普跌" if big_down >= len(amount) * 0.6 else "分化") if len(amount) >= 10 else None

    # 强势板块（涨停潮≥3）
    strong_sectors = [s.get("name") for s in (review.get("sectorStructure") or [])
                      if s.get("strong")]

    return {
        "date": review.get("date"),
        # 涨跌停
        "zt": zt.get("total", 0),
        "dt": dt.get("total", 0),
        "ztOpen": review.get("ztOpen", 0),
        "sealRate": review.get("sealRate"),
        "brokenRate": review.get("brokenRate"),
        "maxBoard": review.get("maxBoard"),
        "topName": ((review.get("ladderGaps") or {}).get("top") or {}).get("name"),
        # 情绪
        "sentimentScore": sentiment.get("score"),
        "sentimentLevel": sentiment.get("level"),
        "cyclePhase": cycle.get("phase"),
        "cyclePercentile": cycle.get("percentile"),
        "cycleMomentum": cycle.get("momentum"),
        # 广度
        "upCount": up,
        "downCount": down,
        "upRatio": _num(review.get("strategy", {}).get("upRatio")),
        # 量能
        "turnover": turnover.get("amount"),
        "turnoverChange": turnover.get("changePct"),
        # 大盘
        "marketEnv": env,
        "position": pos.get("position"),
        # 亏钱效应
        "lossUpRatio": loss.get("upRatio"),
        "lossAvgPct": loss.get("avgPct"),
        # 资金
        "bigMood": big_mood,
        "instBuy": lhb.get("instBuy"),
        "instSell": lhb.get("instSell"),
        # 板块
        "strongSectors": strong_sectors,
        "strongSectorCount": len(strong_sectors),
        # 决策与验证（由 _enrich_review_index_row 填充，旧行缺省为 None）
        "watchCount": 0, "watchSavedAt": None,
        "verifyStatus": "pending", "verifyDate": None,
        "closeWinRate": None, "openWinRate": None,
        "avgClosePct": None, "avgOpenPct": None, "avgExcess": None,
        "avgHoldPct": None, "bestPct": None, "limitUpCount": None,
        "sectorFollowCount": None, "avgSectorPct": None,
        "sectorResonanceCount": None,
        "noteChars": 0,
        # 存档时间
        "archivedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
    }


def _enrich_review_index_row(date: str, row: Dict[str, Any]) -> Dict[str, Any]:
    """把「自选决策 + 次日验证 + 笔记」补进统计索引行。

    索引只存一行速览；逐票明细留在 watch_results/<date>.json，避免索引膨胀。
    """
    wl = _load_watchlist(date)
    res = wv.load_result(date)
    sm = (res or {}).get("summary") or {}
    note = _load_review_note(date).get("content") or ""
    best = sm.get("best") or {}
    row.update({
        "watchCount": len(wl.get("stocks") or []),
        "watchSavedAt": wl.get("savedAt") or None,
        "verifyStatus": (res or {}).get("status") or ("pending" if wl.get("stocks") else "none"),
        "verifyDate": (res or {}).get("verifyDate"),
        "closeWinRate": sm.get("closeWinRate"),
        "openWinRate": sm.get("openWinRate"),
        "avgClosePct": sm.get("avgClosePct"),
        "avgOpenPct": sm.get("avgOpenPct"),
        "avgExcess": sm.get("avgExcess"),
        "avgHoldPct": sm.get("avgHoldPct"),
        "bestPct": best.get("pct"),
        "limitUpCount": sm.get("limitUpCount"),
        "sectorFollowCount": sm.get("sectorFollowCount"),
        "avgSectorPct": sm.get("avgSectorPct"),
        "sectorResonanceCount": sm.get("sectorResonanceCount"),
        "noteChars": len(note),
    })
    return row


def _refresh_index_watch(dates: list) -> None:
    """验证结果更新后，刷新对应日期的索引行（不重算行情指标）。"""
    index = _load_review_index()
    changed = False
    for d in dates or []:
        row = index.get(d)
        if not row:
            continue
        _enrich_review_index_row(d, row)
        changed = True
    if changed:
        path = _review_index_path()
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(index, f, ensure_ascii=False, indent=2)
            os.replace(tmp, path)
        except Exception:
            pass


def _load_review_index() -> Dict[str, Any]:
    """读取统计索引 {date: row}；不存在返回空 dict。"""
    path = _review_index_path()
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _save_review_index(date: str, row: Dict[str, Any]) -> None:
    """把某交易日的统计行写入索引（增量 upsert，不覆盖其他日期）。"""
    index = _load_review_index()
    index[date] = row
    path = _review_index_path()
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(index, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)
    except Exception:
        pass


def _rebuild_review_index_from_snapshots() -> int:
    """从已有快照重建统计索引（迁移/补数用），返回重建行数。"""
    snap_dir = os.path.join(ds.CACHE_DIR, "review_snapshots")
    if not os.path.isdir(snap_dir):
        return 0
    index = _load_review_index()
    rebuilt = 0
    for f in sorted(os.listdir(snap_dir)):
        if not (f.endswith(".json") and len(f) == 13):
            continue
        date = f[:8]
        snap = _load_review_snapshot(date)
        if snap:
            index[date] = _enrich_review_index_row(date, _build_review_index_row(snap))
            rebuilt += 1
    if rebuilt:
        path = _review_index_path()
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fp:
                json.dump(index, fp, ensure_ascii=False, indent=2)
            os.replace(tmp, path)
        except Exception:
            pass
    return rebuilt


# ---------------------------------------------------------------- 字段健康 / 缺口

# 关键字段：当日快照必须有；缺失时重试一次，避免存下「11/12 式」空壳。
# 其余字段（成交额榜、概念榜、板块净流向）本身就可能没有稳定源，
# 缺失只登记、不重试，页面显示「该日未存档」灰条。
HEALTH_FIELDS = [
    ("indices", "大盘指数"), ("zt.pool", "涨停池明细"),
    ("dt.pool", "跌停池明细"), ("sectorStructure", "板块结构"),
    ("lossEffect", "亏钱效应"), ("breadth", "市场广度"),
    ("turnover", "两市成交额"), ("lhb.list", "龙虎榜"),
    ("boardPromote", "连板晋级率"), ("amountRank", "成交额 TOP20"),
    ("multiRank", "个股多维排行榜"),
    ("sectorRank", "板块资金净流向"), ("concept", "题材概念榜"),
    ("topZtConcept", "涨停题材分布"),
]
CRITICAL_FIELDS = {"indices", "zt.pool", "sectorStructure",
                   "lossEffect", "breadth"}

# 补档范围（用户 2026-11-13 拍板：只补 11/12，其他缺口只记录不造快照）。
# 需要扩大范围时设 ASTOCK_BACKFILL_SCOPE=recent30，会扫描最近 30 个真实交易日。
BACKFILL_SCOPE = os.environ.get("ASTOCK_BACKFILL_SCOPE", "targeted").strip().lower()
BACKFILL_TARGET_DATES = [x.strip() for x in
                         os.environ.get("ASTOCK_BACKFILL_DATES", "20261112").split(",")
                         if x.strip()]
GAP_SCAN_DAYS = 30
MAX_BACKFILL_PER_ROUND = 3


def _field_present(data: Dict[str, Any], key: str) -> bool:
    if "." in key:
        a, b = key.split(".", 1)
        v = data.get(a)
        return bool(v.get(b)) if isinstance(v, dict) else False
    v = data.get(key)
    return bool(v) if isinstance(v, (list, dict)) else v is not None


def _snapshot_health(data: Dict[str, Any]) -> Dict[str, Any]:
    """检查快照字段完整度；已明确标注「未存档」的字段不计为缺陷。"""
    data = data or {}
    declared = set(data.get("missingFields") or [])
    missing, critical = [], []
    for k, cn in HEALTH_FIELDS:
        if _field_present(data, k):
            continue
        if k in CRITICAL_FIELDS:
            critical.append(cn)
        if k.split(".")[0] not in declared:
            missing.append(cn)
    return {"missing": missing, "criticalMissing": critical,
            "complete": not missing}


def _build_review_safe(today: str):
    try:
        data = build_review(build_dashboard())
        return data if data.get("date") == today else None
    except Exception:
        return None


def _attach_archive_meta(snap: Dict[str, Any], mode: str = "auto") -> bool:
    """给快照写存档元信息；返回是否发生变化（供幂等落盘判断）。

    定向回补过的快照 mode=targeted-backfill，不允许被日常归档覆盖。
    """
    old = snap.get("archiveMeta") or {}
    if old.get("mode") == "targeted-backfill" and mode != "targeted-backfill":
        return False
    h = _snapshot_health(snap)
    meta = {
        "mode": mode, "version": 2,
        "label": "完整存档" if not h["missing"] else "部分缺项",
        "builtAt": old.get("builtAt") or time.strftime("%Y-%m-%d %H:%M:%S"),
        "missing": h["missing"], "criticalMissing": h["criticalMissing"],
    }
    changed = (old.get("mode") != mode or old.get("missing") != meta["missing"]
               or old.get("criticalMissing") != meta["criticalMissing"])
    snap["archiveMeta"] = meta if changed else old
    return changed


def _archive_gaps_path() -> str:
    return os.path.join(ds.CACHE_DIR, "archive_gaps.json")


def _detect_archive_gaps(write: bool = True) -> Dict[str, Any]:
    """基于真实交易日找出「整日缺档」与「有快照但字段不全」的日期。

    只记录、不自动为缺失日新建快照 —— 历史日期的很多实时接口没有回溯能力，
    自动新建只会存下一堆空壳。补档由 _run_targeted_backfill 定向执行。
    """
    dates = ds.index_trade_dates()
    window = dates[-GAP_SCAN_DAYS:] if dates else []
    have = set(_list_review_dates())
    today = ds.resolve_trade_date()
    gaps = [d for d in window if d not in have and d <= today]
    incomplete: Dict[str, Any] = {}
    for d in sorted(have):
        snap = _load_review_snapshot(d)
        if not snap:
            continue
        meta = snap.get("archiveMeta") or {}
        declared = list(snap.get("missingFields") or [])
        h = _snapshot_health(snap)
        labels = [x["label"] for x in (snap.get("missingDetail") or [])]
        if declared or h["missing"] or meta.get("mode") == "targeted-backfill":
            incomplete[d] = {
                "label": meta.get("label") or "部分缺项",
                "missing": labels or h["missing"],
                "precise": meta.get("precise") or [],
                "mode": meta.get("mode") or "legacy",
            }
    out = {"checkedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
           "tradeDates": window, "gaps": gaps, "incomplete": incomplete,
           "scope": BACKFILL_SCOPE, "targets": BACKFILL_TARGET_DATES}
    if write:
        p, tmp = _archive_gaps_path(), _archive_gaps_path() + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(out, f, ensure_ascii=False, indent=2)
            os.replace(tmp, p)
        except Exception:
            pass
    return out


def _run_targeted_backfill() -> list:
    """启动时执行一次分级回补；默认只处理 11/12，且幂等。

    scope=recent30 时才扫描缺口日期（每轮最多 3 天）。其他缺失日
    只保留在 archive_gaps.json 与历史列表的「缺档」标记里。
    """
    status = _detect_archive_gaps()
    if BACKFILL_SCOPE == "recent30":
        targets = list(status["gaps"])[:MAX_BACKFILL_PER_ROUND]
    elif BACKFILL_SCOPE == "targeted":
        targets = [d for d in BACKFILL_TARGET_DATES
                   if d in status["incomplete"] or not _load_review_snapshot(d)]
    else:
        return []
    done = []
    for d in targets[:MAX_BACKFILL_PER_ROUND]:
        try:
            r = rb.backfill_date(d)
            if r.get("ok"):
                done.append(d)
                if not r.get("skipped"):
                    snap = _load_review_snapshot(d) or {}
                    _save_review_index(d, _enrich_review_index_row(
                        d, _build_review_index_row(snap)))
        except Exception:
            pass
    return done


def _archive_today_review() -> bool:
    """收盘后自动归档今日复盘（快照 + 统计索引 + 字段健康校验）。

    幂等：已有完整今日快照则只补索引；关键字段缺失时重试一次再落盘，
    并把缺项写进 archiveMeta，供历史列表标注「部分缺项」。
    """
    if not _is_market_closed():
        return False
    today = ds.resolve_trade_date()
    snap = _load_review_snapshot(today)
    rebuilt = False
    if snap is None:
        snap = _build_review_safe(today)
        rebuilt = snap is not None
    else:
        h = _snapshot_health(snap)
        meta = snap.get("archiveMeta") or {}
        if (h["criticalMissing"] and not h["complete"]
                and meta.get("mode") != "targeted-backfill"):
            fresh = _build_review_safe(today)
            if fresh and len(_snapshot_health(fresh)["criticalMissing"]) \
                    < len(h["criticalMissing"]):
                snap, rebuilt = fresh, True
    if snap is None:
        return False
    meta_changed = _attach_archive_meta(snap, "auto")
    if rebuilt or meta_changed:
        _save_review_snapshot(today, snap)
    _save_review_index(today, _enrich_review_index_row(
        today, _build_review_index_row(snap)))
    return True


def _is_market_closed() -> bool:
    """判断当前是否已收盘（15:00 后，或非交易日）。
    收盘后复盘数据定格，才值得作为「今日复盘」存档与展示。"""
    now = time.localtime()
    if now.tm_wday >= 5:  # 周末
        return True
    hhmm = int(time.strftime("%H%M", now))
    return hhmm >= 1505  # 15:05 后（留 5 分钟数据落定缓冲）


# ---------------------------------------------------------------- HTTP

class Handler(BaseHTTPRequestHandler):
    server_version = "RealtimeBoard/1.0"

    def log_message(self, fmt, *args):
        pass  # 静默访问日志，避免刷屏

    def _query(self) -> Dict[str, str]:
        """解析 URL query 参数（不做复杂的 URL 解码，本项目只用纯日期/数字）。"""
        qs: Dict[str, str] = {}
        if "?" in self.path:
            for kv in self.path.split("?", 1)[1].split("&"):
                if "=" in kv:
                    k, v = kv.split("=", 1)
                    qs[k] = v
        return qs

    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_GET(self):
        path = self.path.split("?")[0]
        if path in ("/", "/index.html"):
            fp = os.path.join(BASE_DIR, "index.html")
            if not os.path.exists(fp):
                self._send(404, b"index.html not found", "text/plain; charset=utf-8")
                return
            with open(fp, "rb") as f:
                self._send(200, f.read(), "text/html; charset=utf-8")
        elif path.startswith("/vendor/"):
            # 本地静态资源（echarts 等），避免依赖外网 CDN
            rel = path[len("/vendor/"):]
            if ".." in rel or rel.startswith("/"):
                self._send(400, b"bad path", "text/plain; charset=utf-8")
                return
            fp = os.path.join(BASE_DIR, "vendor", rel)
            if not os.path.exists(fp):
                self._send(404, b"not found", "text/plain; charset=utf-8")
                return
            ctype = "application/javascript; charset=utf-8"
            if rel.endswith(".css"):
                ctype = "text/css; charset=utf-8"
            elif rel.endswith(".json"):
                ctype = "application/json; charset=utf-8"
            with open(fp, "rb") as f:
                self._send(200, f.read(), ctype)
        elif path == "/api/dashboard":
            try:
                # 缓存期内直接回上一份真实快照；过期则后台重建、期间仍先回旧快照。
                # 陈旧发出时按真实经过时间刷新 freshness，不把旧数据标成实时。
                snap = _dash_snapshot_get()
                if snap is None:
                    body = _dash_snapshot_set(build_dashboard())
                else:
                    body, age = snap
                    if age > TTL_LIVE:
                        body = _age_snapshot(body, time.time() - age)
                self._send(200, body, "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/rank":
            # 个股多维排行榜实时接口：量比/换手/涨跌幅/成交额 TOP20。
            # 盘中/旧快照缺 multiRank 时，前端据此兜底展示实时榜（标注口径）。
            try:
                data = cached_fetch("multi_rank", TTL_RANK,
                                    lambda: ds.fetch_multi_rank(20))
                self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/review/stats":
            # 历史复盘统计索引：{date: 核心指标行}，供趋势统计/回测
            try:
                # 若索引缺失但快照存在，自动重建一次（迁移/补数）
                index = _load_review_index()
                if not index:
                    _rebuild_review_index_from_snapshots()
                    index = _load_review_index()
                # 转成按日期升序的列表，便于前端画趋势
                rows = [index[d] for d in sorted(index.keys())]
                # 附带存档健康信息：缺口日期 + 部分补档标记，供历史列表显示徽标
                try:
                    gap_file = _archive_gaps_path()
                    if os.path.exists(gap_file):
                        with open(gap_file, "r", encoding="utf-8") as gf:
                            archive = json.load(gf)
                    else:
                        archive = _detect_archive_gaps(write=False)
                except Exception:
                    archive = {"gaps": [], "incomplete": {}}
                self._send(200, json.dumps({
                    "count": len(rows),
                    "rows": rows,
                    "archive": archive,
                }, ensure_ascii=False).encode("utf-8"),
                    "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/review":
            try:
                # 解析 query：?date=YYYYMMDD 查历史，?dates=1 列出可用日期
                qs = self._query()
                if "dates" in qs:
                    self._send(200, json.dumps(_list_review_dates(),
                                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
                    return

                req_date = _safe_date(qs.get("date"))
                if req_date:
                    # 历史查询：只读存档（历史日期的实时数据取不到，也不能冒充）
                    snap = _load_review_snapshot(req_date)
                    if snap:
                        # 补上历史标记，前端据此显示「历史复盘 日期」而非「今日复盘」，
                        # 并把用户数据（笔记/自选）的归属日锁定为该日期。
                        snap["_reviewDate"] = req_date
                        snap["_userDate"] = req_date
                        snap["_isToday"] = False
                        snap["_isHistory"] = True
                        snap["_pending"] = False
                        self._send(200, json.dumps(snap, ensure_ascii=False).encode("utf-8"),
                                   "application/json; charset=utf-8")
                    else:
                        self._send(404, json.dumps({"error": "该日期无复盘存档"},
                                                   ensure_ascii=False).encode("utf-8"),
                                   "application/json; charset=utf-8")
                    return

                # 默认：按收盘状态决定返回今日还是昨日复盘
                today = ds.resolve_trade_date()
                if _is_market_closed():
                    # 已收盘：生成今日复盘并存档（快照 + 统计索引）。
                    # 复用看盘快照，不再每次重拉 20+ 个外部数据源。
                    data = build_review(dashboard_data_cached())
                    if data.get("date") == today:
                        _attach_archive_meta(data, "auto")
                        _save_review_snapshot(today, data)
                        _save_review_index(today, _enrich_review_index_row(
                            today, _build_review_index_row(data)))
                    data["_reviewDate"] = today
                    data["_isToday"] = True
                else:
                    # 盘中：返回上一交易日复盘（若有存档）
                    prev = None
                    for dt in ds.recent_trade_dates(5):
                        if dt < today:
                            prev = dt
                            break
                    data = _load_review_snapshot(prev)
                    if data is None:
                        # 无存档（首次使用/历史缺失）：不拿今日实时数据冒充昨日，
                        # 返回明确的「昨日复盘缺失」提示，避免误导。
                        data = {
                            "date": prev or today,
                            "_reviewDate": prev or today,
                            "_isToday": False,
                            "_pending": True,
                            "_noSnapshot": True,
                            "cycle": {"phase": "暂无", "percentile": None, "momentum": None},
                            "position": {"position": "—", "note": ""},
                            "strategy": {"conclusion": "", "strategy": []},
                            "summary": "",
                        }
                    else:
                        data["_reviewDate"] = prev or today
                        data["_isToday"] = False
                        data["_pending"] = True  # 标记「今日复盘尚未生成」
                        # 盘中补充「当下」资金动向：成交额榜反映当前大票涨跌，
                        # 即使复盘正文是昨日的，成交额榜也应展示今日实时数据。
                        try:
                            data["amountRank"] = cached_fetch(
                                "amount_rank", TTL_RANK,
                                lambda: ds.fetch_amount_rank(20))
                        except Exception:
                            pass
                # 用户数据（笔记/自选）归属日：盘中「最新复盘」展示的是上一交易日
                # 快照，但当日操作笔记与当日选股仍属于今天，故不能跟着 _reviewDate 走。
                data["_userDate"] = today
                data["_isHistory"] = False
                self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/review/note":
            try:
                # ?date=YYYYMMDD 读历史日期的笔记；不传则读当前交易日
                date = _safe_date(self._query().get("date")) or ds.resolve_trade_date()
                note = _load_review_note(date)
                self._send(200, json.dumps(note, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/watchlist/candidates":
            try:
                cand = ds.fetch_stock_candidates()
                self._send(200, json.dumps(cand, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/watchlist":
            try:
                # ?date=YYYYMMDD 读历史日期的自选存档；不传则读当前交易日
                today = ds.resolve_trade_date()
                req_date = _safe_date(self._query().get("date"))
                is_history = bool(req_date and req_date != today)
                target = req_date or today
                wl = _load_watchlist(target)
                wl["isHistory"] = is_history
                # 该日自选的验证结果（按选股日归档，历史回看也能看到「后来对了没有」）
                wl["result"] = wv.load_result(target)
                if not wl["result"] and wl["stocks"]:
                    wl["result"] = {
                        "date": target, "status": "pending",
                        "verifyDate": _next_trade_date(target),
                        "summary": {}, "items": [],
                        "note": "下一交易日行情尚未生成，收盘后自动定格",
                    }
                # 最新复盘：额外给「昨日自选今日表现」（只认真实交易日，不拿实时行情冒充历史）
                prev = None
                verify_result = None
                if not is_history:
                    tdates = [x for x in wv.index_trade_dates() if x < today]
                    if not tdates:
                        tdates = [x for x in ds.recent_trade_dates(5) if x < today]
                    prev = sorted(tdates)[-1] if tdates else None
                    if prev:
                        prev_wl = _load_watchlist(prev)
                        if prev_wl.get("stocks"):
                            vr = wv.load_result(prev)
                            if not vr or vr.get("status") == "pending":
                                mode = "final" if _is_market_closed() else "partial"
                                with _key_lock("watch_verify_" + prev):
                                    vr = wv.compute_result(prev, prev_wl["stocks"],
                                                           mode=mode)
                            verify_result = vr
                wl["verifyResult"] = verify_result
                wl["verify"] = wv.result_to_legacy_verify(verify_result)
                wl["prevDate"] = prev
                self._send(200, json.dumps(wl, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/watchlist/results":
            try:
                try:
                    days = int(self._query().get("days") or 90)
                except ValueError:
                    days = 90
                rows = wv.list_results(days)
                self._send(200, json.dumps({"count": len(rows), "rows": rows},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/pool":
            # 策略池选股：有当日结果直接返回，无则后台触发扫描（不阻塞请求）。
            try:
                qs = self._query()
                date = (qs.get("date") or "").strip() or ds.resolve_trade_date()
                force = (qs.get("refresh") or "") in ("1", "true", "yes")
                auto = (qs.get("auto") or "1") != "0"
                state = ps.scan_state()
                res = ps.load_result(date)
                started = False
                if (force or (auto and not res)) and not state.get("running"):
                    ps.start_scan(date=date)
                    started = True
                    state = ps.scan_state()
                payload = {
                    "date": date,
                    "scanning": bool(ps.scan_state().get("running")),
                    "started": started,
                    "stale": bool(res) and bool(state.get("running")),
                    "result": res,
                    "state": ps.scan_state(),
                    "meta": ps.meta(),
                }
                self._send(200, json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/pool/state":
            try:
                self._send(200, json.dumps(ps.scan_state(), ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/strategy-track":
            try:
                snap = st.snapshot()
                self._send(200, json.dumps(snap, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/review/export":
            try:
                qs = self._query()
                fmt = (qs.get("format") or "csv").lower()
                index = _load_review_index()
                if not index:
                    _rebuild_review_index_from_snapshots()
                    index = _load_review_index()
                dates = sorted(index.keys())
                dfrom = _safe_date(qs.get("from"))
                dto = _safe_date(qs.get("to"))
                if dfrom:
                    dates = [d for d in dates if d >= dfrom]
                if dto:
                    dates = [d for d in dates if d <= dto]
                rows = [dict(index[d]) for d in dates]
                meta = {
                    "generatedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
                    "rowCount": len(rows),
                    "scope": [dates[0], dates[-1]] if dates else [],
                    "method": {
                        "closeWinRate": "次日收盘 > 选股日收盘 的占比",
                        "openWinRate": "次日开盘 > 选股日收盘 的占比",
                        "avgExcess": "次日收盘涨跌 − 上证同期涨跌",
                        "base": "基准价 = 选股日不复权日K收盘价",
                        "exclude": "停牌/无数据不计入分母；未勾选日不产生结果",
                        "sectorFollow": "按选股日快照的同板块成分股计算，"
                                        "四态：板块共振/独立走强/个股掉队/板块拖累；"
                                        "成员不足或板块口径不符标 N/A，不计入统计",
                        "sectorEbb": "板块退潮 = 昨日涨停潮板块今日平均超额 < -2% "
                                     "且 红盘率 < 30%（已剔除同期大盘涨跌）",
                        "missingFields": "历史快照无可靠数据源的字段保持空白，"
                                         "页面显示「该日未存档」，不以近似值替代",
                    },
                }
                if fmt == "json":
                    body = json.dumps({"meta": meta, "rows": rows,
                                       "results": wv.list_results(0)},
                                      ensure_ascii=False, indent=2)
                    ctype = "application/json; charset=utf-8"
                else:
                    cols = EXPORT_COLUMNS

                    def _csv(v):
                        if v is None:
                            return ""
                        if isinstance(v, (list, tuple)):
                            v = ";".join(str(x) for x in v)
                        s = str(v).replace('"', '""')
                        return '"%s"' % s if ("," in s or '"' in s or "\n" in s) else s

                    lines = [",".join(cols)]
                    for r in rows:
                        lines.append(",".join(_csv(r.get(c)) for c in cols))
                    # BOM 让 Excel 直接正确识别中文
                    body = "\ufeff" + "\n".join(lines)
                    ctype = "text/csv; charset=utf-8"
                self._send(200, body.encode("utf-8"), ctype)
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/stock/chart":
            # 个股多周期行情（分时/日K/周K/月K/15分/30分），供点击股票弹窗使用
            q = self._query()
            code = ds.normalize_stock_code(q.get("code", ""))
            period = (q.get("period", "day") or "day").lower()
            if not code or period not in ("minute", "day", "week", "month", "m15", "m30"):
                self._send(400, json.dumps({"error": "invalid code or period"},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            else:
                try:
                    ttl = 30 if period == "minute" else 300
                    data = cached_fetch("stockchart:%s:%s" % (code, period), ttl,
                                        lambda: ds.fetch_stock_chart(code, period))
                    status = 200 if not data.get("error") else 502
                    self._send(status, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
                except Exception as e:
                    self._send(500, json.dumps({"error": str(e)},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
        elif path == "/api/stock-name":
            # 轻量名称查询：代码 → 中文简称（腾讯行情，10 分钟缓存）。
            # 资金博弈页输入代码后先显示名称，不等东财 fflow 返回。
            q = self._query()
            code = ds.normalize_stock_code(q.get("code", ""))
            if not code:
                self._send(400, json.dumps({"error": "invalid code"},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            else:
                try:
                    name = _stock_name(code)
                    self._send(200, json.dumps({
                        "code": code, "name": name or "",
                    }, ensure_ascii=False).encode("utf-8"),
                        "application/json; charset=utf-8")
                except Exception as e:
                    self._send(500, json.dumps({"error": str(e)},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
        elif path == "/api/stock/boards":
            # 个股所属板块 + 概念题材（东财 F10 所属板块）。
            # 策略跟踪表给个股补板块/概念标签用；批量传 codes=a,b,c。
            q = self._query()
            raw = q.get("codes") or q.get("code") or ""
            # 先按分隔符切，再逐个 unquote —— 避免 %2C 之类残留混进代码
            codes = []
            for c in re.split(r"[,\s]+", raw or ""):
                c = urllib.parse.unquote(c).strip()
                if c and c not in codes:
                    codes.append(c)
            codes = codes[:60]
            if not codes:
                self._send(400, json.dumps({"error": "missing codes"},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            else:
                try:
                    rows = ds.fetch_stock_boards_batch(codes)
                    self._send(200, json.dumps({"rows": rows},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
                except Exception as e:
                    self._send(500, json.dumps({"error": str(e)},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
        elif path == "/api/money-battle/diagnose":
            # 诊断东财出口是否可用，指导用户配置代理（手动触发，不走常规取数）
            self._send(200, json.dumps(ds.diagnose_fflow(), ensure_ascii=False).encode("utf-8"),
                       "application/json; charset=utf-8")
        elif path == "/api/money-battle":
            # 个股资金博弈：机构/主力/散户分时累计净额曲线
            q = self._query()
            code = ds.normalize_stock_code(q.get("code", ""))
            if not code:
                self._send(400, json.dumps({"error": "invalid code"},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            else:
                try:
                    ttl = 60  # 盘中 60s；收盘后数据稳定，缓存也够用
                    mb_key = "moneybattle:%s" % code

                    def build_mb():
                        data = ds.cache_get(mb_key, ttl)
                        if data is None:
                            data = ds.fetch_money_battle(code)
                            # 东财 fflow 偶发三域名同时断连；失败结果若进 60s 记忆缓存，
                            # 会把一次抖动放大成整分钟不可用，且无磁盘缓存的个股直接 502。
                            # 只缓存成功结果，让下次请求立即重试。
                            if not data.get("error"):
                                ds.cache_set(mb_key, data)
                        # 名称与资金数据解耦：个股名称走腾讯行情（不受东财限流影响）。
                        # 资金数据降级/失败时也要返回真实名称，前端才能在切换瞬间显示股票名。
                        if data.get("scope") != "market" and not code.startswith("sh000") \
                                and not code.startswith("sz399"):
                            nm = data.get("name") or ""
                            if not nm or nm.replace(".", "").isdigit():
                                real = _stock_name(code)
                                if real:
                                    data = dict(data)
                                    data["name"] = real
                        return data

                    body, status = swr_route(mb_key, build_mb)
                    self._send(status, body, "application/json; charset=utf-8")
                except Exception as e:
                    self._send(500, json.dumps({"error": str(e)},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
        elif path == "/api/sector-flow":
            # 多板块资金对比：一条线一个板块的主力净额累计分时
            q = self._query()
            kind = (q.get("kind") or "industry").lower()
            if kind not in ("industry", "concept"):
                kind = "industry"
            try:
                limit = int(q.get("limit") or 8)
            except (TypeError, ValueError):
                limit = 8
            try:
                # 失败结果不写内存缓存：东财限流恢复后前端下一次刷新即可重试，
                # 不用被 60s 的成功 TTL 拖住（成功才缓存）。
                ckey = "sectorflow:%s:%d" % (kind, limit)

                def build_sf():
                    data = ds.cache_get(ckey, 60)
                    if data is None:
                        data = ds.fetch_sector_flow_rank(kind, limit)
                        if not data.get("error"):
                            ds.cache_set(ckey, data)
                    return data

                body, status = swr_route(ckey, build_sf)
                self._send(status, body, "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/auction":
            # 集合竞价：阶段 + 汇总 + 全市场榜 + 关注标的 + 历史日期
            q = self._query()
            try:
                def _af(k):
                    try:
                        return float(q.get(k)) if q.get(k) not in (None, "") else None
                    except (TypeError, ValueError):
                        return None
                data = auc.build(date=q.get("date") or None,
                                 force=q.get("force") == "1",
                                 sort=q.get("sort") or "pct",
                                 pmin=_af("pmin"), pmax=_af("pmax"),
                                 min_amount=_af("minAmount") or 0.0)
                self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/auction/detail":
            # 个股竞价过程：通达信快照优先，腾讯轮询兜底
            q = self._query()
            code = ds.normalize_stock_code(q.get("code", ""))
            if not code:
                self._send(400, json.dumps({"error": "invalid code"},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            else:
                try:
                    data = auc.detail(code[-6:], date=q.get("date") or None)
                    self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
                except Exception as e:
                    self._send(500, json.dumps({"error": str(e)},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
        elif path == "/api/daytrade":
            # 日内做T监控：监控列表 + 信号 + 价差追踪 + 提醒
            q = self._query()
            force = q.get("force") == "1"
            try:
                data = dtr.scan(force=force)
                self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/daytrade/watchlist":
            try:
                self._send(200, json.dumps(dtr.list_stocks(), ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/daytrade/trades":
            try:
                self._send(200, json.dumps(dtr.list_trades(), ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/daytrade/chart":
            # 做T分时图：当日 m5 收盘/均价/量/MACD + 买卖点标注
            q = self._query()
            code = ds.normalize_stock_code(q.get("code", ""))
            if not code:
                self._send(400, json.dumps({"error": "invalid code"},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            else:
                try:
                    data = dtr.chart_data(code)
                    status = 200 if not data.get("error") else 502
                    self._send(status, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
                except Exception as e:
                    self._send(500, json.dumps({"error": str(e)},
                               ensure_ascii=False).encode("utf-8"),
                               "application/json; charset=utf-8")
        elif path == "/api/health":
            self._send(200, json.dumps({
                "ok": True, "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "tradeDate": ds.resolve_trade_date(),
            }, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        else:
            self._send(404, b"not found", "text/plain; charset=utf-8")

    def do_POST(self):
        path = self.path.split("?")[0]
        if path == "/api/watchlist":
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else b"{}"
                payload = json.loads(body.decode("utf-8") or "{}")
                date = _safe_date(payload.get("date")) or ds.resolve_trade_date()
                stocks = payload.get("stocks", [])
                data = _save_watchlist(date, stocks)
                _refresh_index_watch([date])
                self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except ValueError as e:
                # 已定格的历史决策不可改写
                self._send(409, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/watchlist/verify":
            try:
                qs = self._query()
                date = _safe_date(qs.get("date")) or ds.resolve_trade_date()
                force = qs.get("force") == "1"
                wl = _load_watchlist(date)
                mode = "final" if _is_market_closed() else "partial"
                with _key_lock("watch_verify_" + date):
                    res = wv.compute_result(date, wl.get("stocks") or [],
                                            mode=mode, force=force)
                _refresh_index_watch([date])
                self._send(200, json.dumps({
                    "date": date, "mode": mode, "result": res,
                    "message": "该日无自选记录" if res is None else "",
                }, ensure_ascii=False).encode("utf-8"),
                    "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/auction/watch":
            # 竞价关注标的：set 全量替换 / add / remove
            try:
                length = int(self.headers.get("Content-Length", 0))
                payload = json.loads((self.rfile.read(length) if length else b"{}").decode("utf-8") or "{}")
                action = (payload.get("action") or "set").lower()
                if action in ("add", "remove"):
                    codes = auc.list_watch().get("own") or []
                    code = str(payload.get("code") or "")
                    if action == "add" and code and code not in codes:
                        codes.append(code)
                    elif action in ("remove", "delete") and code in codes:
                        codes.remove(code)
                    res = auc.set_watch(codes)
                else:
                    res = auc.set_watch(payload.get("codes") or [])
                self._send(200, json.dumps(res, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/daytrade/watchlist":
            # 增删做T监控标的
            try:
                length = int(self.headers.get("Content-Length", 0))
                payload = json.loads((self.rfile.read(length) if length else b"{}").decode("utf-8") or "{}")
                action = (payload.get("action") or "add").lower()
                if action in ("remove", "delete"):
                    res = dtr.remove_stock(payload.get("code", ""))
                else:
                    res = dtr.add_stock(payload.get("code", ""), payload.get("name", ""),
                                        payload.get("cost") or 0, payload.get("shares") or 0)
                self._send(200, json.dumps(res, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/daytrade/trades":
            # 做T价差追踪：开T / 平T / 删除
            try:
                length = int(self.headers.get("Content-Length", 0))
                payload = json.loads((self.rfile.read(length) if length else b"{}").decode("utf-8") or "{}")
                action = (payload.get("action") or "open").lower()
                if action in ("close", "平T"):
                    res = dtr.close_trade(payload.get("id", ""), payload.get("price"),
                                          payload.get("time", ""))
                elif action in ("remove", "delete"):
                    res = dtr.remove_trade(payload.get("id", ""))
                else:
                    res = dtr.open_trade(payload.get("code", ""), payload.get("direction", "正T"),
                                         payload.get("price"), payload.get("time", ""),
                                         payload.get("target") or dtr.TARGET_DEFAULT)
                self._send(200, json.dumps(res, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/strategy-track":
            # POST 两用：新增（默认）/ 移除（action=remove）
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else b"{}"
                payload = json.loads(body.decode("utf-8") or "{}")
                if str(payload.get("action") or "").lower() == "remove":
                    ids = payload.get("ids")
                    if ids is None and payload.get("id"):
                        ids = [payload["id"]]
                    res = st.remove_positions(ids or [])
                else:
                    items = payload.get("items")
                    if items is None and payload.get("code"):
                        items = [payload]          # 单只也接受
                    res = st.add_positions(items or [])
                self._send(200, json.dumps(res, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/strategy-track/refresh":
            try:
                qs = self._query()
                force = qs.get("force") == "1"
                done = st.backfill_missing(closed=_is_market_closed(),
                                           today=ds.resolve_trade_date(),
                                           force=force)
                self._send(200, json.dumps({
                    "done": done, "snapshot": st.snapshot(),
                }, ensure_ascii=False).encode("utf-8"),
                    "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        elif path == "/api/review/note":
            try:
                length = int(self.headers.get("Content-Length", 0))
                body = self.rfile.read(length) if length else b"{}"
                payload = json.loads(body.decode("utf-8") or "{}")
                date = _safe_date(payload.get("date")) or ds.resolve_trade_date()
                content = payload.get("content", "")
                data = _save_review_note(date, content)
                self._send(200, json.dumps(data, ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
            except Exception as e:
                self._send(500, json.dumps({"error": str(e)},
                           ensure_ascii=False).encode("utf-8"),
                           "application/json; charset=utf-8")
        else:
            self._send(404, b"not found", "text/plain; charset=utf-8")


def bg_history_worker() -> None:
    """后台线程：每 10 分钟增量补一次历史序列。
    页面只展示最近 7 个交易日，但缓存保留 12 天（留缓冲，便于日后做分位参照）。"""
    while True:
        try:
            backfill_history.backfill(12, verbose=False)
        except Exception:
            pass
        time.sleep(600)


def bg_review_archiver() -> None:
    """后台线程：收盘后自动归档今日复盘（快照 + 统计索引）。

    解决「懒生成」的隐患：即使收盘后无人访问页面，也能保证每天存档，
    不丢数据。每 5 分钟检查一次；_archive_today_review 幂等，重复调用安全。
    启动时会先把旧版索引行补上自选/验证字段，保证 CSV 导出的列完整。
    """
    try:
        _refresh_index_watch(list(_load_review_index().keys()))
    except Exception:
        pass
    # 启动时做一次缺口检测 + 定向分级回补（默认只补 11/12，幂等）
    try:
        _run_targeted_backfill()
    except Exception:
        pass
    while True:
        try:
            _archive_today_review()
            # 补齐所有尚未定格的自选验证（隔几天才开机也能补上，不依赖当天在线）
            done = wv.backfill_missing(closed=_is_market_closed(),
                                       today=ds.resolve_trade_date())
            if done:
                _refresh_index_watch([r.get("date") for r in wv.list_results(0)])
            # 策略跟踪：T+1~T+7 逐日收益补算（与自选验证平行，不改其口径）
            try:
                st.backfill_missing(closed=_is_market_closed(),
                                    today=ds.resolve_trade_date())
            except Exception:
                pass
        except Exception:
            pass
        time.sleep(300)


def main() -> None:
    global PORT
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=PORT)
    ap.add_argument("--host", default="127.0.0.1",
                    help="监听地址。默认仅本机；需要局域网访问用 0.0.0.0")
    args = ap.parse_args()
    PORT = args.port

    # 启动即预热看盘快照（后台线程，不阻塞监听；首屏不再等上游串行取数）
    threading.Thread(target=warm_dashboard, daemon=True, name="dashwarm").start()
    # 启动即回填一次历史（后台线程，不阻塞服务）
    threading.Thread(target=bg_history_worker, daemon=True).start()
    # 收盘后自动归档今日复盘（快照 + 统计索引）
    threading.Thread(target=bg_review_archiver, daemon=True).start()
    # 集合竞价时段（09:15-09:25 / 14:57-15:00）自动轮询快照，非竞价时段空转
    auc.start_poller()

    # 双栈监听：浏览器访问 localhost 时会优先解析到 IPv6 的 ::1，
    # 只绑 IPv4 会导致 "localhost 连不上"。此处同时监听 ::1 与 127.0.0.1。
    servers = []
    host = args.host
    if host in ("127.0.0.1", "localhost"):
        try:
            class _DualStack(ThreadingHTTPServer):
                address_family = socket.AF_INET6
                daemon_threads = True

                def server_bind(self):
                    # 关闭 IPv6 v6only，允许同一个端口同时接受 IPv4 连接
                    try:
                        self.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
                    except OSError:
                        pass
                    return ThreadingHTTPServer.server_bind(self)

            s6 = _DualStack(("::1", PORT), Handler)
            servers.append(s6)
            print("  已监听 [::1]:%d (IPv6)" % PORT)
        except OSError as e:
            print("  IPv6 监听跳过: %s" % e)

    srv = ThreadingHTTPServer((host, PORT), Handler)
    servers.append(srv)

    print("=" * 62)
    print("  股票交易工作台 已启动")
    print("  地址: http://127.0.0.1:%d" % PORT)
    print("        http://localhost:%d" % PORT)
    print("  接口: http://127.0.0.1:%d/api/dashboard" % PORT)
    print("  按 Ctrl+C 停止")
    print("=" * 62)
    try:
        # IPv6 实例放后台线程，主线程跑 IPv4
        if len(servers) > 1:
            threading.Thread(target=servers[0].serve_forever, daemon=True).start()
        servers[-1].serve_forever()
    except KeyboardInterrupt:
        print("\n已停止")
        for s in servers:
            try:
                s.shutdown()
            except Exception:
                pass


if __name__ == "__main__":
    main()
