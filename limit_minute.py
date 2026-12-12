# -*- coding: utf-8 -*-
"""limit_minute.py —— 逐分钟「当前封板家数」采样，用于看情绪拐点。

为什么单独存一份
----------------
`limitIntraday` 那条曲线是「按首次封板时间累计」的阶梯线，语义是"截至此刻共有
多少家封过板"，数学上单调不减。炸板再多家数也不会掉下来，所以看不出情绪转弱。
数据源只给 fbt（首次封板）/ lbt（末次封板）两个时间戳，还原不了"封→炸→回封"
的中间过程，因此只能把每个时点的实时家数记下来。

采样方式：dashboard 组装完成后顺手记一条（前端 15 秒刷一次，天然够密）。
不另起线程、不额外打接口。代价是「页面不开就没有采样」——这是有意的取舍：
宁可数据稀，也不空转和重复请求外部接口。

存储：<data>/limit_minute/<YYYYMMDD>.json
      {"date": "20261130", "points": [[HHMM, zt, dt, ztOpen], ...]}
      每天首次写入时自动清理旧文件，只保留当天（KEEP_DAYS=1）。
"""
from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional

import data_sources as ds

# 注意：这里是「从 0 点起的分钟数」，不是 HHMM 数值。
# 09:25 = 565、15:01 = 901（session 里 limitIntraday 的 minute 字段同口径）。
OPEN_MIN = 9 * 60 + 25      # 565
CLOSE_MIN = 15 * 60 + 1     # 901

# 同一分钟内前端会请求 4 次（15 秒一次），值没变就不重复写盘。
# 进程重启后这张表为空，最多多写一次，不影响正确性。
_WRITE_GUARD: Dict[str, tuple] = {}
_PURGED: Dict[str, str] = {}      # 每天只清理一次

# 采样文件只保留最近几天：这条曲线是「当天用」的，历史日期没有回看需求，
# 留着只会越积越多。按用户要求默认只保留当天（改成 2/3 可回看最近几天）。
KEEP_DAYS = 1


def _dir() -> str:
    d = os.path.join(ds.CACHE_DIR, "limit_minute")
    os.makedirs(d, exist_ok=True)
    return d


def path_of(date: str) -> str:
    return os.path.join(_dir(), "%s.json" % date)


def load(date: str) -> Dict[str, Any]:
    """读取当日采样；没有则返回空结构（不造数）。"""
    if not date:
        return {"date": "", "points": []}
    p = path_of(date)
    if not os.path.exists(p):
        return {"date": date, "points": []}
    try:
        with open(p, "r", encoding="utf-8") as f:
            data = json.load(f)
        pts = data.get("points")
        if isinstance(pts, list):
            return {"date": data.get("date") or date, "points": pts}
    except Exception:
        pass
    return {"date": date, "points": []}


def purge(keep: str = "", keep_days: int = KEEP_DAYS) -> int:
    """删除旧采样文件，只保留 keep 当天（及可选的前 N-1 天）。返回删除个数。

    只在 record 里调用，且每天一次 —— load/summary 不动磁盘，
    否则查一次历史日期就把当天数据删了。
    """
    d = _dir()
    try:
        names = [fn for fn in os.listdir(d)
                 if fn.endswith(".json") or fn.endswith(".tmp")]
    except Exception:
        return 0
    stems = sorted({fn.split(".")[0] for fn in names}, reverse=True)
    allow = set()
    if keep:
        allow.add(keep)
    for st in stems:                       # 再补最近 N-1 天
        if len(allow) >= max(1, keep_days):
            break
        allow.add(st)
    n = 0
    for fn in names:
        # .tmp 是写盘的中间态，残留即垃圾，无条件删（不参与日期保留）
        if not fn.endswith(".tmp") and fn.split(".")[0] in allow:
            continue
        try:
            os.remove(os.path.join(d, fn))
            n += 1
        except Exception:
            pass
    return n


def record(date: str, hhmm: str, zt: int, dt: int,
           zt_open: int = 0) -> bool:
    """记一条采样。同一分钟内重复调用只覆盖该分钟的值（用最新家数）。

    返回 True 表示写入成功。任何异常都吞掉 —— 采样失败不该影响 dashboard。
    """
    try:
        if not date:
            return False
        t = str(hhmm or "").strip()
        if len(t) == 3:
            t = "0" + t
        if len(t) != 4 or not t.isdigit():
            return False
        m = int(t[:2]) * 60 + int(t[2:])
        if m < OPEN_MIN or m > CLOSE_MIN:
            return False
        guard = (t, int(zt or 0), int(dt or 0), int(zt_open or 0))
        if _WRITE_GUARD.get(date) == guard:
            return True
        data = load(date)
        pts: List[List[int]] = data.get("points") or []
        row = list(guard)
        if pts and str(pts[-1][0]) == t:
            pts[-1] = row
        else:
            pts.append(row)
        data = {"date": date, "points": pts}
        p = path_of(date)
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, p)
        _WRITE_GUARD[date] = guard
        if _PURGED.get("last") != date:    # 每天首次写入时清一次旧文件
            purge(date)
            _PURGED["last"] = date
        return True
    except Exception:
        return False


def summary(date: str) -> Optional[Dict[str, Any]]:
    """当日拐点摘要：峰值、现价、自高点回落。样本不足时返回 None。"""
    data = load(date)
    pts = data.get("points") or []
    if len(pts) < 2:
        return None
    vals = [int(p[1]) for p in pts]
    hi = max(vals)
    last = vals[-1]
    hi_at = str(pts[vals.index(hi)][0])
    drop = hi - last
    return {
        "date": date,
        "points": len(pts),
        "last": last,
        "peak": hi,
        "peakAt": hi_at,
        "drop": drop,
        "dropPct": round(drop / hi * 100, 1) if hi else 0.0,
        "lastAt": str(pts[-1][0]),
        "dtLast": int(pts[-1][2]),
    }
