# -*- coding: utf-8 -*-
"""补 ST 涨跌停家数。

**当前状态：未启用**（server.py 的 USE_ST_LIMIT = False）。
用户 2026-12-02 明确「涨跌停家数不考虑 ST」，所以页面上直接用东财池子数并标注「不含ST」。
本模块保留可用：把 USE_ST_LIMIT 改成 True 即可叠加 ST，但前端文案要同步改成「含ST」。


东财 getTopicZTPool / getTopicDTPool 两个池子**都排除 ST 股**。
2026-12-02 实测：涨停池 44 家、其中 ST 0 家；当天 ST科蓝（300663）一字跌停 -19.95%，
跌停池却返回 0 家 —— 页面显示"跌停 0 家"，实际有 1 家，用户一眼就看出不对。

这里用「涨/跌榜前 N + 交易所涨跌停价」只补 ST 那一段：
  · clist 取涨幅榜、跌幅榜各 3 页（东财每页上限就是 100 条，pz=200 也只回 100）
  · 只对名称含 ST 的少量样本查腾讯行情（通常 20 只左右，一次批量够）
  · 腾讯字段 47 = 涨停价、48 = 跌停价（交易所给出），现价 == 该价 即判定封板

**不要用「昨收 × 5%」去猜 ST 的限制**：ST 的涨跌幅并不统一。实测 ST科蓝（创业板）
限制 20%、*ST亿晶（主板）限制 10%，按 5% 猜会把一堆 -5% 的普跌误判成跌停
（2026-12-02 排查时踩过这个坑，一口气误报 17 只）。
"""

import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional

import data_sources as ds

RANK_PAGES = 3          # 涨/跌榜各取 3 页 = 300 只，覆盖到 ±2~4%，ST 的 5%/20% 边都在范围内
TTL = 90                # 缓存 90 秒：dashboard 15 秒刷一次，不必每次都重拉
_CACHE: Dict[str, Any] = {}


def _disk_path() -> str:
    d = os.path.join(ds.CACHE_DIR, "st_limit")
    try:
        os.makedirs(d, exist_ok=True)
    except Exception:
        pass
    return os.path.join(d, "%s.json" % time.strftime("%Y%m%d"))


def _save_disk(val: Dict[str, Any]) -> None:
    try:
        p = _disk_path()
        with open(p + ".tmp", "w", encoding="utf-8") as f:
            json.dump(val, f, ensure_ascii=False)
        os.replace(p + ".tmp", p)
    except Exception:
        pass


def _load_disk() -> Optional[Dict[str, Any]]:
    """读当天最后一次成功的结果。仅当天有效，跨日不继承。"""
    try:
        with open(_disk_path(), encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) and "ztST" in d else None
    except Exception:
        return None


SINA_RANK = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
             "Market_Center.getHQNodeData?page=%d&num=100&sort=changepercent"
             "&asc=%d&node=hs_a&symbol=&_s_r_a=page")


def _rank(asc: bool, pages: int = RANK_PAGES) -> List[Dict[str, Any]]:
    """取涨/跌榜前若干页（新浪 hs_a，按涨跌幅排序）。

    用新浪而不是东财 clist：东财 clist 限流极严，2026-12-02 盘中连续失败，
    而新浪这个接口稳定、一页 100 条、不限流。

    `asc=True` → 跌幅榜（新浪 asc=1 是升序，首个就是跌得最惨的）；
    `asc=False` → 涨幅榜（新浪 asc=0 降序）。

    **首屏拿不到就抛异常**，不能返回空列表 —— 否则上层会当成「一只 ST 涨跌停都没有」，
    静默把 0 写进缓存（11:40 就这么错过：ST科蓝 明明还一字跌停，家数却显示 0）。
    """
    rows: List[Dict[str, Any]] = []
    for pn in range(1, pages + 1):
        arr = None
        for _ in range(3):
            try:
                arr = ds.http_get_json(SINA_RANK % (pn, 1 if asc else 0),
                                       referer="https://finance.sina.com.cn/")
                if isinstance(arr, list) and arr:
                    break
            except Exception:
                pass
            arr = None
            time.sleep(1.0)
        if not arr:
            if pn == 1:
                raise RuntimeError("榜单首屏未取到")
            break
        rows.extend(arr)
        if len(arr) < 100:
            break
        time.sleep(0.35)
    return rows


def _quote(syms: List[str]) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}

    def one(chunk: List[str]):
        try:
            txt = ds.http_get("https://qt.gtimg.cn/q=" + ",".join(chunk))
        except Exception:
            return []
        got = []
        for line in txt.strip().split(";"):
            if "=" not in line:
                continue
            f = line.split("=", 1)[1].strip('"').split("~")
            if len(f) < 49:
                continue
            try:
                got.append({"code": f[2], "name": f[1],
                            "price": float(f[3] or 0), "chg": float(f[32] or 0),
                            "upPrice": float(f[47] or 0), "dnPrice": float(f[48] or 0)})
            except Exception:
                pass
        return got

    chunks = [syms[i:i + 50] for i in range(0, len(syms), 50)]
    with ThreadPoolExecutor(max_workers=3) as ex:
        for got in ex.map(one, chunks):
            for x in got:
                out[x["code"]] = x
    return out


def _st_hits(asc: bool) -> List[Dict[str, Any]]:
    rows = _rank(asc)
    st = [r for r in rows if "ST" in str(r.get("name") or r.get("f14") or "")]
    if not st:
        return []
    codes = [str(r.get("code") or r.get("f12")) for r in st]
    syms = [("sh" if c[0] in "56" else "sz") + c for c in codes]
    q = _quote(syms)
    hits = []
    for r, code in zip(st, codes):
        x = q.get(code)
        if not x:
            continue
        edge = x["upPrice"] if not asc else x["dnPrice"]
        if edge > 0 and abs(x["price"] - edge) <= 0.005:
            hits.append(x)
    return hits


def st_limits(force: bool = False) -> Optional[Dict[str, Any]]:
    """返回 ST 的涨跌停补充数。

    {"ztST": 1, "dtST": 1, "ztSTList": [...], "dtSTList": [...], "checkedAt": "11:20:05"}

    网络失败返回 None，调用方应保持原有（池子）数字不动。
    """
    now = time.time()
    if not force and _CACHE.get("ts") and now - _CACHE["ts"] < TTL:
        return _CACHE.get("val")
    try:
        up = _st_hits(False)
        dn = _st_hits(True)
    except Exception:
        # 拉取失败：依次退回「本进程上次成功」→「磁盘上今天最后一次成功」→ None。
        # **绝不能返回 0** —— 那等于把「没查到」说成「今天没有 ST 涨跌停」。
        return _CACHE.get("val") or _load_disk()

    val = {
        "ztST": len(up),
        "dtST": len(dn),
        "ztSTList": [{"code": x["code"], "name": x["name"],
                      "chg": round(x["chg"], 2)} for x in up],
        "dtSTList": [{"code": x["code"], "name": x["name"],
                      "chg": round(x["chg"], 2)} for x in dn],
        "checkedAt": time.strftime("%H:%M:%S"),
        "stale": False,
    }
    _CACHE["ts"] = now
    _CACHE["val"] = val
    _save_disk(val)
    return val
