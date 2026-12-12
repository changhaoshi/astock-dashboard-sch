"""集合竞价监控（研究辅助工具，不构成投资建议）。

设计口径（2026-12-09 用户拍板）：
- 独立页面，含全市场竞价榜 / 个股过程图 / 关注标的 / 历史回看四块。
- 双数据源：东财 clist 全市场快照（涨幅、匹配价、竞价额）+ 腾讯批量行情（关注标的），
  通达信 0x056a 过程快照补「虚拟匹配量 / 未匹配量及方向」——免费源非逐笔，
  实测采样间隔中位数 6~9 秒，缺秒不插值，不以快照当成交明细。
- 09:15-09:20 可撤单、09:20-09:25 不可撤单、09:25 正式撮合、14:57-15:00 收盘竞价；
  非竞价时段展示状态与最近一次存档，不拿连续竞价价冒充竞价数据。
- 未匹配量拿不到就标「未公开」，不估算、不造数。
- 所有落盘集中 ds.data_root()/auction/，网页版/桌面版共享。
"""
from __future__ import annotations

import json
import os
import socket
import struct
import threading
import time
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

import data_sources as ds

DATA_SUB = "auction"
POLL_INTERVAL = 5           # 竞价时段快照轮询秒数
SNAP_TTL = 8                # 页面读快照的容差秒数
EM_HOSTS = ["61.push2.eastmoney.com", "push2.eastmoney.com",
            "push2his.eastmoney.com"]
TDX_HOSTS = ["115.238.90.165", "124.71.187.122", "122.51.120.217"]
TDX_PORT = 7709
TDX_TYPE_CALL_AUCTION = 0x056A
SINA_UT = "bd1d9ddb04089700cf9c27f6f7426281"

_LOCK = threading.RLock()
_POLL_STATE = {"last": 0.0, "running": False, "error": ""}
_POLL_THREAD = None


# ---------------------------------------------------------------- 落盘
def _dir(*parts: str) -> str:
    p = os.path.join(ds.data_root(), DATA_SUB, *parts)
    os.makedirs(p, exist_ok=True)
    return p


def _load(fp: str, default: Any) -> Any:
    try:
        with open(fp, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def _save(fp: str, obj: Any) -> None:
    tmp = fp + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, fp)


def _list_dates() -> List[str]:
    root = _dir("snapshots")
    try:
        return sorted((d for d in os.listdir(root)
                       if len(d) == 8 and d.isdigit()), reverse=True)
    except OSError:
        return []


def _fmt_hm(ss: str) -> str:
    """HHMMSS -> HH:MM:SS；异常值原样返回。"""
    if len(ss) == 6 and ss.isdigit():
        return ss[:2] + ":" + ss[2:4] + ":" + ss[4:]
    return ss


def history_index() -> List[Dict[str, Any]]:
    """历史存档索引：只读快照目录的文件名（不读文件内容），供前端分页列表用。

    每天竞价时段每 5s 落一个 HHMMSS.json，文件名即采集时点，所以快照数/时段
    从文件名即可得出，零额外网络与解析开销。
    """
    out: List[Dict[str, Any]] = []
    root = _dir("snapshots")
    for d in _list_dates():
        sdir = os.path.join(root, d)
        try:
            names = sorted(f[:-5] for f in os.listdir(sdir)
                           if f.endswith(".json") and len(f) == 11
                           and f[:6].isdigit())
        except OSError:
            names = []
        # 关注标的过程存档有无（不读内容，只看目录非空）
        has_process = False
        try:
            has_process = bool(os.listdir(_dir("process", d))) or \
                bool(os.listdir(_dir("tx", d)))
        except OSError:
            pass
        out.append({
            "date": d,
            "count": len(names),
            "first": _fmt_hm(names[0]) if names else "",
            "last": _fmt_hm(names[-1]) if names else "",
            "hasProcess": has_process,
        })
    return out


# ---------------------------------------------------------------- 阶段
def phase(now: Optional[time.struct_time] = None) -> Dict[str, Any]:
    """按 A 股交易时段判定竞价阶段；状态只描述时间，不描述数据新鲜度。"""
    t = now or time.localtime()
    if t.tm_wday >= 5:
        return {"key": "closed", "label": "非交易日", "inAuction": False,
                "seconds": 0, "note": "周末无集合竞价"}
    m = t.tm_hour * 60 + t.tm_min
    sec = t.tm_sec

    def left(target: int) -> int:
        return max(0, target - m * 60 - sec)

    if 9 * 60 + 15 <= m < 9 * 60 + 20:
        return {"key": "cancelable", "label": "可撤单阶段", "inAuction": True,
                "seconds": left(9 * 60 + 20), "note": "09:15-09:20 可撤单，虚假挂单较多"}
    if 9 * 60 + 20 <= m < 9 * 60 + 25:
        return {"key": "locked", "label": "不可撤单阶段", "inAuction": True,
                "seconds": left(9 * 60 + 25), "note": "09:20-09:25 不可撤单，挂单更真实"}
    if 9 * 60 + 25 <= m < 9 * 60 + 30:
        return {"key": "matched", "label": "开盘已撮合", "inAuction": False,
                "seconds": left(9 * 60 + 30), "note": "09:25 已产生开盘价，竞价过程结束"}
    if 14 * 60 + 57 <= m < 15 * 60:
        return {"key": "closing", "label": "收盘集合竞价", "inAuction": True,
                "seconds": left(15 * 60), "note": "14:57-15:00 收盘集合竞价"}
    if m < 9 * 60 + 15:
        return {"key": "preopen", "label": "盘前", "inAuction": False,
                "seconds": left(9 * 60 + 15), "note": "尚未进入集合竞价"}
    return {"key": "continuous", "label": "连续竞价", "inAuction": False,
            "seconds": 0, "note": "非竞价时段，展示最近一次竞价存档"}


# ---------------------------------------------------------------- 全市场快照
_UNIVERSE_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix="aucuni")
_SINA_LIST = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/"
              "json_v2.php/Market_Center.getHQNodeData"
              "?page=%d&num=100&sort=symbol&asc=1&node=hs_a")


def _sina_page(page: int) -> List[Dict[str, Any]]:
    req = urllib.request.Request(
        _SINA_LIST % page,
        headers={"User-Agent": "Mozilla/5.0",
                 "Referer": "https://finance.sina.com.cn/"})
    txt = urllib.request.urlopen(req, timeout=8).read().decode("gbk", "replace")
    arr = json.loads(txt) if txt.strip().startswith("[") else []
    out: List[Dict[str, Any]] = []
    for r in arr:
        if not isinstance(r, dict):
            continue
        code = str(r.get("code") or "")
        price = _num(r.get("trade"))
        pct = _num(r.get("changepercent"))
        if len(code) != 6 or not code.isdigit() or price is None or pct is None:
            continue
        out.append({
            "code": code, "name": str(r.get("name") or code),
            "price": price, "pct": pct,
            "amount": _num(r.get("amount")) or 0.0,
            "bid": _num(r.get("buy")), "ask": _num(r.get("sell")),
        })
    return out


def fetch_universe() -> Dict[str, Any]:
    """全市场竞价快照：新浪行情列表分页并发合并（每页 100 只）。

    竞价时段 trade=虚拟匹配价、changepercent=竞价涨幅、amount=竞价额；
    东财 clist 实测本机 Python/curl 均被断连，已不作为主路径。
    """
    merged: Dict[str, Dict[str, Any]] = {}
    errs: List[str] = []
    futures = {_UNIVERSE_POOL.submit(_sina_page, p): p for p in range(1, 61)}
    for fut in as_completed(futures):
        try:
            for r in fut.result():
                merged[str(r["code"])] = r
        except Exception as e:  # noqa: BLE001
            errs.append(str(e)[:80])
    if merged:
        return {"ok": True, "total": len(merged),
                "stocks": list(merged.values()), "time": time.strftime("%H:%M:%S"),
                "source": "新浪行情列表全市场分页合并（竞价期 trade=虚拟匹配价）",
                "scopeNote": "每页 100 只，60 页并发；空页跳过，不做插值"}
    return {"ok": False, "error": "; ".join(errs[:3]) or "全市场接口不可用"}


fetch_em_universe = fetch_universe  # 兼容旧调用名


def _num(v: Any) -> Optional[float]:
    try:
        if v is None or v in ("", "-"):
            return None
        return float(v)
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------- 通达信 0x056a
def _tdx_frame(code: str, msg_id: int = 2) -> bytes:
    """集合竞价请求帧：12 字节帧头 + (市场,0) + 6 位代码 + 20 字节尾部。"""
    ex = 1 if code[:1] in ("6", "9", "5") else 0
    suffix = bytes([0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0,
                    0, 0, 0, 0, 0xF4, 0x01, 0, 0])
    data = bytes([ex, 0]) + code.encode("ascii") + suffix
    ln = len(data) + 2
    return (bytes([0x0C]) + struct.pack("<I", msg_id) + bytes([0x01])
            + struct.pack("<H", ln) + struct.pack("<H", ln)
            + struct.pack("<H", TDX_TYPE_CALL_AUCTION) + data)


def _tdx_read_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        part = sock.recv(n - len(buf))
        if not part:
            raise EOFError("connection closed")
        buf += part
    return buf


def tdx_call_auction(code: str, timeout: float = 2.5) -> Dict[str, Any]:
    """取当日 09:15-09:25 竞价过程快照（免费源，非逐笔）。

    返回 records: [{time, price, matchedLots, unmatchedLots, side}]。
    响应不回显请求代码/日期，调用方必须标注「按请求指定，响应未回显」。
    """
    if not (len(code) == 6 and code.isdigit()):
        return {"ok": False, "error": "invalid code"}
    frame = _tdx_frame(code)
    last_err = ""
    for host in TDX_HOSTS:
        s = None
        try:
            s = socket.create_connection((host, TDX_PORT), timeout=timeout)
            s.settimeout(timeout)
            s.sendall(frame)
            prefix = _tdx_read_exact(s, 4)
            if prefix != bytes([0xB1, 0xCB, 0x74, 0x00]):
                last_err = "bad response prefix"
                continue
            head = _tdx_read_exact(s, 12)
            zlen = struct.unpack_from("<H", head, 6)[0]
            rawlen = struct.unpack_from("<H", head, 8)[0]
            body = _tdx_read_exact(s, zlen)
            if zlen != rawlen:
                body = zlib.decompress(body)
            if len(body) < 2:
                last_err = "empty body"
                continue
            count = struct.unpack_from("<H", body, 0)[0]
            recs: List[Dict[str, Any]] = []
            for i in range(count):
                off = 2 + i * 16
                if off + 16 > len(body):
                    break
                mins = struct.unpack_from("<H", body, off)[0]
                price = struct.unpack_from("<f", body, off + 2)[0]
                matched = struct.unpack_from("<I", body, off + 6)[0]
                unmatched = struct.unpack_from("<i", body, off + 10)[0]
                sec = body[off + 15]
                if not (0 <= price < 100000) or mins > 1440:
                    continue
                side = "buy" if unmatched > 0 else ("sell" if unmatched < 0 else "balanced")
                recs.append({
                    "time": "%02d:%02d:%02d" % (mins // 60, mins % 60, sec),
                    "price": round(price, 3),
                    "matchedLots": int(matched),
                    "unmatchedLots": int(abs(unmatched)),
                    "side": side,
                })
            if recs:
                recs.sort(key=lambda r: r["time"])
                return {"ok": True, "host": host, "records": recs,
                        "source": "通达信 0x056a 竞价过程快照（免费、非逐笔）",
                        "identityNote": "协议响应不回显代码与日期，按请求指定"}
            last_err = "no auction record"
        except Exception as e:  # noqa: BLE001
            last_err = str(e)[:120]
        finally:
            if s is not None:
                try:
                    s.close()
                except Exception:
                    pass
    return {"ok": False, "error": last_err or "通达信主站均不可用"}


# ---------------------------------------------------------------- 关注标的
def list_watch() -> Dict[str, Any]:
    fp = os.path.join(_dir(), "watch.json")
    d = _load(fp, {"codes": [], "updatedAt": ""})
    codes = [str(c) for c in (d.get("codes") or []) if len(str(c)) == 6]
    # 默认并入做T监控列表，避免两处重复维护（用户设计稿要求复用）
    try:
        import day_trade as dtr
        for s in dtr.list_stocks().get("stocks") or []:
            c = str(s.get("code") or "")
            if len(c) == 6 and c not in codes:
                codes.append(c)
    except Exception:
        pass
    return {"codes": codes, "own": d.get("codes") or [], "updatedAt": d.get("updatedAt") or ""}


def set_watch(codes: List[str]) -> Dict[str, Any]:
    clean = []
    for c in codes or []:
        c = str(c).strip()
        if len(c) == 6 and c.isdigit() and c not in clean:
            clean.append(c)
    fp = os.path.join(_dir(), "watch.json")
    with _LOCK:
        _save(fp, {"codes": clean, "updatedAt": time.strftime("%Y-%m-%d %H:%M:%S")})
    return {"ok": True, "codes": clean}


# ---------------------------------------------------------------- 采集
def poll_once(force: bool = False) -> Dict[str, Any]:
    """竞价时段采一轮：全市场快照 + 关注标的过程（腾讯轮询 / 通达信增强）。"""
    ph = phase()
    with _POLL_STATE_LOCK:
        if not force and time.time() - _POLL_STATE["last"] < POLL_INTERVAL:
            return {"skipped": True}
        if _POLL_STATE["running"]:
            return {"skipped": True, "reason": "running"}
        _POLL_STATE["running"] = True
    try:
        if not ph["inAuction"]:
            return {"skipped": True, "reason": "not in auction", "phase": ph}
        uni = fetch_universe()
        date = time.strftime("%Y%m%d")
        tmark = time.strftime("%H%M%S")
        result: Dict[str, Any] = {"date": date, "time": tmark,
                                  "phase": ph["key"], "universe": uni["ok"],
                                  "tx": {}, "tdx": {}}
        if uni.get("ok"):
            snap = {"date": date, "time": tmark, "phase": ph["key"],
                    "source": uni["source"], "host": uni.get("host"),
                    "total": uni["total"], "stocks": uni["stocks"]}
            _save(os.path.join(_dir("snapshots", date), tmark + ".json"), snap)
            # 关注标的轮询过程：优先用本轮全市场结果；ETF 不在新浪 hs_a 节点，
            # 用腾讯批量行情补齐（同一请求，不逐只轮询）。
            by = {str(r.get("code")): r for r in uni["stocks"]}
            watch_codes = list_watch().get("codes")[:20]
            missing = [c for c in watch_codes if c not in by]
            if missing:
                try:
                    txq = ds._batch_stock_quotes(missing, fast=True)
                    for c, q in txq.items():
                        by[str(c)] = {"code": str(c), "name": q.get("name") or str(c),
                                      "price": q.get("price"), "pct": q.get("pct"),
                                      "amount": 0.0, "bid": None, "ask": None}
                except Exception:
                    pass
            for code in watch_codes:
                r = by.get(code)
                if not r:
                    continue
                fp = os.path.join(_dir("tx", date), code + ".jsonl")
                line = {"time": tmark, "price": r.get("price"), "pct": r.get("pct"),
                        "bid": r.get("bid"), "ask": r.get("ask"),
                        "amount": r.get("amount")}
                try:
                    with open(fp, "a", encoding="utf-8") as f:
                        f.write(json.dumps(line, ensure_ascii=False) + "\n")
                    result["tx"][code] = 1
                except OSError:
                    result["tx"][code] = 0
        else:
            result["error"] = uni.get("error")
        # 通达信过程快照增强（失败不影响腾讯轮询结果；主站响应不稳定，限时 2.5s）
        for code in list_watch().get("codes")[:1]:
            p = tdx_call_auction(code)
            if p.get("ok"):
                payload = {"code": code, "date": date,
                           "fetchedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
                           "source": p["source"], "identityNote": p["identityNote"],
                           "records": p["records"]}
                _save(os.path.join(_dir("process", date), code + ".json"), payload)
                result["tdx"][code] = len(p["records"])
            else:
                result["tdx"][code] = 0
        return result
    except Exception as e:  # noqa: BLE001
        with _POLL_STATE_LOCK:
            _POLL_STATE["error"] = str(e)[:200]
        return {"error": str(e)[:200]}
    finally:
        with _POLL_STATE_LOCK:
            _POLL_STATE["last"] = time.time()
            _POLL_STATE["running"] = False


_POLL_STATE_LOCK = threading.Lock()


def _poller() -> None:
    while True:
        try:
            if phase().get("inAuction"):
                poll_once()
        except Exception:
            pass
        time.sleep(POLL_INTERVAL)


def start_poller() -> None:
    global _POLL_THREAD
    if _POLL_THREAD and _POLL_THREAD.is_alive():
        return
    _POLL_THREAD = threading.Thread(target=_poller, daemon=True,
                                    name="auction-poll")
    _POLL_THREAD.start()


# ---------------------------------------------------------------- 读取/加工
def _latest_snapshot(date: str) -> Optional[Dict[str, Any]]:
    root = _dir("snapshots", date)
    try:
        names = sorted((f for f in os.listdir(root) if f.endswith(".json")),
                       reverse=True)
    except OSError:
        return None
    for name in names:
        d = _load(os.path.join(root, name), None)
        if d and d.get("stocks"):
            return d
    return None


def _limit_up(code: str, pct: float) -> bool:
    if code.startswith(("300", "301", "688", "689")):
        return pct >= 19.5
    if code.startswith(("8", "4", "9")):
        return pct >= 29.5
    return pct >= 9.5


def summary(snap: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    rows = (snap or {}).get("stocks") or []
    if not rows:
        return {"high": 0, "low": 0, "flat": 0, "amount": 0.0,
                "limitUp": 0, "total": 0, "available": False}
    amount = sum(float(r.get("amount") or 0) for r in rows)
    return {
        "high": sum(1 for r in rows if (r.get("pct") or 0) > 0),
        "low": sum(1 for r in rows if (r.get("pct") or 0) < 0),
        "flat": sum(1 for r in rows if (r.get("pct") or 0) == 0),
        "amount": round(amount / 1e8, 2),
        "limitUp": sum(1 for r in rows
                       if _limit_up(str(r.get("code") or ""),
                                    float(r.get("pct") or 0))),
        "total": len(rows), "available": True,
    }


def ranking(date: Optional[str] = None, sort: str = "pct",
            pmin: Optional[float] = None, pmax: Optional[float] = None,
            min_amount: float = 0.0, limit: int = 60) -> Dict[str, Any]:
    date = date or time.strftime("%Y%m%d")
    snap = _latest_snapshot(date)
    rows = list((snap or {}).get("stocks") or [])
    if pmin is not None:
        rows = [r for r in rows if (r.get("pct") or 0) >= pmin]
    if pmax is not None:
        rows = [r for r in rows if (r.get("pct") or 0) <= pmax]
    if min_amount:
        rows = [r for r in rows if (r.get("amount") or 0) >= min_amount]
    key = {"amount": "amount", "code": "code"}.get(sort, "pct")
    rows.sort(key=lambda r: (r.get(key) if key != "code" else str(r.get(key)) or ""),
              reverse=key != "code")
    return {"date": date, "snapshotTime": (snap or {}).get("time") or "",
            "source": (snap or {}).get("source") or "",
            "rows": rows[:limit], "total": len(rows)}


def detail(code: str, date: Optional[str] = None) -> Dict[str, Any]:
    """个股过程：通达信快照优先，腾讯轮询次之；两者都无则明示未公开。"""
    date = date or time.strftime("%Y%m%d")
    fp = os.path.join(_dir("process", date), code + ".json")
    p = _load(fp, None)
    if p and p.get("records"):
        recs = [dict(r, kind="tdx") for r in p["records"]]
        return {"code": code, "date": date, "ok": True, "records": recs,
                "source": p.get("source") or "", "identityNote": p.get("identityNote") or "",
                "fetchedAt": p.get("fetchedAt") or "", "matched": len(recs),
                "hasUnmatched": True,
                "precisionNote": "采样快照，非逐笔委托；缺秒不插值"}

    # 腾讯轮询兜底：只有虚拟匹配价/涨幅/买卖一，未匹配量一律不造数。
    tx: List[Dict[str, Any]] = []
    tfp = os.path.join(_dir("tx", date), code + ".jsonl")
    try:
        with open(tfp, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                tx.append({"time": d.get("time") or "", "price": d.get("price"),
                           "pct": d.get("pct"), "bid": d.get("bid"),
                           "ask": d.get("ask"), "amount": d.get("amount"),
                           "kind": "tx"})
    except OSError:
        pass
    if tx:
        return {"code": code, "date": date, "ok": True, "records": tx,
                "source": "新浪/腾讯行情轮询快照（竞价时段每 5 秒）",
                "matched": len(tx), "hasUnmatched": False,
                "precisionNote": "仅虚拟匹配价与买卖一；未匹配量该源不提供，不估算"}
    return {"code": code, "date": date, "ok": False,
            "reason": "该日无竞价过程存档（免费源不保证历史覆盖）",
            "records": [], "source": "", "matched": 0, "hasUnmatched": False}


def build(date: Optional[str] = None, force: bool = False, sort: str = "pct",
          pmin: Optional[float] = None, pmax: Optional[float] = None,
          min_amount: float = 0.0) -> Dict[str, Any]:
    """页面一次性取数：阶段 + 汇总 + 榜单 + 关注标的 + 可选历史日期。"""
    ph = phase()
    date = date or time.strftime("%Y%m%d")
    collecting = False
    if ph["inAuction"] and force:
        threading.Thread(target=poll_once, kwargs={"force": True},
                         daemon=True, name="auc-force").start()
        collecting = True
    snap = _latest_snapshot(date)
    if snap is None and ph["inAuction"]:
        threading.Thread(target=poll_once, kwargs={"force": True},
                         daemon=True, name="auc-first").start()
        collecting = True
    rank = ranking(date=date, sort=sort, pmin=pmin, pmax=pmax,
                   min_amount=min_amount)
    hist = history_index()
    watch = list_watch().get("codes") or []
    attention = []
    if snap:
        by_code = {str(r.get("code")): r for r in snap.get("stocks") or []}
        missing = [c for c in watch if c not in by_code]
        if missing:
            try:
                txq = ds._batch_stock_quotes(missing, fast=True)
                for c, q in txq.items():
                    by_code[str(c)] = {"code": str(c), "name": q.get("name") or str(c),
                                       "price": q.get("price"), "pct": q.get("pct"),
                                       "amount": 0.0, "bid": None, "ask": None}
            except Exception:
                pass
        for c in watch:
            r = by_code.get(c)
            if r:
                attention.append(r)
            else:
                attention.append({"code": c, "name": c, "price": None,
                                  "pct": None, "amount": 0.0})
    return {
        "date": date, "time": time.strftime("%Y-%m-%d %H:%M:%S"),
        "phase": ph, "snapshotTime": (snap or {}).get("time") or "",
        "summary": summary(snap), "ranking": rank,
        "attention": attention, "watch": watch,
        "dates": [r["date"] for r in hist],   # 兼容旧调用
        "history": hist,
        "poll": dict(_POLL_STATE),
        "collecting": collecting,
        "meta": {
            "source": "全市场：新浪行情列表；过程：腾讯轮询快照 + 通达信 0x056a 增强（免费、非逐笔）",
            "caliber": "虚拟匹配价/量不是成交；未匹配量无源标「未公开」；09:25 正式开盘价单列；缺秒不插值",
        },
    }


if __name__ == "__main__":
    import pprint
    pprint.pp(build())
