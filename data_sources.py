# -*- coding: utf-8 -*-
"""
data_sources.py —— 多数据源适配层

设计要点（基于实际连通性探测结论）：
  1. 东财 push2 / push2his 极易触发 IP 级限流（返回空响应），
     故所有东财接口都必须走「重试 + 指数退避 + 磁盘缓存」三重保护。
  2. 主源与备源物理隔离，避免同一故障域：
       指数快照  → 腾讯 gtimg  ⟶ 备: 新浪 sinajs
       指数分时  → 腾讯 ifzq   ⟶ 备: 同花顺 zs_
       板块分时  → 同花顺 d.10jqka ⟶ 备: 东财 push2his
       板块排行  → 同花顺 thshy  ⟶ 备: 新浪 newSinaHy
       涨停/跌停 → 东财 push2ex ⟶ 备: 同花顺 limit_up_pool
  3. 所有 HTTP 请求强制串行 + 节流，规避并发探测触发的封禁。
"""
from __future__ import annotations

import gzip
import io
import json
import os
import re
import shutil
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")
SSL_CTX = ssl.create_default_context()

def _is_frozen() -> bool:
    """是否运行在 PyInstaller 打包后的可执行文件中。"""
    return bool(getattr(sys, "frozen", False))


def _detect_base_dir() -> str:
    """资源根目录。

    打包后（PyInstaller）源码被解包到临时目录 sys._MEIPASS，
    index.html / vendor 都在那里；开发态则是脚本所在目录。"""
    if _is_frozen() and hasattr(sys, "_MEIPASS"):
        return sys._MEIPASS
    return os.path.dirname(os.path.abspath(__file__))


def data_root() -> str:
    """统一用户数据目录。

    网页版、桌面版、命令行脚本全部指向同一个目录，避免「桌面版打开看不到
    历史复盘/笔记/自选」以及「从 core/ 目录跑脚本找不到存档」的问题。
    可用环境变量 ASTOCK_DATA_DIR 覆盖（便于测试与多实例隔离）。
    """
    env = os.environ.get("ASTOCK_DATA_DIR", "").strip()
    if env:
        return os.path.abspath(os.path.expanduser(env))
    if sys.platform == "darwin":
        root = os.path.expanduser("~/Library/Application Support")
    elif sys.platform.startswith("win"):
        root = os.environ.get("APPDATA", os.path.expanduser("~"))
    else:
        root = os.environ.get("XDG_DATA_HOME",
                              os.path.expanduser("~/.local/share"))
    return os.path.join(root, "股票交易工作台", "data")


def _legacy_cache_dirs(base: str) -> List[str]:
    """旧版缓存目录候选（按优先级）。

    迁移只复制、不删除、不覆盖；标记文件用于记录，但每次启动仍做一次
    「只补目标缺失文件」的增量扫描，防止旧版程序后来又写入了新数据。
    """
    out = [os.path.join(base, ".cache")]
    parent = os.path.dirname(base)
    for name in ("web", "desktop", "core"):
        out.append(os.path.join(parent, name, ".cache"))
    if sys.platform == "darwin":
        out.append(os.path.expanduser(
            "~/Library/Application Support/AStockDashboard/.cache"))
    elif sys.platform.startswith("win"):
        out.append(os.path.join(
            os.environ.get("APPDATA", os.path.expanduser("~")),
            "AStockDashboard", ".cache"))
    else:
        out.append(os.path.expanduser("~/.local/share/AStockDashboard/.cache"))
    seen, uniq = set(), []
    for p in out:
        p = os.path.abspath(p)
        if p not in seen and os.path.isdir(p):
            seen.add(p)
            uniq.append(p)
    return uniq


def _migrate_legacy_caches(target: str, sources: List[str]) -> int:
    """把旧缓存增量搬到统一目录；返回复制的文件数。"""
    copied = 0
    for src in sources:
        if os.path.abspath(src) == os.path.abspath(target):
            continue
        for root, dirs, files in os.walk(src):
            # 跳过临时文件与迁移标记
            dirs[:] = [x for x in dirs if not x.startswith(".")]
            rel = os.path.relpath(root, src)
            dst_dir = target if rel == "." else os.path.join(target, rel)
            for fn in files:
                if fn.endswith((".tmp", ".log")) or fn.startswith("."):
                    continue
                dst = os.path.join(dst_dir, fn)
                if os.path.exists(dst):
                    continue          # 不覆盖新目录里已有的数据
                try:
                    os.makedirs(dst_dir, exist_ok=True)
                    shutil.copy2(os.path.join(root, fn), dst)
                    copied += 1
                except OSError:
                    continue
    return copied


def _detect_cache_dir(base: str) -> str:
    """缓存目录：统一到 data_root()，并在启动时迁移旧目录。"""
    d = data_root()
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = os.path.join(base, ".cache")
        os.makedirs(d, exist_ok=True)
        return d
    try:
        copied = _migrate_legacy_caches(d, _legacy_cache_dirs(base))
        mark = os.path.join(d, ".migrated_v2")
        if copied or not os.path.exists(mark):
            with open(mark, "w", encoding="utf-8") as f:
                json.dump({"at": time.strftime("%Y-%m-%d %H:%M:%S"),
                           "copied": copied, "target": d}, f,
                          ensure_ascii=False)
    except Exception:
        pass
    return d


BASE_DIR = _detect_base_dir()
CACHE_DIR = _detect_cache_dir(BASE_DIR)
os.makedirs(CACHE_DIR, exist_ok=True)

# ---------------------------------------------------------------- 节流器

class _Throttle:
    """全局串行节流：保证同一时刻只有一个外部请求在飞。"""

    def __init__(self, min_interval: float = 0.45):
        self._lock = threading.Lock()
        self._min = min_interval
        self._last = 0.0

    def wait(self) -> None:
        with self._lock:
            gap = time.time() - self._last
            if gap < self._min:
                time.sleep(self._min - gap)
            self._last = time.time()


THROTTLE = _Throttle(min_interval=0.45)


# ---------------------------------------------------------------- HTTP

class FetchError(Exception):
    pass


def http_get(url: str, referer: str = "https://quote.eastmoney.com/",
             timeout: int = 12, encoding: str = "utf-8",
             retries: int = 3) -> str:
    """带重试与退避的 GET。空响应视为失败（东财限流的典型表现）。"""
    last_err: Optional[Exception] = None
    for attempt in range(retries):
        THROTTLE.wait()
        req = urllib.request.Request(url, headers={
            "User-Agent": UA,
            "Referer": referer,
            "Accept": "*/*",
            "Accept-Language": "zh-CN,zh;q=0.9",
            "Accept-Encoding": "gzip, deflate",
        })
        try:
            with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.GzipFile(fileobj=io.BytesIO(raw)).read()
                if not raw:
                    raise FetchError("empty body (likely rate-limited)")
                return raw.decode(encoding, "replace")
        except Exception as e:  # noqa: BLE001
            last_err = e
            # 指数退避：1.2s → 2.4s → 4.8s
            if attempt < retries - 1:
                time.sleep(1.2 * (2 ** attempt))
    raise FetchError(f"{url[:90]} :: {last_err}")


def http_get_json(url: str, **kw) -> Any:
    txt = http_get(url, **kw)
    txt = txt.strip()
    if txt.startswith("(") and txt.endswith(")"):
        txt = txt[1:-1]
    return json.loads(txt)


# ---------------------------------------------------------------- 缓存

_MEM: Dict[str, Any] = {}
_MEM_LOCK = threading.Lock()


def cache_get(key: str, ttl: float) -> Optional[Any]:
    """内存缓存（进程内）"""
    with _MEM_LOCK:
        hit = _MEM.get(key)
    if hit and (time.time() - hit[0]) < ttl:
        return hit[1]
    return None


def cache_set(key: str, value: Any) -> None:
    with _MEM_LOCK:
        _MEM[key] = (time.time(), value)


def cache_delete(key: str) -> None:
    """主动失效某个内存缓存键（数据变更时调用，避免旧值继续 TTL 内存活）。"""
    with _MEM_LOCK:
        _MEM.pop(key, None)


def cache_meta(key: str) -> Optional[Dict[str, Any]]:
    """取内存缓存的写入时刻与已存活秒数（用于统一数据新鲜度展示）。

    不造数：没有缓存记录就返回 None，由调用方保持「未知」状态；
    不修改缓存内容，也不影响 cache_get / cache_set 的原有行为。
    """
    with _MEM_LOCK:
        hit = _MEM.get(key)
    if not hit:
        return None
    ts = float(hit[0])
    return {
        "ts": ts,
        "fetchedAt": time.strftime("%H:%M:%S", time.localtime(ts)),
        "date": time.strftime("%Y-%m-%d", time.localtime(ts)),
        "ageSec": int(max(0, time.time() - ts)),
    }


def disk_cache_path(name: str) -> str:
    return os.path.join(CACHE_DIR, name)


def disk_cache_load(name: str) -> Optional[Any]:
    path = disk_cache_path(name)
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def disk_cache_save(name: str, value: Any) -> None:
    path = disk_cache_path(name)
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(value, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception:
        pass


# ---------------------------------------------------------------- 标的定义

# 指数：(显示名, 腾讯代码, 新浪代码, 东财secid, 同花顺zs代码)
# 同花顺对科创50 无稳定代码，故其 ths 置空 —— 届时走东财兜底。
INDICES = [
    {"key": "sh", "name": "上证指数", "tx": "sh000001", "sina": "sh000001",
     "em": "1.000001", "ths": "zs_1A0001"},
    {"key": "sz", "name": "深证成指", "tx": "sz399001", "sina": "sz399001",
     "em": "0.399001", "ths": "zs_399001"},
    {"key": "cyb", "name": "创业板指", "tx": "sz399006", "sina": "sz399006",
     "em": "0.399006", "ths": "zs_399006"},
    {"key": "kc50", "name": "科创50", "tx": "sh000688", "sina": "sh000688",
     "em": "1.000688", "ths": ""},
]

# 板块：(显示名, 同花顺板块代码, 同花顺拼音key, 东财BK代码)
# 注意：同花顺分时 URL 需要 bk_ 前缀，指数则是 zs_ 前缀，故此处直接存完整前缀形式。
SECTORS = [
    {"key": "sec", "name": "证券", "ths": "bk_881157", "em": "90.BK0473"},
    {"key": "bank", "name": "银行", "ths": "bk_881155", "em": "90.BK0475"},
    {"key": "ins", "name": "保险", "ths": "bk_881156", "em": "90.BK0474"},
]

EM_UT = "ut=7eea3edcaed734bea9cbfc24409ed989&dpt=wz.ztzt"


# ---------------------------------------------------------------- 指数快照

def fetch_index_quotes() -> List[Dict[str, Any]]:
    """四大指数实时快照。腾讯主源，新浪备源。"""
    out: List[Dict[str, Any]] = []
    tx_map = {it["tx"]: it for it in INDICES}

    # --- 腾讯源 ---
    tx_ok = False
    try:
        codes = ",".join(it["tx"] for it in INDICES)
        raw = http_get(f"https://qt.gtimg.cn/q={codes}",
                       referer="https://gu.qq.com/", encoding="gbk")
        for line in raw.strip().split(";"):
            if "=" not in line:
                continue
            var, _, payload = line.partition("=")
            code = var.replace("v_", "").strip()
            if code not in tx_map:
                continue
            f = payload.strip().strip('"').split("~")
            if len(f) < 45:
                continue
            # 腾讯字段：3=现价 4=昨收 5=今开 31=涨跌 32=涨跌% 36=成交量(手)
            # 33=最高 34=最低 37=成交额(万) 30=时间戳
            try:
                price = float(f[3])
                pre = float(f[4])
                out.append({
                    "key": tx_map[code]["key"],
                    "name": f[1],
                    "price": price,
                    "preClose": pre,
                    "open": float(f[5]),
                    "high": float(f[33]),
                    "low": float(f[34]),
                    "change": float(f[31]),
                    "changePct": float(f[32]),
                    "volume": float(f[36]) if f[36] else None,
                    "amount": float(f[37]) * 10000 if f[37] else None,
                    "time": f[30],
                    "source": "腾讯财经",
                })
            except (ValueError, IndexError):
                continue
        tx_ok = len(out) == len(INDICES)
    except Exception:
        tx_ok = False

    # --- 新浪备源 ---
    if not tx_ok:
        out = []
        try:
            codes = ",".join(it["sina"] for it in INDICES)
            raw = http_get(f"https://hq.sinajs.cn/list={codes}",
                           referer="https://finance.sina.com.cn/", encoding="gbk")
            sina_map = {it["sina"]: it for it in INDICES}
            for line in raw.strip().split(";"):
                m = re.search(r'hq_str_([a-z0-9]+)="([^"]*)"', line)
                if not m:
                    continue
                code, payload = m.group(1), m.group(2)
                if code not in sina_map:
                    continue
                f = payload.split(",")
                if len(f) < 32:
                    continue
                try:
                    open_ = float(f[1])
                    pre = float(f[2])
                    price = float(f[3])
                    high = float(f[4])
                    low = float(f[5])
                    out.append({
                        "key": sina_map[code]["key"],
                        "name": f[0],
                        "price": price,
                        "preClose": pre,
                        "open": open_,
                        "high": high,
                        "low": low,
                        "change": round(price - pre, 2),
                        "changePct": round((price - pre) / pre * 100, 2) if pre else 0.0,
                        "volume": float(f[8]),
                        "amount": float(f[9]),
                        "time": f"{f[30]} {f[31]}",
                        "source": "新浪财经",
                    })
                except (ValueError, IndexError):
                    continue
        except Exception:
            pass

    # --- 东财第三源（限流时兜底） ---
    if len(out) < len(INDICES):
        try:
            secids = ",".join(it["em"] for it in INDICES)
            j = http_get_json(
                "https://push2.eastmoney.com/api/qt/ulist.np/get"
                f"?fltt=2&invt=2&secids={secids}"
                "&fields=f12,f13,f14,f2,f3,f4,f5,f6,f15,f16,f17,f18")
            em_map = {it["em"]: it for it in INDICES}
            have = {o["key"] for o in out}
            for d in (j.get("data") or {}).get("diff") or []:
                sid = "%s.%s" % (d.get("f13"), d.get("f12"))
                meta = em_map.get(sid)
                if not meta or meta["key"] in have:
                    continue
                out.append({
                    "key": meta["key"], "name": d.get("f14"),
                    "price": d.get("f2"), "preClose": d.get("f18"),
                    "open": d.get("f17"), "high": d.get("f15"), "low": d.get("f16"),
                    "change": d.get("f4"), "changePct": d.get("f3"),
                    "volume": d.get("f5"), "amount": d.get("f6"),
                    "time": "", "source": "东方财富",
                })
        except Exception:
            pass

    # --- 同花顺第四源（腾讯/新浪/东财全挂时兜底）---
    if len(out) < len(INDICES):
        try:
            ths_map = {it["ths"]: it for it in INDICES if it.get("ths")}
            for code, meta in ths_map.items():
                if any(o["key"] == meta["key"] for o in out):
                    continue
                txt = http_get(
                    f"https://d.10jqka.com.cn/v6/realhead/{code}/last.js",
                    referer="https://q.10jqka.com.cn/")
                m = re.search(r"\((\{.*\})\)", txt, re.S)
                if not m:
                    continue
                items = (json.loads(m.group(1)).get("items") or {})
                if not items.get("10"):
                    continue

                def _f(key):
                    try:
                        return float(items.get(key) or 0)
                    except (TypeError, ValueError):
                        return 0.0
                out.append({
                    "key": meta["key"],
                    "name": items.get("name") or meta["name"],
                    "price": _f("10"), "preClose": _f("6"), "open": _f("7"),
                    "high": _f("8"), "low": _f("9"),
                    "change": _f("264648"), "changePct": _f("199112"),
                    "volume": _f("13") / 100 if items.get("13") else None,
                    "amount": _f("19") if items.get("19") else None,
                    "time": items.get("updateTime") or "",
                    "source": "同花顺",
                })
        except Exception:
            pass

    order = {it["key"]: i for i, it in enumerate(INDICES)}
    out.sort(key=lambda x: order.get(x["key"], 99))
    return out


# ---------------------------------------------------------------- 分时走势

def _parse_tx_minute(txt: str) -> List[List[float]]:
    """腾讯分时：'0930 3605.65 6231985 9297140974.10' 逐行"""
    j = json.loads(txt)
    node = (j.get("data") or {})
    for _k, v in node.items():
        inner = (v or {}).get("data") or {}
        rows = inner.get("data") or []
        out = []
        for r in rows:
            p = r.split()
            if len(p) < 2:
                continue
            try:
                out.append([p[0], float(p[1])])
            except ValueError:
                continue
        if out:
            return out
    return []


def _parse_ths_minute(txt: str) -> Tuple[str, Optional[float], List[List[float]]]:
    """同花顺分时：'0930,3605.65,9297141000,3595.9283,623198500;' 分号分隔
    返回 (名称, 昨收, [[时间, 价格], ...])"""
    m = re.search(r"\((\{.*\})\)", txt, re.S)
    if not m:
        return "", None, []
    try:
        d = json.loads(m.group(1))
    except (ValueError, TypeError):
        return "", None, []
    for _k, v in d.items():
        if not isinstance(v, dict):
            continue
        pre = None
        try:
            if v.get("pre") not in (None, ""):
                pre = float(v["pre"])
        except (ValueError, TypeError):
            pre = None
        rows = []
        for seg in (v.get("data") or "").split(";"):
            if not seg:
                continue
            f = seg.split(",")
            if len(f) < 2:
                continue
            try:
                rows.append([f[0], float(f[1])])
            except ValueError:
                continue
        return v.get("name", ""), pre, rows
    return "", None, []


def _parse_em_trends(txt: str) -> List[List[float]]:
    """东财分时：trends = ['2026-10-30 09:30,3605.65,...']"""
    j = json.loads(txt)
    rows = []
    for t in ((j.get("data") or {}).get("trends") or []):
        f = t.split(",")
        if len(f) < 3:
            continue
        try:
            rows.append([f[0][-5:], float(f[2])])
        except ValueError:
            continue
    return rows


# 腾讯分时接口 2026-12-02 起 web.ifzq.gtimg.cn/appstock/app/minute/query 全线返回
# HTTP 501（任何股票、含指数），但同路径的 proxy.finance.qq.com/ifzqgtimg 镜像正常，
# 返回 JSON 结构完全一致，解析代码不用改。日K 接口 web.ifzq.gtimg.cn/appstock/app/kline 未受影响。
def fetch_minute(code_meta: Dict[str, str], kind: str = "index") -> Dict[str, Any]:
    """
    kind='index' → 腾讯 sh000001 / 同花顺 zs_1A0001 / 东财 1.000001
    kind='sector'→ 同花顺 881157 / 东财 90.BK0473
    返回 {name, preClose, points:[[time, price],...], source}
    """
    pre_close = None
    rows: List[List[float]] = []
    source = ""

    if kind == "index":
        try:
            txt = http_get(
                f"https://proxy.finance.qq.com/ifzqgtimg/appstock/app/minute/query?code={code_meta['tx']}",
                referer="https://gu.qq.com/")
            rows = _parse_tx_minute(txt)
            if rows:
                source = "腾讯财经"
                # 腾讯 minute 接口的 qt 里含昨收
                j = json.loads(txt)
                for _k, v in (j.get("data") or {}).items():
                    qt = (v or {}).get("qt") or {}
                    for _kk, arr in qt.items():
                        if len(arr) > 4 and arr[4]:
                            try:
                                pre_close = float(arr[4])
                            except ValueError:
                                pass
                        break
                    break
        except Exception:
            rows = []

    if not rows and code_meta.get("ths"):  # 同花顺备份
        try:
            txt = http_get(
                f"https://d.10jqka.com.cn/v6/time/{code_meta['ths']}/last.js",
                referer="https://q.10jqka.com.cn/")
            _nm, pre, rows = _parse_ths_minute(txt)
            if rows:
                source = "同花顺"
                if pre:
                    pre_close = pre
        except Exception:
            rows = []

    if not rows:  # 东财兜底
        try:
            txt = http_get(
                "https://push2his.eastmoney.com/api/qt/stock/trends2/get"
                f"?secid={code_meta['em']}&fields1=f1,f2,f3,f4,f5"
                "&fields2=f51,f52,f53,f54,f55,f56,f57,f58&iscr=0&ndays=1")
            rows = _parse_em_trends(txt)
            if rows:
                source = "东方财富"
                m = re.search(r'"preClose":([\d.]+)', txt)
                if m:
                    try:
                        pre_close = float(m.group(1))
                    except ValueError:
                        pass
        except Exception:
            rows = []

    return {"name": code_meta.get("name", ""), "preClose": pre_close,
            "points": rows, "source": source}


# ---------------------------------------------------------------- 板块排行

def fetch_sector_rank() -> List[Dict[str, Any]]:
    """
    板块涨跌幅排名。返回全部板块（含涨跌幅、成交额、涨跌家数、领涨股）。
    同花顺主源（一次返回全部行业），新浪备源。
    """
    out: List[Dict[str, Any]] = []
    try:
        raw = http_get("https://q.10jqka.com.cn/thshy/",
                       referer="https://q.10jqka.com.cn/", encoding="gbk")
        rows = re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S)
        for r in rows:
            tds = re.findall(r"<td[^>]*>(.*?)</td>", r, re.S)
            c = [re.sub(r"<[^>]+>", "", t).strip() for t in tds]
            if len(c) < 12 or not c[0].isdigit():
                continue
            try:
                out.append({
                    "name": c[1],
                    "changePct": float(c[2]),
                    "amount": float(c[4]) * 1e8,        # 亿元 → 元
                    "netInflow": float(c[5]) * 1e8,
                    "up": int(c[6]), "down": int(c[7]),
                    "leader": c[9],
                    "leaderChangePct": float(c[11]) if c[11] else None,
                })
            except (ValueError, IndexError):
                continue
        if out:
            return out
    except Exception:
        pass

    # 新浪备源（字段：new_code,名称,家数,均价,涨跌额,涨跌幅,成交量,成交额,领涨代码,...,领涨涨幅,领涨名）
    try:
        raw = http_get("https://vip.stock.finance.sina.com.cn/q/view/newSinaHy.php",
                       referer="https://finance.sina.com.cn/", encoding="gbk")
        m = re.search(r"=\s*(\{.*\})\s*;?\s*$", raw, re.S)
        if not m:
            m = re.search(r"=\s*(\{.*\})", raw, re.S)
        if m:
            for k, v in re.findall(r'"(new_[a-z0-9_]+)":"([^"]*)"', m.group(1)):
                f = v.split(",")
                if len(f) < 13:
                    continue
                try:
                    out.append({
                        "name": f[1],
                        "changePct": float(f[5]),
                        "amount": float(f[7]),
                        "netInflow": None,
                        "up": None, "down": None,
                        "leader": f[12],
                        "leaderChangePct": float(f[10]) if f[10] else None,
                    })
                except (ValueError, IndexError):
                    continue
    except Exception:
        pass
    return out


# ---------------------------------------------------------------- 涨停/跌停池

def fetch_amount_rank(limit: int = 20) -> List[Dict[str, Any]]:
    """成交额排行榜：全市场个股按成交额降序前 N 只。

    用途：跟踪大资金足迹——成交额最大的票今天涨还是跌，
    大票普涨=机构进场（趋势可期）；大票普跌=存量博弈（快进快出）。

    数据源：新浪 Market_Center.getHQNodeData（sort=amount，稳定）；
    备源：同花顺个股排行（field=cje，反爬强易 401，仅兜底）。
    """
    out: List[Dict[str, Any]] = []
    # 主源：新浪
    try:
        raw = http_get(
            "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
            "Market_Center.getHQNodeData"
            "?page=1&num=%d&sort=amount&asc=0&node=hs_a&symbol=&_s_r_a=page" % limit,
            referer="https://finance.sina.com.cn/", encoding="gbk")
        data = json.loads(raw)
        for d in data:
            try:
                out.append({
                    "code": d.get("code"),
                    "name": d.get("name"),
                    "price": d.get("trade"),
                    "changePct": d.get("changepercent"),
                    "amount": d.get("amount"),               # 元
                    "turnover": d.get("turnoverratio"),       # 换手率
                })
            except (ValueError, TypeError):
                continue
        if out:
            return out
    except Exception:
        pass

    # 备源：同花顺（反爬，可能 401）
    try:
        raw = http_get(
            "https://q.10jqka.com.cn/index/index/board/all/"
            "field/cje/order/desc/page/1/ajax/1/",
            referer="https://q.10jqka.com.cn/", encoding="gbk")
        rows = re.findall(r"<tr[^>]*>(.*?)</tr>", raw, re.S)
        for r in rows[1:]:
            tds = re.findall(r"<td[^>]*>(.*?)</td>", r, re.S)
            c = [re.sub(r"<[^>]+>", "", t).strip() for t in tds]
            if len(c) < 11:
                continue
            try:
                amt_txt = c[10].replace("亿", "").replace(",", "")
                amount = float(amt_txt) * 1e8 if amt_txt else None
                out.append({
                    "code": c[1],
                    "name": c[2],
                    "price": c[3],
                    "changePct": float(c[4]) if c[4] else None,
                    "amount": amount,
                    "turnover": c[7],
                })
            except (ValueError, IndexError):
                continue
            if len(out) >= limit:
                break
    except Exception:
        pass
    return out


def fetch_multi_rank(limit: int = 20) -> Dict[str, Any]:
    """个股多维排行榜：按量比 / 换手率 / 涨跌幅 / 成交额各取前 N 只。

    供复盘页「个股排行榜」模块使用。

    【数据源演化 2026-11-19】原用东财 clist 服务端排序（每维单独请求），
    当日东财 push2 域名的批量接口（clist/get、ulist.np/get）被风控持续
    RemoteDisconnected（curl/urllib 均断），而 stock/get、datacenter 正常。
    改为双源组合，全部绕开被限流的东财批量接口：
      1) 新浪 Market_Center.getHQNodeData 分页并发拉全 A 代码（~5579 只）；
      2) 腾讯 qt.gtimg.cn 批量并发查行情（100 只/批，~56 批），字段直接给量比。
    两级都做短重试 + 并发数上限，避免触发限流。

    腾讯字段索引：f[1]名称 f[2]代码 f[3]现价 f[32]涨跌幅 f[37]成交额(万元)
                  f[38]换手率 f[45]总市值(亿) f[49]量比
    返回 {volumeRatio, turnover, changePct, amount, total, source, fetchedAt}
    每只：{code, name, price, changePct, amount, turnover, volumeRatio, mcap}
    """
    from concurrent.futures import ThreadPoolExecutor

    dim_keys = ("volumeRatio", "turnover", "changePct", "amount")
    result: Dict[str, Any] = {k: [] for k in dim_keys}
    result.update({"total": None, "source": "新浪代码表 + 腾讯行情 · 全A快照",
                   "fetchedAt": time.strftime("%H:%M:%S")})

    def _urlopen(url, referer, encoding="utf-8", timeout=15, retries=2):
        last = None
        for i in range(retries):
            try:
                req = urllib.request.Request(url, headers={
                    "User-Agent": UA, "Referer": referer, "Accept": "*/*",
                    "Accept-Language": "zh-CN,zh;q=0.9"})
                with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
                    raw = resp.read()
                    if resp.headers.get("Content-Encoding") == "gzip":
                        raw = gzip.GzipFile(fileobj=io.BytesIO(raw)).read()
                    return raw.decode(encoding, "replace")
            except Exception as e:  # noqa: BLE001
                last = e
                if i < retries - 1:
                    time.sleep(0.3 * (i + 1))
        raise last  # type: ignore[misc]

    def _num(v):
        try:
            f = float(v)
            return f if f == f else None
        except (TypeError, ValueError):
            return None

    def _parse_tx(line):
        f = line.split("~")
        if len(f) < 50 or not f[2] or not f[1]:
            return None
        return {
            "code": f[2], "name": f[1],
            "price": _num(f[3]),
            "changePct": _num(f[32]),
            "amount": (_num(f[37]) or 0) * 1e4,   # 万元 → 元
            "turnover": _num(f[38]),
            "volumeRatio": _num(f[49]),
            "mcap": (_num(f[45]) or 0) * 1e8,     # 亿元 → 元
        }

    # ---- 1) 新浪分页并发拉全 A 代码 ----
    sina_base = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
                 "Market_Center.getHQNodeData?page=%d&num=100&sort=amount&asc=0"
                 "&node=hs_a&symbol=&_s_r_a=page")
    def sina_page(pg):
        try:
            return json.loads(_urlopen(sina_base % pg, "https://finance.sina.com.cn/",
                                       encoding="gbk", timeout=12))
        except Exception:
            return []
    try:
        with ThreadPoolExecutor(max_workers=8) as ex:
            pages = list(ex.map(sina_page, range(1, 61)))
        codes = list(dict.fromkeys(
            d["code"] for p in pages for d in p if d.get("code")))
        if not codes:
            return result
    except Exception:
        return result

    # ---- 2) 腾讯 qt.gtimg.cn 批量并发查四字段 ----
    def tx(c):
        return ("sh" if c[0] == "6" else "sz") + c
    batches = [codes[i:i + 100] for i in range(0, len(codes), 100)]

    def query(batch):
        url = "https://qt.gtimg.cn/q=" + ",".join(tx(c) for c in batch)
        try:
            raw = _urlopen(url, "https://gu.qq.com/", encoding="gbk", timeout=15)
            return [ln for ln in raw.split(";") if "~" in ln]
        except Exception:
            return []

    try:
        with ThreadPoolExecutor(max_workers=8) as ex:
            chunks = list(ex.map(query, batches))
    except Exception:
        chunks = []

    stocks = [row for ch in chunks for ln in ch if (row := _parse_tx(ln))]
    result["total"] = len(stocks) if stocks else None
    if not stocks:
        return result

    # ---- 3) 四维本地排序 ----
    for key in dim_keys:
        valid = [s for s in stocks if s.get(key) is not None]
        valid.sort(key=lambda s: s[key], reverse=True)
        result[key] = valid[:limit]
    return result


# 涨速榜快照：用于腾讯行情差分计算真实涨速（东财 f22 批量接口常期限流）
_SPEED_SNAP_FILE = "speed_snapshot.json"
_SPEED_SNAP_MEM: Dict[str, Any] = {}


def _fetch_speed_quote_batch(codes: List[str]) -> Dict[str, Dict[str, Any]]:
    """腾讯批量行情，返回涨速榜所需的全部字段。

    腾讯字段索引：f[1]名称 f[2]代码 f[3]现价 f[30]时间戳 f[32]涨跌幅
                  f[36]成交量(手) f[37]成交额(万元) f[38]换手率 f[49]量比 f[45]总市值(亿)
    分批 60 只，失败静默跳过。
    """
    from concurrent.futures import ThreadPoolExecutor

    out: Dict[str, Dict[str, Any]] = {}

    def _num(v):
        try:
            f = float(v)
            return f if f == f else None
        except (ValueError, TypeError):
            return None

    def query(chunk: List[str]):
        try:
            raw = http_get("https://qt.gtimg.cn/q=" +
                           ",".join(_stock_market(c) for c in chunk),
                           referer="https://gu.qq.com/", encoding="gbk", timeout=12)
            return [ln for ln in raw.split(";") if "~" in ln]
        except Exception:
            return []

    batches = [codes[i:i + 60] for i in range(0, len(codes), 60)]
    try:
        with ThreadPoolExecutor(max_workers=6) as ex:
            chunks = list(ex.map(query, batches))
    except Exception:
        chunks = []
    for lines in chunks:
        for ln in lines:
            f = ln.split("~")
            if len(f) < 50 or not f[2]:
                continue
            out[f[2]] = {
                "code": f[2], "name": f[1],
                "price": _num(f[3]),
                "changePct": _num(f[32]),
                "time": (f[30] or "")[:14],
                "volume": (_num(f[36]) or 0) * 100,        # 手 → 股
                "amount": (_num(f[37]) or 0) * 1e4,        # 万元 → 元
                "turnover": _num(f[38]),                   # 换手率 %
                "volumeRatio": _num(f[49]),                # 量比
                "mcap": (_num(f[45]) or 0) * 1e8,         # 亿 → 元
            }
    return out


def _tencent_fast_get(url: str, timeout: int = 6,
                      encoding: str = "utf-8") -> str:
    """直连腾讯域名的快速 GET，绕过为东财限流设计的全局 THROTTLE。

    腾讯 web.ifzq.gtimg.cn / qt.gtimg.cn 无限流，逐只分时请求可并发，
    不应受 0.45s 全局节流拖慢（120 只会累计 54 秒）。

    encoding 默认 utf-8（分时接口返回纯数字/英文，两种解码都不影响）；
    qt.gtimg.cn 的**股票名称是 GBK**，`_batch_stock_quotes(fast=True)`
    补 ETF 名称时必须传 encoding="gbk"，否则中文名会变成菱形乱码。
    """
    req = urllib.request.Request(url, headers={
        "User-Agent": UA, "Referer": "https://gu.qq.com/", "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout, context=SSL_CTX) as resp:
        return resp.read().decode(encoding, "replace")


def _fetch_minute_speed(code: str, window: int = 3) -> Optional[float]:
    """用腾讯分时接口算最近 window 分钟的涨速（%/分钟）。

    分时数据每行格式：'HHMM 价格 累计量(手) 累计额(元)'。
    仅保留交易时段内的点（≤1130 或 1300~1500），剔除盘后伪时间点；
    取最后一点与往前 window 个点的价格差 / 基准价 * 100 / 分钟数。
    分时接口稳定（qt.gtimg.cn 同源 web.ifzq.gtimg.cn），不依赖东财限流接口。
    """
    try:
        raw = _tencent_fast_get(
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/minute/query?code=" + code)
        j = json.loads(raw)
        arr = (((j.get("data") or {}).get(code) or {}).get("data") or {}).get("data") or []
        # 过滤盘后伪时间点（腾讯会在 15:00 后继续追加 1501~1530 的静止点）
        pts = []
        for line in arr:
            parts = line.split()
            if len(parts) < 2:
                continue
            hhmm = parts[0]
            if not hhmm.isdigit():
                continue
            t = int(hhmm)
            if t > 1500 or (1130 < t < 1300):
                continue
            try:
                pts.append((t, float(parts[1])))
            except (ValueError, TypeError):
                continue
        if len(pts) < 2:
            return None
        p_last = pts[-1][1]
        base = pts[-1 - min(window, len(pts) - 1)][1]
        if base <= 0:
            return None
        # 归一化到每分钟：用实际时间间隔（分钟）而非固定点数
        t_last = pts[-1][0]
        t_base = pts[-1 - min(window, len(pts) - 1)][0]
        def _mins(h):
            return (h // 100) * 60 + h % 100
        span = max(1, _mins(t_last) - _mins(t_base))
        return round((p_last - base) / base * 100 / span, 2)
    except Exception:
        return None


def fetch_speed_rank(limit: int = 12) -> Dict[str, Any]:
    """涨速 / 跌速榜：全市场短时价格变化速度 TOP N。

    【口径】涨速 = 最近 1 分钟价格变化百分比（%/分钟），由腾讯分时数据计算，
    与行情软件「涨速」口径一致。东财 f22 也可给标准涨速，但其 push2 批量
    接口常期限流，故以腾讯分时为主源，稳定可靠且首屏即可出数据。

    候选池：新浪涨幅榜前 60 + 跌幅榜前 60（涨/跌速最快的票几乎都在两端），
    避免全市场逐只请求。每张个股含 code/name/price/changePct/speed/
    amount/volume/turnover/volumeRatio/time/mcap。

    返回 {up:[...], down:[...], caliber, source, fetchedAt, stale}
    """
    from concurrent.futures import ThreadPoolExecutor

    result: Dict[str, Any] = {
        "up": [], "down": [], "caliber": "", "source": "",
        "fetchedAt": time.strftime("%H:%M:%S"), "stale": False,
    }

    # 内存缓存 45 秒：涨速榜无需 15 秒级刷新（3 分钟窗口），避免反复拉分时
    mem_hit = cache_get("speed_rank_mem", 45)
    if mem_hit is not None:
        return mem_hit

    # ---- 1) 新浪涨幅榜 + 跌幅榜取活跃候选池 ----
    def sina_side(asc: int):
        url = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
               "Market_Center.getHQNodeData?page=1&num=40&sort=changepercent"
               "&asc=%d&node=hs_a&symbol=&_s_r_a=page" % asc)
        try:
            raw = http_get(url, referer="https://finance.sina.com.cn/",
                           encoding="gbk", timeout=10, retries=2)
            return json.loads(raw)
        except Exception:
            return []

    try:
        with ThreadPoolExecutor(max_workers=2) as ex:
            up_rows, dn_rows = list(ex.map(sina_side, (0, 1)))
    except Exception:
        up_rows, dn_rows = [], []
    codes: List[str] = []
    seen: set = set()
    for row in (up_rows or []) + (dn_rows or []):
        c = row.get("symbol")
        if c and c not in seen:
            seen.add(c)
            codes.append(c)
    if not codes:
        snap = disk_cache_load(_SPEED_SNAP_FILE)
        if snap and snap.get("up") is not None:
            snap["stale"] = True
            return snap
        return result

    # ---- 2) 腾讯批量取现价与明细（带 sh/sz 前缀键） ----
    raw_quotes = _fetch_speed_quote_batch(codes)
    quotes: Dict[str, Dict[str, Any]] = {}
    for short, q in raw_quotes.items():
        full = ("sh" if short[0] in "69" else "sz") + short
        qq = dict(q); qq["code"] = full
        quotes[full] = qq

    # ---- 3) 并发拉分时算涨速 ----
    def with_speed(code: str):
        q = quotes.get(code)
        if not q:
            return None
        sp = _fetch_minute_speed(code, window=1)
        qq = dict(q); qq["speed"] = sp
        return qq

    try:
        with ThreadPoolExecutor(max_workers=10) as ex:
            rows = list(ex.map(with_speed, list(quotes.keys())))
    except Exception:
        rows = []
    stocks = [r for r in rows if r and r.get("speed") is not None]

    if not stocks:
        snap = disk_cache_load(_SPEED_SNAP_FILE)
        if snap and snap.get("up") is not None:
            snap["stale"] = True
            return snap
        return result

    # ---- 4) 排序输出 ----
    result["up"] = sorted(stocks, key=lambda s: s["speed"], reverse=True)[:limit]
    result["down"] = sorted(stocks, key=lambda s: s["speed"])[:limit]
    result["caliber"] = "涨速=最近1分钟价格变化百分比（%/分钟），腾讯分时数据计算；与当日涨跌幅不同口径"
    result["source"] = "腾讯分时行情 + 新浪活跃股池"
    result["speedSource"] = "腾讯分时（1分钟涨速）"

    # ---- 5) 内存 + 磁盘缓存 ----
    cache_set("speed_rank_mem", result)
    try:
        disk_cache_save(_SPEED_SNAP_FILE, {
            "up": result["up"], "down": result["down"],
            "caliber": result["caliber"], "source": result["source"],
            "fetchedAt": result["fetchedAt"],
        })
    except Exception:
        pass
    return result


def fetch_lhb(date: Optional[str] = None) -> Dict[str, Any]:
    """龙虎榜：上榜个股 + 机构/游资买卖动向。

    核心回答「谁在玩」：机构席位（EXPLAIN 含「机构买入/卖出」）走趋势，
    游资席位（营业部接力）波动大。搞清楚谁在买、谁在卖，才能选对策略。

    数据源：东财 datacenter 龙虎榜（datacenter-web.eastmoney.com，不限流）。
    date=YYYYMMDD 或 YYYY-MM-DD 时按该交易日精确回溯（实测 filter 可用），
    用于历史快照补档；不传则取最新交易日。
    返回 {list: [上榜个股], date: 交易日, source, confidence}
    """
    want = None
    if date:
        raw = str(date).replace("-", "")
        if re.fullmatch(r"\d{8}", raw):
            want = "%s-%s-%s" % (raw[:4], raw[4:6], raw[6:])
    url = ("https://datacenter-web.eastmoney.com/api/data/v1/get"
           "?reportName=RPT_DAILYBILLBOARD_DETAILSNEW&columns=ALL"
           "&sortColumns=TRADE_DATE&sortTypes=-1"
           "&pageSize=50&pageNumber=1&source=WEB&client=WEB")
    if want:
        url += "&filter=(TRADE_DATE%%3D%%27%s%%27)" % want
    try:
        j = http_get_json(url)
        data = (j.get("result") or {}).get("data") or []
        # 去重（同一股票可能多条上榜原因）；指定日期时只取该日
        seen: set = set()
        out: List[Dict[str, Any]] = []
        trade_date = want
        for d in data:
            td = (d.get("TRADE_DATE") or "")[:10]
            if trade_date is None:
                trade_date = td
            if td != trade_date:
                continue  # 只取目标交易日
            code = d.get("SECURITY_CODE")
            key = code
            if key in seen:
                continue
            seen.add(key)
            explain = d.get("EXPLAIN") or ""
            # 机构 vs 游资：EXPLAIN 含「机构」判定为机构参与
            is_institution = "机构" in explain
            net_amt = d.get("BILLBOARD_NET_AMT")
            out.append({
                "code": code,
                "name": d.get("SECURITY_NAME_ABBR"),
                "changePct": d.get("CHANGE_RATE"),
                "netAmt": net_amt,                       # 龙虎榜净买额（元）
                "explain": explain,
                "institution": is_institution,           # 是否有机构席位
            })
        # 按净买额降序
        out.sort(key=lambda x: -(x.get("netAmt") or 0))
        # 机构净买入 vs 游资（非机构）净买入统计
        inst_buy = sum(1 for x in out if x["institution"] and (x["netAmt"] or 0) > 0)
        inst_sell = sum(1 for x in out if x["institution"] and (x["netAmt"] or 0) < 0)
        return {
            "date": trade_date,
            "list": out,
            "total": len(out),
            "instBuy": inst_buy,
            "instSell": inst_sell,
            "source": "东方财富 · 龙虎榜",
            "confidence": "精确",
        }
    except Exception:
        return {"date": None, "list": [], "total": 0, "instBuy": 0,
                "instSell": 0, "source": None, "confidence": "未存档"}


def fetch_zt_open_count(date: Optional[str] = None) -> int:
    """
    今日炸板家数（当前封住涨停、但盘中打开过板的股票数）。

    用途：对齐「曾涨停」口径。
        当前涨停家数（涨停池 tc）只统计**此刻仍封在涨停价**的股票；
        行情软件（同花顺/通达信）常另给一个「曾涨停家数」= 当前涨停 + 今日炸板。
        两者相差的就是炸板数 —— 对不上时通常是口径差异，不是数据错误。

        校验：曾涨停 = 涨停池 tc + 炸板池 tc（与同花顺 history_num 一致）。
    """
    date = date or resolve_trade_date()
    try:
        j = http_get_json(
            "https://push2ex.eastmoney.com/getTopicZBPool"
            f"?{EM_UT}&Pageindex=0&pagesize=1&sort=fbt%3Aasc&date={date}")
        return (j.get("data") or {}).get("tc") or 0
    except Exception:
        return 0


def fetch_zt_pool(date: Optional[str] = None) -> Dict[str, Any]:
    """涨停池：东财 push2ex 主源（同花顺备源）。date 格式 YYYYMMDD。
    东财要求显式日期，传空会返回 rc:102，故默认解析最近交易日。"""
    date = date or resolve_trade_date()
    try:
        # **必须分页取全**：原来写死 pagesize=200，涨停超过 200 家时池子被截断，
        # build_limit_intraday 的曲线末值会长年停在 200，与 ztTotal 对不上
        # （consistent=False），分时图少算几十到两百多家（11-27 涨停 417 家）。
        pool: List[Dict[str, Any]] = []
        total = 0
        qdate = None
        for page in range(6):                 # 每页 500，最多 3000 只
            j = http_get_json(
                "https://push2ex.eastmoney.com/getTopicZTPool"
                f"?{EM_UT}&Pageindex={page}&pagesize=500&sort=fbt%3Aasc&date={date}")
            data = j.get("data") or {}
            if page == 0:
                total = data.get("tc") or 0
                qdate = data.get("qdate")
            items = data.get("pool") or []
            if not items:
                break
            for it in items:
                pool.append({
                    "code": it.get("c"),
                    "name": it.get("n"),
                    "price": round(it.get("p", 0) / 1000, 2) if it.get("p") else None,
                    "changePct": round(it.get("zdp", 0), 2),
                    "boards": it.get("lbc") or 1,          # 连板数
                    "broken": it.get("zbc") or 0,          # 炸板次数
                    "firstSeal": it.get("fbt"),            # 首次封板时间 (HHMMSS)
                    "lastSeal": it.get("lbt"),
                    "sealFund": it.get("fund"),           # 封单资金
                    "amount": it.get("amount"),
                    "turnover": round(it.get("hs", 0), 2),
                    "floatCap": it.get("ltsz"),
                    "industry": it.get("hybk"),
                    "statDays": (it.get("zttj") or {}).get("days"),
                    "statCount": (it.get("zttj") or {}).get("ct"),
                })
            if total and len(pool) >= total:
                break
        return {"total": total or len(pool), "date": qdate,
                "pool": pool, "source": "东方财富"}
    except Exception:
        pass

    # 同花顺备源
    #
    # 注意：该接口的 limit 上限是 50 —— 传更大的值（如 200/500）会
    # **静默返回空数组**（status_code 仍为 0，不报错），导致备源形同虚设。
    # 故固定用 50 并按页累加，直到取满 page.total。
    try:
        pool: List[Dict[str, Any]] = []
        page = 1
        total = None
        while page <= 20:            # 最多 20 页 = 1000 只，足够
            j = http_get_json(
                "https://data.10jqka.com.cn/dataapi/limit_up/limit_up_pool"
                f"?page={page}&limit=50&field=199112,10,9001,330329,330325,9002,330323,"
                f"330324,1968584,3475914,9004,9005&filter=HS,GEM2STAR"
                f"&order_field=330324&order_type=0&date={date}",
                referer="https://data.10jqka.com.cn/datacenterph/limitup/limtupInfo.html")
            data = j.get("data") or {}
            info = data.get("info") or []
            if page == 1:
                total = ((data.get("page") or {}).get("total")) or 0
            if not info:
                break
            for it in info:
                hd = str(it.get("high_days") or "")
                m = re.match(r"(\d+)板", hd)
                boards = int(m.group(1)) if m else (1 if "首板" in hd else 1)
                ts = it.get("first_limit_up_time")
                fbt = ""
                if ts:
                    fbt = time.strftime("%H%M%S", time.localtime(int(ts)))
                pool.append({
                    "code": it.get("code"), "name": it.get("name"),
                    "price": it.get("latest"),
                    "changePct": it.get("change_rate"),
                    "boards": boards,
                    # 跌停池的开板次数：东财该字段实测恒为 0/None（跌停池不提供），
                    # 前端「开板N」标签因此不会出现。保留字段以便接口将来补充数据。
                    "broken": it.get("open_num") or 0,
                    "firstSeal": fbt, "lastSeal": "",
                "sealFund": None, "amount": None,
                "turnover": it.get("turnover_rate"),
                "floatCap": it.get("currency_value"),
                "industry": it.get("reason_type"),
                "statDays": None, "statCount": None,
                })
            if total and len(pool) >= total:
                break
            if len(info) < 50:
                break
            page += 1
        return {"total": total or len(pool), "date": date,
                "pool": pool, "source": "同花顺"}
    except Exception:
        return {"total": 0, "date": date, "pool": [], "source": "无"}


def fetch_zt_reason(date: Optional[str] = None) -> Dict[str, str]:
    """涨停原因映射：股票代码 → 涨停原因/题材（同花顺 reason_type）。

    同花顺涨停池的 reason_type 是「涨停原因 / 题材」列，如
    「光伏+电池铝箔+人形机器人+三季报增长」「AI短剧+政务AI+智算中心」。
    东财涨停池只有行业(hybk)没有原因，故单独从同花顺取。

    返回 {code: reason_type}，取不到返回空 dict。
    """
    date = date or resolve_trade_date()
    out: Dict[str, str] = {}
    try:
        page = 1
        total = None
        while page <= 20:
            j = http_get_json(
                "https://data.10jqka.com.cn/dataapi/limit_up/limit_up_pool"
                f"?page={page}&limit=50&field=199112,10,9001,330329,330325,9002,"
                f"330323,330324,1968584,3475914,9004,9005"
                f"&filter=HS,GEM2STAR&order_field=330324&order_type=0&date={date}",
                referer="https://data.10jqka.com.cn/datacenterph/limitup/limtupInfo.html")
            data = j.get("data") or {}
            info = data.get("info") or []
            if page == 1:
                total = ((data.get("page") or {}).get("total")) or 0
            if not info:
                break
            for it in info:
                code = it.get("code")
                reason = it.get("reason_type")
                if code and reason:
                    out[code] = reason
            if total and len(out) >= total:
                break
            if len(info) < 50:
                break
            page += 1
    except Exception:
        pass
    return out


def fetch_dt_pool(date: Optional[str] = None) -> Dict[str, Any]:
    """跌停池：东财 push2ex 主源（同花顺无稳定接口）。"""
    date = date or resolve_trade_date()
    try:
        # 同涨停池：分页取全，避免跌停超过 200 家时曲线末值被截断
        pool: List[Dict[str, Any]] = []
        total = 0
        qdate = None
        for page in range(6):
            j = http_get_json(
                "https://push2ex.eastmoney.com/getTopicDTPool"
                f"?{EM_UT}&Pageindex={page}&pagesize=500&sort=fund%3Aasc&date={date}")
            data = j.get("data") or {}
            if page == 0:
                total = data.get("tc") or 0
                qdate = data.get("qdate")
            items = data.get("pool") or []
            if not items:
                break
            for it in items:
                pool.append({
                    "code": it.get("c"),
                    "name": it.get("n"),
                    "price": round(it.get("p", 0) / 1000, 2) if it.get("p") else None,
                    "changePct": round(it.get("zdp", 0), 2),
                    "boards": it.get("lbc") or 1,
                    "broken": it.get("zbc") or 0,
                    "firstSeal": it.get("lbt"),
                    "lastSeal": it.get("lbt"),
                    "sealFund": it.get("fund"),
                    "amount": it.get("amount"),
                    "turnover": round(it.get("hs", 0), 2),
                    "floatCap": it.get("ltsz"),
                    "industry": it.get("hybk"),
                })
            if total and len(pool) >= total:
                break
        return {"total": total or len(pool), "date": qdate,
                "pool": pool, "source": "东方财富"}
    except Exception:
        return {"total": 0, "date": date, "pool": [], "source": "无"}


# ------------------------------------------------- 全市场涨跌家数

def fetch_market_breadth(date: Optional[str] = None) -> Dict[str, Any]:
    """
    全市场涨跌幅分布 → 上涨/下跌/平盘家数。

    东财 getTopicZDFenBu 返回按涨跌幅分档的家数：
      key = +11 表示涨停，-11 表示跌停，0 表示平盘，
      其余按「跌0%+、跌1%+ … / 涨0%+、涨1%+ …」分档。
    该接口的 ±11 档与涨跌停池的 tc 完全一致，可作交叉校验。

    注：该接口在 date 为空时返回 rc:102，必须显式传日期。
    """
    date = date or resolve_trade_date()
    try:
        j = http_get_json(
            "https://push2ex.eastmoney.com/getTopicZDFenBu"
            f"?{EM_UT}&date={date}")
        data = j.get("data") or {}
        dist: Dict[int, int] = {}
        for item in data.get("fenbu") or []:
            if isinstance(item, dict):
                for k, v in item.items():
                    try:
                        dist[int(k)] = int(v)
                    except (TypeError, ValueError):
                        continue

        up = sum(v for k, v in dist.items() if k > 0)
        down = sum(v for k, v in dist.items() if k < 0)
        flat = dist.get(0, 0)
        total = up + down + flat

        return {
            "date": data.get("qdate"),
            "up": up,
            "down": down,
            "flat": flat,
            "total": total,
            # 涨停/跌停档位，供交叉校验
            "limitUp": dist.get(11, 0),
            "limitDown": dist.get(-11, 0),
            "dist": {str(k): v for k, v in sorted(dist.items())},
            "source": "东方财富",
        }
    except Exception:
        return {"date": date, "up": 0, "down": 0, "flat": 0, "total": 0,
                "limitUp": 0, "limitDown": 0, "dist": {}, "source": "无"}


# ------------------------------------------------- 当日涨跌停家数分时曲线

# A股当日交易时段（分钟数，自 00:00 计）。9:25 为集合竞价，
# 涨停股在集合竞价阶段即可封板，因此纳入曲线起点。
_SESSION_MINS = (list(range(9 * 60 + 25, 11 * 60 + 31)) +
                 list(range(13 * 60, 15 * 60 + 1)))


def _seal_minute(t: Any) -> Optional[int]:
    """
    封板时间 → 分钟数。
    东财 fbt / lbt 形如 '92500'（9:25 集合竞价）或 '093000'。
    注意 HHMM 编码下 9:25 会写成 '92500'，需按数值 925 处理而非 92:50。
    """
    s = str(t or "").strip()
    if not s:
        return None
    if not s.isdigit():
        return None
    s = s.zfill(6)
    hh, mm = int(s[0:2]), int(s[2:4])
    if hh > 23 or mm > 59:
        return None
    return hh * 60 + mm


def build_limit_intraday(pool: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    由涨停/跌停池的封板时间重建「当日家数累计曲线」。

    原理：池中每只股票的首次封板时间（涨停 fbt / 跌停 lbt）本身就是时间戳，
    按分钟聚合后累加，即得到该时刻为止已封板的家数 —— 曲线末值与池总数一致。
    这是用池数据反推的真实盘中节奏，非估算值。
    """
    from collections import Counter

    counter: Counter = Counter()
    for p in pool:
        m = _seal_minute(p.get("firstSeal"))
        if m is not None:
            counter[m] += 1

    out: List[Dict[str, Any]] = []
    run = 0
    for m in _SESSION_MINS:
        run += counter.get(m, 0)
        out.append({
            "time": "%02d:%02d" % (m // 60, m % 60),
            "minute": m,
            "value": run,
        })
    return out


def fetch_limit_intraday(zt_pool: Dict[str, Any],
                         dt_pool: Dict[str, Any]) -> Dict[str, Any]:
    """生成当日涨停/跌停家数分时曲线。"""
    zt = build_limit_intraday(zt_pool.get("pool") or [])
    dt = build_limit_intraday(dt_pool.get("pool") or [])
    return {
        "date": zt_pool.get("date") or dt_pool.get("date"),
        "zt": zt,
        "dt": dt,
        "ztTotal": zt_pool.get("total", 0),
        "dtTotal": dt_pool.get("total", 0),
        # 交叉校验：曲线末值应等于池总数
        "consistent": (not zt or zt[-1]["value"] == zt_pool.get("total")) and
                      (not dt or dt[-1]["value"] == dt_pool.get("total")),
    }


def fetch_pool_counts(date: str) -> Tuple[int, int]:
    """取某日涨停/跌停家数（历史回填用）。"""
    z = dt = 0
    try:
        j = http_get_json(
            "https://push2ex.eastmoney.com/getTopicZTPool"
            f"?{EM_UT}&Pageindex=0&pagesize=1&sort=fbt%3Aasc&date={date}",
            retries=2)
        z = ((j.get("data") or {}).get("tc")) or 0
    except Exception:
        pass
    try:
        j = http_get_json(
            "https://push2ex.eastmoney.com/getTopicDTPool"
            f"?{EM_UT}&Pageindex=0&pagesize=1&sort=fund%3Aasc&date={date}",
            retries=2)
        dt = ((j.get("data") or {}).get("tc")) or 0
    except Exception:
        pass
    return z, dt


# ---------------------------------------------------------------- 情绪指数

# ------------------------------------------------- 市场环境折扣
#
# 受环境折扣影响的分项：局部强势信号。
# 在普跌市里，涨停家数多、封板率高、连板梯队完整，并不代表多数股东赚钱 ——
# 这类信号只是「少数股票抱团」的局部现象，代表性显著下降。
# 因此按全市场上涨占比给予折减：
#
#     k = min(1, 上涨家数占比 / threshold)
#
# threshold 的含义 = 「全市场上涨占比达到多少时，不再认为局部强势是假象」。
# 取 0.50 —— 有明确经济含义：半数股票上涨即视为普涨，局部强势信号可信。
# （曾用拟合值 0.496 使 2026-10-30 精确落在 15.000 分，但 0.50 给出 14.956，
#   档位判定完全相同，差异仅 0.043 分，无实质意义 —— 0.496 与 0.50 等价。）
#
# 阈值敏感性：thr 在 0.45~0.55 区间变动时，2026-10-30 当日得分仅在
# 15.55~14.47 之间浮动（±0.5 分），模型行为对此不敏感。
#
# 校准依据（2026-10-30 实测）：
#   上涨占比 856/5377 = 15.9% → k = 0.3184（thr=0.50）
#   低位四项固定贡献 9.6051 分，高位三项满额上限 16.8069 分
#   总分 = 9.6051 + 16.8069 × 0.3184 = 14.956 分 → 冰点档
_ENV_DISCOUNT = {
    "threshold": 0.50,      # 上涨占比达到半数时不再折减
    "items": ("涨停家数", "封板率", "连板梯队"),
}


def _env_factor(up_ratio: float) -> float:
    """环境折扣系数 k ∈ (0, 1]"""
    thr = _ENV_DISCOUNT["threshold"]
    return max(0.0, min(1.0, up_ratio / thr))


def calc_sentiment(zt_total: int, dt_total: int, zt_pool: List[Dict],
                   dt_pool: List[Dict], board_rank: List[Dict],
                   indices: List[Dict], hist: List[Dict],
                   breadth: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    大盘情绪指数（0-100）
    七项加权，映射到 冰点 → 沸点 刻度。口径全部基于本页可得数据。

    设计原则（2026-10-31 修正）：
      · 赚钱效应（涨跌家数）主导 —— 它是最直接的市场温度计，合计权重 40%
      · 单只高标不得主导情绪 —— 「空间板高度」改为「连板梯队」，
        高度分封顶 60（单只 5 板股≠全市场情绪），并引入梯队完整度
      · 极端风险独立惩罚 —— 「跌停家数」单列一项，跌停潮直接拉低总分
      · 市场广度公式以 50% 板块上涨为中性基准 —— 板块涨跌占比两端对称扣减
      · 市场环境折扣 —— 局部强势（涨停/封板/连板）在普跌市里代表性下降，
        普跌时打折、普涨时不打折（见 _ENV_DISCOUNT）

    分项与权重：
      ① 上涨家数   20%  上涨占比 × 100（普涨=高分）
      ② 下跌家数   20%  (1 − 下跌占比) × 100（普跌=低分）
      ③ 跌停家数   15%  10 家内满分，此后每多 1 家扣 1.25 分，跌停 90 家归零
      ④ 涨停家数   15%  涨停数 / 120 家 × 100   ← 受环境折扣影响
      ⑤ 封板率     10%  (1 − 炸板个股数 / 涨停总数) × 100  ← 受环境折扣影响
      ⑥ 连板梯队   10%  高度分 × 0.6 + 梯队完整度分 × 0.4   ← 受环境折扣影响
      ⑦ 市场广度   10%  50 + (板块上涨占比 − 0.5) × 60 + 指数均涨幅 × 4
    """
    detail: List[Dict[str, Any]] = []
    breadth = breadth or {}

    # ① 上涨家数占比：普涨 → 高分
    mkt_up = int(breadth.get("up") or 0)
    mkt_down = int(breadth.get("down") or 0)
    mkt_flat = int(breadth.get("flat") or 0)
    mkt_total = int(breadth.get("total") or 0)
    if mkt_total:
        up_ratio = mkt_up / mkt_total
        s1 = max(0.0, min(100.0, up_ratio * 100))
        detail.append({"name": "上涨家数", "value": f"{mkt_up} 家",
                       "score": s1,
                       "note": f"上涨 {mkt_up} / 全市场 {mkt_total}（占比 {up_ratio*100:.1f}%）"})
    else:
        s1 = 50.0
        detail.append({"name": "上涨家数", "value": "—",
                       "score": s1, "note": "涨跌家数数据缺失，按中性计"})

    # ② 下跌家数占比：下跌越多 → 越低分（与上涨家数互为镜像）
    if mkt_total:
        down_ratio = mkt_down / mkt_total
        s2 = max(0.0, min(100.0, (1 - down_ratio) * 100))
        detail.append({"name": "下跌家数", "value": f"{mkt_down} 家",
                       "score": s2,
                       "note": f"下跌 {mkt_down} / 全市场 {mkt_total}（占比 {down_ratio*100:.1f}%）"})
    else:
        s2 = 50.0
        detail.append({"name": "下跌家数", "value": "—",
                       "score": s2, "note": "涨跌家数数据缺失，按中性计"})

    # ③ 跌停家数：极端风险独立惩罚
    # 常态 5-20 家为正常；超过 50 家属系统性风险，接近 90 家视为情绪冰点
    s3 = max(0.0, min(100.0, 100 - max(0, dt_total - 10) * 1.25))
    detail.append({"name": "跌停家数", "value": f"{dt_total} 家",
                   "score": s3,
                   "note": f"跌停 {dt_total} 家（10 家内满分，每多 1 家扣 1.25 分）"})

    # ④ 涨停家数强度：120 家=亢奋
    s4 = min(100.0, zt_total / 120.0 * 100) if zt_total else 0.0
    detail.append({"name": "涨停家数", "value": f"{zt_total} 家",
                   "score": s4,
                   "note": f"涨停 {zt_total} 家（亢奋阈值 120）"})

    # ⑤ 封板质量：1 - 炸板股数占比
    # 注意：东财 zbc 字段是「该股累计炸板次数」（可达十几次），不是炸板股数，
    # 因此分母必须用「炸板过的个股数」，不能直接用 zbc 合计。
    broken_stocks = len([p for p in zt_pool if (p.get("broken") or 0) > 0])
    seal_rate = (1 - broken_stocks / zt_total) * 100 if zt_total else 100.0
    seal_rate = max(0.0, min(100.0, seal_rate))
    s5 = seal_rate
    detail.append({"name": "封板率", "value": f"{seal_rate:.1f}%",
                   "score": s5, "note": f"炸板 {broken_stocks} 家 / 涨停 {zt_total} 家"})

    # ⑥ 连板梯队：高度 × 0.6 + 完整度 × 0.4
    # 高度分封顶 60 —— 单只高标不代表全市场情绪，不能独占高分
    # 完整度 = 已占据板位数 / 最高板数，梯队断层会明显扣分
    max_board = max([p.get("boards") or 1 for p in zt_pool], default=0)
    if max_board >= 2:
        board_levels = set(p.get("boards") or 1 for p in zt_pool
                           if (p.get("boards") or 1) >= 2)
        filled = len(board_levels)
        height_score = min(60.0, max_board / 6.0 * 60.0)
        integrity_score = filled / max_board * 100.0
        s6 = height_score * 0.6 + integrity_score * 0.4
        gap = sorted(set(range(2, max_board + 1)) - board_levels)
        gap_txt = ("，缺 %s 板" % "/".join(str(g) for g in gap)) if gap else "，梯队完整"
        detail.append({"name": "连板梯队", "value": f"{max_board} 板",
                       "score": s6,
                       "note": f"最高 {max_board} 连板，占据 {filled} 个板位{gap_txt}"})
    else:
        s6 = 0.0
        detail.append({"name": "连板梯队", "value": "无连板",
                       "score": s6, "note": "最高仅首板，无空间板"})

    # ⑦ 市场广度：以 50% 板块上涨为中性基准，两端对称扣减
    up_ratio = 0.0
    if board_rank:
        up_ratio = len([b for b in board_rank if (b.get("changePct") or 0) > 0]) / len(board_rank)
    idx_avg = 0.0
    if indices:
        idx_avg = sum(i.get("changePct") or 0 for i in indices) / len(indices)
    s7 = max(0.0, min(100.0, 50 + (up_ratio - 0.5) * 60 + idx_avg * 4))
    detail.append({"name": "市场广度", "value": f"{up_ratio*100:.0f}% 板块上涨",
                   "score": s7,
                   "note": f"{up_ratio*100:.0f}% 板块上涨（50% 为中性），指数均涨 {idx_avg:+.2f}%"})

    weights = [0.20, 0.20, 0.15, 0.15, 0.10, 0.10, 0.10]

    # ---- 市场环境折扣 ----
    # 局部强势信号（涨停/封板率/连板梯队）在普跌市里代表性下降，
    # 按全市场上涨占比折减：普跌打折、普涨不打折。
    mkt_up_ratio = (mkt_up / mkt_total) if mkt_total else 0.0
    env_k = _env_factor(mkt_up_ratio)
    for d in detail:
        if d["name"] in _ENV_DISCOUNT["items"] and env_k < 1.0:
            raw_score = d["score"]
            d["score"] = raw_score * env_k
            d["rawScore"] = raw_score
            d["note"] = (d["note"] + "；市场环境折减 ×%.2f（上涨占比 %.1f%%）"
                         % (env_k, mkt_up_ratio * 100))
        else:
            d["rawScore"] = d["score"]

    score = sum(d["score"] * w for d, w in zip(detail, weights))

    # 分档：冰点 / 冰点修复 / 温和 / 修复 / 活跃 / 亢奋 / 沸点
    if score < 15:
        level, tone = "冰点", "extreme-cold"
    elif score < 30:
        level, tone = "冰点修复", "cold"
    elif score < 45:
        level, tone = "温和", "mild"
    elif score < 60:
        level, tone = "修复", "warm"
    elif score < 75:
        level, tone = "活跃", "hot"
    elif score < 90:
        level, tone = "亢奋", "fiery"
    else:
        level, tone = "沸点", "boiling"

    return {
        "score": round(score, 1),
        "level": level,
        "tone": tone,
        "detail": detail,
        "weights": weights,
        "envFactor": round(env_k, 4),
        "envThreshold": _ENV_DISCOUNT["threshold"],
        "envItems": list(_ENV_DISCOUNT["items"]),
        "upRatio": round(mkt_up_ratio, 4),
    }


# ---------------------------------------------------------------- 交易日

_TRADE_DATE_CACHE: Dict[str, Any] = {}
_INDEX_DATES_CACHE: Dict[str, Any] = {"ts": 0.0, "dates": []}
_INDEX_DATES_TTL = 600


def index_trade_dates(force: bool = False) -> List[str]:
    """上证指数日K里真实存在的交易日（升序，YYYYMMDD）。

    这是全系统「交易日」的唯一真相源：法定节假日、调休、临时休市都自动
    体现在日K里，不再靠「跳周末」的日历推算。日K约回溯 80 个交易日。
    失败时返回空列表，调用方须回落到日历兜底。
    """
    now = time.time()
    if (not force and _INDEX_DATES_CACHE["dates"]
            and now - _INDEX_DATES_CACHE["ts"] < _INDEX_DATES_TTL):
        return list(_INDEX_DATES_CACHE["dates"])
    dates: List[str] = []
    try:
        raw = http_get("https://web.ifzq.gtimg.cn/appstock/app/kline/kline"
                       "?param=sh000001,day,,,80",
                       referer="https://gu.qq.com/")
        j = json.loads(raw)
        node = (j.get("data") or {}).get("sh000001") or {}
        rows = node.get("day") or node.get("qfqday") or []
        dates = sorted({str(r[0]).replace("-", "") for r in rows
                        if isinstance(r, (list, tuple)) and r
                        and re.fullmatch(r"\d{8}", str(r[0]).replace("-", ""))})
    except Exception:
        dates = []
    if dates:
        _INDEX_DATES_CACHE["ts"] = now
        _INDEX_DATES_CACHE["dates"] = dates
    return list(dates)


def resolve_trade_date() -> str:
    """
    解析最近一个交易日（YYYYMMDD）。
    优先用东财 push2ex 返回的 qdate —— 它是服务端权威交易日，能正确处理
    节假日与调休，比本地日历推算可靠。
    结果缓存 10 分钟。
    """
    key = "trade_date"
    hit = cache_get(key, 600)
    if hit:
        return hit

    # 先试 push2ex（带日期参数为空时无法工作，故用最新交易日候选逐个试成本高，
    # 改为直接用行情快照里的时间戳判定）
    try:
        raw = http_get("https://qt.gtimg.cn/q=sh000001",
                       referer="https://gu.qq.com/", encoding="gbk")
        m = re.search(r'v_sh000001="[^"]*"', raw)
        if m:
            f = m.group(0).split("~")
            # 腾讯字段 30 = 最新行情时间戳 YYYYMMDDHHMMSS
            if len(f) > 30 and re.fullmatch(r"\d{14}", f[30] or ""):
                d = f[30][:8]
                if d.isdigit():
                    cache_set(key, d)
                    return d
    except Exception:
        pass

    # 兜底 1：日K真实交易日（能正确处理节假日）
    try:
        di = index_trade_dates()
        if di:
            cache_set(key, di[-1])
            return di[-1]
    except Exception:
        pass

    # 兜底 2：本地日历（仅跳周末）
    now = time.localtime()
    cur = time.strftime("%Y%m%d", now)
    hm = time.strftime("%H%M", now)
    if int(hm) < 930 and time.strptime(cur, "%Y%m%d").tm_wday < 5:
        cur = time.strftime("%Y%m%d", time.localtime(time.mktime(time.strptime(cur, "%Y%m%d")) - 86400))
    while time.strptime(cur, "%Y%m%d").tm_wday >= 5:
        cur = time.strftime("%Y%m%d", time.localtime(time.mktime(time.strptime(cur, "%Y%m%d")) - 86400))
    cache_set(key, cur)
    return cur


def recent_trade_dates(n: int = 30) -> List[str]:
    """最近 n 个**真实交易日**，降序（第一个是最近的一天）。

    优先取上证日K的日期序列；接口不可用时才回落到「跳周末」的日历推算。
    这样节假日不会凭空多出一天，历史回填也不会去请求休市日。
    """
    di = index_trade_dates()
    if di:
        return list(reversed(di[-max(1, n):]))
    out: List[str] = []
    cur = resolve_trade_date()
    for _ in range(n * 3):
        if len(out) >= n:
            break
        if time.strptime(cur, "%Y%m%d").tm_wday < 5:
            out.append(cur)
        cur = time.strftime("%Y%m%d",
                            time.localtime(time.mktime(time.strptime(cur, "%Y%m%d")) - 86400))
    return out


# ---------------------------------------------------------------- 两市成交额

def fetch_market_turnover() -> Dict[str, Any]:
    """
    沪深两市合计成交额 + 较上一交易日变化。

    数据源（双源降级）：
      主源 腾讯 qt.gtimg.cn（字段 37 = 成交额，单位万元，收盘后仍稳定）
      备源 东财 ulist（字段 f6 = 成交额，单位元；收盘后易被限流断连）

    较上一日：用东财指数历史 K 线取昨日两市合计成交额做对比。
    返回 {amount(亿元), prevAmount(亿元), changePct, sh, sz, source}
    """
    sh = sz = None
    src = ""

    # --- 主源：腾讯（单位万元） ---
    try:
        raw = http_get("https://qt.gtimg.cn/q=sh000001,sz399001",
                       referer="https://gu.qq.com/", encoding="gbk")
        for line in raw.strip().split(";"):
            if "=" not in line:
                continue
            var, _, payload = line.partition("=")
            var = var.strip()
            f = payload.strip().strip('"').split("~")
            if len(f) < 38:
                continue
            try:
                amt = float(f[37]) * 1e4          # 万元 → 元
            except (ValueError, TypeError):
                continue
            if var == "v_sh000001":
                sh = amt
            elif var == "v_sz399001":
                sz = amt
        if sh is not None and sz is not None:
            src = "腾讯财经"
    except Exception:
        sh = sz = None

    # --- 备源：东财（单位元） ---
    if sh is None or sz is None:
        try:
            j = http_get_json(
                "https://push2.eastmoney.com/api/qt/ulist.np/get"
                "?fltt=2&invt=2&secids=1.000001,0.399001"
                "&fields=f2,f3,f4,f6,f12,f14")
            sh = sz = None
            for d in (j.get("data") or {}).get("diff") or []:
                if d.get("f12") == "000001":
                    sh = d.get("f6")
                elif d.get("f12") == "399001":
                    sz = d.get("f6")
            if sh is not None and sz is not None:
                src = "东方财富"
        except Exception:
            sh = sz = None

    total = None
    if sh is not None and sz is not None:
        total = (sh + sz) / 1e8          # 元 → 亿元

    # ---- 每日成交额存档：把当日「完整」成交额按交易日存下来 ----
    # 目的：昨日基准不再依赖会被限流的东财 K 线，也不依赖会被盘中残值污染的滚动缓存。
    # 只要每天收盘后存一次完整值，次日即可从存档精确取到昨日基准。
    today = resolve_trade_date()
    MIN_TOTAL_YI = 8000.0   # 两市合计成交额合理性下限（亿元），正常均 >1 万亿
    daily = disk_cache_load("turnover_daily.json")
    daily = daily if isinstance(daily, dict) else {}

    # 上一交易日（真实交易日列表，跳过周末/节假日）
    def _prev_trade_date(d: str) -> Optional[str]:
        try:
            dates = index_trade_dates()
            earlier = [x for x in dates if x < d]
            return earlier[-1] if earlier else None
        except Exception:
            return None

    # 较上一交易日：按优先级 ①东财日K → ②本地每日存档 → ③滚动缓存。
    # 不能依赖本地缓存的滚动值——盘中抓到的残缺份额（如 160 亿 / 5011 亿）
    # 一旦被写入，次日滚动成「昨日基准」就会算出荒谬涨幅（+10186% / +176%）。
    # 教训：绝对下限挡不住盘中残值（盘中任意时刻都可能 >5000 亿），
    #       必须再校验「昨日值应与今日成交额处于同一量级」。
    prev = None              # 单位：亿元
    prev_src = ""            # 昨日基准来源，便于口径透明
    snap = disk_cache_load("turnover_prev.json")
    snap = snap if isinstance(snap, dict) else {}

    def _plausible(v: Optional[float]) -> bool:
        """昨日基准合理性：绝对下限 + 与今日同量级（防止盘中残值蒙混过关）。"""
        if not v or v <= MIN_TOTAL_YI:
            return False
        if total and total > 0:
            ratio = v / total
            if ratio < 0.6 or ratio > 1.6:   # 昨日与今日量级应在 0.6~1.6 倍间
                return False
        return True

    # 直连请求（绕开全局 0.45s 节流，避免与高频接口互相拖累），带重试。
    # push2his 常被瞬时限流返回空 body，重试 3 次 + 退避可显著提高命中率。
    def _fast_json(url: str, referer: str, retries: int = 3):
        last = None
        for attempt in range(retries):
            try:
                req = urllib.request.Request(url, headers={
                    "User-Agent": UA, "Referer": referer,
                    "Accept": "*/*", "Accept-Language": "zh-CN,zh;q=0.9",
                })
                with urllib.request.urlopen(req, timeout=8, context=SSL_CTX) as resp:
                    raw = resp.read()
                if not raw:
                    raise FetchError("empty body")
                return json.loads(raw.decode("utf-8", "replace"))
            except Exception as e:
                last = e
                if attempt < retries - 1:
                    time.sleep(0.4 * (attempt + 1))
        raise last

    # 同一时间点基准：东财 5 日分时，按分钟累加成交额。
    # 只用于「昨同刻」对比；主成交额仍用腾讯实时值。
    same_time: Dict[str, Any] = {
        "sameTimeAmount": None,
        "prevSameTimeAmount": None,
        "sameTimeChangeAmt": None,
        "sameTimeChangePct": None,
        "prevSameTimeDate": None,
        "prevSameTimeTime": None,
        "prevFullAmount": None,
        "prevFullDate": None,
        "prevFullSource": None,
        "sameTimeSource": None,
    }
    try:
        trend_by_market: Dict[str, Dict[str, List[tuple]]] = {}
        for secid in ("1.000001", "0.399001"):
            j = _fast_json(
                "https://push2his.eastmoney.com/api/qt/stock/trends2/get"
                f"?secid={secid}&ndays=5&iscr=0"
                "&fields1=f1,f2,f3,f4,f5,f6,f7,f8"
                "&fields2=f51,f52,f53,f54,f55,f56,f57,f58",
                referer="https://quote.eastmoney.com/")
            rows = (j.get("data") or {}).get("trends") or []
            by_date: Dict[str, List[tuple]] = {}
            for x in rows:
                p = str(x).split(",")
                if len(p) < 7:
                    continue
                try:
                    dt, tm = p[0].split(" ")[0].replace("-", ""), p[0].split(" ")[1]
                    amt = float(p[6])
                except (ValueError, IndexError):
                    continue
                by_date.setdefault(dt, []).append((tm, amt))
            trend_by_market[secid] = by_date

        sh_d = trend_by_market.get("1.000001") or {}
        sz_d = trend_by_market.get("0.399001") or {}
        if today in sh_d and today in sz_d:
            cutoff = max(t for t, _ in sh_d[today])
            prev_dates = [d for d in sh_d if d < today and d in sz_d]
            if prev_dates:
                pdate = max(prev_dates)

                def _sum_to(market: Dict[str, List[tuple]], date: str) -> float:
                    return sum(a for tm, a in (market.get(date) or []) if tm <= cutoff)

                cur = _sum_to(sh_d, today) + _sum_to(sz_d, today)
                prev_same = _sum_to(sh_d, pdate) + _sum_to(sz_d, pdate)
                prev_full = (sum(a for _, a in (sh_d.get(pdate) or []))
                             + sum(a for _, a in (sz_d.get(pdate) or [])))
                if cur > 0 and prev_same > 0:
                    same_time.update({
                        "sameTimeAmount": round(cur / 1e8, 1),
                        "prevSameTimeAmount": round(prev_same / 1e8, 1),
                        "sameTimeChangeAmt": round((cur - prev_same) / 1e8, 1),
                        "sameTimeChangePct": round((cur - prev_same) / prev_same * 100, 2),
                        "prevSameTimeDate": pdate,
                        "prevSameTimeTime": cutoff,
                        "prevFullAmount": round(prev_full / 1e8, 1) if prev_full > 0 else None,
                        "prevFullDate": pdate,
                        "prevFullSource": "东财5日分时汇总",
                        "sameTimeSource": "东财5日分时",
                    })
                # 自愈补档：原每日存档只在「收盘后访问过页面」才写，若某交易日
                # 无人打开工作台，次日就会因缺档显示「—」。东财分时成功返回
                # 昨日全天值时顺手补齐，避免同类缺口复发。
                if prev_full > 0:
                    v = round(prev_full / 1e8, 1)
                    if _plausible(v) and daily.get(pdate) is None:
                        daily[pdate] = v
                        disk_cache_save("turnover_daily.json", dict(sorted(daily.items())))
    except Exception:
        pass

    # 主源：东财日 K，取「日期严格早于今日」的最近一个交易日的完整成交额
    try:
        prev_sh = prev_sz = None
        for secid in ("1.000001", "0.399001"):
            j = _fast_json(
                "https://push2his.eastmoney.com/api/qt/stock/kline/get"
                f"?secid={secid}&klt=101&fqt=1&lmt=6&end=20500101"
                "&fields1=f1,f2,f3,f4,f5,f6&fields2=f51,f52,f53,f54,f55,f56,f57",
                referer="https://quote.eastmoney.com/")
            klines = (j.get("data") or {}).get("klines") or []
            last = None
            for k in klines:
                p = k.split(",")
                kdate = p[0].replace("-", "")     # 2026-11-23 -> 20261123
                if kdate < today:                 # 跳过今日及以后，取最近历史交易日
                    last = float(p[6])            # 成交额，单位元
            if secid == "1.000001":
                prev_sh = last
            else:
                prev_sz = last
        cand = (prev_sh + prev_sz) / 1e8 if (prev_sh and prev_sz) else None
        if _plausible(cand):
            prev = cand
            prev_src = "东财日K"
    except Exception:
        prev = None

    # 降级②：本地每日成交额存档（最可靠，按真实交易日精确取值，不依赖东财）。
    if prev is None:
        pdate = _prev_trade_date(today)
        if pdate and str(pdate) in daily:
            try:
                v = float(daily[str(pdate)])
                if _plausible(v):
                    prev = v
                    prev_src = "每日存档"
            except (TypeError, ValueError):
                pass

    # 降级③：旧滚动缓存。必须同时满足：①对应日期严格早于今日（今日值不能当昨日）；
    # ②量级校验通过（残缺值一律不采信）。仅当日收盘完整值才可能被采信。
    if prev is None:
        for dkey, akey in (("cdate", "camount"), ("pdate", "pamount")):
            d = str(snap.get(dkey) or "").replace("-", "")
            if not d or d >= today:      # 必须是严格早于今日的交易日
                continue
            try:
                v = float(snap.get(akey))
            except (TypeError, ValueError):
                continue
            if _plausible(v):
                prev = v
                prev_src = "本地缓存"
                break

    change_pct = None
    change_amt = None
    if total and prev:
        change_pct = round((total - prev) / prev * 100, 2)
        change_amt = round(total - prev, 1)   # 亿元，供前端显示金额变化

    # 写盘：仅在总成交额合理时才记，避免盘中残缺值污染缓存。
    # 关键：原先「每天只在日期变化时写一次」，若首次请求发生在盘中，
    #       全天缓存都会停留在该残值（如 5011），次日滚动成荒谬基准。
    # 改进：收盘后（≥15:00 或周末）用完整值覆盖当天的残值；盘中不反复写。
    if total and total > MIN_TOTAL_YI:
        try:
            now = time.localtime()
            hhmm = time.strftime("%H%M", now)
            hm = int(hhmm[:2]) * 60 + int(hhmm[2:])
            closed = (now.tm_wday >= 5) or (hm >= 900)   # 周末或 15:00 后
            cur = None
            try:
                cur = float(snap.get("camount"))
            except (TypeError, ValueError):
                pass
            stale_day = snap.get("cdate") != today
            # 当日无记录→写入；收盘后且当日值为残值→用完整值覆盖
            need_write = stale_day or (
                closed and (cur is None or cur < total * 0.6))
            if need_write:
                disk_cache_save("turnover_prev.json", {
                    "pdate": snap.get("cdate"), "pamount": snap.get("camount"),
                    "cdate": today, "camount": round(total, 1),
                })
        except Exception:
            pass

    # 每日成交额存档：收盘后把当日完整值写入，供次日精确取昨日基准。
    # 盘中不写（避免残值入库）；仅当存档缺失或当前值明显更大时才覆盖。
    if total and total > MIN_TOTAL_YI:
        try:
            now = time.localtime()
            hhmm = time.strftime("%H%M", now)
            hm = int(hhmm[:2]) * 60 + int(hhmm[2:])
            closed = (now.tm_wday >= 5) or (hm >= 900)
            old = daily.get(today)
            old_v = float(old) if old is not None else None
            if closed and (old_v is None or total > old_v * 1.1):
                daily[today] = round(total, 1)
                # 只保留最近 10 个交易日条目，避免无限增长
                keep = set(index_trade_dates()[-10:]) or set(daily.keys())
                trimmed = {k: v for k, v in daily.items() if k in keep or k == today}
                disk_cache_save("turnover_daily.json", trimmed)
        except Exception:
            pass

    return {
        "amount": round(total, 1) if total else None,        # 亿元
        "prevAmount": round(prev, 1) if prev else None,
        "prevSource": prev_src or None,
        "changePct": change_pct,
        "changeAmt": change_amt,                            # 亿元差额
        "sh": round(sh / 1e8, 1) if sh else None,
        "sz": round(sz / 1e8, 1) if sz else None,
        "source": src,
        # 昨日同一时间点累计成交额（亿元）；无法取得时为 None，前端回退全天口径
        **same_time,
    }


# ---------------------------------------------------------------- 概念题材

def fetch_concept_rank(limit: int = 20) -> List[Dict[str, Any]]:
    """
    概念/题材板块排名（东财概念板块，fs=m:90+t:3）。

    返回按涨跌幅排序的概念板块列表，含领涨股、涨停家数等。
    字段映射（东财 f 字段）：
      f14 板块名 / f3 涨跌幅 / f12 板块代码 / f128 领涨股 / f136 领涨股涨跌幅
      f104 上涨家数 / f105 下跌家数

    降级：东财 push2 clist 接口收盘后常被限流（Remote end closed），
    此时降级复用同花顺行业板块数据（fetch_sector_rank），字段映射后返回，
    保证「题材概念」表格在限流时仍有数据（行业 vs 概念口径略有差异，可接受）。
    """
    out: List[Dict[str, Any]] = []
    try:
        j = http_get_json(
            "https://push2.eastmoney.com/api/qt/clist/get"
            f"?pn=1&pz={limit}&po=1&np=1&fltt=2&invt=2&fid=f3"
            "&fs=m:90+t:3"
            "&fields=f3,f6,f12,f14,f104,f105,f128,f136,f140")
        for d in (j.get("data") or {}).get("diff") or []:
            out.append({
                "name": d.get("f14"),
                "code": d.get("f12"),
                "changePct": d.get("f3"),
                "upCount": d.get("f104"),
                "downCount": d.get("f105"),
                "leader": d.get("f128") or d.get("f140"),
                "leaderPct": d.get("f136"),
                "amount": d.get("f6"),
            })
        if out:
            return out
    except Exception:
        pass

    # 降级：同花顺行业板块（字段映射为概念板块结构）
    try:
        sectors = fetch_sector_rank()
        for s in sectors[:limit]:
            out.append({
                "name": s.get("name"),
                "code": None,
                "changePct": s.get("changePct"),
                "upCount": s.get("up"),
                "downCount": s.get("down"),
                "leader": s.get("leader"),
                "leaderPct": s.get("leaderChangePct"),
                "amount": s.get("amount"),
            })
    except Exception:
        pass
    return out


def fetch_concept_zt_count(zt_pool: Dict[str, Any]) -> Dict[str, int]:
    """
    统计各概念的涨停家数：从涨停池里按 industry 字段聚合。
    涨停池的 industry 字段是行业，但同花顺备源用 reason_type 作题材。
    这里以涨停池的 industry 为准做聚合，供「题材热度」展示。
    """
    from collections import Counter
    c: Counter = Counter()
    for p in (zt_pool.get("pool") or []):
        ind = p.get("industry") or "其他"
        c[ind] += 1
    return dict(c.most_common())


# ---------------------------------------------------------------- 个股板块归属

# 东财 F10「所属板块」返回项的分类依据：
#   BOARD_RANK 1..3  → 申万行业层级（一级/二级/三级）
#   IS_PRECISE == "1" → 东财官方标注的「概念题材」（精确归属）
#   其余              → 地域 / 风格指数 / 特色标记（股东户数、融资融券等），非题材，剔除
#
# 口径交叉验证：rank2 与东财 qt/slist?spt=1 返回的「所属行业板块」在
# 600519/300308/688981/002594/002230/600030 六只样本上完全一致，
# 故 rank1..3 取行业、IS_PRECISE=1 取概念，两者互不重叠。
_BOARD_CODE_CACHE: Dict[str, str] = {}
_BOARD_TTL = 7 * 24 * 3600  # 板块归属变化很慢，缓存一周


def _em_board_name(code: str) -> str:
    """6 位代码 → 东财带市场前缀的代码（SH/SZ/BJ）。"""
    code = str(code or "").strip()
    if not code:
        return ""
    if code[:2].upper() in ("SH", "SZ", "BJ"):
        return code.upper()
    if code.startswith(("6", "9")):
        return "SH" + code
    if code.startswith(("0", "2", "3")):
        return "SZ" + code
    if code.startswith(("4", "8")):
        return "BJ" + code
    return "SH" + code


def fetch_stock_boards(code: str) -> Dict[str, Any]:
    """
    个股所属板块 + 概念题材。

    数据源：东财 F10 CoreConception（个股 → 所属板块 ssbk 列表）。

    口径：
      industry  申万行业层级，取 rank1（一级）与 rank2（二级）
                —— rank2 与东财「所属行业板块」逐只交叉核对一致
      concepts  东财官方标记 IS_PRECISE=="1" 的概念题材（精确归属）
      region    rank4 的地域板块（若存在）

    剔除项：股东户数变化、融资融券、大盘股、MSCI 中国、昨日涨停等
    特色/风格标记 —— 它们不是题材，混进概念列表会污染判断。

    降级：接口失败返回空结构，不抛异常（调用方按「无板块信息」处理）。
    """
    code = str(code or "").strip()
    empty: Dict[str, Any] = {
        "code": code, "industry": "", "industry2": "", "concepts": [],
        "region": "", "source": "", "ok": False,
    }
    if not code:
        return empty

    cached = cache_get("boards:" + code, _BOARD_TTL)
    if cached is not None:
        return cached

    em = _em_board_name(code)
    url = ("https://emweb.securities.eastmoney.com/PC_HSF10/CoreConception/PageAjax"
           f"?code={em}")
    try:
        j = http_get_json(url, referer="https://emweb.securities.eastmoney.com/",
                          timeout=12)
    except Exception:
        return empty

    try:
        ssbk = j.get("ssbk") or []
    except Exception:
        return empty
    if not ssbk:
        return empty

    industry = ""
    industry2 = ""
    region = ""
    concepts: List[str] = []
    seen_concept = set()
    for it in ssbk:
        name = str(it.get("BOARD_NAME") or "").strip()
        if not name:
            continue
        rank = it.get("BOARD_RANK")
        precise = str(it.get("IS_PRECISE"))
        if precise == "1":
            if name not in seen_concept:
                seen_concept.add(name)
                concepts.append(name)
            continue
        # 非概念项：只有前三位是行业层级，第四位是地域
        if rank == 1 and not industry:
            industry = name
        elif rank == 2 and not industry2:
            industry2 = name
        elif rank == 4 and not region:
            # rank4 未必是地域：中芯国际排的是「股东户数减少」。
            # 地域板块名统一以「板块」结尾，用它把特色标记挡掉。
            if name.endswith("板块"):
                region = name

    out = {
        "code": code,
        "industry": industry,
        "industry2": industry2,
        "concepts": concepts,
        "region": region,
        "source": "东方财富 F10 · 所属板块",
        "ok": bool(industry or concepts),
    }
    if out["ok"]:
        cache_set("boards:" + code, out)
    return out


def fetch_stock_boards_batch(codes: List[str], limit: int = 60) -> Dict[str, Any]:
    """批量取个股板块归属。逐只串行（东财接口对并发敏感），单只失败不影响其他。"""
    out: Dict[str, Any] = {}
    seen = set()
    n = 0
    for c in (codes or []):
        c = str(c or "").strip()
        if not c or c in seen:
            continue
        seen.add(c)
        if n >= limit:
            break
        n += 1
        try:
            out[c] = fetch_stock_boards(c)
        except Exception:
            out[c] = {"code": c, "industry": "", "industry2": "", "concepts": [],
                      "region": "", "source": "", "ok": False}
    return out


def fetch_sector_structure(zt_pool: Dict[str, Any],
                           concept_rank: List[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    """板块结构：从涨停池按行业聚合涨停股明细，识别板块内部结构。

    核心回答「谁在涨」而非「谁涨了」：
    - 涨停潮：同板块 ≥3 只涨停 → 强势板块（资金阵地）
    - 龙头：板块内连板数最高的涨停股（领涨、敢接力）
    - 跟风小弟：板块内首板涨停股（看龙头脸色）
    - 中军：板块内未涨停但涨幅稳健的大票（用概念涨幅榜 leader 近似）
    - 性质：多日多板（statDays>1 且连板≥2）→ 老轮动；否则 → 新题材

    返回按涨停家数降序的板块列表，每项含涨停股明细与角色分层。
    """
    concept_rank = concept_rank or []
    # 概念涨幅榜：板块名 -> 领涨股信息（用于「中军」近似）
    concept_map = {c.get("name"): c for c in concept_rank if c.get("name")}

    # 1. 按行业聚合涨停股
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for p in (zt_pool.get("pool") or []):
        ind = p.get("industry") or "其他"
        groups.setdefault(ind, []).append(p)

    out: List[Dict[str, Any]] = []
    for ind, stocks in groups.items():
        # 按连板数降序、封单降序排列（龙头在前）
        stocks.sort(key=lambda x: (-(x.get("boards") or 1),
                                   -(x.get("sealFund") or 0)))
        zt_count = len(stocks)
        max_board = max((s.get("boards") or 1) for s in stocks)

        # 角色分层
        leader = None
        followers = []
        for s in stocks:
            if (s.get("boards") or 1) >= 2 and leader is None:
                leader = s
            elif (s.get("boards") or 1) == 1:
                followers.append(s)

        # 板块性质：老轮动 vs 新题材
        # 多日连板（statDays > 1）且最高板 ≥3 → 老题材反复炒作；
        # 最高板 ≥2 或存在多日涨停统计 → 老轮动；
        # 全是首板且无多日统计 → 新题材启动。
        has_multi_day = any((s.get("statDays") or 1) > 1 for s in stocks)
        if max_board >= 3:
            nature = "老轮动"          # 已接力多日，反复炒作
        elif max_board == 2 or has_multi_day:
            nature = "发酵中"          # 二板出现，题材在接力
        else:
            nature = "新题材"          # 纯首板，或刚启动

        # 结构完整性：有龙头 + 有跟风 = 结构完整
        has_leader = leader is not None
        has_follow = len(followers) >= 1
        if zt_count == 1:
            structure = "孤板"         # 只有一只孤零零涨停，大概率一日游
            verdict = "独苗涨停，缺乏接力，谨防一日游"
        elif has_leader and has_follow:
            structure = "完整"
            verdict = "龙头+跟风齐备，板块结构完整，持续性强"
        elif has_leader:
            structure = "缺跟风"
            verdict = "有龙头但跟风不足，需观察能否扩散"
        else:
            structure = "散板"
            verdict = "多只首板无龙头，群龙无首，方向未明"

        # 中军：概念涨幅榜里的领涨股（若非涨停股，则是「趋势中军」近似）
        mid_army = None
        c = concept_map.get(ind)
        if c and c.get("leader"):
            leader_name = c.get("leader")
            if not any((s.get("name") == leader_name) for s in stocks):
                mid_army = {"name": leader_name, "pct": c.get("leaderPct")}

        # 口径标注：板块名来自涨停池的「行业/涨停原因」字段，属于本地聚合推导，
        # 不是真正的概念板块成分；中军更是概念榜领涨股的近似值。
        pool_source = zt_pool.get("source") or "涨停池"
        out.append({
            "name": ind,
            "ztCount": zt_count,
            "strong": zt_count >= 3,          # 涨停潮
            "maxBoard": max_board,
            "nature": nature,
            "structure": structure,
            "verdict": verdict,
            "source": pool_source + " · 行业聚合",
            "confidence": "推导",
            # code 必须保留：板块退潮、板块跟随都要靠它去取这批成分股的行情。
            # 之前只存 name/boards/changePct，导致两个结论无法计算。
            "leader": leader and {
                "code": leader.get("code"),
                "name": leader.get("name"), "boards": leader.get("boards"),
                "changePct": leader.get("changePct"),
                "sealFund": leader.get("sealFund"),
            },
            "followers": [{
                "code": s.get("code"),
                "name": s.get("name"), "boards": s.get("boards"),
                "changePct": s.get("changePct"),
                "sealFund": s.get("sealFund"),
            } for s in followers],
            "midArmy": (dict(mid_army, confidence="近似",
                             source="概念涨幅榜领涨股")
                        if mid_army else None),
            "stocks": [{
                "code": s.get("code"),
                "name": s.get("name"), "boards": s.get("boards"),
                "changePct": s.get("changePct"),
                "sealFund": s.get("sealFund"),
            } for s in stocks],
        })

    # 按涨停家数降序（涨停潮在前）
    out.sort(key=lambda x: (-x["ztCount"], -x["maxBoard"]))
    return out


# ---------------------------------------------------------------- 消息与公告

def fetch_announcements(limit: int = 10) -> List[Dict[str, Any]]:
    """东财上市公司公告（盘后公告为主）。"""
    out: List[Dict[str, Any]] = []
    try:
        j = http_get_json(
            "https://np-anotice-stock.eastmoney.com/api/security/ann"
            f"?sr=-1&page_size={limit}&page_index=1&ann_type=A&client_source=web")
        for d in (j.get("data") or {}).get("list") or []:
            codes = d.get("codes") or [{}]
            cols = d.get("columns") or [{}]
            out.append({
                "title": d.get("title") or d.get("title_ch"),
                "stock": codes[0].get("short_name"),
                "stockCode": codes[0].get("stock_code"),
                "type": cols[0].get("column_name"),
                "time": (d.get("display_time") or "")[:16],
            })
    except Exception:
        pass
    return out


def fetch_fast_news(limit: int = 10) -> List[Dict[str, Any]]:
    """东财全球财经快讯（政策/外围/重要事件）。"""
    out: List[Dict[str, Any]] = []
    try:
        j = http_get_json(
            "https://np-weblist.eastmoney.com/comm/web/getFastNewsList"
            f"?client=web&biz=web_724&fastColumn=102&sortEnd=&pageSize={limit}&req_trace=")
        for d in (j.get("data") or {}).get("fastNewsList") or []:
            out.append({
                "summary": d.get("summary"),
                "time": (d.get("showTime") or d.get("realSort") or "")[:16],
                "code": d.get("code"),
            })
    except Exception:
        pass
    return out


def fetch_global_markets() -> List[Dict[str, Any]]:
    """外围市场：美股三大指数 + 恒生指数（腾讯源，收盘后仍稳定）。"""
    out: List[Dict[str, Any]] = []
    # 腾讯代码：道琼斯 usDJI / 纳斯达克 usIXIC / 标普500 usINX / 恒指 hkHSI
    symbols = [("usDJI", "道琼斯"), ("usIXIC", "纳斯达克"),
               ("usINX", "标普500"), ("hkHSI", "恒生指数")]
    try:
        raw = http_get("https://qt.gtimg.cn/q=" + ",".join(s[0] for s in symbols),
                       referer="https://gu.qq.com/", encoding="gbk")
        for line in raw.strip().split(";"):
            if "=" not in line:
                continue
            var, _, payload = line.partition("=")
            var = var.strip()
            f = payload.strip().strip('"').split("~")
            if len(f) < 33:
                continue
            name = next((s[1] for s in symbols if s[0] == var), f[1] if len(f) > 1 else var)
            try:
                pct = float(f[32]) if f[32] else None
            except (ValueError, TypeError):
                pct = None
            try:
                price = float(f[3]) if len(f) > 3 and f[3] else None
            except (ValueError, TypeError):
                price = None
            out.append({
                "name": name,
                "code": var,
                "price": price,
                "changePct": pct,
            })
    except Exception:
        pass

    # 东财备源
    if not out:
        try:
            j = http_get_json(
                "https://push2.eastmoney.com/api/qt/ulist.np/get"
                "?fltt=2&invt=2&secids=100.DJIA,100.NDX,100.SPX,100.HSI"
                "&fields=f2,f3,f4,f12,f14")
            for d in (j.get("data") or {}).get("diff") or []:
                out.append({
                    "name": d.get("f14"),
                    "code": d.get("f12"),
                    "price": d.get("f2"),
                    "changePct": d.get("f3"),
                })
        except Exception:
            pass
    return out


def fetch_prev_board_dist(date: Optional[str] = None) -> Dict[int, int]:
    """拉取指定交易日的涨停池连板分布（连板数 -> 家数）。

    用于计算「连板晋级率」：今日 N 板数 / 昨日 (N-1) 板数。
    返回 {1: 首板家数, 2: 2板家数, ...}，取不到返回空 dict。
    """
    d = date or recent_trade_dates(2)[-1]  # 默认上一交易日
    try:
        j = http_get_json(
            "https://push2ex.eastmoney.com/getTopicZTPool"
            f"?{EM_UT}&Pageindex=0&pagesize=500&sort=fbt%3Aasc&date={d}",
            retries=2)
        pool = (j.get("data") or {}).get("pool") or []
        dist: Dict[int, int] = {}
        for p in pool:
            b = int(p.get("lbc") or 1)
            dist[b] = dist.get(b, 0) + 1
        return dist
    except Exception:
        return {}


def _stock_market(code: str) -> str:
    """A 股代码 → 腾讯行情前缀（含北交所）。"""
    c = str(code or "").strip()
    if c.startswith(("sh", "sz", "bj")):
        return c
    # 5 开头为沪市基金/ETF（50/51/52/56/58），此前漏判成 sz，
    # 导致 588170 等科创 ETF 批量行情取不到现价（做T价差追踪同样受影响）。
    if c.startswith(("6", "9", "5")):
        return "sh" + c
    if c.startswith(("8", "4")):
        return "bj" + c
    return "sz" + c


def _batch_stock_quotes(codes: List[str],
                        fast: bool = False) -> Dict[str, Dict[str, Any]]:
    """腾讯批量行情 → {code: {name, pct, price}}；分批 60 只，失败静默跳过。

    亏钱效应与板块退潮共用同一份行情，保证两个结论口径完全一致。
    price 取 f[3]（现价），供日内做T的 mark-to-market 价差追踪使用。

    fast=True 走腾讯直连、绕过东财的 0.45s 全局节流（做T监控只几只票，
    串行节流会让每次扫描额外多等一拍）；2026-12-10 修复：直连改用 GBK
    解码，name 字段不再是乱码，竞价页补 ETF 名称也可直接使用。
    """
    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(codes), 60):
        chunk = [c for c in codes[i:i + 60] if c]
        if not chunk:
            continue
        try:
            url = "https://qt.gtimg.cn/q=" + ",".join(_stock_market(c) for c in chunk)
            if fast:
                # qt.gtimg.cn 的名称是 GBK：竞价页补 ETF 名称依赖此字段，
                # 用默认 utf-8 会把「科创半导体ETF华夏」解成菱形乱码。
                raw = _tencent_fast_get(url, timeout=6, encoding="gbk")
            else:
                raw = http_get(url, referer="https://gu.qq.com/", encoding="gbk")
            for line in raw.strip().split(";"):
                if "=" not in line:
                    continue
                _, _, payload = line.partition("=")
                f = payload.strip().strip('"').split("~")
                if len(f) > 32:
                    try:
                        pct = float(f[32]) if f[32] else None
                    except (ValueError, TypeError):
                        pct = None
                    try:
                        price = float(f[3]) if f[3] else None
                    except (ValueError, TypeError):
                        price = None
                    out[f[2]] = {"name": f[1], "pct": pct, "price": price}
        except Exception:
            continue
    return out


def fetch_loss_effect() -> Dict[str, Any]:
    """亏钱效应：昨日涨停股今日表现 + 高位连板股今日表现。

    核心回答「今天追高/打板的人赚了还是亏了」：
    - 昨涨停今表现：昨日涨停股今日红盘率、平均涨幅、大面股（跌超5%）名单
    - 高位补跌：昨日连板股（≥2板）今日表现，识别龙头崩没崩

    数据源：昨日涨停池（东财，含 date 参数）+ 今日实时行情（腾讯批量）。
    返回 {upRatio, avgPct, bigLoss, highBoard, ...}
    """
    prev_date = recent_trade_dates(2)[-1]  # 上一交易日

    # 1. 昨日涨停池
    pool = []
    try:
        j = http_get_json(
            "https://push2ex.eastmoney.com/getTopicZTPool"
            f"?{EM_UT}&Pageindex=0&pagesize=500&sort=fbt%3Aasc&date={prev_date}",
            retries=2)
        pool = (j.get("data") or {}).get("pool") or []
    except Exception:
        pool = []

    if not pool:
        return {"upRatio": None, "avgPct": None, "bigLoss": [], "highBoard": []}

    # 2. 批量查今日行情（腾讯，分批 60 只）
    all_codes = [p.get("c") for p in pool if p.get("c")]
    quotes = _batch_stock_quotes(all_codes)

    # 3. 昨涨停今表现
    pcts = [q["pct"] for q in quotes.values() if q.get("pct") is not None]
    up = sum(1 for p in pcts if p > 0)
    down = sum(1 for p in pcts if p < 0)
    up_ratio = round(up / len(pcts) * 100, 1) if pcts else None
    avg_pct = round(sum(pcts) / len(pcts), 2) if pcts else None

    # 大面股：跌超 5%
    big_loss = sorted(
        [{"name": q["name"], "code": c, "pct": q["pct"]}
         for c, q in quotes.items() if q.get("pct") is not None and q["pct"] <= -5],
        key=lambda x: x["pct"])[:15]

    # 4. 高位补跌：昨日连板股（≥2板）今日表现
    # 状态判定：
    #   - pct >= 9.5 → 晋级（今日继续涨停）
    #   - pct <= -9.5 → 跌停（断板跌停，最凶险）
    #   - 其余 → 断板（高位震荡回落，未跌停）
    high_board = []
    for p in pool:
        if (p.get("lbc") or 1) < 2:
            continue
        c = p.get("c")
        q = quotes.get(c)
        if q and q.get("pct") is not None:
            pct = q["pct"]
            if pct >= 9.5:
                status = "晋级"     # 继续涨停，接力成功
            elif pct <= -9.5:
                status = "跌停"     # 断板跌停，高位崩盘
            else:
                status = "断板"     # 未跌停但止步，高位震荡
            high_board.append({
                "name": p.get("n"), "code": c,
                "boards": p.get("lbc"), "pct": pct, "status": status,
            })
    high_board.sort(key=lambda x: x["pct"], reverse=True)

    # 昨日高位票走势汇总（供连板梯队模块「昨日高位票今日如何走」使用）
    promote = sum(1 for h in high_board if h["status"] == "晋级")
    limit_down = sum(1 for h in high_board if h["status"] == "跌停")
    broken = sum(1 for h in high_board if h["status"] == "断板")
    high_board_summary = {
        "total": len(high_board),
        "promote": promote,          # 继续晋级家数
        "limitDown": limit_down,     # 断板跌停家数
        "broken": broken,            # 断板（未跌停）家数
        "list": high_board,          # 明细
    }

    return {
        "prevDate": prev_date,
        "total": len(pcts),
        "upRatio": up_ratio,       # 红盘率
        "avgPct": avg_pct,         # 平均涨幅
        "bigLoss": big_loss,       # 大面股
        "highBoard": high_board,   # 高位补跌（含状态）
        "highBoardSummary": high_board_summary,
    }


def fetch_sector_ebb(prev_date: Optional[str] = None,
                     market_pct: Optional[float] = None) -> Dict[str, Any]:
    """板块退潮：昨日「涨停潮」板块的成员股，今日是不是集体退潮。

    口径（先定死，避免把普跌误判成板块崩了）：
      · 昨日涨停潮 = 上一交易日涨停池里同行业 ≥3 只涨停；
      · 成员股今日平均涨幅 avgPct、红盘率 upRatio、大面股数（跌超5%）；
      · **超额** = avgPct − 同期上证涨跌（必须剔除大盘）；
      · 只有「超额 < -2% 且 红盘率 < 30%」才判「退潮」，
        只满足其一判「分化」，都不满足判「延续」；
      · 成员不足 2 只有效行情、或取不到大盘涨幅 → N/A，不参与判定。

    数据源：东财涨停池（按日期）+ 腾讯批量行情，与亏钱效应同源同口径。
    """
    dates = recent_trade_dates(3)
    prev = prev_date or (dates[1] if len(dates) > 1 else None)
    empty = {"prevDate": prev, "marketPct": market_pct, "list": [],
             "ebbCount": 0, "source": "东财涨停池 + 腾讯行情",
             "confidence": "精确", "note": "昨日无涨停潮板块，无需退潮判定"}
    if not prev:
        return empty
    try:
        pool = fetch_zt_pool(prev).get("pool") or []
    except Exception:
        return empty
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for p in pool:
        groups.setdefault(p.get("industry") or "其他", []).append(p)
    strong = [(k, v) for k, v in groups.items() if len(v) >= 3]
    if not strong:
        return empty

    if market_pct is None:
        try:
            idx = fetch_index_quotes()
            market_pct = idx[0].get("changePct") if idx else None
        except Exception:
            market_pct = None
    codes = list({str(p.get("code")) for _, ms in strong for p in ms
                  if p.get("code")})
    quotes = _batch_stock_quotes(codes)

    out: List[Dict[str, Any]] = []
    for name, members in strong:
        pcts = [quotes[str(p.get("code"))]["pct"] for p in members
                if p.get("code") and str(p.get("code")) in quotes
                and quotes[str(p.get("code"))].get("pct") is not None]
        valid = len(pcts)
        avg = round(sum(pcts) / valid, 2) if valid else None
        up_ratio = round(sum(1 for x in pcts if x > 0) / valid * 100, 1) \
            if valid else None
        big_loss = sum(1 for x in pcts if x <= -5)
        excess = round(avg - market_pct, 2) \
            if (avg is not None and market_pct is not None) else None
        if valid < 2 or excess is None:
            verdict, na = "N/A", True
        elif excess < -2 and (up_ratio or 0) < 30:
            verdict, na = "退潮", False
        elif excess < -2 or (up_ratio or 0) < 30:
            verdict, na = "分化", False
        else:
            verdict, na = "延续", False
        out.append({
            "name": name, "ztCount": len(members), "valid": valid,
            "avgPct": avg, "upRatio": up_ratio, "bigLoss": big_loss,
            "excess": excess, "verdict": verdict, "na": na,
            "codes": [str(p.get("code")) for p in members if p.get("code")],
        })
    out.sort(key=lambda x: (x["na"], x["excess"] if x["excess"] is not None else 0))
    return {
        "prevDate": prev, "marketPct": market_pct, "list": out,
        "ebbCount": sum(1 for x in out if x["verdict"] == "退潮"),
        "source": "东财涨停池 + 腾讯行情", "confidence": "精确",
        "note": "退潮 = 平均超额 < -2% 且 红盘率 < 30%（已剔除大盘涨跌）；"
                "有效成员不足 2 只标 N/A",
    }


def fetch_stock_candidates() -> Dict[str, Any]:
    """自选股候选推荐：根据今日涨停池按五种短线类型推荐候选。

    五类型：
    - 日内龙头：连板数最高 + 封单资金大（板块最强）
    - 率先涨停：首次封板时间最早（情绪先锋）
    - 断板反包：炸板后仍封住（broken>0，反包修复）
    - 低位启动：首板 + 成交额放大（低位放量启动）
    - 逆势抗跌：炸板0次 + 封单稳健（封板质量高）

    返回 {candidates: [{type, name, code, boards, sealFund, industry, reason}]}
    """
    r = fetch_zt_pool()
    pool = r.get("pool") or []
    if not pool:
        return {"candidates": []}

    # 涨停原因映射（同花顺 reason_type）：给候选补「涨停原因」字段
    reason_map = fetch_zt_reason()

    def _yi(v):
        """金额格式化：元 → 亿（1位小数）。"""
        if v is None:
            return "—"
        try:
            return "%.1f亿" % (float(v) / 1e8)
        except (ValueError, TypeError):
            return "—"

    # 全局去重集合：同一只股票可能同时满足多个类型（如既是日内龙头又是断板反包），
    # 只归入优先级最高的类型，避免候选列表出现重复行、复选框重复勾选。
    picked_codes: set = set()

    def _pick(key, cond, sort_key, limit=2):
        """按条件筛选 + 排序，取前 limit 只（跳过已被前面类型选中的股票）。"""
        items = [p for p in pool if cond(p)]
        items.sort(key=sort_key)
        out = []
        for p in items:
            if p.get("code") in picked_codes:
                continue
            picked_codes.add(p.get("code"))
            out.append(p)
            if len(out) >= limit:
                break
        return out

    candidates = []

    # 1. 日内龙头：连板数最高（≥2板），再按封单资金降序
    leaders = _pick("日内龙头",
                    lambda p: (p.get("boards") or 1) >= 2,
                    lambda p: -((p.get("boards") or 0) * 1e12 + (p.get("sealFund") or 0)),
                    limit=2)
    for p in leaders:
        candidates.append({
            "type": "日内龙头", "name": p.get("name"), "code": p.get("code"),
            "boards": p.get("boards"), "sealFund": p.get("sealFund"),
            "industry": p.get("industry"),
            "ztReason": reason_map.get(p.get("code"), ""),
            "reason": "%s板，封单%s" % (p.get("boards"), _yi(p.get("sealFund")) if p.get("sealFund") else "—"),
        })

    # 2. 率先涨停：firstSeal 最早
    early = _pick("率先涨停",
                  lambda p: (p.get("firstSeal") is not None),
                  lambda p: p.get("firstSeal") or 99999,
                  limit=2)
    for p in early:
        fs = p.get("firstSeal")
        fs_txt = ""
        if fs:
            s = int(fs)
            hh, mm = s // 10000, (s // 100) % 100
            fs_txt = "%02d:%02d" % (hh, mm)
        candidates.append({
            "type": "率先涨停", "name": p.get("name"), "code": p.get("code"),
            "boards": p.get("boards"), "sealFund": p.get("sealFund"),
            "industry": p.get("industry"),
            "ztReason": reason_map.get(p.get("code"), ""),
            "reason": "首封 %s" % fs_txt,
        })

    # 3. 断板反包：炸板>0 但最终封住
    rebound = _pick("断板反包",
                    lambda p: (p.get("broken") or 0) > 0,
                    lambda p: -((p.get("boards") or 0) * 100 + (p.get("sealFund") or 0) / 1e8),
                    limit=2)
    for p in rebound:
        candidates.append({
            "type": "断板反包", "name": p.get("name"), "code": p.get("code"),
            "boards": p.get("boards"), "sealFund": p.get("sealFund"),
            "industry": p.get("industry"),
            "ztReason": reason_map.get(p.get("code"), ""),
            "reason": "炸板%s次后回封" % p.get("broken"),
        })

    # 4. 低位启动：首板 + 成交额较大（放量）
    low_start = _pick("低位启动",
                      lambda p: (p.get("boards") or 1) == 1,
                      lambda p: -(p.get("amount") or 0),
                      limit=2)
    for p in low_start:
        candidates.append({
            "type": "低位启动", "name": p.get("name"), "code": p.get("code"),
            "boards": p.get("boards"), "sealFund": p.get("sealFund"),
            "industry": p.get("industry"),
            "ztReason": reason_map.get(p.get("code"), ""),
            "reason": "首板放量 %s" % _yi(p.get("amount")) if p.get("amount") else "首板",
        })

    # 5. 逆势抗跌：炸板0次 + 封单稳健（封板质量高）
    steady = _pick("逆势抗跌",
                   lambda p: (p.get("broken") or 0) == 0,
                   lambda p: -(p.get("sealFund") or 0),
                   limit=2)
    for p in steady:
        candidates.append({
            "type": "逆势抗跌", "name": p.get("name"), "code": p.get("code"),
            "boards": p.get("boards"), "sealFund": p.get("sealFund"),
            "industry": p.get("industry"),
            "ztReason": reason_map.get(p.get("code"), ""),
            "reason": "零炸板，封单%s" % (_yi(p.get("sealFund")) if p.get("sealFund") else "稳健"),
        })

    return {"candidates": candidates, "date": resolve_trade_date()}


def fetch_watchlist_verify(stocks: list) -> list:
    """次日验证：对自选股查今日行情，算开盘溢价、承接、板块跟随。

    入参 stocks：[{code, name, type, ...}]（昨日自选）
    返回 [{code, name, type, openPct, nowPct, premium, hold, ...}]
    - openPct：今日开盘涨跌幅（相对昨收）
    - nowPct：现价涨跌幅
    - premium：开盘溢价 = openPct（高开为正）
    - hold：承接 = nowPct - openPct（>0 说明盘中承接走强，<0 回落）
    """
    if not stocks:
        return []

    def _market(c):
        return "sh" + str(c) if str(c).startswith(("6", "68")) else "sz" + str(c)

    codes = [s.get("code") for s in stocks if s.get("code")]
    quotes = {}
    for i in range(0, len(codes), 60):
        chunk = codes[i:i+60]
        try:
            raw = http_get("https://qt.gtimg.cn/q=" + ",".join(_market(c) for c in chunk),
                           referer="https://gu.qq.com/", encoding="gbk")
            for line in raw.strip().split(";"):
                if "=" not in line:
                    continue
                _, _, payload = line.partition("=")
                f = payload.strip().strip('"').split("~")
                if len(f) > 32:
                    code = f[2] if len(f) > 2 else ""
                    try:
                        # f[4]=昨收 f[5]=今开 f[3]=现价
                        preclose = float(f[4]) if f[4] else None
                        openp = float(f[5]) if f[5] else None
                        now = float(f[3]) if f[3] else None
                    except (ValueError, TypeError):
                        preclose = openp = now = None
                    quotes[code] = {
                        "name": f[1], "preclose": preclose,
                        "open": openp, "now": now,
                        "pct": (float(f[32]) if f[32] else None),
                    }
        except Exception:
            continue

    out = []
    for s in stocks:
        code = s.get("code")
        q = quotes.get(code)
        if not q or q.get("preclose") is None:
            continue
        preclose = q["preclose"]
        openp = q.get("open")
        now = q.get("now")
        open_pct = round((openp - preclose) / preclose * 100, 2) if openp else None
        now_pct = q.get("pct")
        # 承接：现价相对开盘价的变化（>0 承接走强，<0 回落）
        hold = None
        if openp and now:
            hold = round((now - openp) / openp * 100, 2)
        out.append({
            "code": code, "name": s.get("name"), "type": s.get("type"),
            "openPct": open_pct,      # 开盘溢价（高开为正）
            "nowPct": now_pct,        # 现价涨跌幅
            "hold": hold,             # 盘中承接（现价 vs 开盘）
        })
    return out


# ---------------------------------------------------------------- 个股多周期行情（分时 / 日K / 周K / 月K / 15m / 30m）
# 供「点击任意股票看图表」弹窗使用。统一走腾讯 ifzq，返回规范化结构：
#   {code, name, period, rows:[[time, open, close, high, low, volume], ...],
#    preClose, source, date}
# 分时周期 rows 为 [[HHMM, price, avgPrice?]] 结构，前端按 period 分流渲染。

def normalize_stock_code(code: str) -> Optional[str]:
    """把 6 位代码或带前缀代码统一成腾讯符号 sh600519 / sz000001。"""
    if not code:
        return None
    s = str(code).strip().lower()
    m = re.fullmatch(r"(sh|sz)?(\d{6})", s)
    if not m:
        return None
    prefix, digits = m.group(1), m.group(2)
    if not prefix:
        prefix = "sh" if digits[0] in ("6", "9", "5") else "sz"
    return prefix + digits


def fetch_stock_chart(code: str, period: str = "day",
                      fast: bool = False) -> Dict[str, Any]:
    """统一多周期行情抓取。

    period: minute | day | week | month | m15 | m30
    返回 rows：
      minute → [[HHMM, price, avgPrice], ...]
      其余   → [[time, open, close, high, low, volume], ...]
    fast=True 走腾讯直连、绕过全局 0.45s 节流（做T分时弹窗用）；数据口径不变。
    """
    sym = normalize_stock_code(code)
    if not sym:
        return {"error": "invalid code", "code": code}
    period = (period or "day").strip().lower()
    if period not in ("minute", "day", "week", "month", "m15", "m30"):
        return {"error": "invalid period", "period": period}

    source = "腾讯财经"
    pre_close = None
    name = ""
    date_str = ""
    rows: List[List[Any]] = []
    try:
        if period == "minute":
            txt = http_get(
                "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/minute/query?code=%s" % sym,
                referer="https://gu.qq.com/", timeout=10)
            j = json.loads(txt)
            node = (j.get("data") or {}).get(sym) or {}
            inner = node.get("data") or {}
            date_str = str(inner.get("date") or "")
            qt = ((node.get("qt") or {}).get(sym) or [])
            if len(qt) > 4:
                name = qt[1]
                try:
                    pre_close = float(qt[4])
                except (ValueError, TypeError):
                    pre_close = None
            amount_prev = 0.0
            vol_prev = 0.0
            for line in (inner.get("data") or []):
                p = str(line).split()
                if len(p) < 2:
                    continue
                try:
                    t = p[0]
                    price = float(p[1])
                    vol = float(p[2]) if len(p) > 2 else 0.0
                    amount = float(p[3]) if len(p) > 3 else 0.0
                    # 均价 = 累计成交额 / (累计量 * 100)，量单位为手
                    avg = round(amount / (vol * 100), 3) if vol > 0 and amount > 0 else price
                    amount_prev, vol_prev = amount, vol
                    rows.append([t, price, avg])
                except (ValueError, TypeError):
                    continue
        else:
            if period in ("m15", "m30"):
                url = ("https://ifzq.gtimg.cn/appstock/app/kline/mkline"
                       "?param=%s,%s,,320" % (sym, period))
            else:
                fq = ",qfq" if period in ("day", "week", "month") else ""
                url = ("https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
                       "?param=%s,%s,,,320%s" % (sym, period, fq))
            txt = (_tencent_fast_get(url, timeout=8) if fast else
                   http_get(url, referer="https://gu.qq.com/", timeout=10))
            j = json.loads(txt)
            node = (j.get("data") or {}).get(sym) or {}
            raw: List[Any] = []
            for key in ("qfq%s" % period, period):
                v = node.get(key)
                if isinstance(v, list) and v:
                    raw = v
                    break
            qt = ((node.get("qt") or {}).get(sym) or [])
            if len(qt) > 4:
                name = qt[1]
                try:
                    pre_close = float(qt[4])
                except (ValueError, TypeError):
                    pre_close = None
            for r in raw:
                if not isinstance(r, (list, tuple)) or len(r) < 6:
                    continue
                try:
                    rows.append([str(r[0]), float(r[1]), float(r[2]),
                                 float(r[3]), float(r[4]), float(r[5])])
                except (ValueError, TypeError):
                    continue
    except Exception as e:  # noqa: BLE001
        return {"error": "fetch failed: %s" % e, "code": sym, "period": period}

    if not rows:
        return {"error": "no data", "code": sym, "period": period,
                "name": name, "source": source}
    return {
        "code": sym, "name": name, "period": period,
        "rows": rows, "preClose": pre_close,
        "source": source, "date": date_str,
    }


# ---------------------------------------------------------------- 资金博弈
# 东财个股分时资金流：按单笔成交金额分档，输出「机构/主力/散户」累计净额曲线。
# 口径：超大单(>100万)≈机构，大单(20-100万)≈主力，中单(4-20万)+小单(<4万)≈散户。
# 这是按单子大小的推断分档，不等于券商席位实名数据；前端须标注「推导口径」。
_EM_FFLOW_UT = "b28854a76650e56d8e0e1e345a3abfb8"
_EM_FFLOW_FIELDS = "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63,f64,f65"
# 2026-12-03：东财对 http 明文请求会直接断连（实测 8 次全失败），https 正常但
# 单域名仍有约 38% 偶发失败；用 https + 跨域名轮换把成功率提到 85% 以上。
# 2026-12-08：push2 主域被 IP 级限流时三个域名会同时断连，补充实测存活的
# push2delay/数字子域作为备域，并加域名健康度（成功优先、失败冷却），
# 避免每次都按顺序把已挂的域名全打一遍、越刷越封。口径与字段不变。
_EM_FFLOW_HOSTS = ("push2.eastmoney.com", "61.push2.eastmoney.com",
                   "push2his.eastmoney.com", "push2delay.eastmoney.com",
                   "63.push2.eastmoney.com", "62.push2.eastmoney.com")
_EM_HOST_HEALTH: Dict[str, Dict[str, float]] = {}
_EM_HOST_LOCK = threading.Lock()
_EM_HOST_COOLDOWN = 90.0   # 失败域名冷却秒数，冷却期内跳过

# ---------------------------------------------------------------- 可选代理出口
# 东财对本机出口 IP 做 IP 级限流时（curl 52 空回复、换请求头/IPv6/绕代理均无效），
# 配一个可用代理即可恢复原生分时。两种方式二选一：
#   1) 环境变量 ASTOCK_FFLOW_PROXY=http://host:port（覆盖 data 目录文件）
#   2) data 目录 fflow_proxy.txt，一行写代理地址（host:port 或 http://host:port）
# 未配置时走默认出口（行为与历史完全一致）。这是纯配置项，不改变任何数据口径。
_FFLOW_PROXY_FILE = "fflow_proxy.txt"


def _fflow_proxy() -> str:
    p = (os.environ.get("ASTOCK_FFLOW_PROXY") or "").strip()
    if p:
        return p
    try:
        fp = disk_cache_path(_FFLOW_PROXY_FILE)
        if os.path.exists(fp):
            with open(fp, "r", encoding="utf-8") as f:
                return f.read().strip()
    except Exception:
        pass
    return ""


def _fflow_http_json(url: str, timeout: float = 10.0):
    """东财取数：配置了代理就走 curl --proxy，否则沿用默认 http_get_json。"""
    proxy = _fflow_proxy()
    if not proxy:
        return http_get_json(url, referer="https://quote.eastmoney.com/",
                             timeout=int(timeout), retries=1)
    # 代理可能是 host:port 或带 scheme，curl 均接受；显式 --proxy 覆盖 env。
    import subprocess as _sp
    p = _sp.run(
        ["curl", "-sS", "--max-time", str(int(timeout)), "--proxy", proxy,
         "-A", UA, "-H", "Referer: https://quote.eastmoney.com/", url],
        capture_output=True, timeout=timeout + 4)
    if p.returncode:
        raise FetchError("proxy fetch failed: %s" %
                         p.stderr.decode("utf-8", "replace").strip()[:100])
    txt = p.stdout.decode("utf-8", "replace").strip()
    if not txt:
        raise FetchError("proxy fetch empty (rate-limited)")
    if txt.startswith("(") and txt.endswith(")"):
        txt = txt[1:-1]
    return json.loads(txt)


def diagnose_fflow() -> Dict[str, Any]:
    """诊断当前出口能否访问东财 fflow，用于指导用户配置代理。手动调用，不在常规取数链路。"""
    proxy = _fflow_proxy()
    env_proxy = (os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
                 or os.environ.get("HTTP_PROXY") or "")
    probe = (
        "https://push2.eastmoney.com/api/qt/stock/fflow/kline/get"
        "?lmt=0&klt=1&secid=1.600519&fields1=f1,f2,f3,f7&fields2=%s&ut=%s"
        % (_EM_FFLOW_FIELDS, _EM_FFLOW_UT)
    )
    t0 = time.time()
    ok, err, pts = False, "", 0
    try:
        obj = _fflow_http_json(probe, timeout=8.0)
        klines = ((obj or {}).get("data") or {}).get("klines") or []
        pts = len(klines)
        ok = pts > 0
        if not ok:
            err = "empty klines"
    except Exception as e:  # noqa: BLE001
        err = str(e)[:160]
    return {
        "ok": ok, "points": pts, "elapsedMs": int((time.time() - t0) * 1000),
        "proxy": proxy, "envProxy": env_proxy,
        "host": "push2.eastmoney.com",
        "error": err,
        "advice": ("出口可用，东财原生分时正常。" if ok else
                   "当前出口被东财限流。请配置可用代理：设置环境变量 "
                   "ASTOCK_FFLOW_PROXY=http://host:port，或在 data 目录建 "
                   "fflow_proxy.txt 写入代理地址，重启服务后即恢复分钟分时。"),
        "checkedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
    }


def _fflow_host_order():
    """按健康度排域名：最近成功的优先，冷却中的排最后。"""
    now = time.time()
    with _EM_HOST_LOCK:
        def key(h):
            st = _EM_HOST_HEALTH.get(h) or {}
            cooling = st.get("fail_until", 0) > now
            last_ok = st.get("last_ok", 0)
            return (1 if cooling else 0, -last_ok)
        return sorted(_EM_FFLOW_HOSTS, key=key)


def _fflow_mark(host, ok):
    now = time.time()
    with _EM_HOST_LOCK:
        st = _EM_HOST_HEALTH.setdefault(host, {})
        if ok:
            st["last_ok"] = now
            st["fail_until"] = 0
        else:
            st["fail_until"] = now + _EM_HOST_COOLDOWN


def _fflow_kline(secid, timeout=10, retries=1):
    """东财分时资金流取数：https + 跨域名轮换 + 健康度，返回 (data, host)。

    任一域名返回有效 klines 即成功并标记该域名健康；全部失败才抛异常，
    由调用方走缓存降级。域名轮换间做轻量退避，避免失败时瞬间打完所有域名、
    触发 IP 级限流。字段与口径始终不变。
    """
    last = None
    hosts = _fflow_host_order()
    now = time.time()
    cooling = [h for h in hosts
               if (_EM_HOST_HEALTH.get(h) or {}).get("fail_until", 0) > now]
    # 全部域名都在冷却期：说明刚被限流，直接失败，不再把 6 个域名逐个打一遍。
    # 由调用方走缓存/兜底，等冷却结束再试，避免越刷越封。
    if len(cooling) >= len(hosts):
        raise FetchError("all fflow hosts cooling down")
    for i, host in enumerate(hosts):
        # 轮换退避：第 2 个域名起 0.25s/0.5s/... 递增，封顶 1s。
        # 走 http_get 自带的 THROTTLE（0.45s）之外，避免连续失败把上游打爆。
        if i:
            time.sleep(min(1.0, 0.25 * i))
        url = (
            "https://%s/api/qt/stock/fflow/kline/get"
            "?lmt=0&klt=1&secid=%s&fields1=f1,f2,f3,f7&fields2=%s&ut=%s"
            % (host, secid, _EM_FFLOW_FIELDS, _EM_FFLOW_UT)
        )
        try:
            obj = _fflow_http_json(url, timeout=timeout)
            data = (obj or {}).get("data") or {}
            if data and data.get("klines"):
                _fflow_mark(host, True)
                return data, host
            last = FetchError("empty klines from %s" % host)
            _fflow_mark(host, False)
        except Exception as exc:  # noqa: BLE001
            last = exc
            _fflow_mark(host, False)
    raise last or FetchError("all fflow hosts failed")


def _load_moneybattle_cache(cache_key: str, digits: str, sym: str) -> Optional[Dict[str, Any]]:
    """读取资金博弈缓存，兼容旧 key 并修复旧版个股误累加缓存。

    旧 key 只用 6 位数字，导致 sh000001（上证）与 sz000001（平安银行）串用；
    因此新 key 带市场前缀，旧 key 仅在 code 完全匹配时才采纳。
    旧版个股缓存把「当日累计净额」逐点累加了，差分还原后才是原始累计曲线。
    """
    cached = disk_cache_load(cache_key)
    legacy = False
    if not cached:
        cached = disk_cache_load("moneybattle_%s.json" % digits)
        legacy = bool(cached)
    if not cached or cached.get("code") != sym:
        return None
    cached = dict(cached)
    if legacy:
        cached["legacyCache"] = True
    if cached.get("scope") == "stock" and cached.get("caliberVersion") != 2:
        for k in ("org", "main", "whale", "retail"):
            arr = cached.get(k) or []
            if not arr:
                continue
            raw = [round(float(arr[0]), 4)]
            for i in range(1, len(arr)):
                raw.append(round(float(arr[i]) - float(arr[i - 1]), 4))
            cached[k] = raw
        end = dict(cached.get("end") or {})
        for k in ("org", "main", "whale", "retail"):
            if cached.get(k):
                end[k] = cached[k][-1]
        cached["end"] = end
        cached["caliberVersion"] = 2
        cached["migratedFromV1"] = True
    else:
        cached.setdefault("caliberVersion", 2)
    return cached


def _stale_moneybattle(cached: Dict[str, Any], reason: str,
                       market_name: str = "", is_market: bool = False) -> Dict[str, Any]:
    cached = dict(cached)
    cached["stale"] = True
    cached["staleReason"] = reason
    if is_market and cached.get("scope") == "market":
        cached["name"] = market_name
    return cached


def fetch_money_battle(code: str) -> Dict[str, Any]:
    """资金博弈：分时四档资金当日累计净额（亿元）。个股与四大综指通用。

    四档口径（按单笔成交金额分档，推导口径，非席位实名）：
      机构 = 超大单(>100万)    → 字段 f56
      主力 = 大单(20-100万)    → 字段 f55
      大户 = 中单(4-20万)      → 字段 f54
      散户 = 小单(<4万)        → 字段 f53
    东财 fflow/kline 每一行都是**当日截至该分钟的累计净额（元）**，
    个股与大盘同口径，直接 /1e8 即可，**不可再逐点累加**（旧版个股分支曾误累加，
    导致崇达技术超大单 6.45 亿被显示成 880.37 亿）。
    另输出 rawMain(f52) 与守恒校验：主力(f52) == 超大+大。

    返回 {code, name, date, times, org/main/whale/retail, end, source,
          confidence, caliber, verified, points, caliberVersion}
    失败返回 {"error": ...}（优先用磁盘缓存降级并标 stale）。
    """
    sym = normalize_stock_code(code)
    if not sym:
        return {"error": "invalid code", "code": code}
    digits = sym[2:]
    # 四个市场的全样本综指（口径=当日累计净额，与个股的逐分钟增量不同）：
    #   上证 sh000001 / 深证 sz399106 / 科创 sh000680（必须带 sh，否则被 normalize 误判为 sz）
    #   创业 sz399102
    MARKET_INDEX = {
        "sh000001": "上证", "sz399106": "深证",
        "sh000680": "科创", "sz399102": "创业",
    }
    if sym in MARKET_INDEX:
        is_market = True
        market_name = MARKET_INDEX[sym]
    elif digits == "000001" and sym.startswith("sh"):
        is_market, market_name = True, "上证"
    else:
        is_market, market_name = False, ""
    market = "1" if sym.startswith("sh") else "0"
    secid = "%s.%s" % (market, digits)
    # 新 key 带市场前缀，避免 sh000001 与 sz000001 共用同一份缓存
    cache_key = "moneybattle_%s.json" % sym
    try:
        data, fflow_host = _fflow_kline(secid)
    except Exception as e:  # noqa: BLE001
        cached = _load_moneybattle_cache(cache_key, digits, sym)
        today = time.strftime("%Y-%m-%d")
        # 当日分钟缓存口径与东财一致，优先沿用（标 stale）；
        # 隔日/无缓存时，个股改走新浪当日日线兜底（口径不同，明确标注），
        # 让用户至少看到真实的当日资金方向，而不是几天前的旧曲线。
        if cached and cached.get("times") and cached.get("date") == today:
            return _stale_moneybattle(cached, "东财域名暂不可用，展示当日缓存",
                                      market_name, is_market)
        if not is_market:
            fb = fetch_sina_moneyflow(sym)
            if not fb.get("error") and fb.get("date"):
                fb["stale"] = True
                fb["staleReason"] = ("东财分时不可用；改用新浪当日日线口径，"
                                     "非分时、与东财数值不可比")
                return fb
        if cached and cached.get("times"):
            return _stale_moneybattle(cached, "东财域名暂不可用，展示最近缓存",
                                      market_name, is_market)
        return {"error": "fetch failed: %s" % e, "code": sym}
    klines = data.get("klines") or []

    name = market_name if is_market else (data.get("name") or "")
    times: List[str] = []
    # 关键点：个股与大盘同口径，每行已是「当日截至该分钟的累计净额（元）」，
    # 直接 /1e8 即可。旧版个股分支误把累计值当增量逐点累加，必须避免重演。
    org_l, main_l, whale_l, retail_l = [], [], [], []
    verified = True
    for line in klines:
        parts = str(line).split(",")
        if len(parts) < 6:
            continue
        try:
            raw_main = float(parts[1])   # f52 主力净额（应=超大+大）
            small = float(parts[2])      # f53 小单→散户
            mid = float(parts[3])        # f54 中单→大户
            big = float(parts[4])        # f55 大单→主力
            sup = float(parts[5])        # f56 超大单→机构
        except (ValueError, TypeError):
            continue
        if abs(raw_main - (sup + big)) > max(1.0, abs(raw_main) * 0.001):
            verified = False
        times.append(parts[0][-5:])
        org_l.append(round(sup / 1e8, 4))
        main_l.append(round(big / 1e8, 4))
        whale_l.append(round(mid / 1e8, 4))
        retail_l.append(round(small / 1e8, 4))

    if not times:
        return {"error": "no parsed rows", "code": sym}

    last_date = str(klines[-1]).split(",")[0][:10]
    result: Dict[str, Any] = {
        "code": sym,
        "name": name,
        "date": last_date,
        "times": times,
        "org": org_l,          # 机构（超大单）
        "main": main_l,        # 主力（大单）
        "whale": whale_l,      # 大户（中单）
        "retail": retail_l,    # 散户（小单）
        "end": {
            "org": org_l[-1], "main": main_l[-1],
            "whale": whale_l[-1], "retail": retail_l[-1],
        },
        "source": "东方财富 fflow/kline",
        "fflowHost": fflow_host,   # 诊断用：本次实际取数成功的域名
        "confidence": "推导",
        "caliber": "按单笔成交金额分档：机构≈超大单，主力≈大单，大户≈中单，散户≈小单；非席位实名数据",
        "verified": verified,
        "points": len(times),
        "scope": "market" if is_market else "stock",
        "marketKey": market_name if is_market else "",
        "caliberVersion": 2,
        "fetchedAt": time.strftime("%H:%M:%S"),  # 真实取数时刻，随缓存落盘
    }
    disk_cache_save(cache_key, result)  # 成功落盘，供限流降级
    return result


def fetch_sina_moneyflow(code: str) -> Dict[str, Any]:
    """新浪财经个股逐日资金流兜底（仅个股，不覆盖指数/板块）。

    这是**日线口径、非分时曲线**，字段与东财四档累计净额完全不同，
    只作为东财限流且无分钟缓存时的降级展示，绝不可混进分钟曲线或
    与东财数值直接比较。新浪口径：netamount=当日资金净流入（元），
    r0_net=超大单净额（新浪把超大单称「主力」）。
    """
    sym = normalize_stock_code(code)
    if not sym or sym.startswith(("sh000", "sz399")):
        return {"error": "sina moneyflow: 仅支持个股", "code": code}
    digits = sym[2:]
    # num=30：一次拿到近 30 个交易日，首行即当日，其余供前端画资金趋势迷你图。
    url = (
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "MoneyFlow.ssl_qsfx_zjlrqs?page=1&num=30&sort=opendate&asc=0&daima=" + sym
    )
    try:
        txt = http_get(url, referer="https://finance.sina.com.cn/",
                       timeout=10, retries=1)
        txt = txt.strip().lstrip("\ufeff")
        # 新浪有时返回 jsonp 包裹：/*...*/ var _f=([...])
        if "(" in txt and txt.rstrip().endswith(")"):
            txt = txt[txt.index("(") + 1:txt.rindex(")")]
        arr = json.loads(txt)
    except Exception as e:  # noqa: BLE001
        return {"error": "sina moneyflow failed: %s" % e, "code": sym}
    if not arr or not isinstance(arr, list):
        return {"error": "sina moneyflow empty", "code": sym}
    row = arr[0] or {}

    # 近 30 日资金趋势（日线口径）：由旧到新排列，供前端画迷你柱状图。
    # 与当日数字同源同口径，只是维度从「单日」扩到「近 30 日」，不引入新数据源。
    history: List[Dict[str, Any]] = []
    for h in reversed(arr):
        if not isinstance(h, dict):
            continue
        try:
            hd = str(h.get("opendate") or "")[:10]
            hn = round(float(h.get("netamount") or 0) / 1e8, 4)
            hm = round(float(h.get("r0_net") or 0) / 1e8, 4)
            if hd:
                history.append({"date": hd, "net": hn, "main": hm})
        except (ValueError, TypeError):
            continue

    def _num(k):
        try:
            return round(float(row.get(k)) / 1e8, 4)  # 元 → 亿
        except (ValueError, TypeError):
            return None

    net = _num("netamount")
    r0 = _num("r0_net")
    if net is None and r0 is None:
        return {"error": "sina moneyflow no numeric fields", "code": sym}
    return {
        "code": sym,
        "name": "",
        "date": row.get("opendate") or "",
        "close": (lambda: (round(float(row["trade"]), 2)
                           if row.get("trade") not in (None, "") else None))(),
        "netAmount": net,          # 当日资金净流入（亿）
        "mainNet": r0,             # 超大单净额（亿），新浪称「主力」
        "source": "新浪财经 MoneyFlow（日线兜底）",
        "confidence": "近似",
        "caliber": "日线口径：当日资金净流入与超大单净额（新浪口径，超大单≈主力）；"
                   "非分钟分时、与东财四档累计净额数值不可直接比较",
        "fallback": "sina-daily",
        "points": 0,
        "history": history,          # 近30日资金趋势（日线口径，同源）
        "historyDays": len(history),
    }


_EM_SECTOR_FS = {"industry": "m:90+t:2", "concept": "m:90+t:3"}


def fetch_sector_flow_rank(kind: str = "industry", limit: int = 8) -> Dict[str, Any]:
    """多板块资金对比：按主力净流入取 TOP N 板块，输出各板块分时累计净额曲线。

    一条线 = 一个板块。资金口径 = 主力净额（f52 = 超大单 + 大单）；板块
    secid=90.BKxxxx 的 fflow/kline 每行已是当日累计净额（元），直接 /1e8，
    不再逐点累加（与个股、大盘分支口径一致）。
    取数失败/限流的板块直接跳过，不补造数据；全部失败返回 error。
    """
    kind = kind if kind in _EM_SECTOR_FS else "industry"
    try:
        limit = max(2, min(10, int(limit)))
    except (TypeError, ValueError):
        limit = 8
    # 缓存必须带 limit：TOP6 与 TOP10 不能共用同一份，否则切换后条数错乱
    cache_key = "sectorflow_%s_%d.json" % (kind, limit)
    legacy_key = "sectorflow_%s.json" % kind
    # 同档缓存是降级主体；旧版无 limit 后缀的缓存只作为「跨档补充源」，
    # 不再冒充 TOP10 的完整结果（否则 TOP10 页签会显示旧版 TOP6 的 6 条）。
    prev = disk_cache_load(cache_key) or None
    legacy = disk_cache_load(legacy_key) or None
    today = time.strftime("%Y-%m-%d")

    def _fallback(reason: str) -> Dict[str, Any]:
        """限流时用同日缓存降级：挑条数最多的真实缓存，并明确标出缺口。"""
        pool = [prev, legacy]
        for other in (6, 8, 10):
            if other != limit:
                pool.append(disk_cache_load("sectorflow_%s_%d.json" % (kind, other)))
        best = None
        for c in pool:
            if c and c.get("date") == today and c.get("sectors"):
                if best is None or len(c["sectors"]) > len(best["sectors"]):
                    best = c
        if best:
            n = len(best["sectors"])
            r = dict(best)
            r["stale"] = True
            r["staleReason"] = reason + "，展示最近缓存（" + str(n) + " 条）"
            r["requestedLimit"] = limit
            r["returnedCount"] = n
            r["rankCount"] = n
            r["incomplete"] = n < limit
            return r
        # 无当日缓存时改用新浪板块榜兜底（当日汇总、非分时，明确标口径）。
        # 这是本机被东财 IP 级限流、且无历史缓存时唯一能给出的真实方向数据。
        sina = fetch_sina_sector_rank(kind, limit)
        if not sina.get("error"):
            sina["stale"] = True
            sina["staleReason"] = reason + "；改用新浪当日板块净额榜（非分时）"
            return sina
        return {"error": reason + "（无当日缓存，新浪兜底亦失败：" +
                str(sina.get("error")) + "）", "kind": kind,
                "requestedLimit": limit, "returnedCount": 0,
                "rankCount": 0, "incomplete": True}

    rank_url = (
        "https://push2.eastmoney.com/api/qt/clist/get"
        "?pn=1&pz=%d&po=1&np=1&fltt=2&invt=2&fid=f62&fs=%s"
        "&fields=f12,f14,f62,f3" % (limit, _EM_SECTOR_FS[kind])
    )
    try:
        obj = _fflow_http_json(rank_url, timeout=12)
    except Exception:  # noqa: BLE001
        return _fallback("板块排行接口暂不可用")

    diff = ((obj or {}).get("data") or {}).get("diff") or []
    if isinstance(diff, dict):
        diff = list(diff.values())
    boards: List[Dict[str, Any]] = []
    for it in diff:
        bk = str(it.get("f12") or "")
        if not bk.startswith("BK"):
            continue
        try:
            main_net = round(float(it.get("f62") or 0) / 1e8, 2)
            pct = float(it.get("f3")) if it.get("f3") not in (None, "-") else None
        except (ValueError, TypeError):
            continue
        boards.append({"code": bk, "name": str(it.get("f14") or bk),
                       "mainNet": main_net, "changePct": pct})
        if len(boards) >= limit:
            break
    if not boards:
        return {"error": "no sector rank data", "kind": kind}

    base_times: Optional[List[str]] = None
    valid: List[Dict[str, Any]] = []
    date_str = ""
    fail_streak = 0
    aborted = False
    for b in boards:
        # 连续 2 个板块「全部域名」都失败＝IP 级限流，再逐个打其余板块只会
        # 越刷越封；立即短路走缓存降级，skipped 会如实反映缺失条数。
        if fail_streak >= 2:
            aborted = True
            break
        try:
            data, _ = _fflow_kline("90." + b["code"], timeout=8, retries=1)
            klines = data.get("klines") or []
            t: List[str] = []
            s: List[float] = []
            for line in klines:
                parts = str(line).split(",")
                if len(parts) < 6:
                    continue
                try:
                    v = float(parts[1]) / 1e8  # f52 主力净额累计（元 → 亿）
                except (ValueError, TypeError):
                    continue
                t.append(parts[0][-5:])
                s.append(round(v, 3))
            if not t:
                continue
            item = dict(b)
            item["times"] = t
            item["series"] = s
            item["end"] = s[-1]
            if data.get("name"):
                item["name"] = str(data["name"])
            valid.append(item)
            if base_times is None or len(t) > len(base_times):
                base_times = t
            if klines:
                date_str = str(klines[-1]).split(",")[0][:10]
            fail_streak = 0
        except Exception:  # noqa: BLE001
            fail_streak += 1
            continue
    if not valid or not base_times:
        return _fallback("板块资金接口暂不可用（" +
                         ("连续失败已短路" if aborted else "无有效曲线") + "）")

    # 对齐统一时间轴：缺失点填 None（ECharts 自动断线），不补造数据
    for b in valid:
        if b["times"] == base_times:
            continue
        lookup = dict(zip(b["times"], b["series"]))
        b["series"] = [lookup.get(t) for t in base_times]

    # 同日缓存补齐：本次限流漏掉的板块，用「真实取到过」的同日曲线补上。
    # 关键修复：盘中每拉一次时间轴都会变长，旧缓存 times 不等于本次 base_times
    # 是常态。原先要求 times 完全一致才补，导致 TOP10 只能显示 TOP6 的 6 条。
    # 现在按时间标签对齐（不是按索引硬拼），缺失的尾部点留 None，ECharts 断线；
    # 同时允许跨 limit 缓存互补（TOP6/TOP8/TOP10 榜单重叠）。隔日缓存一律不补。
    merged = 0
    if date_str:
        board_codes = {b["code"] for b in boards}
        have = {s["code"] for s in valid}
        pool = [prev, legacy]
        for other in (6, 8, 10):
            if other != limit:
                pool.append(disk_cache_load("sectorflow_%s_%d.json" % (kind, other)))
        seen = set()
        for src in pool:
            if not src or src.get("date") != date_str or id(src) in seen:
                continue
            seen.add(id(src))
            for old in (src.get("sectors") or []):
                code = old.get("code")
                if code in have or code not in board_codes:
                    continue
                ot = old.get("times") or []
                ov = old.get("series") or []
                if not ot or len(ot) != len(ov):
                    continue
                lookup = dict(zip(ot, ov))
                aligned = [lookup.get(t) for t in base_times]
                if all(v is None for v in aligned):  # 时间轴完全不重合，不拿旧数充数
                    continue
                item = dict(old)
                item["times"] = base_times
                item["series"] = aligned
                item["end"] = next((v for v in reversed(aligned) if v is not None),
                                   old.get("end"))
                valid.append(item)
                have.add(code)
                merged += 1
        valid.sort(key=lambda x: -(x.get("mainNet") or 0))

    result: Dict[str, Any] = {
        "kind": kind,
        "date": date_str,
        "times": base_times,
        "sectors": valid,
        "source": "东方财富 clist 排行 + fflow/kline",
        "confidence": "推导",
        "caliber": "一条线=一个板块；资金=主力净额(超大单+大单)当日累计净额，单位亿元；非席位实名",
        "points": len(base_times),
        "skipped": max(0, len(boards) - len(valid)),
        "abortedByThrottle": aborted,   # 诊断：是否因连续失败提前短路
        "mergedFromCache": merged,
        "requestedLimit": limit,
        "returnedCount": len(valid),
        "rankCount": len(boards),
        "incomplete": len(valid) < len(boards),
        "fetchedAt": time.strftime("%H:%M:%S"),  # 真实取数时刻，随缓存落盘
    }
    # 只在本次结果不比同档旧缓存更差时才覆盖，防止残缺结果把完整缓存洗掉
    if not prev or len(valid) >= len(prev.get("sectors") or []):
        disk_cache_save(cache_key, result)
    return result


def fetch_sina_sector_rank(kind: str = "industry", limit: int = 8) -> Dict[str, Any]:
    """新浪板块资金流榜兜底：东财板块分时不可用时的降级展示。

    新浪 ssl_bkzj_bk 返回各板块当日「流入/流出/净额」（元），是**当日汇总、
    非分钟分时曲线**，字段口径与东财 fflow 累计净额不同。仅作方向性展示：
    前端须画横向柱状排名而非分时折线，并明确标注口径。取不到就报错，不造数。
    """
    kind = kind if kind in _EM_SECTOR_FS else "industry"
    try:
        limit = max(2, min(10, int(limit)))
    except (TypeError, ValueError):
        limit = 8
    # 新浪该接口对 bankuai/shichang 参数敏感：空串 + 带 & 结尾才稳定返回。
    url = (
        "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "MoneyFlow.ssl_bkzj_bk?page=1&num=20&sort=netamount&asc=0"
        "&bankuai=&shichang="
    )
    try:
        txt = http_get(url, referer="https://finance.sina.com.cn/",
                       timeout=10, retries=2)
        txt = txt.strip().lstrip("\ufeff")
        if "(" in txt and txt.rstrip().endswith(")"):
            txt = txt[txt.index("(") + 1:txt.rindex(")")]
        arr = json.loads(txt)
    except Exception as e:  # noqa: BLE001
        return {"error": "sina sector rank failed: %s" % e, "kind": kind}
    if not isinstance(arr, list) or not arr:
        return {"error": "sina sector rank empty", "kind": kind}

    def _yi(v):
        try:
            return round(float(v) / 1e8, 3)
        except (ValueError, TypeError):
            return None

    rows: List[Dict[str, Any]] = []
    for r in arr:
        if not isinstance(r, dict):
            continue
        net = _yi(r.get("netamount"))
        if net is None:
            continue
        try:
            pct = round(float(r.get("avg_changeratio") or 0) * 100, 2)
        except (ValueError, TypeError):
            pct = None
        rows.append({
            "name": str(r.get("name") or ""),
            "code": str(r.get("category") or ""),
            "mainNet": net,
            "changePct": pct,
            "inAmount": _yi(r.get("inamount")),
            "outAmount": _yi(r.get("outamount")),
        })
    if not rows:
        return {"error": "sina sector rank no numeric rows", "kind": kind}
    rows.sort(key=lambda x: -(x.get("mainNet") or 0))
    rows = rows[:limit]
    return {
        "kind": kind,
        "date": time.strftime("%Y-%m-%d"),
        "sectors": rows,
        "source": "新浪财经板块资金流榜（ssl_bkzj_bk）",
        "confidence": "近似",
        "fallback": "sina-sector-rank",
        "caliber": "当日板块资金净额（流入-流出，单位亿元），非分钟分时曲线；"
                   "新浪板块分类与东财/申万不同，数值不可直接比较；不含席位实名",
        "requestedLimit": limit,
        "returnedCount": len(rows),
        "rankCount": len(rows),
        "incomplete": True,   # 无分时曲线，永远标记为降级口径
        "points": 0,
    }
