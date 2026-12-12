# -*- coding: utf-8 -*-
"""pool_screen.py —— 策略池（S01/S02/S03）当日全市场扫描器。

设计边界（重要）：
  · 口径与 strategies/backtest_s01.py、backtest_s02.py、backtest_s03.py
    的判定函数**逐行一致**，改动必须两边同步，否则「筛出来的」和「回测过的」
    不是同一个东西。
  · 只做形态筛选，不预测收益、不生成投资建议。
  · 顺带产出全市场宽度（收盘价在 MA20 上方的占比），供尾盘决策的环境门控使用。
  · 结果与日K缓存落用户数据目录 `pool_screen/`，不进 git、不覆盖复盘归档。
  · 盘中扫描时最后一根K线尚未定格，结果标注 `intraday=true`。

并发说明：data_sources.http_get 有全局串行节流（0.45s/请求），5000 只股票要跑
37 分钟，无法用于实时扫描。本模块自带轻量 HTTP（小并发 + 单请求超时 + 退避），
只用于腾讯日K这一个接口。

扩展说明：**新增策略只改下方 _SPECS 注册表**（写 detect + prefilter 各一个函数，
再加一条 dict）。扫描循环、粗筛调度、排序、落盘、前端 tab 都由注册表驱动，
前端不需要任何改动。pool.json 只负责「是否启用 / 展示名 / 结论 / 文档路径」。
"""
from __future__ import annotations

import gzip
import io
import json
import os
import re
import ssl
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

import data_sources as ds

# ---------------------------------------------------------------- 常量

KLINE_URL = ("https://web.ifzq.gtimg.cn/appstock/app/kline/kline"
             "?param=%s,day,,,%d")
LIST_URL = ("https://push2.eastmoney.com/api/qt/clist/get"
            "?pn=%d&pz=100&po=1&np=1&ut=bd1d9ddb04089700cf9c27f6f7426281"
            "&fltt=2&invt=2&fid=f3"
            "&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
            "&fields=f2,f3,f12,f14")
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
SSL_CTX = ssl.create_default_context()
SSL_CTX.check_hostname = False
SSL_CTX.verify_mode = ssl.CERT_NONE

BARS = 80                 # 日K根数：S02 需回看 50 根，S03 需 i-24，80 足够
UNIVERSE_TTL = 1800       # 全市场列表缓存 30 分钟
# 东财 clist 全挂时的备源（2026-12-02 早盘实测 push2 / 82.push2 / 1.push2 /
# push2delay 四个域名全部不可达，但 push2ex 与腾讯日K 正常）
SINA_LIST_URL = ("https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.getHQNodeData"
                 "?page=%d&num=100&sort=symbol&asc=1&node=hs_a&symbol=&_s_r_a=page")
MIN_AMOUNT_YI = 0.5       # 成交额门槛（亿），与回测主口径一致
S02_MAX_SHRINK = 0.8      # S02 横盘期均量/涨停日量 上限（持续缩量）
S02_VOL_MULT = 1.5        # S02 再次放量倍数：信号日量/横盘期均量
PRICE_MIN, PRICE_MAX = 5.0, 60.0

STRATEGIES = [
    {"id": "S01", "name": "单板深蹲守底", "short": "深蹲守底"},
    {"id": "S02", "name": "涨停空中加油", "short": "空中加油"},
    {"id": "S03", "name": "缩量回踩续攻", "short": "缩量回踩"},
    {"id": "S04", "name": "三破七入", "short": "三破七入"},
]

_LOCK = threading.Lock()
_SCAN_LOCK = threading.Lock()
_STATE: Dict[str, Any] = {
    "running": False, "date": None, "done": 0, "total": 0,
    "startedAt": None, "finishedAt": None, "error": None, "phase": "idle",
}
_KLINE_MEM: Dict[str, Tuple[str, List[List[Any]]]] = {}


# ---------------------------------------------------------------- 轻量 HTTP

def _http(url: str, referer: str = "https://gu.qq.com/",
          timeout: int = 8, retries: int = 3) -> str:
    last: Optional[Exception] = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={
                "User-Agent": UA, "Referer": referer, "Accept": "*/*",
                "Accept-Encoding": "gzip, deflate",
            })
            with urllib.request.urlopen(req, timeout=timeout,
                                        context=SSL_CTX) as resp:
                raw = resp.read()
                if resp.headers.get("Content-Encoding") == "gzip":
                    raw = gzip.GzipFile(fileobj=io.BytesIO(raw)).read()
                if not raw:
                    raise RuntimeError("empty body")
                return raw.decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            last = e
            if attempt < retries - 1:
                time.sleep(0.25 * (2 ** attempt))
    raise RuntimeError("%s :: %s" % (url[:80], last))


def _json(url: str, **kw: Any) -> Any:
    txt = _http(url, **kw).strip()
    if txt.startswith("(") and txt.endswith(")"):
        txt = txt[1:-1]
    return json.loads(txt)


# ---------------------------------------------------------------- 基础工具

def _limit_pct(code: str) -> float:
    """判定涨停用的阈值（留 0.5% 容差，与回测一致）。"""
    if code.startswith(("300", "301", "688", "689")):
        return 19.4
    if code.startswith(("4", "8", "9")):
        return 29.0
    return 9.5


def _hard_limit_pct(code: str) -> float:
    if code.startswith(("300", "301", "688", "689")):
        return 20.0
    if code.startswith(("4", "8", "9")):
        return 30.0
    return 10.0


def _ma(vals: List[float], n: int, i: int) -> float:
    return sum(vals[i - n + 1:i + 1]) / n


def _turnover_yi(code: str, price: float, vol: float) -> float:
    """成交额（亿元）。

    **腾讯日K的成交量单位不统一**：科创板(688/689)返回「股」，其余返回「手」。
    用东财 f5 逐只核对过：688004 的腾讯 vol 是东财手数的 100 倍，其余股票 1:1。
    早期回测直接按「手」处理，会让科创板成交额放大 100 倍、成交额门槛形同失效。
    """
    shares = vol if code.startswith(("688", "689")) else vol * 100
    return price * shares / 1e8


def _arrays(kl: List[List[Any]]) -> Optional[Tuple[List[float], ...]]:
    try:
        return ([float(x[1]) for x in kl], [float(x[2]) for x in kl],
                [float(x[3]) for x in kl], [float(x[4]) for x in kl],
                [float(x[5]) for x in kl])
    except (ValueError, TypeError, IndexError):
        return None


def _norm(d: Any) -> str:
    return str(d).replace("-", "")


# ---------------------------------------------------------------- 策略判定
# 以下三个函数逐行移植自 strategies/backtest_s0*.py，仅去掉参数化开关，
# 固定为「回测主口径」的那一组取值。

def sig_s01(cl: List[float], hi: List[float], lo: List[float],
            vol: List[float], code: str, i: int,
            op: Optional[List[float]] = None) -> Optional[Dict[str, Any]]:
    """S01 单板深蹲守底：近 7 日仅 1 次涨停 + 近 3 日收盘落在涨停K线中下部
    + 最近 3 日不破涨停日最低价。"""
    n = len(cl)
    if i < 25 or i >= n:
        return None
    thr = _limit_pct(code)
    zt_days = [p for p in range(i - 6, i + 1)
               if p >= 1 and (cl[p] / cl[p - 1] - 1) * 100 >= thr]
    if len(zt_days) != 1:
        return None
    z = zt_days[0]
    if z > i - 3:
        return None

    zh, zl, zc = hi[z], lo[z], cl[z]
    if zh <= zl:
        return None
    span = zh - zl
    last3 = [i - 2, i - 1, i]
    closes3 = [cl[j] for j in last3]
    lows3 = [lo[j] for j in last3]
    poses = [(c - zl) / span for c in closes3]
    avg_pos = sum(poses) / 3
    if avg_pos > 0.5 or max(poses) > 0.85:
        return None
    if min(lows3) < zl:
        return None
    price = cl[i]
    if not (PRICE_MIN <= price <= PRICE_MAX):
        return None

    score = 0
    if (zc - zl) / span >= 0.95:
        score += 2
    elif (zc - zl) / span >= 0.85:
        score += 1
    vbase = sum(vol[max(0, z - 6):z]) / min(6, z) if z > 0 else vol[z]
    vr = vol[z] / vbase if vbase else 0
    if vr >= 2:
        score += 2
    elif vr >= 1.3:
        score += 1
    if avg_pos <= 0.2:
        score += 3
    elif avg_pos <= 0.35:
        score += 2
    else:
        score += 1
    score += 1
    v3 = sum(vol[j] for j in last3) / 3
    shrink = v3 / vol[z] if vol[z] else 1
    if shrink < 0.5:
        score += 2
    elif shrink < 0.8:
        score += 1
    buffer = (min(lows3) / zl - 1) * 100
    if 0 <= buffer < 1.5:
        score += 1
    if score < 6:
        return None

    return {
        "code": code, "signalClose": round(cl[i], 2),
        "ztLow": round(zl, 2), "ztClose": round(zc, 2), "ztHigh": round(zh, 2),
        "avgPos": round(avg_pos, 3), "buffer": round(buffer, 2),
        "shrink": round(shrink, 2), "vr": round(vr, 2),
        "score": score, "amountYi": round(_turnover_yi(code, price, vol[i]), 2),
        "_z": z,
        "tags": ["位置比%.2f" % avg_pos, "缩量%.2f" % shrink,
                 "距底价%.2f%%" % buffer],
    }


def sig_s02(cl: List[float], hi: List[float], lo: List[float],
            vol: List[float], code: str, i: int,
            op: Optional[List[float]] = None) -> Optional[Dict[str, Any]]:
    """S02 涨停空中加油：涨停实体饱满 + ≥3 根整理K线不破涨停价
    + 横盘持续缩量 + **信号日再次放量确认**，score ≥ 5。

    口径（2026-12-03 回滚，与 backtest_s02 逐行一致）：
      · 「不破锚」用**最低价**判：整理期任一根最低价跌破涨停收盘价 1% 以上即淘汰。
        2026-11-29 曾短暂改为收盘价（插针不算破位），三年回测在裸口径和
        B 口径下均劣化，12-03 按用户拍板回滚为 low。振幅 amp 仍用最低价。
      · 横盘形态只用信号日之前（z+1 … i-1）判定，信号日单独判「再次放量」：
        量 ≥ 横盘期均量 × S02_VOL_MULT 且收阳上涨。这样放量启动当天的涨幅/
        收盘区间不会反过来把形态判定卡掉。
      · 缩量门槛 S02_MAX_SHRINK（横盘均量/涨停日量），"持续缩量"的量化。
    买入口径 = 次日开盘（与回测 next_open 一致），不是信号日当天追高。"""
    n = len(cl)
    if i < 30 or i >= n:
        return None
    thr = _limit_pct(code)
    price = cl[i]
    if not (PRICE_MIN <= price <= PRICE_MAX):
        return None

    for z in range(i - 3, max(0, i - 50) - 1, -1):
        if z < 1:
            continue
        if (cl[z] / cl[z - 1] - 1) * 100 < thr:
            continue
        zc, zl, zh = cl[z], lo[z], hi[z]
        span = zh - zl
        if span <= 0:
            continue
        close_pos = (zc - zl) / span
        if close_pos < 0.85:
            continue
        # 横盘期不含信号日：T 日只做「再次放量」确认
        after = list(range(z + 1, i))
        if len(after) < 3:
            continue
        anchor = zc
        # 不破锚的判定用**最低价**（2026-12-03 回滚 low，与 backtest_s02 同步）：
        # 整理期盘中插针跌破涨停收盘价 1% 即淘汰。振幅 amp 同样用最低价。
        # 收盘价口径（2026-11-29 曾短暂启用）在裸口径和 B 口径回测中均劣化，已弃用。
        anchor_ratio = min(lo[j] for j in after) / anchor
        if anchor_ratio < 0.99 or cl[i] < anchor * 0.99:
            continue
        daily = [abs(cl[j] / cl[j - 1] - 1) * 100
                 for j in after if cl[j - 1] > 0]
        if daily and max(daily) > 7.0:
            continue
        closes_after = [cl[j] for j in after]
        if (max(closes_after) - min(closes_after)) / zc > 0.10:
            continue
        vafter = sum(vol[j] for j in after) / len(after)
        shrink = vafter / vol[z] if vol[z] else 1
        if shrink > S02_MAX_SHRINK:        # 持续缩量
            continue
        # 再次放量确认：信号日量 ≥ 横盘均量×倍数，且当日收阳上涨
        if not vafter:
            continue
        trig = vol[i] / vafter
        if trig < S02_VOL_MULT:
            continue
        if cl[i] <= cl[i - 1]:
            continue
        if op and i < len(op) and cl[i] < op[i]:
            continue                        # 放量收阴，不算启动
        ph = max(hi[j] for j in after)
        pl = min(lo[j] for j in after)
        amp = (ph - pl) / zc
        if amp > 0.20:
            continue

        score = 0
        if close_pos >= 0.95:
            score += 2
        elif close_pos >= 0.85:
            score += 1
        vbase = sum(vol[max(0, z - 6):z]) / min(6, z) if z > 0 else vol[z]
        vr = vol[z] / vbase if vbase else 0
        if vr >= 2:
            score += 2
        elif vr >= 1.3:
            score += 1
        d = len(after)
        if 3 <= d <= 10:
            score += 2
        elif 11 <= d <= 20:
            score += 1
        if amp < 0.08:
            score += 2
        elif amp < 0.13:
            score += 1
        if shrink < 0.4:
            score += 2
        elif shrink < 0.7:
            score += 1
        if 0.99 <= anchor_ratio <= 1.03:
            score += 2
        elif 1.03 < anchor_ratio <= 1.08:
            score += 1
        if cl[i] > ph and vol[i] > vafter * 1.5:
            score += 2
        elif cl[i] >= ph * 0.98:
            score += 1
        if i >= 19:
            if (_ma(cl, 5, i) > _ma(cl, 10, i) > _ma(cl, 20, i)):
                score += 1
        if score < 5:
            continue
        return {
            "code": code, "signalClose": round(cl[i], 2),
            "ztClose": round(zc, 2), "ztLow": round(zl, 2),
            "ztHigh": round(zh, 2), "anchor": round(anchor, 2),
            "days": d, "anchorRatio": round(anchor_ratio, 3),
            "amp": round(amp * 100, 1), "shrink": round(shrink, 2),
            "volRatio": round(trig, 2),
            "score": score,
            "amountYi": round(_turnover_yi(code, price, vol[i]), 2),
            "_z": z,
            "tags": ["整理%d日" % d, "收盘/锚%.3f" % anchor_ratio,
                     "缩量%.2f" % shrink, "放量%.2f×" % trig,
                     "振幅%.1f%%" % (amp * 100)],
        }
    return None


def sig_s02_watch(cl: List[float], hi: List[float], lo: List[float],
                  vol: List[float], code: str, i: int,
                  op: Optional[List[float]] = None) -> Optional[Dict[str, Any]]:
    """S02 提前预警：涨停后缩量整理满 3 日即提示关注，**不等再次放量**。

    这是「观察信号」，不是买点：买入口径仍是 sig_s02 的放量确认 + 次日开盘，
    本函数只把形态已成立、等待放量启动的标的提前放进观察池。

    形态判定与回测 backtest_s02.signal_at_s02(entry_trigger="none") 逐行一致：
      · 不破锚用最低价（low，2026-12-03 回滚口径）；
      · 信号日计入整理期（after=z+1..i），长度 >=3；
      · 横盘缩量（均量/涨停日量 <= S02_MAX_SHRINK）、振幅/日涨跌约束同主口径；
      · 不要求 vol[i] >= vol_mult×均量，也不要求当日收阳——那正是「待放量」。
    同一 (code, 涨停日) 由 scan 层去重取首次；score>=5 门槛同主口径。
    """
    n = len(cl)
    if i < 30 or i >= n:
        return None
    thr = _limit_pct(code)
    price = cl[i]
    if not (PRICE_MIN <= price <= PRICE_MAX):
        return None
    for z in range(i - 3, max(0, i - 50) - 1, -1):
        if z < 1:
            continue
        if (cl[z] / cl[z - 1] - 1) * 100 < thr:
            continue
        zc, zl, zh = cl[z], lo[z], hi[z]
        span = zh - zl
        if span <= 0:
            continue
        close_pos = (zc - zl) / span
        if close_pos < 0.85:
            continue
        after = list(range(z + 1, i + 1))     # 信号日计入整理期（none 口径）
        if len(after) < 3:
            continue
        anchor = zc
        anchor_ratio = min(lo[j] for j in after) / anchor
        if anchor_ratio < 0.99 or cl[i] < anchor * 0.99:
            continue
        daily = [abs(cl[j] / cl[j - 1] - 1) * 100
                 for j in after if cl[j - 1] > 0]
        if daily and max(daily) > 7.0:
            continue
        closes_after = [cl[j] for j in after]
        if (max(closes_after) - min(closes_after)) / zc > 0.10:
            continue
        vafter = sum(vol[j] for j in after) / len(after)
        if not vafter:
            continue
        shrink = vafter / vol[z] if vol[z] else 1
        if shrink > S02_MAX_SHRINK:
            continue
        # 已经是放量启动日的，交给正式命中 sig_s02，不重复预警
        if vol[i] >= vafter * S02_VOL_MULT:
            continue
        ph = max(hi[j] for j in after)
        pl = min(lo[j] for j in after)
        amp = (ph - pl) / zc
        if amp > 0.20:
            continue
        score = 0
        if close_pos >= 0.95:
            score += 2
        elif close_pos >= 0.85:
            score += 1
        vbase = sum(vol[max(0, z - 6):z]) / min(6, z) if z > 0 else vol[z]
        vr = vol[z] / vbase if vbase else 0
        if vr >= 2:
            score += 2
        elif vr >= 1.3:
            score += 1
        d = len(after)
        if 3 <= d <= 10:
            score += 2
        elif 11 <= d <= 20:
            score += 1
        if amp < 0.08:
            score += 2
        elif amp < 0.13:
            score += 1
        if shrink < 0.4:
            score += 2
        elif shrink < 0.7:
            score += 1
        if 0.99 <= anchor_ratio <= 1.03:
            score += 2
        elif 1.03 < anchor_ratio <= 1.08:
            score += 1
        if i >= 19:
            if (_ma(cl, 5, i) > _ma(cl, 10, i) > _ma(cl, 20, i)):
                score += 1
        if score < 5:
            continue
        return {
            "code": code, "signalClose": round(cl[i], 2),
            "ztClose": round(zc, 2), "ztLow": round(zl, 2),
            "anchor": round(anchor, 2), "days": d,
            "anchorRatio": round(anchor_ratio, 3),
            "amp": round(amp * 100, 1), "shrink": round(shrink, 2),
            "volRatio": round(vol[i] / vafter, 2),
            "score": score,
            "amountYi": round(_turnover_yi(code, price, vol[i]), 2),
            "_z": z,
            "watchOnly": True,
            "tags": ["缩量整理%d日" % d, "待放量", "收盘/锚%.3f" % anchor_ratio,
                     "缩量%.2f" % shrink],
        }
    return None


def sig_s04(cl: List[float], hi: List[float], lo: List[float],
            vol: List[float], code: str, i: int,
            op: Optional[List[float]] = None) -> Optional[Dict[str, Any]]:
    """S04 三破七入（2026-12-09 拍板，2026-12-10 补涨停日形态约束）：

      ① 锚点：找一个涨停日 z，且 z 之前 7 天（z-7..z-1）内没有过涨停（孤立首板）；
         涨停日必须是实体阳线：op[z] < cl[z]，且实体 (cl[z]-op[z]) 至少占
         当日涨停幅度 (cl[z]-cl[z-1]) 的 20%（排除一字板 / T字板 / 微实体伪阳线）；
      ② 三破：z 之后 3 日内（z+1..z+3）收盘价跌破涨停日最低价 lo[z]，
              取第一次跌破日 b（须 b < i，信号日不能在破位当日）；
      ③ 七入：从 b 的次日 b+1 起计 7 日（b+1..b+7），信号日 i 落在其中，
              且当日量 vol[i] > 前 5 日均量（i-5..i-1，不含当日）。

    买入口径 = 信号日（收盘确认放量），与尾盘决策「14:00 后按当日盘中快照」一致；
    盘中扫描时最后一根K线未定格，结果标 intraday=true，收盘后可复扫定格。
    不预测收益，只做形态筛选。"""
    n = len(cl)
    # 锚点 z 还需往前看 7 天判「此前无涨停」，结合 z>=i-11 → i>=19 才可能成立
    if i < 19 or i >= n:
        return None
    thr = _limit_pct(code)
    price = cl[i]
    if not (PRICE_MIN <= price <= PRICE_MAX):
        return None

    # 锚点范围：涨停日 z 距信号日 i 至少 2 天（破位日 b>=z+1，入场 i>=b+1），
    # 至多 10 天（b<=z+3，i<=b+7），留 i-2 .. i-11 即可覆盖。
    for z in range(i - 2, max(0, i - 12) - 1, -1):
        if z < 8:
            continue
        if (cl[z] / cl[z - 1] - 1) * 100 < thr:
            continue
        # 涨停日必须是实体阳线，不能是一字板 / T字板（op==cl）或微实体伪阳线：
        # 实体占当日涨停幅度至少 20%（低开高走可 >1，属更强形态，不设上限）。
        if not op or op[z] is None or cl[z] <= op[z]:
            continue
        day_gain = cl[z] - cl[z - 1]
        body = cl[z] - op[z]
        if day_gain <= 0 or body / day_gain < 0.20:
            continue
        # z 之前 7 天内不得有涨停（孤立首板）
        if any((cl[p] / cl[p - 1] - 1) * 100 >= thr
               for p in range(z - 7, z) if cl[p - 1] > 0):
            continue
        zl = lo[z]
        # 三破：z+1..z+3 内第一次收盘跌破涨停日最低价（且早于信号日）
        b = None
        for d in range(z + 1, min(z + 3, i - 1) + 1):
            if cl[d] < zl:
                b = d
                break
        if b is None:
            continue
        # 七入：破位次日起 7 日内，信号日落在窗口内
        if not (b + 1 <= i <= b + 7):
            continue
        prev5 = vol[i - 5:i]
        if len(prev5) < 5:
            continue
        vma5 = sum(prev5) / 5
        if vma5 <= 0 or vol[i] <= vma5:      # 必须突破（严格大于）5 日均量线
            continue

        vr = vol[i] / vma5
        span = hi[z] - lo[z]
        close_pos = (cl[z] - lo[z]) / span if span > 0 else 0.0
        depth = (zl - cl[b]) / zl * 100 if zl > 0 else 0.0
        days = i - z
        score = 1
        if vr >= 2.0:
            score += 2
        elif vr >= 1.5:
            score += 1
        if close_pos >= 0.95:
            score += 2
        elif close_pos >= 0.85:
            score += 1
        if 0 < depth <= 3.0:
            score += 2
        elif depth <= 6.0:
            score += 1
        if 4 <= days <= 7:
            score += 1
        return {
            "code": code, "signalClose": round(cl[i], 2),
            "ztLow": round(zl, 2), "ztClose": round(cl[z], 2),
            "ztHigh": round(hi[z], 2), "ztOpen": round(op[z], 2),
            "ztBodyRatio": round(body / day_gain, 2),
            "breakClose": round(cl[b], 2),
            "breakDepthPct": round(depth, 2),
            "breakLag": b - z, "enterLag": days,
            "volMa5": round(vma5, 0), "volRatio": round(vr, 2),
            "closePos": round(close_pos, 3),
            "score": score,
            "amountYi": round(_turnover_yi(code, price, vol[i]), 2),
            "_z": z,
            "tags": ["实体阳线", "破位%d日后" % (i - b), "放量%.2f×" % vr,
                     "破深%.1f%%" % depth],
        }
    return None


def sig_s03(cl: List[float], hi: List[float], lo: List[float],
            vol: List[float], code: str, i: int,
            op: Optional[List[float]] = None) -> Optional[Dict[str, Any]]:
    """S03 缩量回踩续攻：站稳 MA20 + 10 日内放量 ≥7% 或涨停
    + 回调 1~3 日缩量 + 回踩 MA5/MA10 获支撑 + 收盘在振幅上半区。"""
    n = len(cl)
    if i < 30 or i >= n:
        return None
    c = cl[i]
    ma5, ma10, ma20 = _ma(cl, 5, i), _ma(cl, 10, i), _ma(cl, 20, i)
    ma20_prev5 = sum(cl[i - 24:i - 4]) / 20
    if c <= ma20 or ma20 <= ma20_prev5:
        return None
    for j in (i - 1, i - 2):
        if cl[j] <= _ma(cl, 20, j):
            return None

    thr = _limit_pct(code)
    cands = []
    for p in range(max(1, i - 10), i):
        chg = (cl[p] / cl[p - 1] - 1) * 100
        if chg >= thr or chg >= 7.0:
            vbase = sum(vol[max(0, p - 5):p]) / max(1, len(vol[max(0, p - 5):p]))
            vr = (vol[p] / vbase) if vbase else 0.0
            cands.append((p, chg, vr))
    if not cands:
        return None
    p, chg_p, vr_p = cands[-1]
    k = i - p
    if k < 1 or k > 3 or vr_p < 1.5:
        return None
    if cl[i] >= cl[p]:
        return None
    if min(lo[p + 1:i + 1]) >= cl[p]:
        return None
    pull_vol = sum(vol[p + 1:i + 1]) / max(1, len(vol[p + 1:i + 1]))
    shrink = (pull_vol / vol[p]) if vol[p] else 1.0
    if shrink > 0.7:
        return None
    tol = 0.01
    near5 = lo[i] <= ma5 * (1 + tol) and c >= ma5 * (1 - tol)
    near10 = lo[i] <= ma10 * (1 + tol) and c >= ma10 * (1 - tol)
    if not (near5 or near10):
        return None
    support = "MA5" if near5 else "MA10"
    if c < (hi[i] + lo[i]) / 2:
        return None
    if not (PRICE_MIN <= c <= PRICE_MAX):
        return None
    zt_flag = (cl[p] / cl[p - 1] - 1) * 100 >= thr
    return {
        "code": code, "signalClose": round(c, 2),
        "baseChg": round(chg_p, 2), "baseIsLimit": bool(zt_flag),
        "baseVr": round(vr_p, 2), "pullbackDays": k,
        "shrink": round(shrink, 2), "support": support,
        "distMa5": round((c / ma5 - 1) * 100, 2),
        "distMa10": round((c / ma10 - 1) * 100, 2),
        "distMa20": round((c / ma20 - 1) * 100, 2),
        "score": 0,
        "amountYi": round(_turnover_yi(code, c, vol[i]), 2),
        "_p": p,
        "tags": ["回调%d日" % k, "缩量%.2f" % shrink,
                 "支撑%s" % support, "放量%+.2f%%" % chg_p],
    }


# ---------------------------------------------------------------- 策略注册表
# 新增策略**只改这一段**：写一个 detect 函数，再在 _SPECS 里加一条。
# 扫描循环、粗筛调度、排序、落盘、前端 tab 全部由注册表驱动，
# 不需要再改 _scan_one / scan / meta / 前端。
#
# 每个 spec 的字段：
#   id / name / short   标识与展示名（前端 tab 直接用）
#   detect              (cl, hi, lo, vol, code, i) -> Optional[dict]
#                       返回 dict 即视为命中；dict 可含 score / tags / amountYi
#                       以及任何策略自带字段，扫描器只补 sid/name/code 等公共字段
#   prefilter           (cl, code, i) -> bool
#                       必须**宽于** detect（宁可放过、不可漏掉），否则会漏信号
#   anchor              detect 返回值里代表「锚定日索引」的键（如涨停日 _z、
#                       放量日 _p）；扫描器转成 anchorDate 后从字段里移除
#   sort                命中行排序键
#   strengthLabel       可选。策略没有 score 时，「强度」列显示这个标签
#                       （S03 是「形态成立/不成立」，没有评分体系，用 ✓）

def _peak_change(cl: List[float], i: int, days: int) -> float:
    """近 days 个交易日内最大的单日涨幅（%）。

    池内策略都要求「近期出现过涨停或大涨」，用这一条做廉价粗筛：
    5000 只全量精判约 150 秒（判定是 CPU 密集、GIL 下多线程无加速），
    而粗筛只需 O(days) 比较，能把绝大多数股票挡在精判之外。
    """
    best = -999.0
    for p in range(max(1, i - days + 1), i + 1):
        if cl[p - 1] > 0:
            c = (cl[p] / cl[p - 1] - 1) * 100
            if c > best:
                best = c
    return best


def _sort_score(h: Dict[str, Any]):
    return (-(h.get("score") or 0), -(h.get("amountYi") or 0))


def _sort_amount(h: Dict[str, Any]):
    return (-(h.get("amountYi") or 0),)


def _pre_s01(cl, code, i):
    """S01 只看近 7 日（要求恰好 1 次涨停），但回看窗口不能窄于判定函数。"""
    thr = _limit_pct(code)
    return _peak_change(cl, i, 50) >= thr and _peak_change(cl, i, 7) >= thr


def _pre_s02(cl, code, i):
    return _peak_change(cl, i, 50) >= _limit_pct(code)


def _pre_s03(cl, code, i):
    return _peak_change(cl, i, 10) >= min(_limit_pct(code), 7.0)


def _pre_s04(cl, code, i):
    # 锚点可能在 i-2 .. i-11，粗筛用 12 日窗口（必须宽于 detect）
    return _peak_change(cl, i, 12) >= _limit_pct(code)


_SPECS: List[Dict[str, Any]] = [
    {"id": "S01", "name": "单板深蹲守底", "short": "深蹲守底",
     "detect": sig_s01, "prefilter": _pre_s01, "anchor": "_z", "sort": _sort_score},
    {"id": "S02", "name": "涨停空中加油", "short": "空中加油",
     "detect": sig_s02, "prefilter": _pre_s02, "anchor": "_z", "sort": _sort_score},
    {"id": "S03", "name": "缩量回踩续攻", "short": "缩量回踩",
     "detect": sig_s03, "prefilter": _pre_s03, "anchor": "_p",
     "sort": _sort_amount, "strengthLabel": "✓"},
    {"id": "S04", "name": "三破七入", "short": "三破七入",
     "detect": sig_s04, "prefilter": _pre_s04, "anchor": "_z", "sort": _sort_score},
]

_SPEC_MAP: Dict[str, Dict[str, Any]] = {s["id"]: s for s in _SPECS}

# 当前生效的策略：scan 开始时按 pool.json 的 enabled 刷新一次。
# 这样临时停用某个策略只改 pool.json，不用动代码。
_ACTIVE: List[Dict[str, Any]] = list(_SPECS)


def active_specs(refresh: bool = False) -> List[Dict[str, Any]]:
    global _ACTIVE
    if refresh:
        try:
            ids = set(meta().get("activeIds") or [])
            _ACTIVE = [x for x in _SPECS if x["id"] in ids] if ids else list(_SPECS)
        except Exception:
            _ACTIVE = list(_SPECS)
    return _ACTIVE
STRATEGIES = [{"id": s["id"], "name": s["name"], "short": s["short"]}
              for s in _SPECS]

# 判定口径的版本号：口径改了要动这个，旧日期的扫描结果会因此被识别为「旧口径」
REGISTRY_VERSION = "2026-12-10"   # 2026-12-10 S04 涨停日须为实体阳线（排除一字板/T字板）


# ---------------------------------------------------------------- 股票池

_UNIVERSE_CACHE: Dict[str, Any] = {"ts": 0.0, "rows": []}


def _universe_sina() -> List[Dict[str, Any]]:
    """新浪 hs_a 备源。字段是 code/name，与东财 f12/f14 不同，调用处统一兼容。"""
    rows: List[Dict[str, Any]] = []
    for p in range(1, 90):
        try:
            arr = _json(SINA_LIST_URL % p, referer="https://finance.sina.com.cn/")
        except Exception:
            break
        if not isinstance(arr, list) or not arr:
            break
        rows.extend(arr)
        if len(arr) < 100:
            break
    return rows


def stock_universe(force: bool = False) -> List[Dict[str, str]]:
    """沪深全市场列表（排除 ST / 退市 / 北交所），30 分钟缓存。"""
    now = time.time()
    if not force and _UNIVERSE_CACHE["rows"] and now - _UNIVERSE_CACHE["ts"] < UNIVERSE_TTL:
        return list(_UNIVERSE_CACHE["rows"])

    def _page(p: int) -> List[Dict[str, Any]]:
        try:
            j = _json(LIST_URL % p, referer="https://quote.eastmoney.com/")
            return (j.get("data") or {}).get("diff") or []
        except Exception:
            return []

    pages = list(range(1, 60))
    rows: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for part in ex.map(_page, pages):
            rows.extend(part)

    src = "东财"
    if len(rows) < 1000:            # 东财挂了或只回了几页 → 走新浪
        rows = _universe_sina()
        src = "新浪"

    out, seen = [], set()
    for r in rows:
        code = str(r.get("f12") or r.get("code") or "")
        name = str(r.get("f14") or r.get("name") or "")
        if len(code) != 6 or not code.isdigit():
            continue
        if not code.startswith(("60", "00", "30", "68")):
            continue
        if code in seen or "ST" in name.upper() or "退" in name:
            continue
        seen.add(code)
        out.append({"code": code, "name": name})
    if out:
        _UNIVERSE_CACHE["ts"] = now
        _UNIVERSE_CACHE["rows"] = out
        _UNIVERSE_CACHE["src"] = src
    return out


# ---------------------------------------------------------------- 日K

def _pool_dir() -> str:
    d = os.path.join(ds.CACHE_DIR, "pool_screen")
    os.makedirs(d, exist_ok=True)
    return d


def _kline_dir() -> str:
    d = os.path.join(_pool_dir(), "klines")
    os.makedirs(d, exist_ok=True)
    return d


def result_path(date: str) -> str:
    return os.path.join(_pool_dir(), "%s.json" % date)


def _kline_path(code: str) -> str:
    return os.path.join(_kline_dir(), "%s.json" % code)


def _sym(code: str) -> str:
    return ("sh" if code.startswith(("6", "9")) else "sz") + code


def _read_cache(code: str, date: str) -> List[List[Any]]:
    """读本地日K缓存并截断到 date；缓存未覆盖 date 时返回空。"""
    p = _kline_path(code)
    if not os.path.exists(p):
        return []
    try:
        with open(p, "r", encoding="utf-8") as f:
            d = json.load(f)
        rows = d.get("rows") if isinstance(d, dict) else None
        if rows and _norm(rows[-1][0]) >= date:
            return [r for r in rows if _norm(r[0]) <= date]
    except Exception:
        pass
    return []


def _fetch_and_save(code: str, date: str) -> List[List[Any]]:
    """拉取日K并落盘，返回截断到 date 的序列。"""
    sym = _sym(code)
    try:
        j = _json(KLINE_URL % (sym, BARS))
        node = (j.get("data") or {}).get(sym) or {}
        rows = node.get("day") or node.get("qfqday") or []
        rows = [r[:6] for r in rows if isinstance(r, (list, tuple)) and len(r) >= 6]
    except Exception:
        return []
    if not rows:
        return []
    try:
        p = _kline_path(code)
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"d": _norm(rows[-1][0]), "rows": rows}, f,
                      ensure_ascii=False)
        os.replace(tmp, p)
    except Exception:
        pass
    _KLINE_MEM[code] = (_norm(rows[-1][0]), rows)
    return [r for r in rows if _norm(r[0]) <= date]


def get_kline(code: str, date: str) -> List[List[Any]]:
    """单只取日K（截断到 date）。批量场景请用 prepare_klines。"""
    hit = _KLINE_MEM.get(code)
    if hit and _norm(hit[1][-1][0]) >= date:
        return [r for r in hit[1] if _norm(r[0]) <= date]
    rows = _read_cache(code, date)
    if rows:
        return rows
    return _fetch_and_save(code, date)


def prepare_klines(codes: List[str], date: str,
                   progress=None) -> Dict[str, List[List[Any]]]:
    """扫描前一次性把日K装进内存。

    必须**串行读盘**：5000 个小文件在多线程下读比串行慢 6.5 倍
    （GIL + 随机 IO 竞争，实测 1500 个文件 15.4s vs 2.4s）。
    只有「缓存缺失、需要走网络」的那部分才用并发——网络 IO 并发是有效的。
    """
    ready: Dict[str, List[List[Any]]] = {}
    missing: List[str] = []
    for n, code in enumerate(codes):
        rows = _read_cache(code, date)
        if rows:
            ready[code] = rows
        else:
            missing.append(code)
        if progress and n % 500 == 0:
            progress("cache", n, len(codes))

    if missing:
        def _one(c: str) -> Tuple[str, List[List[Any]]]:
            return c, _fetch_and_save(c, date)

        with ThreadPoolExecutor(max_workers=12) as ex:
            for n, (c, rows) in enumerate(ex.map(_one, missing)):
                if rows:
                    ready[c] = rows
                if progress and n % 50 == 0:
                    progress("net", n, len(missing))
    return ready


# ---------------------------------------------------------------- 市场宽度

def _market_env(kline_rows: List[List[List[Any]]],
                date: str = "") -> Dict[str, Any]:
    """用扫描到的全市场日K算当日宽度，供尾盘决策的环境门控使用。

    breadth = 收盘价 > MA20 的个股数 / 有效个股数 × 100%

    必须只统计「最后一根K线就是目标日」的股票：长期停牌股的最后一根可能
    是几个月前的，直接拿 cl[-1]/cl[-2] 会算出几十个点的假涨幅，
    把上涨占比和平均涨幅整体带偏。
    """
    above = valid = up = down = 0
    chg_sum, chg_n = 0.0, 0
    for rows in kline_rows:
        if len(rows) < 21:
            continue
        if date and _norm(rows[-1][0]) != date:
            continue
        ar = _arrays(rows)
        if not ar:
            continue
        _, cl, _, _, _ = ar
        if not cl[-1] or not cl[-2]:
            continue
        valid += 1
        ma20 = sum(cl[-20:]) / 20
        if cl[-1] > ma20:
            above += 1
        pct = (cl[-1] / cl[-2] - 1) * 100
        chg_sum += pct
        chg_n += 1
        if pct > 0:
            up += 1
        elif pct < 0:
            down += 1
    return {
        "breadth": round(above / valid * 100, 2) if valid else None,
        "upRatio": round(up / valid * 100, 1) if valid else None,
        "avgChange": round(chg_sum / chg_n, 2) if chg_n else None,
        "samples": valid,
    }


# ---------------------------------------------------------------- 扫描

def _scan_one(item: Dict[str, str], rows: List[List[Any]],
              date: str) -> Tuple[Optional[List[List[Any]]], List[Dict[str, Any]]]:
    code = item["code"]
    if not rows:
        return None, []
    if _norm(rows[-1][0]) != date:
        return rows, []                     # 停牌 / 当日无K线
    i = len(rows) - 1
    try:
        cl = [float(x[2]) for x in rows]
    except (ValueError, TypeError, IndexError):
        return rows, []
    # 粗筛：所有策略都过不了就不必解析其余字段
    cand = {spec["id"]: spec["prefilter"](cl, code, i) for spec in _ACTIVE}
    if not any(cand.values()):
        return rows, []
    ar = _arrays(rows)
    if not ar:
        return rows, []
    op = ar[0]
    hi, lo, vol = ar[2], ar[3], ar[4]
    hits = []
    for spec in _ACTIVE:
        sid = spec["id"]
        if not cand.get(sid):
            continue
        try:
            s = spec["detect"](cl, hi, lo, vol, code, i, op)
        except Exception:
            s = None
        if not s:
            continue
        if s.get("amountYi", 0) < MIN_AMOUNT_YI:
            continue
        ai = s.pop(spec.get("anchor") or "", None)
        if spec.get("strengthLabel"):
            s["strengthLabel"] = spec["strengthLabel"]
        s["sid"] = sid
        s["name"] = item["name"]
        s["code"] = code
        s["signalDate"] = date
        if cl[-2]:
            s["changePct"] = round((cl[-1] / cl[-2] - 1) * 100, 2)
        if ai is not None:
            s["anchorDate"] = _norm(rows[ai][0])
        hits.append(s)
    # S02 提前预警：缩量整理满3日、尚未放量启动的观察信号。
    # 挂在独立 sid=S02W，不进 counts/tab，也不改正式命中与回测口径。
    if cand.get("S02"):
        try:
            w = sig_s02_watch(cl, hi, lo, vol, code, i, op)
        except Exception:
            w = None
        if w and w.get("amountYi", 0) >= MIN_AMOUNT_YI:
            wz = w.pop("_z", None)
            w["sid"] = "S02W"
            w["name"] = item["name"]
            w["code"] = code
            w["signalDate"] = date
            if cl[-2]:
                w["changePct"] = round((cl[-1] / cl[-2] - 1) * 100, 2)
            if wz is not None:
                w["anchorDate"] = _norm(rows[wz][0])
            hits.append(w)
    return rows, hits


def scan(date: Optional[str] = None, workers: int = 16) -> Dict[str, Any]:
    """扫描全市场，返回结果 dict 并落盘。"""
    date = date or ds.resolve_trade_date()
    t0 = time.time()
    with _LOCK:
        _STATE.update({"running": True, "date": date, "done": 0, "total": 0,
                       "startedAt": time.time(), "finishedAt": None,
                       "error": None, "phase": "universe"})

    specs = active_specs(refresh=True)
    stocks = stock_universe()
    with _LOCK:
        _STATE["total"] = len(stocks)
        _STATE["phase"] = "kline"

    # 列表拉失败时必须**中止且不落盘**：否则会写出一份「0 命中」的结果，
    # 前端看起来和「今天没有符合形态的票」完全一样，无法区分。
    # 2026-12-02 早盘东财 clist 全挂，就踩过这个坑（stocks=0 覆盖了前一日结果）。
    if len(stocks) < 1000:
        msg = "全市场列表获取失败（%d 只），已中止，未覆盖已有结果" % len(stocks)
        with _LOCK:
            _STATE.update({"running": False, "phase": "idle",
                           "finishedAt": time.time(), "error": msg})
        return {"date": date, "error": msg, "scannedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
                "elapsedSec": round(time.time() - t0, 1), "intraday": _is_intraday(),
                "universe": {"stocks": len(stocks), "withKline": 0, "failed": 0},
                "hits": {}, "counts": {}, "env": {}, "specs": []}

    def _prog(phase: str, n: int, total: int) -> None:
        with _LOCK:
            _STATE["phase"] = phase
            _STATE["done"] = n
            # 网络补拉阶段的分母是「缺失只数」，不是全市场，避免进度条倒着走
            if phase == "net":
                _STATE["total"] = total

    kmap = prepare_klines([s["code"] for s in stocks], date, progress=_prog)

    with _LOCK:
        _STATE["phase"] = "scan"
        _STATE["done"] = 0
        _STATE["total"] = len(stocks)

    all_rows: List[List[List[Any]]] = []
    hits: Dict[str, List[Dict[str, Any]]] = {sp["id"]: [] for sp in specs}
    # S02W 是提前预警（非买入信号），独立桶，不进 counts / tab / 注册表。
    hits.setdefault("S02W", [])
    failed = 0
    done = 0
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(_scan_one, s, kmap.get(s["code"]), date): s
                for s in stocks}
        for f in as_completed(futs):
            done += 1
            if done % 200 == 0:
                with _LOCK:
                    _STATE["done"] = done
            try:
                rows, hs = f.result()
            except Exception:
                failed += 1
                continue
            if rows:
                all_rows.append(rows)
            for h in hs:
                hits[h["sid"]].append(h)

    for sid in hits:
        spec = _SPEC_MAP.get(sid) or {}
        keyfn = spec.get("sort") or _sort_score
        hits[sid].sort(key=keyfn)

    env = _market_env(all_rows, date)
    intraday = _is_intraday()
    out = {
        "date": date,
        "scannedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        "elapsedSec": round(time.time() - t0, 1),
        "intraday": intraday,
        "universe": {"stocks": len(stocks), "withKline": len(all_rows),
                     "failed": failed},
        "filter": {"price": [PRICE_MIN, PRICE_MAX],
                   "minAmountYi": MIN_AMOUNT_YI},
        "env": env,
        "registryVersion": REGISTRY_VERSION,
        "specs": [{"id": sp["id"], "name": sp["name"],
                   "strengthLabel": sp.get("strengthLabel")} for sp in specs],
        # counts 只统计注册表里的正式策略；S02W 预警单独计数、不进 tab 总数
        "counts": {sp["id"]: len(hits.get(sp["id"]) or []) for sp in specs},
        "watchCounts": {"S02W": len(hits.get("S02W") or [])},
        "hits": hits,
        "source": "腾讯不复权日K + %s全市场列表" % (_UNIVERSE_CACHE.get("src") or "东财"),
    }
    try:
        p = result_path(date)
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False)
        os.replace(tmp, p)
    except Exception as e:  # noqa: BLE001
        out["saveError"] = str(e)

    with _LOCK:
        _STATE.update({"running": False, "done": done, "total": len(stocks),
                       "finishedAt": time.time(), "phase": "idle"})
    return out


def _is_intraday() -> bool:
    """是否处于交易时段（9:30-11:30 / 13:00-15:00 的工作日）。"""
    lt = time.localtime()
    if lt.tm_wday >= 5:
        return False
    hm = lt.tm_hour * 100 + lt.tm_min
    return (930 <= hm <= 1130) or (1300 <= hm <= 1500)


def start_scan(date: Optional[str] = None, workers: int = 16) -> Dict[str, Any]:
    """后台触发扫描（单例）。已在跑时直接返回当前状态。"""
    with _SCAN_LOCK:
        if _STATE.get("running"):
            return dict(_STATE)

    def _run() -> None:
        try:
            scan(date=date, workers=workers)
        except Exception as e:  # noqa: BLE001
            with _LOCK:
                _STATE.update({"running": False, "error": str(e),
                               "phase": "idle", "finishedAt": time.time()})

    th = threading.Thread(target=_run, name="pool-scan", daemon=True)
    th.start()
    time.sleep(0.05)
    return scan_state()


def scan_state() -> Dict[str, Any]:
    with _LOCK:
        st = dict(_STATE)
    if st.get("total"):
        st["pct"] = round(st.get("done", 0) / st["total"] * 100, 1)
    else:
        st["pct"] = 0.0
    return st


def load_result(date: Optional[str] = None) -> Optional[Dict[str, Any]]:
    date = date or ds.resolve_trade_date()
    p = result_path(date)
    if not os.path.exists(p):
        return None
    try:
        with open(p, "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def latest_result() -> Optional[Dict[str, Any]]:
    """取最近一份扫描结果（按文件名倒序）。"""
    d = _pool_dir()
    files = sorted((f for f in os.listdir(d) if re.fullmatch(r"\d{8}\.json", f)),
                   reverse=True)
    for f in files:
        try:
            with open(os.path.join(d, f), "r", encoding="utf-8") as fh:
                return json.load(fh)
        except Exception:
            continue
    return None


def meta() -> Dict[str, Any]:
    """策略池元信息：代码注册表 + pool.json 登记信息合并。

    两个来源的分工：
      · 代码 `_SPECS` 决定「能不能扫」（有 detect 才算实现）
      · pool.json 决定「是否启用、叫什么、结论是什么、文档在哪」
    合并后前端只认这一份，新增策略时即使只在 pool.json 里登记了、
    代码还没写判定，页面也不会崩，只会标记 available=false。
    """
    base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    path = os.path.join(base, "strategies", "pool.json")
    info: Dict[str, Any] = {
        "strategies": [],
        "poolVersion": None,
        "registryVersion": REGISTRY_VERSION,
        "source": "builtin",
    }
    registry = json.loads(json.dumps(STRATEGIES))   # 只含 id/name/short

    byid: Dict[str, Dict[str, Any]] = {}
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                d = json.load(f)
            info["poolVersion"] = d.get("version")
            info["source"] = "pool.json"
            byid = {str(x.get("id")): x for x in (d.get("strategies") or [])}
        except Exception:
            pass

    rows: List[Dict[str, Any]] = []
    for spec in _SPECS:
        src = byid.get(spec["id"]) or {}
        v = src.get("verdict") or {}
        rows.append({
            "id": spec["id"],
            "name": src.get("name") or spec["name"],
            "short": spec.get("short") or src.get("name"),
            "available": True,
            "enabled": src.get("enabled", True) is not False,
            "status": src.get("status"),
            "strengthLabel": spec.get("strengthLabel"),
            "doc": src.get("doc"),
            "backtestScript": src.get("backtestScript"),
            "verdict": {
                "usable": v.get("usable"),
                "winRate": v.get("winRate"),
                "avgNetPct": v.get("avgNetPct"),
            } if v else None,
        })

    # pool.json 里登记了、但代码没有判定实现的策略：标出来，不参与扫描
    known = {r["id"] for r in rows}
    for sid, src in byid.items():
        if sid in known or not sid:
            continue
        rows.append({
            "id": sid,
            "name": src.get("name") or sid,
            "short": src.get("name") or sid,
            "available": False,
            "enabled": False,
            "status": src.get("status"),
            "strengthLabel": None,
            "doc": src.get("doc"),
            "backtestScript": src.get("backtestScript"),
            "verdict": None,
            "note": "已登记但逐日判定尚未实现，暂不参与扫描",
        })

    info["strategies"] = rows
    info["activeIds"] = [r["id"] for r in rows if r["available"] and r["enabled"]]
    return info


if __name__ == "__main__":  # 手动跑：python3 core/pool_screen.py [YYYYMMDD]
    import sys
    d = sys.argv[1] if len(sys.argv) > 1 else None
    r = scan(date=d)
    print(json.dumps({"date": r["date"], "counts": r["counts"],
                      "env": r["env"], "elapsed": r["elapsedSec"],
                      "universe": r["universe"]}, ensure_ascii=False, indent=2))
    for sid, hs in r["hits"].items():
        print("\n##", sid, len(hs))
        for h in hs[:8]:
            print("  ", h["code"], h["name"], h["signalClose"],
                  h.get("score"), h.get("tags"))
