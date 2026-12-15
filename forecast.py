"""多尺度预测模型（2026-12-11 新增）。

口径：不吹「AI 预测」，这是一套**规则化多因子打分**——把庄家行为、量价结构、合约持仓、
消息面、大盘环境、资金费率、宏观日历七类因子，按每个周期各自的权重合成一个 -100~+100 的
方向分，再折算成「把握度」（0-100）。把握度就是胜率的来源：有把握→高胜率，看不清→低胜率。

十个周期（和主人口径一致）：
    15m / 1h / 4h / 1d / 3d / 1w / 1M(30d) / 3M / 6M / 1Y

每个周期输出：方向（看多/看空/震荡）、把握度、支撑、阻力、1σ 预期波幅。
另外输出：
    best_tf     适合哪种交易周期（分钟级/小时级/日内级/周级/月级/季度级/半年级/年级）
    eta         走到某个涨幅大概要多久（随机游走口径：(X/σd)² 天，再按周期档位取整）
    adv         优势位挂单（近 20 日极值 + 结构止损，算 1:10 以上的盈亏比够不够）
    bounce_prob 关键支撑处「大幅反抽（≥1.5×ATR）」的概率，用于决定要不要提前止盈

只做计算，不发请求以外的事：K 线由调用方传进来的 fetch_klines 拉，避免循环 import。
"""

from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone

# 周期定义：(键, 天数, 中文标签, 归到哪类交易)
HORIZONS = [
    ("15m", 0.0104, "15分钟", "分钟级"),
    ("1h", 0.0417, "1小时", "小时级"),
    ("4h", 0.1667, "4小时", "日内级"),
    ("1d", 1.0, "1天", "日内级"),
    ("3d", 3.0, "3天", "周级"),
    ("1w", 7.0, "1周", "周级"),
    ("1M", 30.0, "1个月", "月级"),
    ("3M", 90.0, "3个月", "季度级"),
    ("6M", 180.0, "半年", "半年级"),
    ("1Y", 365.0, "1年", "年级"),
]

# ---- 交易周期四档（2026-12-15 主人：去掉 15 分钟做单，只做 4h/1d/1w/1M）----
# 每档的目标/止损都写成「日振幅 amp24 的倍数」，不再用「100−胜率」反推止损。
# 旧口径 76% 胜率 → 24% 止损 → 24% 目标，而 4h 实际波动中位只有 3.1%，
# 等于要求价格在 7.7 个 4h 周期里一路不回头——两笔实盘就卡在这里。
# 同一档内部盈亏比固定 ≈1.7R，跨档一致；目标2 一律 = 目标1 × 1.8（≈3.1R）。
#   hold_h  = 时间止损上限（到点还没走到 0.3R 就撤）
#   ttl_min = 第二腿挂单有效期（至少覆盖一个完整周期，否则挂单比价格到得早）
CYCLE_TABLE = {
    "4h": {"tp": 0.60, "stop": 0.35, "hold_h": 24,  "ttl_min": 240,
           "label": "4 小时", "span": "10~24 小时"},
    "1d": {"tp": 1.20, "stop": 0.70, "hold_h": 72,  "ttl_min": 1440,
           "label": "1 天",   "span": "1~3 天"},
    "1w": {"tp": 2.60, "stop": 1.50, "hold_h": 168, "ttl_min": 2880,
           "label": "1 周",   "span": "3~7 天"},
    "1M": {"tp": 5.50, "stop": 3.20, "hold_h": 720, "ttl_min": 5760,
           "label": "1 个月", "span": "2~4 周"},
}
CYCLE_ORDER = ["4h", "1d", "1w", "1M"]

# 每个周期用哪条 K 线序列做「主判据」
HORIZON_SERIES = {
    "15m": "m15", "1h": "h1", "4h": "h4", "1d": "d1", "3d": "d1",
    # 月以上统一用周线判趋势（周线 70+ 根，够算 60 均线），关键位另按周期取回看根数
    "1w": "w1", "1M": "w1", "3M": "w1", "6M": "w1", "1Y": "w1",
}

# 每个周期的因子权重（合计 100）
#   短周期看动量/量能/持仓，中周期看趋势/结构，长周期看趋势+宏观+资金费率拥挤度
WEIGHTS = {
    "15m": {"mom": 30, "ma": 15, "vol": 20, "oi": 20, "news": 10, "btc": 5, "fund": 0, "macro": 0},
    "1h":  {"mom": 25, "ma": 20, "vol": 15, "oi": 20, "news": 10, "btc": 10, "fund": 0, "macro": 0},
    "4h":  {"mom": 20, "ma": 25, "vol": 10, "oi": 15, "news": 10, "btc": 15, "fund": 5, "macro": 0},
    "1d":  {"mom": 15, "ma": 25, "vol": 10, "oi": 10, "news": 10, "btc": 20, "fund": 5, "macro": 5},
    "3d":  {"mom": 10, "ma": 25, "vol": 10, "oi": 10, "news": 10, "btc": 20, "fund": 10, "macro": 5},
    "1w":  {"mom": 10, "ma": 30, "vol": 10, "oi": 5, "news": 10, "btc": 15, "fund": 15, "macro": 5},
    "1M":  {"mom": 5, "ma": 30, "vol": 10, "oi": 5, "news": 5, "btc": 15, "fund": 20, "macro": 10},
    "3M":  {"mom": 5, "ma": 35, "vol": 5, "oi": 5, "news": 5, "btc": 10, "fund": 20, "macro": 15},
    "6M":  {"mom": 5, "ma": 35, "vol": 5, "oi": 0, "news": 5, "btc": 10, "fund": 20, "macro": 20},
    "1Y":  {"mom": 5, "ma": 40, "vol": 5, "oi": 0, "news": 0, "btc": 10, "fund": 15, "macro": 25},
}

# 宏观日历（2026-12-12 主人给的官方口径，全部北京时间）
#   决议声明 02:00（夏令）/ 03:00（冬令）；点阵图/SEP 与声明同时；主席发布会 +30 分钟
#   会议纪要：会后约三周，02:00
#   夏令时 3 月中～11 月初（美东差 12h），冬令时整体后挪 1 小时
BJ_TZ = timezone(timedelta(hours=8))
FOMC_EVENTS = [
    ("2026-01-29 02:00", "决议"),
    ("2026-03-19 02:00", "决议+点阵图"),
    ("2026-04-30 02:00", "决议"),
    ("2026-06-18 02:00", "决议+点阵图"),
    ("2026-07-30 02:00", "决议"),
    ("2026-09-17 02:00", "决议+点阵图"),
    ("2026-10-29 02:00", "决议"),
    ("2026-12-10 03:00", "决议+点阵图"),
    ("2027-01-28 03:00", "决议"),
    ("2027-03-18 02:00", "决议+点阵图"),
    ("2027-04-29 02:00", "决议"),
    ("2027-06-10 02:00", "决议+点阵图"),
    ("2027-07-29 02:00", "决议"),
    ("2027-09-16 02:00", "决议+点阵图"),
    ("2027-11-18 03:00", "决议+点阵图"),
    # 2027-10-26/27 是战略研讨，不出常规利率决议，不列入
]
FOMC_MINUTES_DAYS = 21      # 纪要：会后约三周


# ---------------------------------------------------------------- 基础指标
def _closes(bars):
    return [float(b[4]) for b in bars]


def _sma(vals, n):
    if len(vals) < n or n <= 0:
        return 0.0
    return sum(vals[-n:]) / n


def _atr(bars, n=14):
    if len(bars) < n + 1:
        return 0.0
    trs = []
    for i in range(len(bars) - n, len(bars)):
        h, l, pc = float(bars[i][2]), float(bars[i][3]), float(bars[i - 1][4])
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return sum(trs) / len(trs) if trs else 0.0


def _rsi(closes, n=14):
    if len(closes) < n + 1:
        return 50.0
    gains = losses = 0.0
    for i in range(len(closes) - n, len(closes)):
        d = closes[i] - closes[i - 1]
        if d >= 0:
            gains += d
        else:
            losses -= d
    if losses <= 1e-12:
        return 100.0 if gains > 0 else 50.0
    rs = gains / losses
    return 100 - 100 / (1 + rs)


def _roc(closes, n):
    if len(closes) < n + 1 or closes[-n - 1] <= 0:
        return 0.0
    return (closes[-1] / closes[-n - 1] - 1) * 100


def _sigma_daily(closes):
    """最近 30 根日线对数收益的标准差（%）。"""
    seg = closes[-31:]
    if len(seg) < 8:
        return 3.0
    rets = [math.log(seg[i] / seg[i - 1]) for i in range(1, len(seg)) if seg[i - 1] > 0]
    if len(rets) < 4:
        return 3.0
    m = sum(rets) / len(rets)
    var = sum((r - m) ** 2 for r in rets) / (len(rets) - 1)
    return max(0.4, math.sqrt(var) * 100)


def _agg(bars, per):
    """把日线按 per 根合并成周线/月线。"""
    out = []
    for i in range(0, len(bars), per):
        seg = bars[i:i + per]
        if not seg:
            continue
        out.append([
            seg[0][0], seg[0][1],
            max(float(b[2]) for b in seg), min(float(b[3]) for b in seg),
            seg[-1][4], sum(float(b[5]) for b in seg),
        ])
    return out


def _tanh_score(x, scale=1.0):
    """把任意量纲压到 -100~+100。"""
    return 100.0 * math.tanh(x / max(1e-9, scale))


def _pos_in_range(bars, n):
    if len(bars) < 3:
        return 50.0
    seg = bars[-n:]
    hi = max(float(b[2]) for b in seg)
    lo = min(float(b[3]) for b in seg)
    c = float(seg[-1][4])
    if hi - lo <= 1e-12:
        return 50.0
    return (c - lo) / (hi - lo) * 100


# ---------------------------------------------------------------- 因子
def _factor_mom(series, bars):
    """动量：ROC 用 ATR 归一化 + RSI 位置。"""
    closes = _closes(bars)
    atr = _atr(bars, 14) or closes[-1] * 0.004
    atr_pct = atr / max(1e-9, closes[-1]) * 100
    n = {"m15": 8, "h1": 12, "h4": 10, "d1": 10, "w1": 8, "mo1": 6}.get(series, 10)
    r = _roc(closes, n)
    # 同样的涨跌幅，波动大的币意义更小
    z = r / max(0.15, atr_pct * math.sqrt(n) * 0.6)
    s = _tanh_score(z, 1.6)
    rsi = _rsi(closes, 14)
    if rsi >= 78:
        s -= 12 if series in ("m15", "h1") else 22     # 短周期超买还能冲，长周期是风险
    elif rsi <= 22:
        s += 12 if series in ("m15", "h1") else 22
    elif 55 <= rsi <= 70:
        s += 6
    elif 30 <= rsi <= 45:
        s -= 6
    return max(-100.0, min(100.0, s))


def _factor_ma(series, bars):
    """均线结构：5/20/60 排列 + 价格位置 + 20 均线斜率。"""
    closes = _closes(bars)
    if len(closes) < 62:
        return 0.0, "数据不足"
    ma5, ma20, ma60 = _sma(closes, 5), _sma(closes, 20), _sma(closes, 60)
    c = closes[-1]
    s = 0.0
    if ma5 > ma20:
        s += 30
    else:
        s -= 30
    if ma20 > ma60:
        s += 30
    else:
        s -= 30
    if c > ma20:
        s += 20
    else:
        s -= 20
    slope = (ma20 / _sma(closes[:-10], 20) - 1) * 100 if len(closes) > 30 else 0
    s += max(-20, min(20, slope * 8))
    tag = "多头排列" if s > 25 else ("空头排列" if s < -25 else "均线缠绕")
    return max(-100.0, min(100.0, s)), tag


def _factor_vol(series, bars):
    """量价配合：最近 5 根均量 vs 前 20 根，涨放量加分、跌放量减分。"""
    if len(bars) < 26:
        return 0.0
    v5 = sum(float(b[5]) for b in bars[-5:]) / 5
    v20 = sum(float(b[5]) for b in bars[-25:-5]) / 20
    if v20 <= 0:
        return 0.0
    ratio = v5 / v20
    chg = (float(bars[-1][4]) / float(bars[-6][4]) - 1) * 100
    s = _tanh_score(ratio - 1.0, 0.8) * 0.6
    s *= 1 if chg >= 0 else -1
    if ratio < 0.6:      # 缩量：趋势不确认
        s *= 0.4
    return max(-100.0, min(100.0, s))


def _factor_oi(hit):
    """合约持仓：OI 变化方向 + 大户账户/持仓比 + 主动买卖比。"""
    parts = []
    oi = hit.get("oi_change")
    if oi is not None:
        parts.append(_tanh_score(float(oi), 6.0))
    lsr = hit.get("top_lsr")
    if lsr:
        parts.append(_tanh_score((float(lsr) - 1.0) * 2, 1.0))
    lsr_s = hit.get("top_lsr_size")
    if lsr_s:
        parts.append(_tanh_score((float(lsr_s) - 1.0) * 2, 1.0))
    tk = hit.get("taker_ratio")
    if tk:
        parts.append(_tanh_score((float(tk) - 1.0) * 2, 1.0))
    if not parts:
        return None
    return sum(parts) / len(parts)


def _factor_news(hit):
    lvl = hit.get("news_level")
    return {
        "重大利好": 70.0, "一般": 18.0, "多空交织": 0.0, "重大利空": -70.0, "无": 0.0,
    }.get(str(lvl), 0.0)


def _factor_btc(hit):
    btc = hit.get("btc") or {}
    if not btc.get("ok"):
        return None
    s = 0.0
    s += max(-40, min(40, float(btc.get("chg_1h", 0)) * 25))
    s += max(-40, min(40, float(btc.get("chg_4h", 0)) * 12))
    s += 20 if btc.get("above_ma20") else -20
    if btc.get("risk_off"):
        s -= 15
    return max(-100.0, min(100.0, s))


def _factor_fund(hit):
    """资金费率：极端正值=多头拥挤（对多头是风险），极端负值=空头拥挤。"""
    fr = hit.get("funding_rate")
    if fr is None:
        return None
    pct = float(fr) * 100          # 0.0001 → 0.01%
    if pct >= 0.08:
        return -70.0
    if pct >= 0.04:
        return -35.0
    if pct <= -0.08:
        return 70.0
    if pct <= -0.04:
        return 35.0
    return -pct * 400              # 正常区间轻微反向（0.01% → -4）


def _bj(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=BJ_TZ)


def _is_dst(d: datetime) -> bool:
    """美东夏令时：3 月第二个周日 ~ 11 月第一个周日（用月份+日期粗判，够用）。"""
    if 4 <= d.month <= 10:
        return True
    if d.month == 3:
        return d.day >= 10
    if d.month == 11:
        return d.day <= 2
    return False


def _macro_events(now: datetime):
    """把未来/近期所有宏观事件摊平成 [(时间, 名称, 分数, 生效窗口小时)]。"""
    ev = []
    for s, kind in FOMC_EVENTS:
        t = _bj(s)
        ev.append((t, f"FOMC{kind}", -55.0))
        ev.append((t + timedelta(minutes=30), f"FOMC 主席发布会（{s[5:10]}）", -40.0))
        ev.append((t + timedelta(days=FOMC_MINUTES_DAYS), f"FOMC 纪要（{s[5:10]} 场）", -15.0))
    # 非农：每月第一个周五 20:30（夏令）/ 21:30（冬令）
    for m_off in (0, 1):
        y, m = now.year, now.month + m_off
        if m > 12:
            y, m = y + 1, m - 12
        d = datetime(y, m, 1, tzinfo=BJ_TZ)
        while d.weekday() != 4:            # 0=周一，4=周五
            d += timedelta(days=1)
        hh = 20 if _is_dst(d) else 21
        ev.append((d.replace(hour=hh, minute=30), "非农", -20.0))
        # CPI：月中 10-15 日；核心 PCE：月底最后 3 天（具体日期靠官方，这里给窗口）
        for day in range(10, 16):
            ev.append((datetime(y, m, day, 20 if _is_dst(d) else 21, 30, tzinfo=BJ_TZ), "CPI 窗口", -12.0))
        nxt = datetime(y + (1 if m == 12 else 0), 1 if m == 12 else m + 1, 1, tzinfo=BJ_TZ)
        for back in (1, 2, 3):
            dd = nxt - timedelta(days=back)
            ev.append((dd.replace(hour=20 if _is_dst(dd) else 21, minute=30),
                       "核心 PCE 窗口", -10.0))
    return ev


# 宏观鹰鸽姿态（main 每轮通过 set_macro_stance 注入）：+1 最鹰、-1 最鸽
_MACRO_STANCE = 0.0
MACRO_HAWK_W = 45.0        # 鹰派姿态最多扣 45 分（姿态 +1 时）
MACRO_DOVE_W = 30.0        # 鸽派姿态加分斜率
MACRO_DOVE_CAP = 25.0      # 鸽派最多加 25 分：托底可以，但不许盖过价格与结构
MACRO_W_SHORT = 8.0        # 短周期（15m/1h/4h）原本宏观权重 0，姿态够强时给这一档
MACRO_W_SCALE = 1.2        # 长周期（1d 以上）宏观权重放大系数
MACRO_W_GATE = 0.15        # 姿态低于这个强度，短周期不启用宏观权重（噪声区）


def set_macro_stance(v) -> None:
    """由 main 每轮注入：鹰鸽姿态 ∈ [-1, 1]（正=鹰）。"""
    global _MACRO_STANCE
    try:
        _MACRO_STANCE = max(-1.0, min(1.0, float(v or 0.0)))
    except (TypeError, ValueError):
        _MACRO_STANCE = 0.0


def apply_macro_weight(w: dict, key: str) -> dict:
    """按鹰鸽姿态强度动态调宏观权重（原地改 w 并返回）。

    短周期（15m/1h/4h）原本宏观权重是 0——15m 价格主要由盘面决定，这没错；
    但「联储官员集体转鹰」这种消息确实会压整个风险偏好，所以姿态够强时
    给一档小权重（默认 8，随强度线性放大），弱姿态仍然是 0，不加噪声。
    """
    st = abs(_MACRO_STANCE)
    if st < MACRO_W_GATE:
        return w
    base = float(w.get("macro") or 0.0)
    if base <= 0:
        w["macro"] = MACRO_W_SHORT * min(1.0, st / 0.5)
    else:
        w["macro"] = base * (1.0 + MACRO_W_SCALE * st)
    return w


# 权重自迭代（2026-12-14）：main 每轮把 data/fc_tuned.json 注进来。
# 依据是「预测到期后真实走了哪个方向」——某个因子在事后上涨的样本里平均给正分、
# 在事后下跌的样本里平均给负分，就是有效因子，加权；反过来就是噪声，减权。
_WEIGHT_OVERRIDES: dict = {}


def set_weight_overrides(d) -> None:
    global _WEIGHT_OVERRIDES
    try:
        _WEIGHT_OVERRIDES = dict(d or {})
    except (TypeError, ValueError):
        _WEIGHT_OVERRIDES = {}


def _weights_for(key: str) -> dict:
    w = dict(WEIGHTS.get(key) or {})
    for k, v in (_WEIGHT_OVERRIDES.get(key) or {}).items():
        if k not in w:
            continue
        try:
            w[k] = max(0.0, float(v))
        except (TypeError, ValueError):
            pass
    return w


def _factor_macro(now: datetime | None = None):
    """宏观因子：返回 (分数, 说明)。日历给「事件风险折价」，鹰鸽姿态给「方向」。

    2026-12-12 主人要求：鹰鸽权重按重要消息动态调，不只看日历。
    """
    now = now or datetime.now(BJ_TZ)
    best, note = 0.0, ""
    for t, name, base in _macro_events(now):
        hours = (t - now).total_seconds() / 3600.0
        if -6 <= hours <= 12:
            v = base                       # 公布瞬间到 12 小时内：最危险
        elif 12 < hours <= 48:
            v = base * 0.5
        elif 48 < hours <= 168:
            v = base * 0.3
        elif 6 <= hours <= 120:
            v = base * 0.4                 # 公布前：提前减仓
        elif -36 <= hours < -6:
            v = base * 0.3                 # 刚公布完，余波
        else:
            continue
        if v < best:
            best, note = v, f"{name} {t.strftime('%m-%d %H:%M')}（北京时间）"
    # 噤声期：决议前 12 天 ~ 决议日，官方基本不引导，波动被数据和盘面带着走
    for s, kind in FOMC_EVENTS:
        t = _bj(s)
        if 0 <= (t - now).total_seconds() / 86400 <= 12 and best > -20:
            best, note = -20.0, f"FOMC 噤声期（{s[5:10]} 决议前，官员不表态）"
    # 鹰鸽方向：正=鹰（压风险资产），负=鸽（托底，但不许盖过价格与结构）
    st = _MACRO_STANCE
    if abs(st) >= 0.05:
        sv = -MACRO_HAWK_W * st if st > 0 else min(MACRO_DOVE_CAP, -MACRO_DOVE_W * st)
        best += sv
        _tag = "偏鹰" if st > 0 else "偏鸽"
        _sn = f"鹰鸽姿态 {_tag} {st:+.2f}（{sv:+.0f} 分）"
        note = (note + "；" + _sn) if note else _sn
    return max(-100.0, min(100.0, best)), note


# ---------------------------------------------------------------- 关键位
# 关键位回看根数：按「这个周期的关键位」取，而不是按序列名
KEY_LOOKBACK = {
    "15m": 48, "1h": 48, "4h": 30, "1d": 20, "3d": 20,
    "1w": 12, "1M": 4, "3M": 13, "6M": 26, "1Y": 52,
}


def _key_levels(series, bars, n=None):
    n = n or KEY_LOOKBACK.get(series, 20)
    seg = bars[-n:] if len(bars) >= n else bars
    if not seg:
        return 0.0, 0.0
    return min(float(b[3]) for b in seg), max(float(b[2]) for b in seg)


# ---------------------------------------------------------------- 主入口
def _build_adv(cfg, out, price, sup20, res20, atr_d_pct, ttl_cap=30,
               struct_keys=("4h", "1d", "1w", "1M", "3M", "6M", "1Y"), include_range=False):
    """优势位挂单：结构止损 + 目标位取「最近能凑够 adv_min_rr 的那道长周期结构位」。

    主人 2026-12-12：盈亏比 1:1 是底线、1:10000 是上限，区间内都可以（原实现死守 1:10）。
    """
    try:
        min_rr = float(cfg["filters"].get("adv_min_rr", 1.0))
    except Exception:
        min_rr = 1.0
    min_rr = max(1.0, min(10000.0, min_rr))
    if not (res20 > price and sup20 < price):
        return {}
    atr_d = price * atr_d_pct / 100.0
    short_px = max(res20 * 0.999, price * 1.008)
    short_stop = short_px + 0.6 * atr_d
    long_px = min(sup20 * 1.001, price * 0.992)
    long_stop = long_px - 0.6 * atr_d
    _sups = [float((out.get(k) or {}).get("sup") or 0) for k in struct_keys]
    _ress = [float((out.get(k) or {}).get("res") or 0) for k in struct_keys]
    if include_range:      # 新币：长周期没有历史，把近 2 天高低点本身也当结构位
        _sups.append(sup20)
        _ress.append(res20)
        _sups = sorted({round(v, 10) for v in _sups if 0 < v <= sup20 * 1.001}, reverse=True)
        _ress = sorted({round(v, 10) for v in _ress if v >= res20 * 0.999})
    else:
        # 候选位只要在「挂单价的正确一侧」即可（挂在 78 做空，55 那道支撑也是有效目标）
        _sups = sorted({round(v, 10) for v in _sups if 0 < v < short_px * 0.999}, reverse=True)
        _ress = sorted({round(v, 10) for v in _ress if v > long_px * 1.001})
    # 取「最近的那个能凑够阈值的结构位」，不取最深——取最深会算出 1:100 这种到不了的目标
    tgt_down, tgt_up = None, None
    for _v in _sups:
        if (short_px - _v) / max(1e-9, short_stop - short_px) >= min_rr:
            tgt_down = _v
            break
    if tgt_down is None:
        tgt_down = _sups[-1] if _sups else sup20 * 0.85
    for _v in _ress:
        if (_v - long_px) / max(1e-9, long_px - long_stop) >= min_rr:
            tgt_up = _v
            break
    if tgt_up is None:
        tgt_up = _ress[-1] if _ress else res20 * 1.15
    rr_short = (short_px - tgt_down) / max(1e-9, short_stop - short_px)
    rr_long = (tgt_up - long_px) / max(1e-9, long_px - long_stop)
    _d = max(abs(short_px / price - 1), abs(long_px / price - 1)) * 100
    ttl = 7 if _d <= 5 else (14 if _d <= 15 else 30)
    ttl = min(ttl, ttl_cap)
    return {
        "ok": True,
        "short": {"px": short_px, "stop": short_stop, "tgt": tgt_down,
                  "rr": round(rr_short, 1), "dist": round((short_px / price - 1) * 100, 2),
                  "hold": hold_tag((short_px - tgt_down) / max(1e-9, price) * 100, atr_d_pct),
                  "tgt_dist": round((tgt_down / price - 1) * 100, 1)},
        "long": {"px": long_px, "stop": long_stop, "tgt": tgt_up,
                 "rr": round(rr_long, 1), "dist": round((long_px / price - 1) * 100, 2),
                 "hold": hold_tag((tgt_up - long_px) / max(1e-9, price) * 100, atr_d_pct),
                 "tgt_dist": round((tgt_up / price - 1) * 100, 1)},
        "res20": res20, "sup20": sup20, "atr_d_pct": round(atr_d_pct, 2),
        "ttl_days": ttl,
    }


NEW_COIN_MIN_BARS = 25


def _factor_heat(hit):
    """社区/项目热度（新币专用，主人 2026-12-12 要求）：热搜 + 叙事 + 消息 + 项目安全。"""
    s = 0.0
    if hit.get("cg_trending"):
        s += 45.0
    nh = hit.get("narrative_heat")
    if nh is not None:
        s += (float(nh) - 50.0) * 0.8
    s += {"重大利好": 35.0, "一般": 10.0, "多空交织": 0.0,
          "重大利空": -40.0, "无": 0.0}.get(str(hit.get("news_level") or "无"), 0.0)
    if hit.get("risk_high") or "高危" in str(hit.get("risk_level") or ""):
        s -= 60.0                      # 貔貅/增发/黑名单：热度再高也不碰
    # 项目底细（主人点名要看的「公司官网」）：连官网都没有的，热度分直接打折
    prof = hit.get("cg_profile") or {}
    if prof:
        if not prof.get("has_site"):
            s -= 18.0
        tw = int(prof.get("twitter") or 0)
        if tw >= 50000:
            s += 18.0
        elif tw >= 5000:
            s += 10.0
        elif tw == 0:
            s -= 8.0
        tg = int(prof.get("telegram") or 0)
        if tg >= 20000:
            s += 8.0
        elif tg >= 3000:
            s += 4.0
    return max(-100.0, min(100.0, s))


def _factor_ma_short(bars):
    """新币均线（不够 62 根时用）：5/20 排列 + 现价位置 + 20 均线斜率。"""
    closes = _closes(bars)
    if len(closes) < 22:
        return 0.0, "数据不足"
    ma5, ma20 = _sma(closes, 5), _sma(closes, 20)
    c = closes[-1]
    s = 35.0 if ma5 > ma20 else -35.0
    s += 25.0 if c > ma20 else -25.0
    prev20 = _sma(closes[:-5], 20) if len(closes) >= 26 else 0.0
    if prev20 > 0:
        s += max(-40.0, min(40.0, (ma20 / prev20 - 1) * 100 * 12))
    tag = "多头排列" if (ma5 > ma20 and c > ma20) else ("空头排列" if (ma5 < ma20 and c < ma20) else "均线纠缠")
    return max(-100.0, min(100.0, s)), tag


def build_new_coin(cfg, hit, series_bars, price):
    """新币独立评估（主人 2026-12-12）：历史不够 12 天也能判断，只看看得见的东西。

    和成熟币的区别：不做 1 周以上的长周期（历史里根本没有「周」），改用
    量价关系（15m/1h 量比、连续放量、插针）+ 结构（近 48 根 1h 高低点、区间位置）
    + 社区热度（CoinGecko 热搜、叙事、消息）+ 项目安全（合约体检）来打分。
    """
    f_oi = _factor_oi(hit)
    f_news = _factor_news(hit)
    f_btc = _factor_btc(hit)
    f_fund = _factor_fund(hit)
    f_macro, macro_note = _factor_macro()
    f_heat = _factor_heat(hit)

    avail = {}
    for key, skey in (("15m", "m15"), ("1h", "h1"), ("4h", "h4"), ("1d", "d1")):
        bars = series_bars.get(skey) or []
        if len(bars) >= NEW_COIN_MIN_BARS:
            avail[key] = bars
    if not avail:
        return {"ok": False, "why": "K线太少（连 15m 都不到 25 根）"}

    out = {}
    for key, days, label, tf_class in HORIZONS:
        bars = avail.get(key)
        if bars is None:
            out[key] = {"dir": "数据不足", "conf": 0, "score": 0.0, "sup": 0, "res": 0,
                        "exp": 0, "ma": "-", "label": label, "tf_class": tf_class,
                        "why": "新币历史短，长周期不做"}
            continue
        skey = HORIZON_SERIES[key]
        f_mom = _factor_mom(skey, bars)
        f_ma, ma_tag = _factor_ma_short(bars)
        f_vol = _factor_vol(skey, bars)
        factors = {
            "mom": f_mom, "ma": f_ma, "vol": f_vol,
            "oi": f_oi if f_oi is not None else 0.0,
            "news": f_news, "btc": f_btc if f_btc is not None else 0.0,
            "fund": f_fund if f_fund is not None else 0.0,
            "macro": f_macro, "heat": f_heat,
        }
        w = apply_macro_weight(_weights_for(key), key)
        w["heat"] = 20.0                       # 新币：社区/项目热度单独算 20 分权重
        wsum = sum(v for k, v in w.items() if v > 0) or 1
        score = sum(w[k] * factors[k] for k in w) / wsum
        used = [k for k in w if w[k] > 0 and (k not in ("oi", "btc", "fund") or factors[k] != 0.0)]
        agree = sum(1 for k in used if (factors[k] > 0) == (score > 0) and abs(factors[k]) > 5)
        agree_ratio = agree / max(1, len(used))
        conf = 45 + abs(score) * 0.45 + (agree_ratio - 0.5) * 26 - 8   # 新币折价 8 分
        conf = max(20.0, min(88.0, conf))
        sup, res = _key_levels(key, bars)
        exp_pct = (atr_d_pct_of(bars, key, price)) * math.sqrt(max(days, 0.01))
        d = "看多" if score > 10 else ("看空" if score < -10 else "震荡")
        out[key] = {
            "dir": d, "conf": round(conf), "score": round(score, 1),
            # 因子分原样带出去：到期回检时才能算「这个因子在事后涨/跌的样本里给对了没有」
            "factors": {fk: round(float(fv), 1) for fk, fv in factors.items()},
            "sup": sup, "res": res, "exp": round(exp_pct, 2),
            "ma": ma_tag, "label": label, "tf_class": tf_class,
            "why": f"动量 {f_mom:+.0f}/均线 {f_ma:+.0f}/量能 {f_vol:+.0f}"
                   f"/持仓 {(f_oi or 0):+.0f}/消息 {f_news:+.0f}/热度 {f_heat:+.0f}",
        }

    # 交易周期：用能拿到的最细序列推日波动
    base_key = "1h" if "1h" in avail else ("15m" if "15m" in avail else "4h")
    base_bars = avail[base_key]
    atr_b = _atr(base_bars, 14) or price * 0.02
    per_day = {"15m": 96.0, "1h": 24.0, "4h": 6.0, "1d": 1.0}[base_key]
    atr_d_pct = atr_b / max(1e-9, price) * 100 * math.sqrt(per_day)
    closes_b = _closes(base_bars)
    roc20 = _roc(closes_b, 20)
    sigma_d = atr_d_pct * 0.6
    tf_class, tf_why = _classify_tf(atr_d_pct, sigma_d, roc20, closes_b)

    best_key, best_val = "1h", -1.0
    for key in ("15m", "1h", "4h", "1d"):
        r = out.get(key) or {}
        if r.get("dir") in ("看多", "看空") and r.get("conf", 0) > best_val:
            best_val, best_key = r.get("conf", 0), key
    best = out.get(best_key) or {}

    # 优势位：新币没有 20 日高低点，用近 48 根 1h（约 2 天）的极值当结构位，挂单期限压到 3-7 天
    ref_bars = avail.get("1h") or avail.get("4h") or avail.get("15m")
    sup20, res20 = _key_levels("1h", ref_bars, 48)
    adv = _build_adv(cfg, out, price, sup20, res20, atr_d_pct, ttl_cap=7,
                     struct_keys=("4h", "1d"), include_range=True)

    bounce = _bounce_prob(hit, out, series_bars, price, sup20, atr_d_pct)
    return {
        "ok": True,
        "price": price,
        "horizons": out,
        "best_tf": tf_class,
        "best_tf_why": tf_why,
        "best_key": best_key,
        "best_dir": best.get("dir"),
        "best_conf": best.get("conf", 0),
        "sigma_d": round(sigma_d, 2),
        "atr_d_pct": round(atr_d_pct, 2),
        "adv": adv,
        "bounce_prob": bounce,
        "support": sup20,
        "resist": res20,
        "degraded": "新币独立评估（历史短，不看周/月级趋势）：量价 + 结构 + 社区热度 + 项目安全",
        "partial": True,
        "macro_note": macro_note,
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def atr_d_pct_of(bars, key, price):
    per_day = {"15m": 96.0, "1h": 24.0, "4h": 6.0, "1d": 1.0}.get(key, 1.0)
    a = _atr(bars, 14) or price * 0.02
    return a / max(1e-9, price) * 100 * math.sqrt(per_day)


def build(cfg, hit, fetch_klines, verbose: bool = False):
    """返回预测结果 dict；任何一步失败都降级成「数据不足」，绝不抛异常打断主流程。"""
    sym = hit.get("symbol") or ""
    price = float(hit.get("price") or 0)
    if price <= 0:
        return {"ok": False, "why": "无现价"}

    series_bars = {}
    try:
        k15 = hit.get("_k15") or fetch_klines(cfg, sym, "15m", 300)
        k1h = hit.get("_k1h") or fetch_klines(cfg, sym, "1h", 400)
        k4h = fetch_klines(cfg, sym, "4h", 400)
        k1d = fetch_klines(cfg, sym, "1d", 500)
        series_bars = {"m15": k15, "h1": k1h, "h4": k4h, "d1": k1d}
        series_bars["w1"] = _agg(k1d, 7)
        series_bars["mo1"] = _agg(k1d, 30)
    except Exception as err:  # noqa: BLE001
        return {"ok": False, "why": f"K线获取失败：{err}"}

    # 新上市妖币日线常常不到 30 根：用 4h×6 / 1h×24 合成「准日线」降级使用，
    # 否则所有新币都算不出预测（而妖币恰恰全是新币）。
    degraded = ""
    if len(series_bars.get("d1") or []) < 30:
        for src_key, per, tag in (("h4", 6, "4h 合成日线"), ("h1", 24, "1h 合成日线")):
            cand = _agg(series_bars.get(src_key) or [], per)
            if len(cand) >= 12:
                series_bars["d1"] = cand
                series_bars["w1"] = _agg(cand, 7)
                series_bars["mo1"] = _agg(cand, 30)
                degraded = f"新币历史短，用{tag}（{len(cand)} 根，长周期仅供参考）"
                break
    if len(series_bars.get("d1") or []) < 12:
        # 新币：不看长周期，改走独立评估（量价 + 结构 + 热度 + 安全）
        return build_new_coin(cfg, hit, series_bars, price)

    sigma_d = _sigma_daily(_closes(series_bars["d1"]))
    f_oi = _factor_oi(hit)
    f_news = _factor_news(hit)
    f_btc = _factor_btc(hit)
    f_fund = _factor_fund(hit)
    f_macro, macro_note = _factor_macro()

    out = {}
    for key, days, label, tf_class in HORIZONS:
        skey = HORIZON_SERIES[key]
        bars = series_bars.get(skey) or []
        if len(bars) < 25:
            out[key] = {"dir": "数据不足", "conf": 0, "score": 0.0, "sup": 0, "res": 0,
                        "exp": 0, "ma": "-", "label": label, "tf_class": tf_class,
                        "why": f"K线只有 {len(bars)} 根"}
            continue
        f_mom = _factor_mom(skey, bars)
        f_ma, ma_tag = _factor_ma(skey, bars)
        f_vol = _factor_vol(skey, bars)
        factors = {
            "mom": f_mom, "ma": f_ma, "vol": f_vol,
            "oi": f_oi if f_oi is not None else 0.0,
            "news": f_news,
            "btc": f_btc if f_btc is not None else 0.0,
            "fund": f_fund if f_fund is not None else 0.0,
            "macro": f_macro,
        }
        w = apply_macro_weight(_weights_for(key), key)
        wsum = sum(v for k, v in w.items() if v > 0) or 1
        score = sum(w[k] * factors[k] for k in w) / wsum

        # 把握度：方向越明确越高，因子互相打架就压低
        used = [k for k in w if w[k] > 0 and (k not in ("oi", "btc", "fund") or factors[k] != 0.0)]
        agree = sum(1 for k in used if (factors[k] > 0) == (score > 0) and abs(factors[k]) > 5)
        agree_ratio = agree / max(1, len(used))
        conf = 45 + abs(score) * 0.45 + (agree_ratio - 0.5) * 26
        if len(bars) < 60:
            conf -= 10
        conf = max(20.0, min(95.0, conf))

        sup, res = _key_levels(key, bars)
        exp_pct = sigma_d * math.sqrt(max(days, 0.01))
        if score > 10:
            d = "看多"
        elif score < -10:
            d = "看空"
        else:
            d = "震荡"
        out[key] = {
            "dir": d, "conf": round(conf), "score": round(score, 1),
            # 因子分原样带出去：到期回检时才能算「这个因子在事后涨/跌的样本里给对了没有」
            "factors": {fk: round(float(fv), 1) for fk, fv in factors.items()},
            "sup": sup, "res": res, "exp": round(exp_pct, 2),
            "ma": ma_tag, "label": label, "tf_class": tf_class,
            "why": f"动量 {f_mom:+.0f}/均线 {f_ma:+.0f}/量能 {f_vol:+.0f}"
                   f"/持仓 {(f_oi or 0):+.0f}/消息 {f_news:+.0f}",
        }

    # 适合哪种交易周期：先按「这个币一天能走多远」定档（波动率是硬约束——
    # 日波动 10% 的币拿一个月，回撤先把你洗出去；日波动 1% 的币做分钟级，手续费都不够），
    # 再用趋势持续性修正：日线趋势越顺、自相关越正 → 可以拿更久；均值回归 → 快进快出。
    atr_d_pct = (_atr(series_bars["d1"], 14) / max(1e-9, price)) * 100
    closes_d = _closes(series_bars["d1"])
    roc20 = _roc(closes_d, 20)
    tf_class, tf_why = _classify_tf(atr_d_pct, sigma_d, roc20, closes_d)

    # 方向最明确的那个周期（只用于卡片展示「最该盯哪一档」）
    best_key, best_val = "1d", -1.0
    for key, days, label, tf_class_h in HORIZONS:
        r = out.get(key) or {}
        if r.get("dir") not in ("看多", "看空"):
            continue
        # 用把握度排序，不用 |score|：score 在短周期天然更大，会把所有币都判成分钟级
        v = r.get("conf", 0)
        if v > best_val:
            best_val, best_key = v, key
    best = out.get(best_key) or {}

    # 优势位：近 20 日极值 + 结构止损，看盈亏比够不够 1:10
    sup20, res20 = _key_levels("1d", series_bars["d1"])
    atr_d = _atr(series_bars["d1"], 14) or price * 0.03
    adv = _build_adv(cfg, out, price, sup20, res20, atr_d_pct)

    # 关键支撑处「大幅反抽」概率：用于「小幅反抽拿住、大概率大反抽才止盈」
    bounce = _bounce_prob(hit, out, series_bars, price, sup20, atr_d_pct)

    res = {
        "ok": True,
        "price": price,
        "horizons": out,
        "best_tf": tf_class,
        "best_tf_why": tf_why,
        "best_key": best_key,
        "best_dir": best.get("dir"),
        "best_conf": best.get("conf", 0),
        "sigma_d": round(sigma_d, 2),
        "atr_d_pct": round(atr_d_pct, 2),
        "adv": adv,
        "bounce_prob": bounce,
        "support": sup20,
        "resist": res20,
        "degraded": degraded,
        "macro_note": macro_note,
        "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if verbose and macro_note:
        print(f"  [宏观] {macro_note} → {f_macro:+.0f} 分")
    if verbose:
        print(f"  [预测] {sym} 最佳周期 {best_key}({tf_class}) {best.get('dir')} 把握 {best.get('conf')}% "
              f"| 1d {out.get('1d', {}).get('dir')} {out.get('1d', {}).get('conf')}% "
              f"| 大反抽概率 {bounce}%")
    return res


def _classify_tf(atr_d_pct, sigma_d, roc20, closes_d):
    """交易周期分档：只输出 4h / 1d / 1w / 1M 四档，返回 (档位, 理由)。

    2026-12-15 主人改：去掉 15 分钟做单，最短一档就是 4 小时。
    旧逻辑按「波动多大」定档（日波动 ≥10% → 分钟级），方向是反的：
    波动大 = 噪声大，噪声大的币反而被塞进最短周期。两笔实盘（WET 日波动 20%）都被判
    「分钟级」，卡片写「常态持有 15 分钟到几小时」，结果 8 小时没动——标签从一开始就不成立。
    新口径：日波动越大越要用 4 小时图过滤噪声（4h 是能看清方向的底限）；
    波动越小噪声占比越低，才往 1d/1w/1M 走，靠时间累积空间。
    """
    if atr_d_pct >= 4.0:
        base, why = "4h", f"日波动 {atr_d_pct:.1f}%（噪声大），用 4 小时图过滤，持有 10~24 小时"
    elif atr_d_pct >= 2.2:
        base, why = "1d", f"日波动 {atr_d_pct:.1f}%，用日线定方向，持有 1~3 天"
    elif atr_d_pct >= 1.2:
        base, why = "1w", f"日波动 {atr_d_pct:.1f}%，周线级别，持有 3~7 天"
    else:
        base, why = "1M", f"日波动只有 {atr_d_pct:.1f}%，月线级别，持有 2~4 周"

    order = CYCLE_ORDER
    i = order.index(base)
    adj = []
    # 趋势持续性：20 日累计涨跌幅 ÷ (σd×√20)，>1.5 说明走得比随机游走顺很多
    strength = abs(roc20) / max(1e-9, sigma_d * math.sqrt(20))
    if strength >= 1.5 and i + 1 < len(order):
        i += 1
        adj.append(f"20 日走势强度 {strength:.1f}σ（走得顺）→ 往长一档")
    elif strength <= 0.4 and i > 0:
        i -= 1
        adj.append(f"20 日走势强度 {strength:.1f}σ（来回震）→ 往短一档")
    # 一阶自相关：正=趋势延续，负=均值回归
    rets = [closes_d[k] / closes_d[k - 1] - 1 for k in range(1, len(closes_d)) if closes_d[k - 1] > 0][-30:]
    if len(rets) > 8:
        m = sum(rets) / len(rets)
        var = sum((r - m) ** 2 for r in rets)
        if var > 1e-12:
            ac = sum((rets[k] - m) * (rets[k - 1] - m) for k in range(1, len(rets))) / var
            if ac <= -0.15 and i > 0:
                i -= 1
                adj.append(f"日收益自相关 {ac:+.2f}（均值回归）→ 再往短一档")
            elif ac >= 0.2 and i + 1 < len(order):
                i += 1
                adj.append(f"日收益自相关 {ac:+.2f}（趋势延续）→ 再往长一档")
    if adj:
        why = why + "；" + "；".join(adj) + f"，定档 {order[i]}"
    return order[i], why


def _bounce_prob(hit, out, series_bars, price, sup20, atr_d_pct):
    """支撑位出现「≥1.5×日ATR 的反抽」的概率（0-100）。纯经验权重，用于止盈决策。"""
    p = 32.0
    if sup20 > 0 and price > 0:
        dist = (price / sup20 - 1) * 100          # 离 20 日低点还有多远
        if dist <= 1.5:
            p += 14
        elif dist <= 4:
            p += 8
        elif dist <= 8:
            p += 3
        elif dist > 20:
            p -= 8
    closes_1h = _closes(series_bars.get("h1") or [])
    rsi = _rsi(closes_1h, 14) if len(closes_1h) > 20 else 50
    if rsi <= 25:
        p += 12
    elif rsi <= 35:
        p += 7
    elif rsi >= 65:
        p -= 8
    vr = float(hit.get("vol_ratio_5m") or 0)
    if vr >= 3.0:
        p += 8           # 放量砸盘 = 恐慌出清，反抽概率高
    elif vr >= 2.0:
        p += 4
    fr = hit.get("funding_rate")
    if fr is not None:
        if float(fr) <= -0.0005:
            p += 12      # 空头极度拥挤，容易被轧
        elif float(fr) <= -0.0002:
            p += 6
        elif float(fr) >= 0.0008:
            p -= 6
    oi = hit.get("oi_change")
    if oi is not None and float(oi) <= -4:
        p += 6           # 减仓下行 = 抛压在衰竭
    d1 = (out.get("1d") or {}).get("dir")
    if d1 == "看多":
        p += 6
    elif d1 == "看空":
        p -= 10
    if atr_d_pct >= 8:
        p -= 4           # 波动太大，反抽和破位分不清
    return int(max(5, min(90, p)))


def eta_text(move_pct: float, fc: dict) -> str:
    """走到 move_pct 大概要多久：随机游走口径 (X/σd)² 天，再落到周期档位。"""
    if not fc or not fc.get("ok"):
        return ""
    sigma = float(fc.get("sigma_d") or 3.0)
    days = (abs(move_pct) / max(0.3, sigma)) ** 2
    if days <= 0.02:
        return "15 分钟内"
    if days <= 0.06:
        return "约 1 小时"
    if days <= 0.2:
        return "约 4 小时"
    if days <= 1:
        return "约 1 天"
    if days <= 3.5:
        return "约 3 天"
    if days <= 9:
        return "约 1 周"
    if days <= 45:
        return "约 1 个月"
    if days <= 120:
        return "约 3 个月"
    if days <= 240:
        return "约半年"
    return "一年以上"


def horizon_line(fc: dict, keys=("15m", "1h", "4h", "1d", "3d", "1w", "1M")) -> str:
    """卡片用的一行多周期预测。"""
    if not fc or not fc.get("ok"):
        return ""
    bits = []
    arrow = {"看多": "↑", "看空": "↓", "震荡": "→", "数据不足": "?"}
    for k in keys:
        r = (fc.get("horizons") or {}).get(k) or {}
        if not r or r.get("dir") in (None, "数据不足"):
            continue
        bits.append(f"{r.get('label', k)}{arrow.get(r['dir'], '?')}{r.get('conf', 0)}%")
    return " ｜ ".join(bits)


def level_line(fc: dict, price: float, keys=("4h", "1d", "1w", "1M")) -> str:
    """关键位一行：各周期最近的支撑/阻力，括号里是离现价多少。"""
    if not fc or not fc.get("ok") or price <= 0:
        return ""
    bits = []
    for k in keys:
        r = (fc.get("horizons") or {}).get(k) or {}
        sup, res = r.get("sup") or 0, r.get("res") or 0
        if not sup or not res:
            continue
        if abs(res / price - 1) > 0.6 or abs(sup / price - 1) > 0.6:
            continue   # 太远的极值位（>60%）贴到卡片上没意义，只留能用的
        bits.append(
            f"{r.get('label', k)} {_short(sup)}/{(sup / price - 1) * 100:+.1f}%"
            f" ~ {_short(res)}/{(res / price - 1) * 100:+.1f}%"
        )
    if not bits and fc.get("partial"):
        # 新币：长周期没有历史，用近 48 根 1h（约 2 天）的高低点当结构位
        sup, res = fc.get("support") or 0, fc.get("resist") or 0
        if sup and res:
            bits.append(f"近 2 天 {_short(sup)}/{(sup / price - 1) * 100:+.1f}%"
                        f" ~ {_short(res)}/{(res / price - 1) * 100:+.1f}%")
    return " ｜ ".join(bits)


def _short(x: float) -> str:
    x = float(x)
    if x >= 1000:
        return f"{x:,.0f}"
    if x >= 1:
        return f"{x:.2f}"
    if x >= 0.01:
        return f"{x:.4f}"
    return f"{x:.6f}"


def hold_tag(dist_pct: float, atr_d_pct: float) -> str:
    """走到目标要拿多久：随机游走口径 天数 ≈ (目标幅度 ÷ 日波动)²，映射到持仓档位。"""
    if atr_d_pct <= 0:
        return "1W"
    days = (abs(dist_pct) / atr_d_pct) ** 2
    if days <= 1:
        return "1D"
    if days <= 3:
        return "3D"
    if days <= 10:
        return "1W"
    if days <= 45:
        return "1M"
    if days <= 135:
        return "3M"
    if days <= 300:
        return "6M"
    return "1Y"


def adv_line(adv: dict) -> str:
    """优势位一行：挂单点 + 距离 + 盈亏比 + 预计挂多久。"""
    if not adv or not adv.get("ok"):
        return ""
    bits = []
    for side, word in (("short", "挂空"), ("long", "挂多")):
        x = adv.get(side) or {}
        if not x.get("px"):
            continue
        _t = f"→{_short(x['tgt'])}" if x.get("tgt") else ""
        bits.append(f"{word} {_short(x['px'])}（{x['dist']:+.1f}%，1:{x['rr']:.0f}{_t}）")
    if not bits:
        return ""
    return " ｜ ".join(bits) + f"　最多挂 {adv.get('ttl_days', 7)} 天"
