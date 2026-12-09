#!/usr/bin/env python3
"""止损距离敏感性回测：入场后先被反抽洗掉多少单？

问题来源：12-08 复盘抽查，STRK 做空 80% 入场后先反抽 2.43% 才启动，最终跌 11.8%。
如果止损按 2% 设，会被洗出去然后眼看它走对。所以「止损距离」和「入场后正常反抽幅度」
必须一起定，否则胜率再高也白搭。

做法：
  1. 用和生产完全同一套 trigger_scan 逐根 15m 找信号（与 tools_cycle_backtest 一致）
  2. 每个信号记录入场价 + 之后 24h 的 K 线
  3. 对同一批信号，用 6 档止损（1.0/1.5/2.0/2.5/3.0/4.0%）各跑一遍完整规则
     （1R 平 30% / 2R 平 40% / 2R 推保本 / 剩余 30% / 24h 到期强平）
  4. 输出：被扫率、胜率、期望 R、以及入场后最大不利偏移（MAE）的分位数

R 是归一化的（1R = 止损距离），同样风险额度下期望 R 可直接横向比。

用法：
  python3 tools_stop_sweep.py            # 40 标的 × 40 天
  python3 tools_stop_sweep.py 60 45
  python3 tools_stop_sweep.py --reuse    # 复用上次抓到的信号，只重算（秒级）
"""
import json
import sys
from concurrent.futures import ThreadPoolExecutor

import main as M
import tools_cycle_backtest as C

STOPS = (1.0, 1.5, 2.0, 2.5, 3.0, 4.0)
# 往返成本（占名义仓位 %）：Gate 永续挂单进 0.02% + 市价出 0.05% + 滑点 0.03%
# 不算这个，越紧的止损越占便宜——因为同样的手续费在 1R 里占比更大，结论会反掉
COST_PCT = 0.10
SPLIT = C.SPLIT
HOLD_H = 24                      # 统一按日内 24h 观察，避免周期差异混进来
CACHE = "data/stop_sweep_signals.json"


def mae_pct(entry: float, dir_: str, bars: list, hold_h: int = HOLD_H) -> float:
    """入场后 24h 内的最大不利偏移（%）。注意：不截断到止盈时点，
    所以它偏保守——真实持仓可能早就止盈离场，后面跌多少与你无关。"""
    sign = 1.0 if dir_ == "做多" else -1.0
    t0 = bars[0][0]
    worst = 0.0
    for b in bars:
        if (b[0] - t0) / 3_600_000 > hold_h:
            break
        hi, lo = b[2], b[3]
        adverse = (entry - lo) if sign > 0 else (hi - entry)
        worst = max(worst, adverse / entry * 100)
    return worst


def run_one(entry: float, dir_: str, bars: list, stop_pct: float) -> tuple[float, bool]:
    """返回 (扣完成本的 R 倍数, 是否被止损扫掉)。规则与线上模拟盘一致。"""
    sign = 1.0 if dir_ == "做多" else -1.0
    sp = stop_pct / 100.0
    cost_r = (COST_PCT / 100.0) / sp        # 往返成本折算成 R
    stop = entry * (1 - sign * sp)
    tp1 = entry * (1 + sign * sp)
    tp2 = entry * (1 + sign * 2 * sp)
    rem, realized, tp1_done, tp2_done = 100.0, 0.0, False, False
    t0 = bars[0][0]
    for b in bars:
        if (b[0] - t0) / 3_600_000 > HOLD_H:
            break
        hi, lo = b[2], b[3]
        # 同一根 K 线先判止损（最坏假设）
        if (lo <= stop) if sign > 0 else (hi >= stop):
            realized += rem / 100.0 * (stop - entry) * sign / entry / sp
            # 止损在 2R 之后已被推到保本，那不算「被洗」
            return realized - cost_r, stop != entry
        if rem > 0 and not tp1_done:
            if (hi >= tp1) if sign > 0 else (lo <= tp1):
                realized += SPLIT[0] / 100.0 * (tp1 - entry) * sign / entry / sp
                rem -= SPLIT[0]
                tp1_done = True
        if rem > 0 and not tp2_done:
            if (hi >= tp2) if sign > 0 else (lo <= tp2):
                realized += SPLIT[1] / 100.0 * (tp2 - entry) * sign / entry / sp
                rem -= SPLIT[1]
                tp2_done = True
                stop = entry
        if rem <= 1e-9:
            return realized - cost_r, False
    if rem > 0:
        px = b[4]
        realized += rem / 100.0 * (px - entry) * sign / entry / sp
    return realized - cost_r, False


def collect(symbol: str, days: int) -> list[dict]:
    bars = C.paged_klines(symbol, days)
    if len(bars) < 300:
        return []
    need = HOLD_H * 4 + 8
    out = []
    last_ts = 0
    cool = 8 * 3_600_000
    for i in range(60, len(bars) - need):
        try:
            tr = M.trigger_scan(M.DEFAULTS, bars[i - 60:i + 1])
        except Exception:  # noqa: BLE001
            continue
        if not tr:
            continue
        cur = bars[i]
        if cur[0] - last_ts < cool:
            continue
        chg = tr.get("change_5m") or 0.0
        if abs(chg) < 0.3:
            continue
        fwd = bars[i + 1:i + 1 + need]
        if len(fwd) < 20:
            continue
        last_ts = cur[0]
        out.append({
            "symbol": symbol,
            "dir": "做多" if chg > 0 else "做空",
            "entry": float(cur[4]),
            "bars": [[int(b[0]), b[1], b[2], b[3], b[4]] for b in fwd],
        })
    return out


def pct(vals: list[float], q: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    return s[min(len(s) - 1, int(len(s) * q))]


def main() -> int:
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    reuse = "--reuse" in sys.argv
    n_sym = int(args[0]) if args else 40
    days = int(args[1]) if len(args) > 1 else 40

    if reuse:
        with open(CACHE, encoding="utf-8") as fh:
            sigs = json.load(fh)
        print(f"复用缓存信号 {len(sigs)} 条")
    else:
        print(f"回测：{n_sym} 个标的 × {days} 天 15m K 线，观察窗 {HOLD_H}h")
        cfg = M.DEFAULTS
        q = cfg["market"]["quote_asset"]
        cand = []
        for t in (M._fetch_gate_tickers(cfg) or []):
            sym = t.get("symbol") or ""
            if not sym.endswith(q):
                continue
            base = sym[:-len(q)]
            if base in cfg["market"]["exclude_base"] or M._is_stock(base):
                continue
            qv = float(t.get("quoteVolume") or 0)
            if qv < 5_000_000:
                continue
            cand.append((qv, sym))
        cand.sort(reverse=True)
        pick = [s for _, s in cand[:n_sym]]
        print(f"候选 {len(pick)} 个：" + "、".join(pick[:10]) + "…")
        sigs: list[dict] = []
        with ThreadPoolExecutor(max_workers=8) as ex:
            for got in ex.map(lambda s: collect(s, days), pick):
                sigs.extend(got)
        with open(CACHE, "w", encoding="utf-8") as fh:
            json.dump(sigs, fh)
        print(f"共 {len(sigs)} 个有效信号\n")

    if not sigs:
        return 1

    maes = [mae_pct(s["entry"], s["dir"], s["bars"]) for s in sigs]
    print(f"入场后最大不利偏移（MAE）分位："
          f"p50 {pct(maes, .50):.2f}% ｜ p75 {pct(maes, .75):.2f}% ｜ "
          f"p90 {pct(maes, .90):.2f}% ｜ p95 {pct(maes, .95):.2f}%")

    print(f"（已扣往返成本 {COST_PCT}% 名义仓位）")
    print(f"\n{'止损':>6}{'被洗率':>9}{'胜率':>9}{'均盈R':>9}{'均亏R':>9}"
          f"{'盈亏比':>9}{'期望R':>10}{'总R':>10}")
    print("-" * 72)
    rows = {}
    for sp in STOPS:
        res = [run_one(s["entry"], s["dir"], s["bars"], sp) for s in sigs]
        rs = [r for r, _ in res]
        washed = sum(1 for _, w in res if w)
        st = C.stats([{"r": v} for v in rs], "r")
        rows[sp] = {**st, "washed": washed / len(rs) * 100}
        print(f"{sp:>5.1f}%{rows[sp]['washed']:>8.1f}%{st['wr']:>8.1f}%"
              f"{st['avg_win']:>9.2f}{st['avg_loss']:>9.2f}{st['rr']:>9.2f}"
              f"{st['avg_r']:>+10.3f}{st['total_r']:>+10.1f}")

    best = max(rows, key=lambda k: rows[k]["avg_r"])
    print(f"\n最优止损：{best}%（期望 {rows[best]['avg_r']:+.3f}R，"
          f"被洗率 {rows[best]['washed']:.1f}%，胜率 {rows[best]['wr']:.1f}%）")

    with open("data/stop_sweep.json", "w", encoding="utf-8") as fh:
        json.dump({"n": len(sigs), "hold_h": HOLD_H,
                   "mae": {q: pct(maes, q) for q in (.5, .75, .9, .95)},
                   "rows": {str(k): v for k, v in rows.items()}, "best": best},
                  fh, ensure_ascii=False, indent=1)
    print("明细已写入 data/stop_sweep.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
