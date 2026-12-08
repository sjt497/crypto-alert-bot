#!/usr/bin/env python3
"""日内 1D / 3 天 3D / 一周 1W 三个持仓周期的胜率与盈亏比对比回测。

做法：
  1. 拉 Gate 一批真实标的的 15m K 线（默认回看约 40 天，分页拼）
  2. 用生产代码里的 trigger_scan 逐根 K 线找信号（和线上完全同一套触发逻辑）
  3. 每个信号用同一个入场价、同一个止损（3%）、同一套分批止盈
     （1R 平 30% / 2R 平 40% / 2R 后推保本 / 剩余 30%），
     唯一差别是「最多持有多久」：1D=24h、3D=72h、1W=168h
  4. 统计胜率、平均盈利 R、平均亏损 R、盈亏比、期望 R、样本数

用 R 倍数（1R = 止损距离）而不是 u，避免被仓位大小干扰，三个周期可直接横向比。

用法：
  python3 tools_cycle_backtest.py            # 默认 40 个标的、约 40 天
  python3 tools_cycle_backtest.py 80 45      # 80 个标的、45 天
"""
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import requests

import main as M

CFG = M.DEFAULTS
GATE = "https://api.gateio.ws/api/v4"
STOP_PCT = 3.0          # 止损 3%（三个周期统一，否则没法比）
SPLIT = (30.0, 40.0, 30.0)
HOLDS = {"1D": 24, "3D": 72, "1W": 168}


def paged_klines(symbol: str, days: int = 40) -> list:
    """Gate 15m K 线分页往回拉，拼成升序数组。"""
    need = int(days * 24 * 4)
    out: list[list] = []
    to_ts = int(time.time())
    contract = M._gate_contract(symbol)
    for _ in range(12):
        try:
            r = requests.get(
                f"{GATE}/futures/usdt/candlesticks",
                params={"contract": contract, "interval": "15m",
                        "limit": 1000, "to": to_ts},
                timeout=25,
            )
            if r.status_code != 200:
                break
            raw = r.json() or []
        except Exception:  # noqa: BLE001
            break
        if not raw:
            break
        page = []
        for k in raw:
            try:
                t_ms = int(float(k["t"])) * 1000
                page.append([t_ms, float(k["o"]), float(k["h"]), float(k["l"]),
                             float(k["c"]), float(k["v"])])
            except (KeyError, TypeError, ValueError):
                continue
        if not page:
            break
        page.sort(key=lambda x: x[0])
        out = page + out
        to_ts = page[0][0] // 1000 - 1
        if len(out) >= need:
            break
    # 去重
    seen, ded = set(), []
    for b in out:
        if b[0] in seen:
            continue
        seen.add(b[0])
        ded.append(b)
    return ded


def sim_one(entry: float, dir_: str, bars: list, max_h: int) -> float | None:
    """返回这笔交易的 R 倍数；数据不足返回 None。"""
    sign = 1.0 if dir_ == "做多" else -1.0
    stop_pct = STOP_PCT / 100.0
    stop = entry * (1 - sign * stop_pct)
    tp1 = entry * (1 + sign * stop_pct)
    tp2 = entry * (1 + sign * 2 * stop_pct)
    rem = 100.0
    realized_r = 0.0
    tp1_done = tp2_done = False
    t0 = bars[0][0]
    for b in bars:
        if (b[0] - t0) / 3_600_000 > max_h:
            break
        hi, lo = b[2], b[3]
        # 同一根 K 线先判止损（最坏假设，和线上模拟盘一致）
        hit_stop = (lo <= stop) if sign > 0 else (hi >= stop)
        if hit_stop:
            realized_r += rem / 100.0 * (stop - entry) * sign / entry / stop_pct
            return realized_r
        if rem > 0 and not tp1_done:
            if (hi >= tp1) if sign > 0 else (lo <= tp1):
                realized_r += SPLIT[0] / 100.0 * (tp1 - entry) * sign / entry / stop_pct
                rem -= SPLIT[0]
                tp1_done = True
        if rem > 0 and not tp2_done:
            if (hi >= tp2) if sign > 0 else (lo <= tp2):
                realized_r += SPLIT[1] / 100.0 * (tp2 - entry) * sign / entry / stop_pct
                rem -= SPLIT[1]
                tp2_done = True
                stop = entry          # 2R 后推保本
        if rem <= 1e-9:
            return realized_r
    # 到期强平
    if rem > 0:
        px = b[4]
        realized_r += rem / 100.0 * (px - entry) * sign / entry / stop_pct
    return realized_r


def collect_signals(symbol: str, days: int) -> list[dict]:
    bars = paged_klines(symbol, days)
    if len(bars) < 200:
        return []
    sigs = []
    need_fwd = HOLDS["1W"] * 4 + 4          # 1W 需要 168h 前向数据
    last_ts = 0
    COOL_MS = 8 * 3_600_000                 # 同一标的 8 小时内只取一次信号
    for i in range(60, len(bars) - need_fwd):
        window = bars[i - 60:i + 1]
        try:
            tr = M.trigger_scan(CFG, window)
        except Exception:  # noqa: BLE001
            continue
        if not tr:
            continue
        cur = bars[i]
        # 相邻几根 K 线会反复命中同一个行情，不去重等于把一波行情算成十几个样本
        if cur[0] - last_ts < COOL_MS:
            continue
        chg = tr.get("change_5m") or 0.0
        if abs(chg) < 0.3:
            continue
        dir_ = "做多" if chg > 0 else "做空"
        entry = float(cur[4])
        fwd = bars[i + 1:i + 1 + need_fwd + 8]
        if len(fwd) < 20:
            continue
        r = {}
        ok = True
        for name, h in HOLDS.items():
            v = sim_one(entry, dir_, fwd, h)
            if v is None:
                ok = False
                break
            r[name] = v
        if not ok:
            continue
        last_ts = cur[0]
        sigs.append({"symbol": symbol, "dir": dir_, "chg": chg, "ts": cur[0], **r})
    return sigs


def stats(rows: list[dict], key: str) -> dict:
    vals = [r[key] for r in rows]
    n = len(vals)
    if not n:
        return {}
    wins = [v for v in vals if v > 1e-9]
    losses = [v for v in vals if v < -1e-9]
    flats = n - len(wins) - len(losses)
    avg = sum(vals) / n
    aw = sum(wins) / len(wins) if wins else 0.0
    al = sum(losses) / len(losses) if losses else 0.0
    pf = (sum(wins) / abs(sum(losses))) if losses else float("inf")
    # 最大连亏
    streak = worst = 0
    for v in vals:
        if v < -1e-9:
            streak += 1
            worst = max(worst, streak)
        else:
            streak = 0
    rr = (aw / abs(al)) if al else float("inf")
    # 盈亏平衡胜率：盈亏比 rr 下，胜率要达到 1/(1+rr) 才不亏。
    # 这个数比「胜率」本身有用得多——胜率 33% 看着低，但如果盈亏比 2 倍，33% 就是打平线。
    be_wr = 100.0 / (1.0 + rr) if rr and rr != float("inf") else 0.0
    return {
        "n": n, "win": len(wins), "loss": len(losses), "flat": flats,
        "wr": len(wins) / n * 100,
        "avg_r": avg, "avg_win": aw, "avg_loss": al,
        "rr": rr, "pf": pf, "worst_streak": worst,
        "be_wr": be_wr, "gap_wr": len(wins) / n * 100 - be_wr,
        "total_r": sum(vals),
    }


def main() -> int:
    n_sym = int(sys.argv[1]) if len(sys.argv) > 1 else 40
    days = int(sys.argv[2]) if len(sys.argv) > 2 else 40

    print(f"回测：{n_sym} 个标的 × {days} 天 15m K 线，止损 {STOP_PCT}%")
    print("拉取标的列表…")
    tk = M._fetch_gate_tickers(CFG) or []
    q = CFG["market"]["quote_asset"]
    cand = []
    for t in tk:
        sym = t.get("symbol") or ""
        if not sym.endswith(q):
            continue
        base = sym[:-len(q)]
        if base in CFG["market"]["exclude_base"]:
            continue
        if M._is_stock(base):
            continue
        if float(t.get("quoteVolume") or 0) < 5_000_000:
            continue
        cand.append(t)
    cand.sort(key=lambda x: float(x["quoteVolume"]), reverse=True)
    cand = cand[:n_sym]
    print(f"候选 {len(cand)} 个：" + "、".join(t["symbol"] for t in cand[:10]) + "…")

    all_sigs: list[dict] = []
    def work(t):
        try:
            return collect_signals(t["symbol"], days)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] {t['symbol']} {err}")
            return []
    with ThreadPoolExecutor(max_workers=6) as pool:
        for res in pool.map(work, cand):
            all_sigs.extend(res)

    print(f"共 {len(all_sigs)} 个有效信号样本\n")
    if not all_sigs:
        return 1

    out = {}
    for k in HOLDS:
        out[k] = stats(all_sigs, k)

    hdr = (f"{'周期':<6}{'样本':>6}{'胜率':>8}{'均盈R':>8}{'均亏R':>8}{'盈亏比':>8}"
           f"{'打平胜率':>9}{'差距':>8}{'期望R':>8}{'总R':>9}{'最大连亏':>9}")
    print(hdr)
    print("-" * 88)
    for k in HOLDS:
        s = out[k]
        print(f"{k:<6}{s['n']:>6}{s['wr']:>7.1f}%{s['avg_win']:>8.2f}{s['avg_loss']:>8.2f}"
              f"{s['rr']:>8.2f}{s['be_wr']:>8.1f}%{s['gap_wr']:>+8.1f}"
              f"{s['avg_r']:>+8.3f}{s['total_r']:>+9.1f}{s['worst_streak']:>9}")

    best = max(out, key=lambda k: out[k]["avg_r"])
    print("\n按期望 R 排序：")
    for k in sorted(out, key=lambda x: out[x]["avg_r"], reverse=True):
        s = out[k]
        print(f"  {k}: 期望 {s['avg_r']:+.3f}R/笔，胜率 {s['wr']:.1f}%，盈亏比 {s['rr']:.2f}，"
              f"打平需 {s['be_wr']:.1f}%（{s['gap_wr']:+.1f}）")

    # 分多空看
    print("\n分方向：")
    by_dir = {}
    for d in ("做多", "做空"):
        sub = [s for s in all_sigs if s["dir"] == d]
        if not sub:
            continue
        by_dir[d] = {k: stats(sub, k) for k in HOLDS}
        line = f"  {d}（{len(sub)} 笔）："
        for k in HOLDS:
            s = by_dir[d][k]
            line += f" {k} 胜率 {s['wr']:.0f}% 盈亏比 {s['rr']:.2f} 期望 {s['avg_r']:+.2f}R ｜"
        print(line)

    with open("data/cycle_backtest.json", "w", encoding="utf-8") as fh:
        json.dump({"params": {"n_sym": n_sym, "days": days, "stop_pct": STOP_PCT},
                   "result": out, "by_dir": by_dir, "best": best,
                   "n_signals": len(all_sigs)},
                  fh, ensure_ascii=False, indent=1)
    print("\n明细已写入 data/cycle_backtest.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
