#!/usr/bin/env python3
"""按 id 合并两份 sim_trades.json，防止并发轮次整份覆盖丢单。

背景（2026-12-17）：
    GitHub Actions 每次跑完用「整份覆盖」的方式回写 data/sim_trades.json
    （这是为了避开 JSON 行级 rebase 拼出半截记录的老坑）。整份覆盖本身没问题，
    问题是如果这一轮 checkout 到的账本不是最新的，覆盖就会把别人新增的单抹掉。

    实测：17:31 触发的 run 在 17:33 才开始跑，checkout 到的是 17:31 的账本
    （ARK+OKB），跑 13 分钟后整份写回，把 17:33 那轮开出的 BASEDUSDT、
    PEPEUSDT 两笔直接抹掉——账本里凭空消失，后续不会结算、不会复盘。

    修法分两层：
      1. workflow 里跑之前 `git reset --hard origin/main`，把滞后窗口消掉（主修）
      2. 本脚本在写回前做一次按 id 合并（兜底）：远端有、本轮没有的单必须留下

合并规则：
    - 只在远端有：保留（本轮没看到它，不代表它不存在；系统从不删单，只改 status）
    - 只在本轮有：加上（本轮新开的）
    - 同一个 id，按下面的顺序裁决：
        ① 任一侧带人工修正标记（lev_fix / recovered / manual_fix）且另一侧没有 → 用标注方
        ② 否则比「进展度」：closed_* > unfilled/canceled_dup > open，filled=True > False
           谁更终局用谁——本轮可能还在旧快照里，把一个已经结算的单写成 open 会重复结算
        ③ 进展度相同 → 用远端。远端是更晚提交的那份，本轮 checkout 的那一刻可能还没它
    2026-12-18 加②③：原先「同 id 一律用本轮」，结果 02:17 那轮（基于旧快照）把
    OKBUSDT 的 3x 写回 6x、把已恢复的 BASED/PEPE 又抹掉。光靠 FIX_KEYS 白名单不够——
    白名单只保护「打了标记的单」，保护不了「本轮根本不知道远端已经结算了」。
    - equity / peak：用本轮的（本轮基于自己的账本算的，重算会破坏结算一致性）
      但如果本轮没看到的单后来平仓了，equity 会偏差——这是已知限制，
      下一次跑会重新读远端账本纠正。宁可偏差一轮，也不要丢单。

用法：
    python tools/merge_trades.py <本轮账本> <目标账本>
    合并结果原地写回 <目标账本>，并打印实际合并了多少条。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path


def _load(p: Path) -> dict:
    with p.open(encoding="utf-8") as fh:
        return json.load(fh)


# 状态终局度：数字越大越"晚"。open 最低，closed_* 最高。
_RANK = {
    "open": 0,
    "unfilled": 1,
    "canceled_dup": 1,
    "closed": 2,
    "closed_win": 2,
    "closed_loss": 2,
    "closed_manual": 2,
    "closed_time": 2,
}


def _progress(t: dict) -> tuple[int, int]:
    """单子的进展度。用于判断两份账本里同 id 的那笔，哪份更靠后。

    只看两件事：status 是否终局、有没有真的成交。
    不看 last_px / pnl 这类盯盘字段——它们每轮都会刷新，丢了下一轮自动补上，
    但 status 一旦被旧快照覆盖回 open，那笔单就会重复结算。
    """
    st = str(t.get("status") or "")
    return (_RANK.get(st, 0), 1 if t.get("filled") else 0)


def merge(local: dict, remote: dict) -> tuple[dict, int, int]:
    """返回 (合并结果, 保留下来的远端独有单数, 本轮新增单数)。"""
    lmap = {str(t.get("id")): t for t in (local.get("trades") or [])}
    rmap = {str(t.get("id")): t for t in (remote.get("trades") or [])}

    kept_remote, added_local = 0, 0
    # 人工修正标记：带这些字段的单不能按「本轮覆盖远端」处理。
    # 实测：02:00 那轮 checkout 到的是修正前的快照，跑完把 OKBUSDT 的 3x 又写回 6x，
    # 因为「同 id 用本轮版本」——本轮恰恰是旧数据。凡是标了修正的，一律以标注方为准。
    FIX_KEYS = ("lev_fix", "recovered", "manual_fix")
    out: list[dict] = []
    for tid, rt in rmap.items():
        if tid in lmap:
            lt = lmap[tid]
            r_fix = any(rt.get(k) for k in FIX_KEYS)
            l_fix = any(lt.get(k) for k in FIX_KEYS)
            if r_fix and not l_fix:
                out.append(rt)             # 远端带人工修正，本轮没有 → 保留修正版
                print(f"  [合并] {tid} 保留远端修正版（本轮是旧快照）")
            elif l_fix and not r_fix:
                out.append(lt)             # 本轮带人工修正 → 用本轮
                print(f"  [合并] {tid} 采用本轮修正版")
            elif _progress(lt) > _progress(rt):
                out.append(lt)             # 本轮更终局（本轮结算/成交了）
                print(f"  [合并] {tid} 采用本轮（{rt.get('status')} → {lt.get('status')}）")
            else:
                # 进展度相同或远端更终局 → 用远端。
                # 远端是更晚提交的那份，本轮 checkout 的那一刻可能还没有它。
                out.append(rt)
                if _progress(rt) > _progress(lt):
                    print(f"  [合并] {tid} 保留远端（{lt.get('status')} → {rt.get('status')}，"
                          f"本轮是旧快照）")
        else:
            out.append(rt)                 # 本轮没看到 → 保留远端
            kept_remote += 1
    for tid, lt in lmap.items():
        if tid not in rmap:
            out.append(lt)                 # 本轮新增
            added_local += 1

    out.sort(key=lambda t: (t.get("opened_ts") or 0, str(t.get("id") or "")))

    # 同币重复开仓：并发两轮各自基于「该币未持仓」的快照开了一单，合并后同币会有两笔 open。
    # 保留最早那笔，后面的标记 canceled_dup 而不是直接删——主人要求每笔都能逐笔归因，
    # 凭空消失的单会让复盘对不上账。标记后保留原价、原止损，只是不计入持仓。
    seen: dict[str, dict] = {}
    for i, t in enumerate(out):
        if t.get("status") != "open":
            continue
        key = str(t.get("symbol") or "")
        if key in seen:
            dup = dict(t)
            dup["status"] = "canceled_dup"
            dup["cancel_reason"] = (f"并发重复开仓：同币已有更早的 {seen[key].get('id')}，"
                                    f"这笔未计入持仓")
            out[i] = dup
            print(f"  [合并] 重复开仓 {key} {t.get('id')} → 标记 canceled_dup")
        else:
            seen[key] = t

    merged = dict(local)
    merged["trades"] = out
    return merged, kept_remote, added_local


def main() -> int:
    if len(sys.argv) != 3:
        print(__doc__)
        return 2
    src, dst = Path(sys.argv[1]), Path(sys.argv[2])
    if not src.exists() or not dst.exists():
        # 返回非 0：调用方据此判断「不要拿 dst 覆盖本地」，否则会用远端旧版抹掉本轮新单
        print(f"跳过合并（文件不存在）：src={src.exists()} dst={dst.exists()}")
        return 1
    try:
        local, remote = _load(src), _load(dst)
    except Exception as err:  # noqa: BLE001
        print(f"跳过合并（解析失败）：{err}")
        return 1

    merged, kept, added = merge(local, remote)
    if not kept and not added:
        print("账本无需合并（两侧 id 完全一致），按本轮版本写回")
    else:
        print(f"账本已合并：保留远端独有 {kept} 单、补入本轮新增 {added} 单，"
              f"合计 {len(merged['trades'])} 单")

    # 原子写：先写临时文件再替换，避免半截 JSON。
    # 无论如何都写 dst——调用方在成功后直接 cp dst 回 data/，这里不写就等于用远端覆盖本轮。
    tmp = dst.with_suffix(dst.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        json.dump(merged, fh, ensure_ascii=False, indent=1)
    tmp.replace(dst)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
