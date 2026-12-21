#!/usr/bin/env python3
"""
山寨币异动监控 → 飞书推送机器人 v2

新增（相对 v1）：
1. 15m 涨幅门槛从 5% 降到 2.5%，更早发现异动；
2. 新增「缩量假跌」信号：15m 跌幅 -1% ~ -3%，且成交量低于 24h 均量的 50%；
3. 新增「换手率激增」信号：24h 换手率（成交额 / 流通市值）> 15%，涨跌都推；
4. 推送前做合约安全体检（GoPlus）：貔貅盘 / 可增发 / 未开源，标红提示；
5. 推送前抓 24h 新闻标题（需配置搜索 API Key），做关键词级利好/利空判断；
6. 飞书卡片按「币种 / 异动类型 / 风控评级 / 消息面 / 操作建议」五段式输出。

仅做公开行情数据的监控与提醒，不构成任何投资建议，虚拟货币波动剧烈，风险自担。

用法：
    python main.py                 # 正式运行
    python main.py --dry-run       # 只打印命中结果，不推送、不写状态
    python main.py --config x.yaml # 指定配置文件
    python main.py --no-enrich     # 跳过 GoPlus / 新闻 / 换手率（离线自检用）
"""

import argparse
import atexit
import base64
import socket
import statistics

# 全局 socket 兜底超时：任何漏传 timeout 的 HTTP 请求最多卡 25 秒。
# 不加这个，一次网络抖动就能让 Actions 的 job 挂几小时，把后续所有 cron 全堵在队列里。
socket.setdefaulttimeout(25)
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
import math
import os
import random
import re
import time
from datetime import datetime, timedelta, timezone
from html import unescape as html_unescape
from pathlib import Path
from typing import Any

import requests
import yaml

try:
    import forecast as forecast_mod
except Exception as _fc_err:   # noqa: BLE001  预测模型缺失不该拖死整个监控
    forecast_mod = None
    print(f"[warn] 预测模型加载失败：{_fc_err}")

try:
    import factors as factor_lib          # 因子库：公式说明 + 语义解析 + 回测
except Exception as _ff_err:   # noqa: BLE001
    factor_lib = None
    print(f"[warn] 因子库加载失败：{_ff_err}")

# ---------------------------------------------------------------------------
# 默认配置（config.yaml 可覆盖）
# ---------------------------------------------------------------------------
# Gate 的「股票永续」代币：锚定美股/指数价格，不是加密资产。
# 它们 24h 额大、Vol/OI 天然不低，会挤占妖币候选池，必须在粗筛阶段就剔除。
STOCK_BASES = {
    "SPY", "QQQ", "TQQQ", "SOXL", "COIN", "MSTR", "HOOD", "PLTR", "CRCL",
    "NVDA", "AMD", "INTC", "TSM", "AVGO", "MRVL", "AAOI", "NBIS", "DELL",
    "TSLA", "AMZN", "MSFT", "AAPL", "GOOGL", "GOOG", "META", "ORCL", "IBM",
    "ARM", "DRAM", "SNXX", "SPCX", "INTW", "MU", "BZ", "XAU", "XAG",
}

DEFAULTS: dict[str, Any] = {
    # === 2026-12-18 全局转向：纯预测模式 ===
    # 砍掉盈亏比/模拟交易/挂单/周期定档，只做胜率+K线预测。
    # 5 个周期：1h/4h/1d/1w/1M，输出方向概率+预测OHLC路径。
    # 交易/风控/挂单/结算代码保留但不执行，等预测相似度≥95%再说。
    "predict_only": True,
    "predict_periods": ["1h", "4h", "1d", "1w", "1M"],
    "predict_min_winrate": 55,
    "predict_similarity_target": 0.95,
    "market": {
        "source": "multi",                 # multi = Gate ∪ OKX 合并（默认）；也可 gate_futures / okx_swap / binance_spot
        "gate_base_url": "https://api.gateio.ws/api/v4",
        "binance_futures_base": "https://fapi.binance.com",   # 被 451 时填自建反代域名
        "base_url": "https://data-api.binance.vision",
        "quote_asset": "USDT",
        "tradable_required": True,        # 只留币安/欧易/Bybit 真能交易的币
        "cross_check_enabled": True,      # 主源涨幅 vs 币安现货交叉校验
        "cross_check_max_diff_pct": 15,
        "exclude_symbols": [
            "USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "BUSDUSDT",
            "DAIUSDT", "USDPUSDT", "USDUSDT", "EURIUSDT",
            "USD1USDT", "USDSUSDT", "XUSDUSDT", "RWUSDUSDT",
        ],
        # BTC/ETH/BNB 波动小不推。股票代币（SPY/TSLA/NVDA 这类）不剔除，
        # 它们走独立的 stock_token 参数集和独立闸门，不和山寨币共用妖币指标。
        "exclude_base": ["BTC", "ETH", "BNB"],
    },
    "filters": {
        "min_quote_volume_24h": 2_000_000,  # 24h 最低成交额（USDT）：100 万 U 的盘子几百 U 就能拉飞，抬到 300 万
        "min_15m_change_pct": 2.5,        # 15m 急涨门槛 %
        # --- 缩量假跌 ---
        "shrink_drop_min_pct": -3.0,      # 15m 跌幅下限（跌得比这个更狠不算假跌）
        "shrink_drop_max_pct": -1.0,      # 15m 跌幅上限
        "shrink_volume_ratio": 0.5,       # 成交量 / 24h 均量 < 该值 视为缩量
        # --- 换手率 ---
        "turnover_pct": 15.0,             # 24h 换手率 % 超过即推送（涨跌都推）
        "min_24h_change_pct": -60.0,      # 24h 最小涨幅 %（放宽，否则抓不到下跌中的缩量币）
        "max_24h_change_pct": 200.0,      # 24h 最大涨幅 %
        "min_price": 0.0,
        "max_price": 1_000_000,
        "candidate_limit": 0,             # 0 = 不设上限，扫全域 USDT 永续
        "funnel_workers": 16,               # 第一层并发拉 5m K 线的线程数            # 粗筛后最多拉多少个 K线
        # --- 15 分钟动态放量（相对阈值，不用固定成交额）---
        # 2026-12-14 主人：系数口径统一到 15 分钟。历史键名 surge_5m_* 自动迁移，行为不变。
        "surge_15m_pct": 1.5,              # 15m 单根涨跌幅门槛 %
        "surge_15m_vol_mult": 2.0,
        "surge_15m_cum_bars": 3,            # 连续 N 根 5m 累计放量也算触发（捕捉慢速爬升/阴跌）
        "surge_15m_cum_vol_mult": 1.6,      # 累计量 / 基准量
        "surge_15m_cum_pct_mult": 1.5,      # 累计涨跌幅 ≥ 单根阈值 × 该倍数
        "trigger_scan_bars": 10,           # 回看最近 N 根 15m：覆盖 cron 实际间隔（实测 20-100 分钟/次）
        "surge_15m_sigma": 3.0,             # 单根门槛 = 该币近 20 根 15m 平均振幅 × 该系数（15m 口径，实测触发率 12.9% 已是警戒线 3% 的 4 倍，不动）
        "stale_max_dev_pct": 1.2,          # 回看信号现价偏离超过该值算过期，不追
        "surge_15m_lookback": 5,
        # --- 4 小时趋势确认（右侧突破）---
        "breakout_1h_lookback": 20,       # 突破过去 20 根 4h 最高价
        "breakout_1h_vol_mult": 1.5,      # 4h 量 / 过去 20 根均量 的倍数
        # --- 画门 / 诱多识别 ---
        "fake_volume_ratio": 1.2,         # 涨幅达标但量比低于此值 → 假放量嫌疑
        "oi_spike_pct": 4.0,              # 合约持仓量 15m 增幅门槛 %
        "oi_enabled": True,
        # --- 第一层漏斗（低成本拦截）---
        "funnel_enabled": True,           # 只放行「5m 放量 + 涨幅达标」的真异动
        "funnel_prefilter_limit": 0,      # 0 = 用 candidate_limit；大于 0 时第一层只拉这么多
        # --- 第三层漏斗（推送门槛）---
        "push_min_winrate": 70,           # 综合胜率低于该值强制观望（70 以下没有亏损档，不能下单）
        # ---- 并发与排队：把「信号流」收敛成「交易计划」 ----
        # 12-08 实测一天推 27 条，其中做空 21 条。那不是 21 个机会，是同一个赌注押了 21 次：
        # 执行不了，而且一根大阳线会同时打掉全部止损。同方向最多挂 3 个，其余排队等位。
        "max_same_dir_open": 3,           # 同方向最多几个未平仓（账本口径）
        "max_new_per_round": 2,           # 单轮最多新开几个，宁可排队也别一次灌满
        # 模拟盘放开档位（2026-12-15 主人：跑样本冲 100000u）；实盘一律读上面原值
        "max_new_per_round_sim": 3,
        "max_trades_per_day_sim": 10,
        # 每日做单总量：一天最多 5 单，用完就停，不看信号多少。
        # 胜率不变时，交易次数翻倍只会让手续费、滑点和情绪成本翻倍。
        "max_trades_per_day": 5,
        # 单日亏损熔断：当日已了结的单子亏到该比例（相对当日起始权益）就停手。
        # 价格止损 10-30% × 杠杆 3-5x → 单笔亏 5%~9% 权益（权益 1000u 下 50~90u）。
        # 所以熔断线设 10%：连错 1-2 单就停手，别把一天做成一场赌博。
        # 单日亏损熔断（2026-12-14 主人：模拟盘取消，接实盘时再加回来）
        "max_daily_loss_pct": 10.0,
        "daily_loss_cap_live_only": True,
        "queue_ttl_hours": 4,             # 排队超过这么久没等到位置就作废（价格早就跑了）
        # ---- 2026-12-13 权限第 4 条：硬限额写进代码 ----
        # 同向 3 单只管「几个赌注」，管不住「每个赌注多大」：实测四笔持仓名义敞口
        # 一度到权益 300%。这两条补组合层面的口子。
        "max_gross_notional_pct": 200.0,  # 总名义敞口（保证金×杠杆之和）≤ 权益 × 该%
        "max_symbol_notional_pct": 40.0,  # 单币名义敞口 ≤ 权益 × 该%
        "max_loss_pct_of_equity": 6.0,    # 单笔计划亏 ≤ 权益 × 该%（超了就压杠杆，止损不动）
        # ---- 止损口径：按下单金额的百分比（2026-12-13 主人第三条）----
        # 亏 ≤ 下单金额 × 该% → 杠杆 = 该% ÷ 价格止损%，止盈仍按币价
        "stop_loss_pct_of_margin": 50.0,
        # 权益 ≥ 起始本金 × 该倍数时提醒主人给币安 Key 上实盘（只提醒一次）
        # 2026-12-14 主人：1000u → 100000u 才提醒，接上实盘后下单不再逐笔确认
        "live_api_reminder_mult": 100.0,
        # ---- 实盘通道（2026-12-14 预备，默认全关）----
        # live_enabled + data/LIVE_ARMED 两道闸同时开才可能真发单，防止改配置误动真钱
        "live_enabled": False,
        "live_testnet": False,
        "live_margin_mode": "CROSS",
        # ---- 2026-12-14 主人「吸取教训，顺手改动都做了」----
        # 时间止损：持有 ≥ 24h 还走不到 0.3R 就撤。CHIP 从没摸到 tp1（止盈 20%、止损 20.1%），
        # 裸持到 TTL 才平，亏 59.41u —— 这种单子拿着只是占仓位和额度。
        # 2026-12-15 归因驱动：CORE/CHIP 都是磨到 24h 到期才平（浮亏 -7.4%/-8.7%），
        # 12h 内没走到 0.3R 的单一律撤，别占着额度等一个已经走坏的结构。
        "time_stop_hours": 12.0,
        "time_stop_min_r": 0.3,
        # 反向单（诱多确认做空 / 诱空确认做多）胜率打折：逆预测，证据要更硬才放行
        "reverse_wr_discount": 6.0,
        # ---- 2026-12-14 主人：新增币安涨幅榜/跌幅榜前 100 监控 ----
        # 榜单只当「关注名单」，不直接下单：还是走同一套 15m/1h 判定 + 胜率门槛 + 杠杆，
        # 但免掉妖币硬门槛（控盘率/Vol-OI 是庄家对倒的尺子，主流币天然过不了）。
        "rank_movers_enabled": True,
        "rank_movers_top": 100,          # 币安 24h 涨/跌榜各取前 N 名
        "rank_movers_per_side": 5,       # 每侧最多补进几个候选（控制一轮耗时）
        "rank_movers_min_quote_volume": 2000000.0,   # 榜内 24h 额低于这个数不碰（吃不到量）
        # 模拟复盘推送节奏：有了结事件才推；没事件只在每日这个整点（北京时间）后首轮推一次战报。
        # 旧行为是「本轮没信号就推一条」，实测一天 12 轮推 7 条复盘对 1 条信号，信号被刷掉了。
        "sim_daily_report_hour": 8,
        # 账户回撤分三档：越亏越收紧，第三档停手。同方向 3 个 × 单笔亏 6%~9% 权益 = -18%~-27%，
        # 一轮全错就能打到二档，所以账户级阶梯必须留着。
        "drawdown_tiers": [
            [10.0, 2, 0.0, "回撤一档：同方向降到 2 个"],
            [20.0, 1, 77.0, "回撤二档：同方向 1 个 + 门槛 77%"],
            [30.0, 0, 0.0, "回撤三档：停止开新仓"],
        ],
        "push_only_long": False,          # False = 多空都推（按事实判方向）；True = 只推做多
        # --- 实战风控 ---
        "btc_filter_enabled": True,       # BTC 1h 急跌时，山寨突破一律不推（假突破高发）
        "btc_drop_1h_pct": -1.5,          # BTC 1h 跌幅超过该值 → 风险关闭
        "max_chase_24h_pct": 60.0,        # 24h 已涨超该值不追高（妖币起爆 24h 涨 50% 常见）
        "max_dump_24h_pct": 25.0,         # 24h 已跌超该值不追空（山寨跌多了赔率差）
        "max_5m_pump_pct": 8.0,           # 单根 15m 涨超该值不追，等回踩
        # --- 多周期庄家行为（K线根数）---
        "tf_bars_15m": 3,
        "tf_bars_1h": 3,
        "tf_bars_1d": 7,
        # ===== 价格止损（2026-12-10 二次改：以「价格百分比」为唯一指标，不再以亏多少 u 为输入）=====
        # 止损% = clamp(100 - 胜率, 10, 30)：
        #   70% → 30%（刚过门槛，判断最没把握，给最宽容错）
        #   80% → 20%
        #   90% 及以上 → 10%（封底：再紧一根 15m 噪音就扫掉）
        # 连续插值而不是硬三档：胜率被庄家意图修正 ±8 分时，止损跟着动 8 个点，
        # 不会出现「30% 一刀跳到 20%」的断档。与杠杆完全解耦——不管开几倍，价格止损都在 10-30%。
        "stop_pct_min": 10.0,
        "stop_pct_max": 30.0,
        # 下单金额随权益浮动：当前权益 × 10%（1000u → 100u，2000u → 200u，500u → 50u）。
        "order_margin_pct": 10.0,
        "order_base_u": 1000.0,           # 拿不到实时权益时的兜底本金
        # 胜率 → 杠杆：取该币最大杠杆的 30% / 40% / 50%（70-80 / 80-90 / ≥90）。
        "lev_ratio_tiers": [[90.0, 0.5], [80.0, 0.4], [70.0, 0.3]],
        "max_lev_default": 10.0,          # 查不到该币最大杠杆时兜底
        # 止盈 = 止损的 R 倍数：止盈1 = 1R、止盈2 = 2R（R = 价格止损%），盈亏比 1:1 / 1:2。
        "tp_r_multiples": [1.0, 2.0],
        # 盈亏比闸门（2026-12-14 主人：盈利要远大于亏损）：止盈2 距离 ÷ 止损距离 < min_rr 直接观望
        "min_rr": 2.0,
        # 峰值回撤止盈：浮盈先到 giveback_arm_r 个 R 才启用；从峰值回吐 giveback_pct% 就全平
        "giveback_arm_r": 2.0,
        "giveback_pct": 40.0,
        # 预测准确率闭环：每轮最多回检几条 / 单周期调参样本门槛 / 权重迭代冷却小时
        "fc_audit_max": 8,
        "fc_tune_min_n": 24,
        "fc_tune_cooldown_h": 72.0,
        # 影子因子（2026-12-14）：因子信号只记账、不参与打分，攒够实时样本再谈给权重
        "shadow_factors_enabled": True,
        # 目标可达性：止盈1 不超过 24h 振幅 × 2.5
        # 2026-12-15 归因驱动：CHIP 止盈1 定在 20%（=2.5×日振幅），持仓期最多只顺 +2.1%，
        # 从没摸到过，反向 -8.7% 磨到 24h 到期平 -59.4u；CORE 同样 +2.1% 从没到。
        # 一天走不完的目标 = 不存在的目标，止盈1 必须落在日振幅之内。
        "tp_amp_cap_mult": 1.2,
        # 股票代币天花板：正股一天走不到 20%+，按 24h 振幅夹住。
        "tp_amp_mult": 0.5,
        "tp_min_pct": 0.8,
        # 已废弃：亏损 u 三档 / 止损下限 / 止损按振幅判档，保留只为兼容旧 config
        # ---- 两段入场（2026-12-11 改，主人口径：入场价没优势、一波反弹直接亏）----
        # 老逻辑把挂单区死夹在现价 ±0.2%~0.6%，等于「市价卖在长阴最低点」。
        # 现在拆成两腿：第一腿现价先挂（保证成交），第二腿挂在反抽阻力/回踩支撑上。
        # 实测（Gate 15m，25 个主流币 20 天，693 个空头样本，按信号算 4h 期望）：
        #   第二腿权重 0%→-0.30% / 50%→+0.01% / 70%→+0.13% / 80%→+0.20%
        #   逆向中位 2.59%→1.29%（70%）、胜率 41%→51%，成交率不掉（现价腿永远成交）。
        #   纯「只挂结构位」成交率掉到 61%，虽然留下的单期望最高，但会漏掉四成信号，
        #   和「必须能成交」冲突，所以现价腿保底 30%。
        "entry_leg2_pct": 70.0,        # 第二腿（结构位）占的仓位%；剩 30% 现价腿保成交
        "pullback_min_prob": 58.0,     # 回归概率低于此值 = 挂上去大概率是亏的（低概率等于亏损），不挂第二腿
        "pullback_depth_cap_pct": 12.0,  # 第二腿最深等多少（按概率+前高算的连续回归位，超过就压回）
        "conflict_min_rr": 1.5,        # 长短期冲突：两边盈亏比都低于此值才观望，否则按高的那边做
        "entry_min_gap_pct": 0.25,     # 第二腿至少离现价这么远，否则不算价格优势
        "entry_gap_cap_pct": 1.6,      # 第二腿最深不超过这个距离（再深基本等不到）
        # 2026-12-12 第 4 天复盘：STRN 90 分、第二腿挂 1.6% 深处（0.07816）从未触及，
        # 满仓该 14312 只成交 4293（30%）——高分信号方向已足够确定，用它换仓位到位。
        "entry_gap_cap_hi_wr": 85.0,   # 胜率 ≥ 这个数走「高分档」深度
        "entry_gap_cap_hi_pct": 0.8,   # 高分档第二腿最深 0.8%（原来 1.6%）
        # --- 左侧二次试探通道（2026-12-17 主人）---
        # 「底部已经形成支撑时，二次试探破不了 / 假跌破迅速收回 → 提前把单子挂在底部做多；
        #   做空一样：1h 两根以上 K 线突破不了压力位 → 挂在最后一次试探的突破位做空。」
        # 为什么必须单独开一条通道：妖币前置筛选只看「现在凶不凶」（Vol/OI 倍数），
        # 而真支撑恰恰长在缩量回踩期——BARD 12-14 15:07~12-15 00:31 连续 5 轮
        # 「Vol/OI 9.2~10.3 < 20」被淘汰，正好错过 0.065 的三次探底，
        # 两天后 12-16 放量 +29%。这条通道就是给「刚才凶过、现在缩量回踩到启动位」留的门。
        "sr_double_test_enabled": True,
        "sr_band_pct": 2.0,            # 支撑/压力带宽度（%）：两次探访落在这个带内算「同一个位置」
        "sr_min_touches": 2,           # 至少几次独立探访。主人原话就是「二次试探」= 2 次，
                                       # 不能提到 3：BARD 12-15 00:31 正是「2.5 天前探过一次、
                                       # 最近 3 小时又探一次」，3 次会把这个正样本挡掉。
                                       # 误报靠 sr_settle_bars（结构位必须早已形成）来压。
        "sr_settle_bars": 6,           # 结构位首次触及必须至少在 6 根 1h 之前（6 小时前就已经形成）。
                                       # 这条专治「上涨币刚顶出来的新高被当成压力位」——主人原话是
                                       # 「已经形成了支撑」。不要用「窗口前 50%」那种比例判据：
                                       # BARD 12-16 08:13 的 0.0649 是 20 小时前才探出的真支撑，
                                       # 按 50% 比例会被误杀。（连续几根只算一次，横盘不算反复试探）
        "sr_max_dist_pct": 4.0,        # 现价离结构位最远多少（%）。12% 是灾难：BTC 涨 8% 后
                                       # 在 42553 挂多、XRP 涨 8.5% 后在 0.7158 挂多，
                                       # 全是「永远等不到的挂单」，实测 120 个币命中 42 个（35%），
                                       # 等于把所有涨过的币都算成「二次探底不破」。收紧到 4%。
        "sr_min_dist_pct": 0.8,        # 现价离结构位至少要有的距离（%）。没有这条下限，
                                       # 命中里全是「现价 437.53 挂在 437.43」这种贴脸单——
                                       # 挂上去立刻成交，等于市价追单，和「提前预判挂单」完全是两件事。
        "sr_recent_bars": 12,          # 最后一次触及结构带必须在最近 N 根 1h 内（探底刚完成，
                                       # 不是 20 小时前探的底、现在涨了 15% 还叫「底部支撑」）
        "sr_rebound_mult": 0.8,        # 最近 5 根 1h 的高点必须比结构位高 band×该倍数（1.6%）。
                                       # 这个数只用来排除「一路阴跌、每根都在新低」，
                                       # 不是用来要求「已经反弹多少」——探底刚完成时不可能已涨 3%，
                                       # 1.5（3%）会把「刚探完底、正在往上收」的最佳入场点全挡掉。
        # 左侧挂单等的是「下一次回踩结构位」，60 分钟的通用挂单有效期根本不够
        # （BARD 12-15 00:31 挂 0.0674，当晚 05:00 才回踩到）。给一天。
        "sr_wait_ttl_min": 1440,
        # 左侧单的止损必须锚在结构位下方，不能用「日振幅×档位系数」——那套是为
        # 「右侧追进去」设计的。BARD 实测：0.0674 挂多、按 4h 档算出 2.1% 止损，
        # 12-15 当晚回踩 0.0649（假跌破 3.7%）直接扫掉，次日涨到 0.0838（+24%）。
        # 结构位止损 = 支撑/压力下方（上方）4%，故意给假跌破留空间。
        "sr_stop_buf_pct": 4.0,
        # 左侧单杠杆上限（所有左侧单统一压到这里，不只是胜率不足的）。
        # 左侧单没有右侧确认，唯一假设就是「这个位置破不了」；配 4% 结构位止损时
        # 6x = 单笔亏 24% 保证金，比它的信号强度大得多。
        "sr_lev_cap": 3,
        # 单轮最多放行几个左侧单。实测 16 个币 → 单轮 22 分钟（cron 间隔 15 分钟，
        # 持续积压跑不完）。6 个约 8 分钟，留出余量。超额的币本轮跳过、
        # 结构位留到下一轮再看，不做「为了多抓一个把整轮跑崩」的事。
        "sr_max_per_round": 6,
        # 同方向左侧挂单的堆叠上限。左侧挂单不占同方向名额（见 open_by_dir），
        # 但「不占名额」不等于「可以无限堆」——妖币同涨同跌，4 笔做空挂在 4 个
        # 不同压力位，一根大阳线照样会同时点掉。4 笔 × 单笔 1.2% 权益 ≈ 5%，
        # 这个量级可以承受；再多就变成同一个赌注押第五遍。
        "sr_max_wait_per_dir": 4,
        # --- 宏观鹰鸽姿态（2026-12-12 主人要求：按重要消息动态调，不只看日历）---
        "macro_stance_enabled": True,
        "macro_stance_half_life_h": 72.0,   # 证据半衰期：一条讲话 3 天后权重剩一半
        "macro_stance_max_evidence": 200,   # 证据池上限（按时间淘汰最老的）
        # 已走完一段（空头：离 15m 20MA >2 ATR）时把现价腿压到 10%、90% 等反抽：
        # 这一档追空的样本 4h 期望 -0.52%、胜率 36%；改成 90% 等反抽后 +0.15%、48%。
        "entry_extend_atr": 2.0,
        "entry_extend_leg2_pct": 90.0,
        "entry_weak_leg2_only": True,
        # 市价补（2026-12-11 用户选定）：挂单不回踩、价格反而走掉时，
        # 追价上限内直接按现价市价补；超过上限就放弃，不占着额度等一个不回来的价格。
        "entry_chase_pct": 0.2,
        # 阶梯止损：止盈1 成交 → 止损移到成本（最差打平）；
        # 止盈2 成交 → 止损移到止盈1（锁定 1R，不再把到手的利润还回去）。
        # 股票代币止损下限：正股振幅小，10% 止损配 1% 止盈是必亏结构（XAU -2.05u 的根因）
        # 2026-12-15：NET 1.42% 止损被日内噪音扫掉、事后又走 5.0%——1.5% 在正股日内就是噪音。
        "stock_stop_min_pct": 2.5,
        # 2026-12-12 归因驱动：股票代币止损 = 日内振幅 × 该倍数（放在噪音之外）
        "stock_stop_amp_mult": 0.8,
        # 股票代币止盈1 = 日内振幅 × 该倍数（一天能走完的距离），且至少 1R
        "stock_tp_amp_mult": 1.0,
        "stock_stop_max_pct": 35.0,
        # 非股票止损的噪声地板（百分比），防止 1:1 护栏把止损收进噪音里
        "stop_pct_floor_pct": 2.0,
        # 低位要「止跌」才算吸筹：还在跌的一律按下跌延续算，否则单边下跌里长期永远看多，
        # 顺势做空全被判冲突观望
        "long_view_need_stop_fall": True,
        "long_view_downtrend_24h": 3.0,
        "trail_after_tp1": True,
        # 迹象出局只平 70%：反抽/派发迹象经常是假信号（LINEA 出局后又跌 6.4%、
        # SNXX 出局后又涨 18.7%），剩 30% 交给 15m 10EMA 追踪，别把整段趋势一次砍掉。
        "signs_exit_cut_pct": 50.0,
        # 2026-12-12 归因驱动（修「止损上移过早」）：保本/锁利都往后挪，别刚翻红就锁死
        "be_at_r": 1.5,
        "lock_at_r": 3.0,
        # 止盈1 成交后剩下的腿交给 15m 10EMA 追踪（不再死守成本线）
        "runner_after_tp1": True,
        # ---- 预测模型（2026-12-11 新增）----
        # 胜率 = 因子分 + clamp((把握度-60)×0.35, -12, +8)，方向相反再 -8。
        # 「有把握=高胜率、看不清=低胜率」就是靠这一条落地的。
        "forecast_enabled": True,
        # 支撑位「大幅反抽」概率低于这个值 → 小幅反抽迹象不算数，继续拿住放大利润
        "bounce_exit_min_prob": 40.0,
        # ---- 优势位挂单池（挂在高点/低点，等一周到一个月）----
        "adv_enabled": True,
        "adv_max_orders": 5,            # 主人定的：最多挂 5 单
        "adv_min_rr": 1.5,              # 优势位挂单盈亏比底线 1:1.5（1:1 只是不亏，赚不到钱）
        "cg_trending_enabled": True,    # 新币评估：CoinGecko 热搜（社区热度）
        "cg_profile_enabled": True,     # 新币评估：项目底细（官网/推特/电报，每币只拉一次）
        "adv_min_conf": 60,             # 预测把握度门槛
        "adv_max_dist_pct": 40.0,       # 离现价超过 40% 的极值位不挂（等不到）
        "adv_ttl_days": 30,             # 最长挂 30 天
        # ---- 持仓 1 分钟级跟踪（主人第一条）----
        # GitHub Actions 一轮 15 分钟，开仓后在这一轮里盯 monitor_minutes 分钟，
        # 比等下一根 15m K 线早 14 分钟发现破位；止损保本/锁 1R 也在这里做。
        "intraday_monitor": True,
        "monitor_minutes": 8,
        "order_ttl_min": 90,              # 挂单有效期（分钟）：第二腿挂在结构位上，给两倍时间等反抽
        "pin_range_pct": 8.0,             # 5m 振幅超该值且收在低位 → 插针
        "position_pct_of_volume": 0.005,  # 建议单笔上限 = 24h 成交额 × 0.5%（滑点控制）
        "low_liquidity_utc_hours": [18, 19, 20, 21],  # 北京 2-6 点流动性最差，门槛抬高
        "low_liquidity_winrate_bump": 5,  # 深夜时段胜率门槛 +5
        # ---- 仓位计划 ----
        "position_plan_enabled": True,
        # 2026-12-15 归因驱动：lev=10 的 5 笔净 -114.9u（CHIP -59.4 / NBIS -30.0 / MON -72.4
        # 三笔最大亏损全在这档），lev≤8 的 14 笔净 +70.4u。小币 max_lev 50x × 50% = 25x
        # 本来就是纸面杠杆，实际亏损被止损距离放大到单笔 60-70u，收益却靠运气。
        "lev_hard_cap": 6,
        # 庄家意图（派发/拉升概率 + 情绪温度）参与胜率修正与提前出局判断
        "smart_money_enabled": True,
        "smart_money_block_dis": 70,      # 入场时高位派发概率 ≥ 该值直接放弃
        "smart_money_exit_signs": 2,      # 持仓中命中几条出货迹象且浮盈>0 就提前平仓出局
        # ---- 妖币前置筛选器（最高优先级硬闸门）----
        "yao_enabled": True,              # 关掉就退回普通异动扫描
        # 2026-12-15 主人：控盘率不要一刀切，因币而异。
        # 90% 是「默认上限门槛」，实际门槛 = min(90, 该币自身 30 日 p80)，另有 50% 绝对地板
        # 挡做市商盘（BTC 大户持仓 11-16%，永远过不了 90%）。
        "control_min": 90.0,              # 控盘率门槛上限 %（自身 p80 更低时按 p80 走）
        "ctrl_abs_floor": 50.0,           # 绝对地板：低于此值是做市商对冲盘，不是庄盘
        "ctrl_rel_min": 0.95,             # 不低于该币自身 30 日控盘中位的 0.95 倍
        "ctrl_new_min": 85.0,             # 无基线时的新币门槛
        "vol_oi_min": 20.0,               # 旧口径保留（仅用于打分参考），妖币判定已改 _voi_gate
        "yao_voi_gate": 10.0,             # 已废弃：妖币通道改用 voi_abs_min + voi_rel_min（因币而异）
        "voi_floor": 1.5,                 # Vol/OI 绝对地板：低于 1.5 是死水币，倍数再高也不看（全市场 p50≈0.2）
        "voi_rel_min": 5.0,               # 相对该币自身 30 日基线的倍数：5 倍以上才算「它自己反常」
        "voi_abs_hard": 20.0,             # 极端刷量兜底：≥20 直接放行（行业口径 >20 = 成交造假）
        "voi_abs_new": 8.0,               # 无基线的新币（上市 <8 天）用绝对门槛 8
        "voi_base_refresh_per_round": 12,  # 每轮最多补算几个币的基线（每个币 2 个请求）
        # ---- 标注型口子：小所独有的强妖币 ----
        # 真妖币常在小所（ZETA Vol/OI 59.3 全场最强，但币安/欧易都没有）。
        # 硬剔等于把最强的漏掉，但小所深度差、滑点大，所以门槛抬更高并在卡片上明确标注。
        "allow_non_major_yao": True,
        "non_major_min_quote_volume": 10_000_000,  # 小所币额必须 >=1000 万，否则挂单吃不到
        "non_major_min_vol_oi": 30.0,              # Vol/OI 必须 >=30（比主流门槛 20 更严）
        "non_major_min_control": 90.0,             # 控盘率门槛与主流一致（该更严的是流动性，不是控盘）
        # --- 股票/指数代币（Gate 的 SPY/TSLA/NVDA 等美股永续）---
        # 实测：32 个股票代币 Vol/OI 中位数 1.8、振幅 5.3%，用妖币指标会全灭。
        # 它们是做市商对冲盘，没有庄家控盘；真正决定盈亏的是美股时段和隔夜跳空。
        "stock_token": {
            "enabled": True,
            "min_quote_volume_24h": 5_000_000,  # 额太小滑点吃掉全部利润
            "vol_oi_min": 0.3,                 # 低于这个说明几乎没换手，死水
            "vol_oi_max": 30.0,                # 高于这个通常是插针/清算，不是正常交易
            "gap_block_pct": 8.0,              # 隔夜跳空超过 8% 不碰（开盘价失真）
            "gap_chase_pct": 6.0,              # 跳空 6% 以上且回落 → 判派发
            "fire_vol_ratio": 1.8,
        "trigger_pct": 0.8,
        "trigger_vol_ratio": 1.5,             # 盘中量比达此值算起爆
            "premarket_vol_ratio": 1.0,        # 盘前量比达此值算潜伏
            # 止损距离上限与山寨币同一套三档（10% / 20% / 30%，按 2h 振幅判档）。
            # 这个值只在拿不到 2h 高低点时当兜底，不再对股票代币固定 2.5%——
            # 2.5% 会盖住结构止损，隔夜跳空 3-8% 的正股代币开盘就被扫。
            "stop_pct": 10.0,
            "lev": 3,                          # 低杠杆：股票代币流动性薄，滑点大
            "risk_pct": 15.0,                  # 单笔亏损上限 15%（比妖币的 30% 保守一半）
            "tp_split": [30, 40, 30],
            "hold": "1D",
        },
        "control_oi_mcap_ref": 0.05,      # 降级口径：OI/流通市值参考满值（5% 记满分）
        "stage_fire_vol_ratio": 2.0,      # 起爆期：15m 量比门槛
        "stage_fire_vol_oi": 15.0,        # 起爆期：Vol/OI 门槛
        "stage_fire_funding": -0.0003,    # 起爆期：费率极负门槛
        "stage_hide_vol_ratio": 1.3,      # 潜伏期：缩量量比上限
    },
    "dedup": {
        "cooldown_hours": 1.0,            # 同一币种多久内不重复推送（2026-12-14 主人：3h→1h，原冷却吃掉两条 86/90 分）
    },
    "enrich": {
        # 换手率 / 合约地址来源（CoinGecko 免费接口，无需 Key）
        "coingecko_enabled": True,
        "coingecko_base_url": "https://api.coingecko.com/api/v3",
        "coingecko_pages": 2,             # 每页 250 个币，2 页覆盖市值前 500
        # 合约安全体检
        "goplus_enabled": True,
        "goplus_base_url": "https://api.gopluslabs.io",
        # 24h 新闻（需自行配置 Key，见 README）
        "news_enabled": True,
        "news_provider": "auto",          # auto | serper | tavily | bocha
        "news_max_items": 3,
        "news_timeout": 8,
        # 高优先级消息源（均无需付费 Key，除 CryptoPanic 可选）
        "binance_announce_enabled": True,  # 币安公告中心（新币上架 / 最新动态）
        "tree_news_enabled": True,         # Tree News 快讯频道
        "tree_news_channel": "TreeNewsFeed",
        "cryptopanic_enabled": True,       # CryptoPanic 情绪投票（需 CRYPTOPANIC_TOKEN）
        "rss_enabled": True,               # 免费 RSS 新闻源（无需 Key）
        "rss_feeds": [                     # 名称::地址，任一可用即可
            "Cointelegraph::https://cointelegraph.com/rss",
            "CoinDesk::https://www.coindesk.com/arc/outboundfeeds/rss/",
            "Decrypt::https://decrypt.co/feed",
            "TheBlock::https://www.theblock.co/rss.xml",
        ],
        "news_match_min_len": 3,           # 币种名匹配公告标题的最小长度
    },
    "feishu": {
        "mode": "app",                    # app = 自建应用机器人；webhook = 群自定义机器人
        "webhook_env": "FEISHU_WEBHOOK",
        "sign_secret_env": "FEISHU_SECRET",
        "app_id_env": "LARK_APP_ID",
        "app_secret_env": "LARK_APP_SECRET",
        "chat_id_env": "LARK_CHAT_ID",
        # 追加推送目标：留空则只推主目标；填了就双发（如监控群）
        "extra_chat_id_env": "LARK_CHAT_ID_EXTRA",
        "extra_webhook_env": "FEISHU_WEBHOOK_EXTRA",
        "open_base_url": "https://open.feishu.cn",
        "keyword": "异动",
    },
}

TZ_CN = timezone(timedelta(hours=8))

# 持有周期 → 小时数（1D/3D/1W 是原有三档，后面几档给优势位挂单用）
HOLD_HOURS = {"1D": 24, "3D": 72, "1W": 168, "1M": 720, "3M": 2160, "6M": 4320, "1Y": 8760}

# 「适合的交易周期」→ 拿哪一档预测当判据
TF_KEY = {
    # 2026-12-15 主人：去掉 15 分钟做单，交易周期只保留 4h/1d/1w/1M 四档
    "4h": "4h", "1d": "1d", "1w": "1w", "1M": "1M",
    # 兼容旧值：历史 fc_pending / 账本里存的是老标签，回检时还要能读
    "分钟级": "4h", "小时级": "4h", "日内级": "4h",
    "周级": "1w", "月级": "1M", "季度级": "1M", "半年级": "1M", "年级": "1M",
}

# 交易周期参数（与 forecast.CYCLE_TABLE 保持一致）：
# 目标/止损 = 日振幅 × 该档系数；hold_h 时间止损上限；ttl_min 第二腿挂单有效期。
CYCLE_TABLE = {
    "4h": {"tp": 0.60, "stop": 0.35, "hold_h": 24,  "ttl_min": 240,
           "label": "4 小时", "span": "10~24 小时"},
    "1d": {"tp": 1.20, "stop": 0.70, "hold_h": 72,  "ttl_min": 1440,
           "label": "1 天",   "span": "1~3 天"},
    "1w": {"tp": 2.60, "stop": 1.50, "hold_h": 168, "ttl_min": 2880,
           "label": "1 周",   "span": "3~7 天"},
    "1M": {"tp": 5.50, "stop": 3.20, "hold_h": 720, "ttl_min": 5760,
           "label": "1 个月", "span": "2~4 周"},
}  # 统一按北京时间显示，避免 runner 用 UTC 差 8 小时
STATE_FILE = Path(__file__).with_name("state.json")
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "crypto-alert-bot/2.0"})

# CoinGecko 平台名 → GoPlus chain_id（只覆盖 EVM 链，其它链跳过体检）
CHAIN_IDS = {
    "ethereum": 1,
    "binance-smart-chain": 56,
    "polygon-pos": 137,
    "arbitrum-one": 42161,
    "optimistic-ethereum": 10,
    "base": 8453,
    "avalanche": 43114,
}

# 消息面关键词打分（粗粒度，只做提示，不做判断依据）
BULLISH_WORDS = ["上线", "上币", "合作", "融资", "回购", "销毁", "空投", "主网", "升级",
                 "集成", "获批", "增持", "上线币安", "listing", "partnership", "launch"]
BEARISH_WORDS = ["下架", "黑客", "被盗", "漏洞", "诉讼", "起诉", "减持", "抛售", "调查",
                 "暂停", "脱锚", "清算", "rug", "exploit", "hack", "delist"]

# 重大级别关键词（用于“消息 + 量能”共振判定）
# 只认真正的强催化：上币 / 主网 / 销毁 / 回购 / 合约上线。
# 「合作 / 质押 / 空投」这类弱利好故意不算重大利好，否则胜率会被虚抬到 30 分。
MAJOR_BULL_WORDS = ["will list", "new listing", "will be listed", "上线", "上架", "主网", "mainnet",
                    "销毁", "burn", "回购", "buyback", "futures will launch", "合约上线", "launchpool"]
MAJOR_BEAR_WORDS = ["下架", "delist", "黑客", "hack", "exploit", "被盗", "攻击", "解锁", "unlock",
                    "暂停", "suspend", "调查", "investigation", "诉讼", "lawsuit", "rug", "跑路",
                    "清算", "liquidation", "漏洞", "脱锚", "depeg", "增发"]

# 信号类型基础分（异动评分体系）
TYPE_BASE_SCORE = {
    "右侧突破（1h）": 50,
    "短线异动（15m放量）": 45,
    "底部放量": 40,
    "缩量假跌": 35,
    "换手率激增": 35,
    "急涨（未放量）": 25,
}


def deep_merge(base: dict, override: dict) -> dict:
    out = dict(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


def load_config(path: str | None) -> dict:
    config_path = path or str(Path(__file__).with_name("config.yaml"))
    if Path(config_path).exists():
        with open(config_path, "r", encoding="utf-8") as f:
            user_cfg = yaml.safe_load(f) or {}
        cfg = deep_merge(DEFAULTS, user_cfg)
    else:
        cfg = deep_merge(DEFAULTS, {})
    # 键名迁移：surge_5m_* 是 15m 口径的历史命名（2026-12-14 统一到 15 分钟系数），
    # 老配置文件继续可用，不因为改名让线上参数悄悄回默认。
    _fl = cfg.get("filters") or {}
    for _k in list(_fl.keys()):
        if _k.startswith("surge_5m_"):
            _n = "surge_15m_" + _k[len("surge_5m_"):]
            if _n not in _fl:
                _fl[_n] = _fl[_k]
            _fl.pop(_k, None)
    # 归因闭环落下来的参数覆盖（data/tuned.json）：删掉这个文件即回滚到配置默认
    return _apply_tuned(cfg)


# ---------------------------------------------------------------------------
# HTTP 基座（带退避重试，避免 Binance 429 / 5xx 直接中断）
# ---------------------------------------------------------------------------
def _get(url: str, params: dict | None = None, retries: int = 3, timeout: int = 15) -> Any:
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            resp = SESSION.get(url, params=params, timeout=timeout)
            if resp.status_code == 429:
                # 被限流：按 Retry-After 或指数退避，再加抖动
                wait = float(resp.headers.get("Retry-After", 0) or 0) or (2 ** attempt) * 2
                time.sleep(wait + random.uniform(0, 1))
                last_err = RuntimeError("429 Too Many Requests")
                continue
            if resp.status_code >= 400:
                raise RuntimeError(f"{resp.status_code} {url} -> {resp.text[:200]}")
            return resp.json()
        except Exception as err:  # noqa: BLE001
            last_err = err
            time.sleep((2 ** attempt) + random.uniform(0, 0.5))
    raise RuntimeError(f"请求失败 {url}: {last_err}")


def _safe_get(url: str, params: dict | None = None, timeout: int = 12, quiet: bool = False) -> Any | None:
    """可选数据源：失败不抛异常，返回 None，让主流程降级继续。"""
    try:
        return _get(url, params, retries=1, timeout=timeout)
    except Exception as err:  # noqa: BLE001
        if not quiet:
            print(f"  [warn] 可选数据源失败 {url}: {err}")
        return None


# ---------------------------------------------------------------------------
# 行情抓取
# ---------------------------------------------------------------------------
def _market_source(cfg: dict) -> str:
    return str((cfg.get("market") or {}).get("source") or "binance_spot")


def _gate_base(cfg: dict) -> str:
    return str((cfg.get("market") or {}).get("gate_base_url")
               or "https://api.gateio.ws/api/v4").rstrip("/")


def _gate_contract(symbol: str) -> str:
    """BTCUSDT -> BTC_USDT（Gate 永续合约名）"""
    if symbol.endswith("USDT"):
        return symbol[:-4] + "_USDT"
    return symbol


def _binance_fut_base(cfg: dict) -> str:
    """币安合约域名可配：官方 fapi.binance.com 对美国 IP 返回 451，可填自建反代/镜像域名。"""
    return str((cfg.get("market") or {}).get("binance_futures_base")
               or "https://fapi.binance.com").rstrip("/")


SYMBOL_SRC: dict[str, str] = {}   # symbol -> 这个币的 K 线该找哪个源要（multi 模式用）


def _fetch_multi_tickers(cfg: dict) -> list[dict]:
    """多源合并：Gate ∪ OKX，同一币保留成交额大的那个源，K 线按 SYMBOL_SRC 分流。
    好处是币安/欧易有、Gate 没上的币也能扫到；坏处是多一次请求，约 2 秒。"""
    from concurrent.futures import ThreadPoolExecutor

    def _g():
        try:
            return _fetch_gate_tickers(cfg)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] Gate 行情拉取失败：{str(err)[:120]}")
            return []

    def _o():
        try:
            return _fetch_okx_tickers(cfg)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] OKX 行情拉取失败：{str(err)[:120]}")
            return []

    with ThreadPoolExecutor(max_workers=2) as ex:
        fg, fo = ex.submit(_g), ex.submit(_o)
        gate, okx = fg.result(), fo.result()

    def _qv(t):
        try:
            return float(t.get("quoteVolume") or 0)
        except (TypeError, ValueError):
            return 0.0

    merged: dict[str, dict] = {}
    gate_map = {t.get("symbol"): t for t in gate if t.get("symbol")}
    for src_name, rows in (("gate_futures", gate), ("okx_swap", okx)):
        for t in rows:
            sym = t.get("symbol")
            if not sym:
                continue
            prev = merged.get(sym)
            if prev is None or _qv(t) > _qv(prev):
                # 成交额和 OI 必须同源：OKX 胜出时把 Gate 侧的 qv/oi 一起带上，
                # 否则 Vol/OI 变成「OKX 成交额 ÷ Gate 持仓」，小币会被放大几十倍（2026-12-15 修）
                _g = gate_map.get(sym) or {}
                t["_gate_qv"] = _g.get("quoteVolume")
                t["_gate_oi"] = _g.get("openInterest")
                t["_src"] = src_name
                merged[sym] = t
                SYMBOL_SRC[sym] = src_name

    # 两源都有的币，涨幅差太大说明有一边数据脏，标记出来（不剔除，白名单/交叉校验会兜）
    both = {t["symbol"] for t in gate} & {t["symbol"] for t in okx}
    out = list(merged.values())
    print(f"行情源 多源合并：Gate {len(gate)} + OKX {len(okx)} → 去重后 {len(out)} 个（两源共有 {len(both)}）")
    return out


def fetch_tickers(cfg: dict) -> list[dict]:
    """24h 行情。gate_futures = Gate USDT 永续（默认，只做合约）；binance_futures = 币安永续（需可访问域名）；binance_spot = 币安现货。"""
    src = _market_source(cfg)
    if src == "multi":
        return _fetch_multi_tickers(cfg)
    if src == "okx_swap":
        return _fetch_okx_tickers(cfg)
    if src == "bybit_linear":
        return _fetch_bybit_tickers(cfg)
    if src == "binance_futures":
        data = _get(f"{_binance_fut_base(cfg)}/fapi/v1/ticker/24hr")
        print(f"行情源 币安 USDT 永续：{len(data or [])} 个合约")
        return data or []
    if src == "gate_futures":
        return _fetch_gate_tickers(cfg)
    return _get(f"{cfg['market']['base_url']}/api/v3/ticker/24hr")


def fetch_klines(cfg: dict, symbol: str, interval: str, limit: int) -> list:
    """K 线统一成 Binance 数组格式 [开盘ms, 开, 高, 低, 收, 量]。"""
    src = _market_source(cfg)
    if src == "multi":
        src = SYMBOL_SRC.get(symbol) or "gate_futures"
    if src == "okx_swap":
        return _fetch_okx_klines(cfg, symbol, interval, limit)
    if src == "bybit_linear":
        return _fetch_bybit_klines(cfg, symbol, interval, limit)
    if src == "binance_futures":
        return _get(
            f"{_binance_fut_base(cfg)}/fapi/v1/klines",
            {"symbol": symbol, "interval": interval, "limit": limit},
        )
    if src == "gate_futures":   # 注意：必须用解析后的 src，不能再用 _market_source（multi 模式下会漏到币安现货）
        raw = _safe_get(
            f"{_gate_base(cfg)}/futures/usdt/candlesticks",
            {"contract": _gate_contract(symbol), "interval": interval, "limit": limit},
            quiet=True,
        ) or []
        rows: list[list] = []
        for k in raw:
            try:
                t_ms = int(float(k["t"])) * 1000
                rows.append([
                    t_ms, k["o"], k["h"], k["l"], k["c"], k["v"],
                    t_ms + 59999, k.get("sum") or "0", 0, "0", "0", "0",
                ])
            except (KeyError, TypeError, ValueError):
                continue
        rows.sort(key=lambda r: r[0])
        return rows
    return _get(
        f"{cfg['market']['base_url']}/api/v3/klines",
        {"symbol": symbol, "interval": interval, "limit": limit},
    )


OKX_BASE = "https://www.okx.com"
BYBIT_BASE = "https://api.bybit.com"
BITGET_BASE = "https://api.bitget.com"

_INTERVAL_MAP = {
    "okx_swap": {"5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1D"},
    "bybit_linear": {"5m": "5", "15m": "15", "1h": "60", "4h": "240", "1d": "D"},
    "bitget_usdt": {"5m": "5m", "15m": "15m", "1h": "1H", "4h": "4H", "1d": "1D"},
}


def _std_row(t_ms: int, o, h, l, c, v, quote="0") -> list:
    """统一成币安 12 字段 K 线数组。"""
    return [int(t_ms), o, h, l, c, v, int(t_ms) + 59999, quote or "0", 0, "0", "0", "0"]


def _fetch_gate_tickers(cfg: dict) -> list[dict]:
    raw = _get(f"{_gate_base(cfg)}/futures/usdt/tickers")
    out: list[dict] = []
    for t in raw or []:
        c = str(t.get("contract") or "")
        if not c.endswith("_USDT"):
            continue
        qv = t.get("volume_24h_settle") or t.get("volume_24h_quote") or "0"
        # ticker 自带持仓量：total_size 是「张」，volume_24h_base / volume_24h 就是每张的币数
        # （quanto_multiplier）。乘现价即 OI 的 USDT 名义，和 contract_stats 实测完全一致，
        # 零额外请求，粗筛阶段就能算 Vol/OI。
        oi_usd = 0.0
        try:
            _ts = float(t.get("total_size") or 0)
            _vc = float(t.get("volume_24h") or 0)
            _vb = float(t.get("volume_24h_base") or 0)
            _last = float(t.get("last") or 0)
            if _ts > 0 and _vc > 0 and _last > 0:
                oi_usd = _ts * (_vb / _vc) * _last
        except (TypeError, ValueError):
            oi_usd = 0.0
        out.append({
            "symbol": c[:-5] + "USDT",
            "lastPrice": t.get("last") or "0",
            "priceChangePercent": t.get("change_percentage") or "0",
            "quoteVolume": qv,
            "_gate_qv": qv,
            "_gate_oi": oi_usd,
            "highPrice": t.get("high_24h") or "0",
            "lowPrice": t.get("low_24h") or "0",
            "volume": t.get("volume_24h_base") or "0",
            "openInterest": oi_usd,
        })
    print(f"行情源 Gate USDT 永续：{len(out)} 个合约")
    return out


def _fetch_okx_tickers(cfg: dict) -> list[dict]:
    data = _safe_get(f"{OKX_BASE}/api/v5/market/tickers", {"instType": "SWAP"}, timeout=20) or {}
    out = []
    for t in data.get("data") or []:
        inst = str(t.get("instId") or "")
        if not inst.endswith("-USDT-SWAP"):
            continue
        last = t.get("last")
        open24 = t.get("open24h")
        try:
            chg = (float(last) / float(open24) - 1) * 100 if float(open24) else 0.0
        except (TypeError, ValueError):
            chg = 0.0
        # OKX 的 volCcy24h 是「币」数量，要乘价格才是 USDT 额，否则和 Gate 的成交额差几个数量级
        try:
            qv = float(t.get("volCcy24h") or 0) * float(last or 0)
        except (TypeError, ValueError):
            qv = 0.0
        out.append({
            "symbol": inst.replace("-USDT-SWAP", "") + "USDT",
            "lastPrice": last or "0",
            "priceChangePercent": chg,
            "quoteVolume": qv,
            "highPrice": t.get("high24h") or "0",
            "lowPrice": t.get("low24h") or "0",
            "volume": t.get("volCcy24h") or "0",
        })
    print(f"行情源 OKX USDT 永续：{len(out)} 个合约")
    return out


def _fetch_okx_klines(cfg: dict, symbol: str, interval: str, limit: int) -> list:
    bar = _INTERVAL_MAP["okx_swap"].get(interval, interval)
    data = _safe_get(
        f"{OKX_BASE}/api/v5/market/candles",
        {"instId": symbol[:-4] + "-USDT-SWAP", "bar": bar, "limit": min(limit, 300)},
        timeout=20, quiet=True,
    ) or {}
    rows = []
    for k in data.get("data") or []:
        try:
            rows.append(_std_row(int(k[0]), k[1], k[2], k[3], k[4], k[5], k[7]))
        except (IndexError, TypeError, ValueError):
            continue
    rows.sort(key=lambda r: r[0])
    return rows


def _fetch_bybit_tickers(cfg: dict) -> list[dict]:
    data = _safe_get(f"{BYBIT_BASE}/v5/market/tickers", {"category": "linear"}, timeout=20) or {}
    out = []
    for t in (data.get("result") or {}).get("list") or []:
        sym = str(t.get("symbol") or "")
        if not sym.endswith("USDT"):
            continue
        out.append({
            "symbol": sym,
            "lastPrice": t.get("lastPrice") or "0",
            "priceChangePercent": t.get("price24hPcnt") and float(t["price24hPcnt"]) * 100 or 0.0,
            "quoteVolume": t.get("turnover24h") or "0",
            "highPrice": t.get("highPrice24h") or "0",
            "lowPrice": t.get("lowPrice24h") or "0",
            "volume": t.get("volume24h") or "0",
        })
    print(f"行情源 Bybit USDT 永续：{len(out)} 个合约")
    return out


def _fetch_bybit_klines(cfg: dict, symbol: str, interval: str, limit: int) -> list:
    iv = _INTERVAL_MAP["bybit_linear"].get(interval, interval)
    data = _safe_get(
        f"{BYBIT_BASE}/v5/market/kline",
        {"category": "linear", "symbol": symbol, "interval": iv, "limit": min(limit, 200)},
        timeout=20, quiet=True,
    ) or {}
    rows = []
    for k in (data.get("result") or {}).get("list") or []:
        try:
            rows.append(_std_row(int(k[0]), k[1], k[2], k[3], k[4], k[5], k[6]))
        except (IndexError, TypeError, ValueError):
            continue
    rows.sort(key=lambda r: r[0])
    return rows


def human_amount(value: float) -> str:
    if value >= 1_000_000_000:
        return f"{value / 1_000_000_000:.2f}B"
    if value >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if value >= 1_000:
        return f"{value / 1_000:.2f}K"
    return f"{value:.0f}"


def pct(value: float) -> str:
    return f"+{value:.2f}%" if value >= 0 else f"{value:.2f}%"


# ---------------------------------------------------------------------------
# 市值表（换手率 + 合约地址来源）
# ---------------------------------------------------------------------------
def build_market_map(cfg: dict) -> dict[str, dict]:
    """拉 CoinGecko 市值榜，返回 {SYMBOL: {id, market_cap}}。失败返回空表。"""
    if not cfg["enrich"]["coingecko_enabled"]:
        return {}
    base = cfg["enrich"]["coingecko_base_url"]
    out: dict[str, dict] = {}
    for page in range(1, int(cfg["enrich"]["coingecko_pages"]) + 1):
        data = _safe_get(
            f"{base}/coins/markets",
            {
                "vs_currency": "usd",
                "order": "market_cap_desc",
                "per_page": 250,
                "page": page,
                "sparkline": "false",
            },
            timeout=15,
        )
        if not data:
            break
        for coin in data:
            sym = (coin.get("symbol") or "").upper()
            if not sym or sym in out:
                continue
            out[sym] = {
                "id": coin.get("id"),
                "name": coin.get("name") or "",
                "market_cap": coin.get("market_cap") or 0,
            }
        time.sleep(1.2)  # 免费额度约 30 次/分钟，稳一点
    return out


# ---------------------------------------------------------------------------
# 筛选 + 信号判定
# ---------------------------------------------------------------------------
BINANCE_SPOT_DATA_BASE = "https://data-api.binance.vision"   # 公共数据域，美西 IP 也能访问


def fetch_binance_rank(cfg: dict) -> dict:
    """币安 24h 涨跌幅榜（默认各前 100）。合约域 451 就退到公共现货数据域。

    排名按币安原始涨跌幅排（先排名、再过滤成交额），所以「第 N 名」跟交易所榜单对得上；
    稳定币、大盘基准币、股票代币、低价/超高价币不参与（价格区间外的本来就下不了单）。
    """
    f = cfg["filters"]
    top = int(f.get("rank_movers_top", 100) or 0)
    if top <= 0:
        return {}
    rows = _safe_get("%s/fapi/v1/ticker/24hr" % _binance_fut_base(cfg), quiet=True)
    src = "币安合约"
    if not isinstance(rows, list) or len(rows) < 50:
        rows = _safe_get("%s/api/v3/ticker/24hr" % BINANCE_SPOT_DATA_BASE, quiet=True)
        src = "币安现货"
    if not isinstance(rows, list) or len(rows) < 50:
        print("  [榜单] 币安涨跌幅榜拉取失败，本轮跳过榜单通道")
        return {}
    mk = cfg["market"]
    quote = mk["quote_asset"]
    excl = set(mk.get("exclude_symbols") or [])
    excl_base = set(mk.get("exclude_base") or [])
    min_qv = float(f.get("rank_movers_min_quote_volume", 5_000_000) or 0)
    min_px, max_px = float(f["min_price"]), float(f["max_price"])
    raw = []
    for r in rows:
        sym = str(r.get("symbol") or "").upper()
        if not sym.endswith(quote) or sym in excl:
            continue
        base = sym[: -len(quote)]
        if base in excl_base or _is_stock(base):
            continue
        try:
            chg = float(r.get("priceChangePercent"))
            qv = float(r.get("quoteVolume"))
            px = float(r.get("lastPrice"))
        except (TypeError, ValueError):
            continue
        raw.append({"symbol": sym, "base": base, "chg": chg, "qv": qv, "px": px})
    if len(raw) < 20:
        print("  [榜单] 可用样本只有 %d 个，本轮跳过" % len(raw))
        return {}
    raw.sort(key=lambda x: x["chg"], reverse=True)
    _ok = lambda r: r["qv"] >= min_qv and min_px <= r["px"] <= max_px   # noqa: E731
    # 涨榜只收涨的、跌榜只收跌的；两侧各算各的名次（跌榜第一 = 跌得最狠）。
    # 不能用 dict 原件，否则榜尾太短时同一只币会同时落进两侧、名次互相覆盖。
    up = [dict(r) for r in raw if r["chg"] > 0 and _ok(r)][:top]
    down = [dict(r) for r in raw if r["chg"] < 0 and _ok(r)][:top]
    down.reverse()
    for i, r in enumerate(up, 1):
        r["_rank"] = i
    for i, r in enumerate(down, 1):
        r["_rank"] = i
    if not up or not down:
        print("  [榜单] 过滤后榜单为空（成交额/价格区间），本轮跳过")
        return {}
    print("  [榜单] %s 24h：涨 %+.1f%%（%s，第 %d）｜跌 %+.1f%%（%s，第 %d）"
          % (src, up[0]["chg"], up[0]["symbol"], up[0]["_rank"],
             down[0]["chg"], down[0]["symbol"], down[0]["_rank"]))
    return {"涨幅榜": up, "跌幅榜": down}


def pick_rank_movers(tickers: list, cfg: dict) -> list:
    """从榜单里挑出「本系统能分析、能下单」的币：榜单 ∩ 现有行情宇宙，按名次各取前 N 个。

    只留在现有宇宙里的：K 线/持仓量都按主源拿，币安独有、Gate/OKX 都没有的币，
    拉不到 K 线等于白占名额（真要看，把 market.source 换成 binance_futures）。
    """
    f = cfg["filters"]
    if not f.get("rank_movers_enabled", True):
        return []
    per = int(f.get("rank_movers_per_side", 5) or 0)
    if per <= 0:
        return []
    rank = fetch_binance_rank(cfg)
    if not rank:
        return []
    uni = {str(t.get("symbol") or "").upper(): t for t in (tickers or [])}
    out, miss = [], []
    for side in ("涨幅榜", "跌幅榜"):
        n = 0
        for r in rank.get(side) or []:
            if n >= per:
                break
            if any(o["symbol"] == r["symbol"] for o in out):
                continue
            t = uni.get(r["symbol"])
            if not t:
                miss.append(r["symbol"])
                continue
            c = dict(t)
            c["_rank_side"] = side
            c["_rank_pos"] = int(r.get("_rank") or 0)
            c["_rank_chg"] = float(r.get("chg") or 0.0)
            out.append(c)
            n += 1
    if miss:
        print("  [榜单] %d 个币不在 Gate/OKX 宇宙，跳过：%s" % (len(miss), "、".join(miss[:6])))
    if out:
        print("  [榜单] 纳入监控：" + "、".join(
            "%s(%s%d)" % (o["symbol"], o["_rank_side"], o["_rank_pos"]) for o in out))
    return out


def passes_coarse_filter(t: dict, cfg: dict) -> bool:
    quote = cfg["market"]["quote_asset"]
    sym = t["symbol"]
    if not sym.endswith(quote):
        return False
    if sym in cfg["market"]["exclude_symbols"]:
        return False
    base = sym[: -len(quote)]
    if base in cfg["market"]["exclude_base"]:
        return False

    try:
        price = float(t["lastPrice"])
        vol = float(t["quoteVolume"])
        change_24h = float(t["priceChangePercent"])
    except (KeyError, ValueError, TypeError):
        return False

    f = cfg["filters"]
    if vol < f["min_quote_volume_24h"]:
        return False
    if change_24h < f["min_24h_change_pct"] or change_24h > f["max_24h_change_pct"]:
        return False
    if price < f["min_price"] or price > f["max_price"]:
        return False
    return True


# ---------------------------------------------------------------------------
# 运行日志：每轮扫描写一行 JSON，用于实战测试复盘（--stats 汇总）
# ---------------------------------------------------------------------------
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
RUN_LOG_PATH = os.path.join(DATA_DIR, "runs.jsonl")
RUN_STATS: dict = {"skip": True}

# ---------------------------------------------------------------------------
# 币安 USDⓈ-M 实盘通道（2026-12-14 预备）
# 主人指令：模拟盘 1000u 做到 100000u 时提醒他给 API Key，接上实盘后下单不再逐笔确认。
# 现在只做准备：自检 / 签名 / 下单函数都在，但默认关着，要两道闸同时开才可能真发单。
# Key 只从环境变量（Actions secrets）或 config 读，永不进仓库。
# ---------------------------------------------------------------------------
BINANCE_FUT_PROD = "https://fapi.binance.com"
BINANCE_FUT_TEST = "https://testnet.binancefuture.com"
LIVE_ARM_PATH = os.path.join(DATA_DIR, "LIVE_ARMED")

# ---------------------------------------------------------------------------
# 预测准确率闭环（2026-12-14 主人：每个周期的方向准确率都要能被证据检验、参数要迭代）
#   1) 每轮把 10 个周期的预测落盘 data/fc_pending.json（每个 币+周期 只留一条未结算的）
#   2) 到期用真实 K 线回检方向 → data/fc_audit.json（每周期命中率 + 每因子在对错两侧的贡献）
#   3) 样本够（默认 24）就按因子边缘调该周期权重 → data/fc_tuned.json（72h 冷却，删即回滚）
# ---------------------------------------------------------------------------
FC_PENDING_PATH = os.path.join(DATA_DIR, "fc_pending.json")
FC_AUDIT_PATH = os.path.join(DATA_DIR, "fc_audit.json")
FC_TUNED_PATH = os.path.join(DATA_DIR, "fc_tuned.json")
FC_TFS = ["15m", "1h", "4h", "1d", "3d", "1w", "1M", "3M", "6M", "1Y"]
FC_HORIZON_D = {"15m": 0.0104, "1h": 0.0417, "4h": 0.1667, "1d": 1.0, "3d": 3.0,
                "1w": 7.0, "1M": 30.0, "3M": 90.0, "6M": 180.0, "1Y": 365.0}
# 月以上的预测也得能在有生之年被检验一次：到期窗口最长压到 30 天，标 cap=true 单独看
FC_MAX_WAIT_D = 30.0
# 死区：到期涨跌小于这个幅度算「没走出方向」，判「震荡」的算对，判方向的算错
FC_DEADBAND = {"15m": 0.4, "1h": 0.8, "4h": 1.5, "1d": 2.5, "3d": 4.0,
               "1w": 6.0, "1M": 10.0, "3M": 12.0, "6M": 15.0, "1Y": 20.0}
_FC_TUNED_LOADED = False


def _binance_keys(cfg: dict):
    f = cfg.get("filters") or {}
    k = (os.environ.get("BINANCE_API_KEY") or str(f.get("binance_api_key") or "")).strip()
    s = (os.environ.get("BINANCE_API_SECRET") or str(f.get("binance_api_secret") or "")).strip()
    return k, s


def binance_signed(cfg: dict, method: str, path: str, params=None, timeout: int = 15):
    """币安合约签名请求（HMAC SHA256）。只读接口也走这条。"""
    key, sec = _binance_keys(cfg)
    if not key or not sec:
        raise RuntimeError("未配置 BINANCE_API_KEY / BINANCE_API_SECRET")
    f = cfg.get("filters") or {}
    base = BINANCE_FUT_TEST if f.get("live_testnet") else BINANCE_FUT_PROD
    p = {k2: v for k2, v in (params or {}).items() if v is not None}
    p["timestamp"] = int(time.time() * 1000)
    p["recvWindow"] = 5000
    qs = "&".join("%s=%s" % (k2, p[k2]) for k2 in sorted(p))
    sig = hmac.new(sec.encode("utf-8"), qs.encode("utf-8"), hashlib.sha256).hexdigest()
    url = "%s%s?%s&signature=%s" % (base, path, qs, sig)
    r = requests.request(method, url, headers={"X-MBX-APIKEY": key}, timeout=timeout)
    if r.status_code >= 400:
        raise RuntimeError("HTTP %s %s" % (r.status_code, r.text[:200]))
    return r.json()


def live_check(cfg: dict) -> int:
    """实盘自检（只读）：余额 / 能否下单 / 有没有误开提币。"""
    key, sec = _binance_keys(cfg)
    if not key or not sec:
        print("  [实盘] 未配置 BINANCE_API_KEY / BINANCE_API_SECRET —— 模拟盘阶段正常，先放着")
        return 0
    f = cfg.get("filters") or {}
    print("  [实盘] 目标：%s" % ("测试网" if f.get("live_testnet") else "生产"))
    try:
        acct = binance_signed(cfg, "GET", "/fapi/v2/account")
        bal = binance_signed(cfg, "GET", "/fapi/v2/balance")
    except Exception as e:   # noqa: BLE001
        print("  [实盘] 自检失败：%s" % e)
        return 1
    usdt = 0.0
    for b in bal or []:
        if b.get("asset") == "USDT":
            usdt = float(b.get("balance") or 0)
    print("  [实盘] 连接正常：USDT %.2f｜总权益 %.2f｜可下单 %s｜多资产模式 %s"
          % (usdt, float(acct.get("totalWalletBalance") or 0),
             acct.get("canTrade"), acct.get("multiAssetsMargin")))
    if acct.get("canWithdraw"):
        print("  [实盘] 警告：这个 Key 开了提币权限，去币安关掉（只要合约交易 + 读）")
    pos = [p for p in (acct.get("positions") or []) if float(p.get("positionAmt") or 0) != 0]
    if pos:
        print("  [实盘] 当前持仓 %d 个：%s" % (len(pos), "、".join(
            "%s %s (%sx)" % (p.get("symbol"), p.get("positionAmt"), p.get("leverage")) for p in pos)))
    else:
        print("  [实盘] 当前无持仓")
    print("  [实盘] 保险栓 LIVE_ARMED：%s" % ("已就位" if os.path.exists(LIVE_ARM_PATH) else "未放置（不会真发单）"))
    return 0


def _live_mode(cfg: dict) -> bool:
    """是否处于真发单状态：live_enabled + LIVE_ARMED 两道闸同时成立。
    只读用途（决定风控档位开不开），不改变下单判断本身。"""
    f = cfg.get("filters") or {}
    return bool(f.get("live_enabled")) and os.path.exists(LIVE_ARM_PATH)


def _eff_sim(cfg: dict, key: str, default=None):
    """风控档位的「模拟盘覆盖值」：模拟盘读 <key>_sim，实盘一律读 <key>。

    2026-12-15 主人：模拟盘要跑大量样本冲到 100000u，日单量/单轮/回撤三档都要放开；
    实盘原样保留（真金白银时这些闸必须关着）。判据只看 _live_mode 两道闸，不看配置改名。
    """
    f = cfg.get("filters") or {}
    if not _live_mode(cfg):
        v = f.get(f"{key}_sim")
        if v is not None:
            return v
    return f.get(key, default)


def live_place(cfg: dict, symbol: str, side: str, qty: float, price=None,
               order_type: str = "MARKET", reduce_only: bool = False, leverage=None):
    """真实下单。两道闸：filters.live_enabled=true + data/LIVE_ARMED 存在。
    主人 2026-12-14：接上实盘后下单不再逐笔确认，由我直接下；闸门只防「改配置误开」。"""
    f = cfg.get("filters") or {}
    if not f.get("live_enabled"):
        print("  [实盘] live_enabled=false，拒绝下单（模拟盘阶段走账本）")
        return None
    if not os.path.exists(LIVE_ARM_PATH):
        print("  [实盘] 缺少保险栓 data/LIVE_ARMED，拒绝下单")
        return None
    sym = str(symbol).upper()
    sd = "BUY" if str(side) in ("做多", "long", "LONG", "BUY") else "SELL"
    if leverage:
        try:
            binance_signed(cfg, "POST", "/fapi/v1/leverage",
                           {"symbol": sym, "leverage": int(leverage)})
        except Exception as e:   # noqa: BLE001
            print("  [实盘] 设杠杆失败：%s" % e)
    params = {"symbol": sym, "side": sd, "type": order_type, "quantity": qty}
    if order_type == "LIMIT" and price:
        params["price"] = price
        params["timeInForce"] = "GTC"
    if reduce_only:
        params["reduceOnly"] = "true"
    try:
        r = binance_signed(cfg, "POST", "/fapi/v1/order", params)
        print("  [实盘] 下单成功 %s %s %s qty=%s → orderId %s"
              % (sym, sd, order_type, qty, r.get("orderId")))
        return r
    except Exception as e:   # noqa: BLE001
        print("  [实盘] 下单失败 %s：%s" % (sym, e))
        return None


def _write_run_log() -> None:
    """进程退出时落一行运行记录（含漏斗各级数量与达标明细）。"""
    if not _RUNLOG_ON:
        # 只 import 不跑（单元脚本、--close、--stats）不该在 runs.jsonl 里留空轮
        return
    st = RUN_STATS
    # 空轮也要落一行：以前 skip 直接 return，复盘只能看到「有候选的轮次」，
    # 于是「没跑到」和「跑到了但没信号」分不清，空窗全被算到 GitHub cron 头上。
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        rec = {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "coarse": st.get("coarse", 0),
            "triggered": st.get("triggered", 0),
            "analysed": st.get("analysed", 0),
            "min_wr": st.get("min_wr", 0),
            "gated": st.get("gated", 0),
            "pushed": st.get("pushed", 0),
            "empty": bool(st.get("skip")),
            "cands": st.get("cands", []),
            "push": st.get("push", []),
            # 四档周期分布（4h/1d/1w/1M 各命中几个）+ 共振命中数，用来判断档位是否失衡
            "cycles": st.get("cycles", []),
            "predict_reports": st.get("predict_reports", 0),
        }
        # 每条候选都带上「被哪条规则拦下」：复盘只能看到「44 个高分单判观望」，
        # 却不知道是庄家派发、长短期冲突还是杠杆为 0 —— 那调参就是瞎调。
        _all = st.get("_all") or []
        if _all:
            rec["cands"] = [
                {"sym": h.get("symbol"), "dir": h.get("st_dir"), "wr": h.get("winrate"),
                 "dir_raw": h.get("st_dir_raw"),
                 "rk": h.get("rank_side") or "", "block": h.get("_block") or ""}
                for h in _all
            ]
        with open(RUN_LOG_PATH, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
        # 「没做的单」也留痕：不然空跑轮只剩 analysed=8 / cands=[]，看不出是谁拦的
        try:
            _block_log_from_stats(rec.get("cands") or [])
        except Exception:  # noqa: BLE001
            pass
        # 只留最近 2000 轮，避免仓库被日志撑大
        with open(RUN_LOG_PATH, encoding="utf-8") as fh:
            lines = fh.readlines()
        if len(lines) > 3000:
            with open(RUN_LOG_PATH, "w", encoding="utf-8") as fh:
                fh.writelines(lines[-2000:])
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 写运行日志失败：{err}")


atexit.register(_write_run_log)


def _median(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    mid = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[mid]
    return (ordered[mid - 1] + ordered[mid]) / 2


def _avg(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def show_stats(hours: int = 24) -> int:
    """汇总最近 N 小时的运行记录：轮次/触发率/达标率/推送/候选胜率分布。"""
    if not os.path.exists(RUN_LOG_PATH):
        print(f"还没有运行日志：{RUN_LOG_PATH}")
        return 1

    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(hours=hours)
    rows = []
    with open(RUN_LOG_PATH, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
                ts = datetime.strptime(rec["ts"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
            except Exception:  # noqa: BLE001
                continue
            if ts >= cutoff:
                rec["_ts"] = ts
                rows.append(rec)

    if not rows:
        print(f"最近 {hours} 小时没有运行记录（可能是 cron 被节流或任务失败）")
        return 0

    rows.sort(key=lambda r: r["_ts"])
    n = len(rows)
    span_min = (rows[-1]["_ts"] - rows[0]["_ts"]).total_seconds() / 60
    gaps = [(rows[i]["_ts"] - rows[i - 1]["_ts"]).total_seconds() / 60 for i in range(1, n)]

    coarse = sum(r.get("coarse", 0) for r in rows)
    trig = sum(r.get("triggered", 0) for r in rows)
    anal = sum(r.get("analysed", 0) for r in rows)
    gated = sum(r.get("gated", 0) for r in rows)
    pushed = sum(r.get("pushed", 0) for r in rows)

    cands = []
    for r in rows:
        for c in r.get("cands") or []:
            if isinstance(c, dict) and isinstance(c.get("wr"), (int, float)):
                cands.append(c)
    wrs = [float(c["wr"]) for c in cands]
    per_round_max = []
    for r in rows:
        w = [float(c["wr"]) for c in (r.get("cands") or []) if isinstance(c, dict) and isinstance(c.get("wr"), (int, float))]
        if w:
            per_round_max.append(max(w))

    print(f"===== 最近 {hours} 小时运行汇总 =====")
    print(f"轮次：{n} 轮，跨度 {span_min:.0f} 分钟")
    if gaps:
        print(f"间隔：中位 {_median(gaps):.1f} 分钟 / 平均 {_avg(gaps):.1f} 分钟 / 最长 {max(gaps):.0f} 分钟")
        if _median(gaps) > 15:
            print("  ⚠ 中位间隔远超 5 分钟 → GitHub Actions cron 被节流，需外部定时器调 workflow_dispatch")
    print(f"粗筛池：{coarse} 次（均 {coarse / n:.0f}/轮）")
    print(f"5m 触发：{trig} 次（{trig / n:.2f}/轮，触发率 {trig / coarse * 100 if coarse else 0:.1f}%）")
    print(f"分析成立：{anal} 个（成立/触发 {anal / trig * 100 if trig else 0:.0f}%）")
    print(f"胜率达标：{gated} 个（达标/成立 {gated / anal * 100 if anal else 0:.0f}%）")
    print(f"实际推送：{pushed} 条（{pushed / max(1, hours) * 24:.1f} 条/天折算）")

    mins = sorted({r.get("min_wr", 0) for r in rows})
    print(f"门槛取值：{', '.join(str(m) for m in mins)}")

    if wrs:
        print("\n候选胜率："
              f"n={len(wrs)} 最高 {max(wrs):.0f} / 中位 {_median(wrs):.0f} / 均值 {_avg(wrs):.1f} / 最低 {min(wrs):.0f}")
        if per_round_max:
            print(f"每轮最高分中位：{_median(per_round_max):.0f}")
        buckets = [("<50", 0, 50), ("50-57", 50, 57), ("57-62", 57, 62), ("62-67", 62, 67), ("67-75", 67, 75), (">=75", 75, 999)]
        dist = " ".join(f"{name}:{sum(1 for w in wrs if lo <= w < hi)}" for name, lo, hi in buckets)
        print(f"分布：{dist}")
        dirs = {}
        for c in cands:
            dirs[c.get("dir", "?")] = dirs.get(c.get("dir", "?"), 0) + 1
        print("方向：" + " / ".join(f"{k} {v}" for k, v in sorted(dirs.items(), key=lambda x: -x[1])))

    pushes = [p for r in rows for p in (r.get("push") or [])]
    if pushes:
        print("\n推送明细：")
        for r in rows:
            for p in r.get("push") or []:
                if isinstance(p, dict):
                    print(f"  {r['_ts'].strftime('%m-%d %H:%M')}  {p.get('sym')}  {p.get('dir')}  {p.get('wr')}%")
    else:
        print("\n推送明细：无")

    # 结论提示
    print("\n----- 判读 -----")
    if coarse and trig / coarse < 0.03:
        print("触发率 <3%：瓶颈在 5m 触发层，可下调 surge_15m_sigma（3.0→2.5）或 surge_15m_vol_mult（1.8→1.6）")
    if per_round_max and _median(per_round_max) < rows[-1].get("min_wr", 62):
        print("每轮最高分中位低于门槛：候选质量不够，降门槛只会放进弱单，优先放宽触发层扩样本")
    if pushed == 0:
        print("窗口内 0 推送：确认门槛、冷却期（cooldown）与深夜 +5 是否叠加过严")
    return 0


def analyse_symbol(t: dict, k15: list, k1h: list, cfg: dict, mcap: float | None,
                    force: bool = False) -> dict | None:
    """妖币专用多周期判定：15m 捕捉异动/起爆 + 1h 判断趋势与右侧突破。5m/4h 已废弃。

    注：返回字段里 change_5m / vol_ratio_5m / atr5m / ma20_5m 是历史命名，实际口径全部是 15m，
    保留旧键名是为了不动下游几十处引用；对外文案一律写 15m。
    """
    if not k15 or len(k15) < 30:
        return None

    f = cfg["filters"]
    sym = t["symbol"]
    last_price = float(t["lastPrice"])
    quote_volume = float(t["quoteVolume"])

    # 流动性陷阱：24h 成交额过低直接忽略
    if quote_volume < f["min_quote_volume_24h"]:
        return None

    closed = k15[:-1]
    if len(closed) < 25:
        return None

    prev_close = float(closed[-2][4])
    if prev_close <= 0:
        return None
    change_15m = (last_price / prev_close - 1) * 100

    vol_avg = _avg([float(k[5]) for k in closed[-21:-1]])
    vol_ratio = (float(closed[-1][5]) / vol_avg) if vol_avg > 0 else 0.0
    turnover = (quote_volume / mcap * 100) if mcap else None

    # ---------- 15m 当根结构（影线 / 收盘位置 / 振幅 / ATR / MA20）----------
    cur = closed[-1]
    o15, c15, v15 = float(cur[1]), float(cur[4]), float(cur[5])
    hi15, lo15 = float(cur[2]), float(cur[3])
    change_5m = ((c15 / o15 - 1) * 100) if o15 > 0 else 0.0
    vol_ratio_5m = vol_ratio
    sig_age_min = 0

    lookback = int(f["surge_15m_lookback"])
    # cron 被节流时异动可能出现在几根之前，按回看窗口选最强那根（15m 周期下 4 根 = 1 小时）
    _off, _sc, _sr, _need = _pick_sig_bar(closed, f)
    if _off > 1:
        cur = closed[-_off]
        o15, c15, v15 = float(cur[1]), float(cur[4]), float(cur[5])
        hi15, lo15 = float(cur[2]), float(cur[3])
        change_5m = ((c15 / o15 - 1) * 100) if o15 > 0 else 0.0
        base_v = _avg([float(k[5]) for k in closed[-(_off + lookback):-_off]])
        vol_ratio_5m = (v15 / base_v) if base_v > 0 else 0.0
        # 回看补抓的信号可能已经过去一小时以上：现价偏离信号根收盘太多就算过期，不追
        if _off > 2 and c15 > 0:
            dev_pct = abs(last_price / c15 - 1) * 100
            stale_max = float(f.get("stale_max_dev_pct", 1.2))
            if dev_pct > stale_max:
                print(f"  [skip] {sym} 异动在第 {_off} 根之前（{_off * 15} 分钟前），"
                      f"现价已偏离 {dev_pct:.2f}% > {stale_max}%，视为过期不追")
                return None
        sig_age_min = _off * 15

    upper_shadow = 0.0
    lower_shadow = 0.0
    close_pos = 0.5
    range_pct = 0.0
    rng = hi15 - lo15
    if rng > 0:
        close_pos = (c15 - lo15) / rng
        upper_shadow = (hi15 - max(o15, c15)) / rng
        lower_shadow = (min(o15, c15) - lo15) / rng
        range_pct = rng / lo15 * 100 if lo15 > 0 else 0.0

    trs = [float(k[2]) - float(k[3]) for k in closed[-14:]]
    atr5m = _avg(trs)
    closes15 = [float(k[4]) for k in closed[-20:]]
    ma20_5m = _avg(closes15) if closes15 else 0.0
    above_ma20_5m = c15 > ma20_5m if ma20_5m else False

    # ---------- 1h 右侧突破：收盘破 20 根高点 + 放量 ----------
    breakout_1h = False
    breakdown_1h = False
    vol_ratio_1h = 0.0
    hi20_1h = 0.0
    lo20_1h = 0.0
    lookback1 = int(f["breakout_1h_lookback"])
    if k1h and len(k1h) >= lookback1 + 2:
        closed1 = k1h[:-1]
        cur1 = closed1[-1]
        prev1 = closed1[-(lookback1 + 1):-1]
        hi20_1h = max(float(k[2]) for k in prev1)
        lo20_1h = min(float(k[3]) for k in prev1)
        base1 = _avg([float(k[5]) for k in prev1])
        vol_ratio_1h = (float(cur1[5]) / base1) if base1 > 0 else 0.0
        breakout_1h = float(cur1[4]) > hi20_1h and vol_ratio_1h >= f["breakout_1h_vol_mult"]
        breakdown_1h = float(cur1[4]) < lo20_1h and vol_ratio_1h >= f["breakout_1h_vol_mult"]

    types: list[str] = []
    if change_15m >= f["min_15m_change_pct"]:
        types.append("底部放量" if vol_ratio >= 1.5 else "急涨（未放量）")
    if f["shrink_drop_min_pct"] <= change_15m <= f["shrink_drop_max_pct"] and vol_ratio <= f["shrink_volume_ratio"]:
        types.append("缩量假跌")
    if (
        turnover is not None
        and turnover >= f["turnover_pct"]
        and abs(change_15m) >= f.get("turnover_min_abs_change_pct", 1.0)
    ):
        types.append("换手率激增")
    need_15m = _adaptive_pct(closed, f)
    if vol_ratio_5m >= f["surge_15m_vol_mult"] and abs(change_5m) >= need_15m:
        types.append("短线异动（15m放量）" if change_5m >= 0 else "短线砸盘（15m放量）")

    # 连续 N 根 15m 累计放量同向推进（慢速行情的主触发）
    vol_ratio_5m_cum = 0.0
    cum_chg = 0.0
    cn = int(f.get("surge_15m_cum_bars", 3))
    if len(closed) >= cn + 3:
        _seg = closed[-cn:]
        _base_cum = _avg([float(k[5]) for k in closed[-(lookback + 1):-1]]) * cn
        try:
            _cum_v = sum(float(x[5]) for x in _seg)
            _so, _sc2 = float(_seg[0][1]), float(_seg[-1][4])
        except (TypeError, ValueError, IndexError):
            _cum_v, _so, _sc2 = 0.0, 0.0, 0.0
        if _base_cum > 0 and _so > 0:
            vol_ratio_5m_cum = _cum_v / _base_cum
            cum_chg = (_sc2 / _so - 1) * 100
            if (
                vol_ratio_5m_cum >= f.get("surge_15m_cum_vol_mult", 1.6)
                and abs(cum_chg) >= need_15m * f.get("surge_15m_cum_pct_mult", 1.5)
            ):
                types.append(f"连续放量{'拉升' if cum_chg > 0 else '下跌'}（15m×{cn}）")
    if change_15m <= -f["min_15m_change_pct"] and vol_ratio >= 1.5:
        types.append("放量下跌")
    if breakout_1h:
        types.append("右侧突破（1h）")
    if breakdown_1h:
        types.append("右侧破位（1h）")

    # ---------- 画门 / 假放量识别（涨了但现货量没跟上）----------
    traps: list[str] = []
    fake = f["fake_volume_ratio"]
    if change_5m >= f["surge_15m_pct"] and vol_ratio_5m < fake:
        traps.append(f"15m 涨 {change_5m:.1f}% 但现货量仅 {vol_ratio_5m:.1f} 倍，疑似画门")
    if change_15m >= f["min_15m_change_pct"] and vol_ratio < fake:
        traps.append(f"15m 涨 {change_15m:.1f}% 但量比 {vol_ratio:.1f}，量价背离")
    # 插针：长上影 + 收盘回落到区间下半部（庄家拉高派发）
    if change_5m >= f["surge_15m_pct"] and upper_shadow >= 0.5 and close_pos <= 0.5:
        traps.append(f"长上影线，上影占 {upper_shadow*100:.0f}%、收盘只在区间 {close_pos*100:.0f}% 位置，疑似插针出货")
    # 巨振插针：单根振幅过大且收在低位
    if range_pct >= f.get("pin_range_pct", 8.0) and close_pos <= 0.4:
        traps.append(f"15m 振幅 {range_pct:.1f}% 却收在区间 {close_pos*100:.0f}% 位置，插针风险")
    # 下跌中继：放量但价格在 15m 20 均线下方 → 反抽诱多，不是右侧
    if vol_ratio_5m >= f["surge_15m_vol_mult"] and change_5m >= f["surge_15m_pct"] and not above_ma20_5m:
        traps.append("放量但价格仍在 15m 20 均线下方，属下跌反抽")
    # 做空侧的对称陷阱：长下影 + 收盘回到区间上半部（空头被砸出后拉回，别追空）
    if change_5m <= -f["surge_15m_pct"] and lower_shadow >= 0.5 and close_pos >= 0.5:
        traps.append(f"长下影线，下影占 {lower_shadow*100:.0f}%、收盘回到区间 {close_pos*100:.0f}% 位置，砸盘被买回")
    # 均线上方放量砸盘 → 多头趋势中的洗盘，不追空
    if vol_ratio_5m >= f["surge_15m_vol_mult"] and change_5m <= -f["surge_15m_pct"] and above_ma20_5m:
        traps.append("放量砸盘但价格仍在 15m 20 均线上方，属多头洗盘")

    if not types:
        # 妖币通道进来的标的本来就在潜伏期，没有 15m 异动是常态，不能因此判死
        if not force:
            return None
        types.append("榜单通道：24h 榜单前列，15m 暂无新异动" if t.get("_rank_side")
                     else "妖币通道：15m 无异动，持仓结构异常")

    # 隔夜跳空：1h K 线相邻两根的最大缺口，股票代币的主要风险源（也是主要机会）
    gap_pct = 0.0
    try:
        for _i in range(max(1, len(k1h) - 24), len(k1h)):
            _po = float(k1h[_i][1])
            _pc = float(k1h[_i - 1][4])
            if _pc > 0:
                _g = (_po / _pc - 1) * 100
                if abs(_g) > abs(gap_pct):
                    gap_pct = _g
    except (IndexError, TypeError, ValueError):
        gap_pct = 0.0

    # 1h 涨跌：最近一根已收盘 1h K 线的实体涨跌，股票代币判方向主要看这个
    change_1h = 0.0
    try:
        _c1 = k1h[-2] if len(k1h) >= 2 else None
        if _c1:
            _o1, _cl1 = float(_c1[1]), float(_c1[4])
            if _o1 > 0:
                change_1h = (_cl1 / _o1 - 1) * 100
    except (IndexError, TypeError, ValueError):
        change_1h = 0.0

    # 24h 振幅：股票代币正常只有 3-6%，超过 10% 说明当天有事件驱动
    amplitude = 0.0
    try:
        _w = k1h[-24:]
        _h = max(float(b[2]) for b in _w)
        _l = min(float(b[3]) for b in _w)
        if _l > 0:
            amplitude = (_h - _l) / _l * 100
    except (IndexError, TypeError, ValueError):
        amplitude = 0.0

    recent = closed[-8:]
    hi_2h = max(float(k[2]) for k in recent)
    lo_2h = min(float(k[3]) for k in recent)

    return {
        "symbol": sym,
        "base": sym[: -len(cfg["market"]["quote_asset"])],
        "price": last_price,
        "change_15m": change_15m,
        "change_5m": change_5m,
        "change_24h": float(t["priceChangePercent"]),
        "quote_volume_24h": quote_volume,
        "gate_qv": t.get("_gate_qv"),
        "gate_oi": t.get("_gate_oi"),
        "vol_ratio": vol_ratio,
        "vol_ratio_5m": vol_ratio_5m,
        "vol_ratio_5m_cum": vol_ratio_5m_cum,
        "cum_chg_5m": cum_chg,
        "vol_ratio_1h": vol_ratio_1h,
        "breakout_1h": breakout_1h,
        "hi20_1h": hi20_1h,
        "turnover": turnover,
        "mcap": mcap,
        "types": types,
        "traps": traps,
        "candle_time": int(closed[-1][0]),
        "sig_age_min": sig_age_min,
        "hi_24h": float(t["highPrice"]),
        "lo_24h": float(t["lowPrice"]),
        "hi_2h": hi_2h,
        "lo_2h": lo_2h,
        "upper_shadow": upper_shadow,
        "lower_shadow": lower_shadow,
        "breakdown_1h": breakdown_1h,
        "lo20_1h": lo20_1h,
        "close_pos": close_pos,
        "range_pct": range_pct,
        "atr5m": atr5m,
        "above_ma20_5m": above_ma20_5m,
        "gap_pct": gap_pct,
        "change_1h": round(change_1h, 3),
        "amplitude": round(amplitude, 2),
        "ma20_5m": ma20_5m,
        "_k15": k15,
        "_k1h": k1h,
    }


def fetch_btc_context(cfg: dict) -> dict:
    """BTC 1h 环境：山寨币实战里大盘急跌时，所有山寨放量突破大概率是假的。"""
    if not cfg["filters"].get("btc_filter_enabled", True):
        return {"ok": False}
    sym = "BTC" + cfg["market"]["quote_asset"]
    try:
        k = fetch_klines(cfg, sym, "1h", 30)
    except Exception:  # noqa: BLE001
        return {"ok": False}
    if not k or len(k) < 22:
        return {"ok": False}
    closed = k[:-1]
    closes = [float(x[4]) for x in closed]
    ma20 = _avg(closes[-20:])
    last = closes[-1]
    chg_1h = (last / closes[-2] - 1) * 100 if closes[-2] > 0 else 0.0
    chg_4h = (last / closes[-5] - 1) * 100 if len(closes) >= 5 and closes[-5] > 0 else 0.0
    above = last >= ma20
    risk_off = chg_1h <= cfg["filters"].get("btc_drop_1h_pct", -1.5) or (not above and chg_1h <= -0.8)
    return {
        "ok": True,
        "price": last,
        "chg_1h": chg_1h,
        "chg_4h": chg_4h,
        "above_ma20": above,
        "risk_off": risk_off,
        "bias": "急跌·关闭做多" if risk_off else ("偏多" if above else "震荡偏弱"),
    }


def _pick_sig_bar(closed: list, f: dict) -> tuple[int, float, float, float]:
    """在最近 trigger_scan_bars 根 5m 里挑最符合异动条件的一根。

    GitHub Actions 的 cron 会被节流（实测常常 30-60 分钟才跑一次），
    只看最后一根会漏掉两次运行之间的异动，所以回看几根。
    返回 (偏移量, 涨跌幅, 量比, 自适应门槛)；偏移量 1 = 最后一根；无命中返回 (1, 0, 0, 0)。
    """
    n_scan = max(1, int(f.get("trigger_scan_bars", 3)))
    lookback = int(f["surge_15m_lookback"])
    best = None
    for off in range(1, n_scan + 1):
        if len(closed) < off + lookback + 2:
            break
        bar = closed[-off]
        base = _avg([float(k[5]) for k in closed[-(off + lookback):-off]])
        try:
            o, c, v = float(bar[1]), float(bar[4]), float(bar[5])
        except (TypeError, ValueError, IndexError):
            continue
        if base <= 0 or o <= 0:
            continue
        chg = (c / o - 1) * 100
        ratio = v / base
        need = _adaptive_pct(closed[: len(closed) - off + 1], f)
        if ratio >= f["surge_15m_vol_mult"] and abs(chg) >= need:
            score = abs(chg) * min(ratio, 10)
            if best is None or score > best[0]:
                best = (score, off, chg, ratio, need)
    if best:
        return best[1], best[2], best[3], best[4]
    return 1, 0.0, 0.0, _adaptive_pct(closed, f)


def _tf_kline_stats(klines: list, bars: int) -> dict | None:
    """某周期最近 N 根 K 线的累计涨跌、量比、阳线根数（用于多周期庄家行为判定）。"""
    closed = klines[:-1] if klines else []
    if len(closed) < bars + 2:
        return None
    seg = closed[-bars:]
    try:
        o = float(seg[0][1])
        c = float(seg[-1][4])
        seg_v = sum(float(x[5]) for x in seg)
        base_v = _avg([float(x[5]) for x in closed[-(bars + 20):-bars]])
    except (TypeError, ValueError, IndexError):
        return None
    if o <= 0 or base_v <= 0:
        return None
    ups = sum(1 for x in seg if float(x[4]) >= float(x[1]))
    return {
        "bars": bars,
        "chg": (c / o - 1) * 100,
        "vol": (seg_v / bars) / base_v,
        "ups": ups,
        "downs": bars - ups,
        "close": c,
    }


def _tf_verdict(st: dict) -> str:
    """量价配合定性：放量拉升 / 缩量反弹 / 放量砸盘 / 缩量回调 / 横盘。"""
    chg, vol = st["chg"], st["vol"]
    if abs(chg) < 0.2 and vol < 1.3:
        return "横盘"
    if chg >= 0.2:
        return "放量拉升" if vol >= 1.3 else ("缩量反弹" if vol < 0.8 else "温和上行")
    if chg <= -0.2:
        return "放量砸盘" if vol >= 1.3 else ("缩量回调" if vol < 0.8 else "温和下行")
    return "横盘"


def _oi_delta(now: dict, prev: dict) -> dict:
    """两个时点之间的 OI 与大户双多空比变化。"""
    def g(row, key):
        try:
            val = row.get(key)
            return float(val) if val not in (None, "") else None
        except (TypeError, ValueError):
            return None

    oi_n, oi_p = g(now, "open_interest"), g(prev, "open_interest")
    acct_n, acct_p = g(now, "top_lsr_account"), g(prev, "top_lsr_account")
    size_n, size_p = g(now, "top_lsr_size"), g(prev, "top_lsr_size")
    return {
        "oi": (oi_n / oi_p - 1) * 100 if oi_n and oi_p else None,
        "acct": acct_n,
        "acct_d": (acct_n - acct_p) if acct_n is not None and acct_p is not None else None,
        "size": size_n,
        "size_d": (size_n - size_p) if size_n is not None and size_p is not None else None,
    }


def _oi_multi_tf(rows15m: list, rows1d: list, bars: dict) -> dict:
    """把 15m / 1d 两条合约统计序列切成 15m-N根 / 1h-N根 / 1d-N根 三个维度。

    妖币逻辑废弃 5m/4h，只看 15m（起爆）和 1h（趋势/OI 背离）。
    """
    out: dict = {}
    spans = (
        ("m15", rows15m, bars["m15"]),
        ("h1", rows15m, bars["h1"] * 4),     # N 根 1h = 4N 根 15m
        ("d1", rows1d, bars["d1"]),
    )
    for key, rows, back in spans:
        if not rows or len(rows) <= back:
            continue
        out[key] = _oi_delta(rows[-1], rows[-1 - back])
    return out


def _smart_money(hit: dict, cfg: dict) -> None:
    """多周期庄家行为：15m（起爆动作）/ 1h（趋势与背离）/ 1d（大方向）+ 大户账户比/持仓比变化。

    妖币逻辑废弃 5m/4h，所以这里只剩 15m / 1h / 1d 三个维度。

    产出 hit["tf"] / hit["smart"] / hit["smart_short"]，下游靠它判长线阶段、方向偏向和卡片摘要。
    注意：这里只负责「多周期行为」，庄家意图打分在 _smart_intent——两个函数曾经同名，
    后者把前者整个盖掉，导致 bias 永远是 0、阶段和卡片庄家行全部失效（2026-12-11 修）。
    """
    f = cfg["filters"]
    bars = {
        "m15": int(f.get("tf_bars_15m", 3)),
        "h1": int(f.get("tf_bars_1h", 3)),
        "d1": int(f.get("tf_bars_1d", 7)),
    }
    tf: dict = {}
    for key, kl in (("m15", hit.get("_k15")), ("h1", hit.get("_k1h"))):
        if not kl:
            continue
        st = _tf_kline_stats(kl, bars[key])
        if st:
            st["verdict"] = _tf_verdict(st)
            tf[key] = st
    try:
        k1d = fetch_klines(cfg, hit["symbol"], "1d", bars["d1"] + 22)
        st = _tf_kline_stats(k1d, bars["d1"])
        if st:
            st["verdict"] = _tf_verdict(st)
            tf["d1"] = st
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] {hit['symbol']} 1d K线失败：{err}")
    hit["tf"] = tf

    names = {"m15": "15m", "h1": "1h", "d1": "1d"}
    order = ("m15", "h1", "d1")
    k_parts = [
        f"{names[k]} {tf[k]['verdict']} {tf[k]['chg']:+.1f}%（{tf[k]['bars']}根·量{tf[k]['vol']:.1f}×）"
        for k in order if k in tf
    ]

    oi_tf = hit.get("oi_tf") or {}
    l_parts = []
    for k in order:
        seg = oi_tf.get(k) or {}
        if seg.get("acct") is None and seg.get("size") is None:
            continue
        acct = seg.get("acct")
        size = seg.get("size")
        acct_d = seg.get("acct_d")
        size_d = seg.get("size_d")
        txt = f"{names[k]} 账户{acct:.2f}" if acct is not None else f"{names[k]} 账户-"
        if acct_d is not None:
            txt += f"({acct_d:+.2f})"
        txt += f"/持仓{size:.2f}" if size is not None else "/持仓-"
        if size_d is not None:
            txt += f"({size_d:+.2f})"
        l_parts.append(txt)

    h1 = tf.get("h1") or {}
    d1 = tf.get("d1") or {}
    m15 = tf.get("m15") or {}
    up_trend = (h1.get("chg", 0) > 0.5) and (d1.get("chg", 0) > 0.5)
    down_trend = (h1.get("chg", 0) < -0.5) and (d1.get("chg", 0) < -0.5)
    m15_chg = m15.get("chg", 0.0)

    bias = 0
    tag = ""
    if up_trend and m15_chg > 0:
        bias, tag = 2, "多周期共振做多（1h/1d 上行 + 15m 顺势起爆）"
    elif down_trend and m15_chg < 0:
        bias, tag = -2, "多周期共振做空（1h/1d 下行 + 15m 顺势砸盘）"
    elif up_trend and m15_chg < 0:
        bias, tag = 1, "上升趋势中的回调（1h/1d 仍上行，偏洗盘低吸）"
    elif down_trend and m15_chg > 0:
        bias, tag = -1, "下跌趋势中的反弹（1h/1d 仍下行，偏诱多）"
    elif m15_chg > 0 and not down_trend:
        bias, tag = 1, "短周期转强（15m 放量上行）"
    elif m15_chg < 0 and not up_trend:
        bias, tag = -1, "短周期转弱（15m 放量下行）"
    else:
        tag = "多周期方向不一致，无明显庄家动作"

    # 大户账户数 vs 持仓量背离：人多钱少 = 散户接盘，人少钱多 = 大户集中
    h1oi = oi_tf.get("h1") or {}
    acct_d = h1oi.get("acct_d")
    size_d = h1oi.get("size_d")
    diverge = ""
    if acct_d is not None and size_d is not None:
        if acct_d > 0.02 and size_d < -0.02:
            bias -= 1
            diverge = "1h 大户账户数增、持仓量降 → 散户进场接盘、大户减仓，顶部特征"
        elif acct_d < -0.02 and size_d > 0.02:
            bias += 1
            diverge = "1h 大户账户数降、持仓量增 → 大户集中加仓、散户离场，底部特征"
        elif acct_d > 0.02 and size_d > 0.02:
            diverge = "1h 大户账户与持仓同步增 → 集体加仓"
        elif acct_d < -0.02 and size_d < -0.02:
            diverge = "1h 大户账户与持仓同步减 → 集体撤退"

    # 周期相位：1d 定大方向，1h 看当下动作
    d1_chg = d1.get("chg", 0.0)
    h1_chg = h1.get("chg", 0.0)
    h1_vol = h1.get("vol", 0.0)
    phase = ""
    if d1_chg > 15 and h1_chg < -4:
        phase = "高位派发（1d 已大涨，1h 放量下杀）"
        bias -= 1
    elif d1_chg < -15 and h1_chg > 4:
        phase = "低位反抽（1d 深跌后 1h 放量拉起）"
        bias += 1
    elif d1_chg > 15 and h1_chg > 4:
        phase = "主升加速（1d/1h 同向放量上行）"
    elif d1_chg < -15 and h1_chg < -4:
        phase = "下跌延续（1d/1h 同向放量下行）"
    elif abs(d1_chg) < 8 and abs(h1_chg) < 2:
        phase = "横盘蓄势"

    # 卡片用的一行摘要
    short_k = [
        f"{names[k]} {tf[k]['verdict']}{tf[k]['chg']:+.1f}%"
        for k in order if k in tf
    ]
    short = "｜".join(short_k)
    h1seg = oi_tf.get("h1") or {}
    if h1seg.get("acct") is not None or h1seg.get("size") is not None:
        seg = "大户1h "
        seg += f"账户{h1seg['acct']:.2f}" if h1seg.get("acct") is not None else "账户-"
        if h1seg.get("acct_d") is not None:
            seg += f"({h1seg['acct_d']:+.2f})"
        seg += f"/持仓{h1seg['size']:.2f}" if h1seg.get("size") is not None else "/持仓-"
        if h1seg.get("size_d") is not None:
            seg += f"({h1seg['size_d']:+.2f})"
        short += ("｜" if short else "") + seg
    if phase:
        short += ("｜" if short else "") + f"阶段 {phase}"
    hit["smart_short"] = short or "数据不足"

    text = ""
    if k_parts:
        text += "K线 " + "｜".join(k_parts)
    if l_parts:
        text += ("\n　大户 " if text else "大户 ") + "｜".join(l_parts)
    if phase:
        text += ("\n　阶段 " if text else "阶段 ") + phase
    if tag:
        text += ("\n　结论 " if text else "结论 ") + tag
    if diverge:
        text += f"；{diverge}"
    hit["smart"] = {"bias": bias, "tag": tag, "phase": phase, "text": text or "数据不足",
                    "short": hit.get("smart_short") or "", "tf": tf, "oi_tf": oi_tf,
                    "h1_vol": h1_vol}


# ---------------------------------------------------------------------------
# 妖币前置筛选器（最高优先级）：控盘率 / Vol-OI / 叙事 / 阶段
# 不过这一层，后面的体检、消息、胜率全都不跑——省算力，也避免垃圾信号进卡片。
# ---------------------------------------------------------------------------
MEME_WORDS = {
    "DOGE", "SHIB", "PEPE", "WIF", "BONK", "FLOKI", "MEME", "MOG", "POPCAT", "BOME",
    "ACT", "PNUT", "CHILLGUY", "GOAT", "FARTCOIN", "AI16Z", "MOODENG", "TRUMP", "MELANIA",
    "BRETT", "TURBO", "LADYS", "AIDOGE", "PORK", "NEIRO", "HIPPO", "BAN", "SIGMA", "GIGA",
}
AI_WORDS = {
    "AI", "AGIX", "FET", "RENDER", "TAO", "WLD", "GRT", "OCEAN", "NEAR", "ARKM", "AI16Z",
    "VIRTUAL", "AIXBT", "GRIFFAIN", "SWARMS", "ELIZA", "ZEREBRO", "DOLOS", "AVA", "COOKIE",
    "TAI", "OLAS", "NOS", "PHB", "AIOZ", "CGPT", "AGI", "NMR",
}
CELEB_WORDS = {
    "TRUMP", "MELANIA", "BIDEN", "ELON", "MUSK", "KANYE", "JESUS", "BODEN", "TREMP",
    "RFK", "VANCE", "MAGA", "DADDY", "TITCOIN", "JAIL", "FREE",
}
NARRATIVE_NEWS_KW = {
    "AI": ["ai", "人工智能", "大模型", "agent", "gpt", "llm"],
    "Meme": ["meme", "梗", "土狗", "meme币"],
    "名人": ["trump", "特朗普", "马斯克", "musk", "elon", "喊单", "站台"],
}


VOI_BASE_PATH = os.path.join(DATA_DIR, "voi_base.json")
CTRL_BASE_PATH = os.path.join(DATA_DIR, "ctrl_base.json")


def _vol_oi(hit: dict) -> float | None:
    """Vol/OI = 24h 成交额 / 持仓名义价值。

    2026-12-15 修正口径：成交额和持仓必须同一个交易所。multi 行情源是「Gate ∪ OKX，
    同币取成交额大的那个」，于是小币常常成交额取 OKX、OI 取 Gate，比值被凭空放大几十倍
    （RIVER 实测：OKX 成交额 82M / Gate OI 1.48M = 55，而 Gate 自身只有 2.2）。
    现在优先用 Gate 侧同源的 qv/oi 对；拿不到才退回混算，并在返回前不做事后调整。
    """
    gq = hit.get("gate_qv")
    go = hit.get("gate_oi")
    try:
        if gq and go and float(go) > 0 and float(gq) > 0:
            return float(gq) / float(go)
    except (TypeError, ValueError):
        pass
    oi_usd = hit.get("oi_usd") or hit.get("oi_usd_ticker")
    qv = hit.get("quote_volume_24h")
    try:
        if not oi_usd or float(oi_usd) <= 0 or not qv:
            return None
        return float(qv) / float(oi_usd)
    except (TypeError, ValueError):
        return None


def _voi_base_load() -> dict:
    try:
        with open(VOI_BASE_PATH, encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _voi_base_save(d: dict) -> None:
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = VOI_BASE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(d, fh, ensure_ascii=False)
        os.replace(tmp, VOI_BASE_PATH)
    except OSError as err:  # noqa: BLE001
        print(f"  [warn] 写 voi_base.json 失败：{err}")


_VOI_CACHE: dict | None = None


def _voi_cache() -> dict:
    """进程内只读一次文件：一轮扫描会查上千次，别每次都读盘。"""
    global _VOI_CACHE
    if _VOI_CACHE is None:
        _VOI_CACHE = _voi_base_load()
    return _VOI_CACHE


def _voi_base_get(sym: str, cache: dict | None = None) -> float | None:
    d = cache if cache is not None else _voi_cache()
    row = d.get(sym) or {}
    try:
        b = float(row.get("base") or 0.0)
        return b if b > 0 else None
    except (TypeError, ValueError):
        return None


def _voi_base_calc(cfg: dict, sym: str, days: int = 30) -> dict | None:
    """该币自身 30 日 Vol/OI 基线（中位 + p90），成交额与持仓都取 Gate，同源可比。

    因币而异的关键：BTC 基线 1.25、WOO 0.26、SOL 0.41，同样「3 倍」在不同币上
    是完全不同的含义，绝对阈值 20 对小币太松、对主流币永远打不到。
    """
    contract = _gate_contract(sym)
    base = _gate_base(cfg)
    cs = _safe_get(f"{base}/futures/usdt/contract_stats",
                   {"contract": contract, "interval": "1d", "limit": days}, quiet=True) or []
    ks = _safe_get(f"{base}/futures/usdt/candlesticks",
                   {"contract": contract, "interval": "1d", "limit": days}, quiet=True) or []
    if not cs or not ks:
        return None
    oi: dict[int, float] = {}
    for x in cs:
        try:
            oi[int(float(x.get("time")))] = float(x.get("open_interest_usd") or 0)
        except (TypeError, ValueError):
            continue
    rs: list[float] = []
    for k in ks:
        try:
            t = int(float(k.get("t")))
            qv = float(k.get("sum") or 0)
        except (TypeError, ValueError):
            continue
        o = oi.get(t)
        if o and qv > 0:
            rs.append(qv / o)
    # 控盘率基线：同一次 contract_stats 顺带算（零额外请求）。
    # 主人 2026-12-15：控盘率也不能一刀切，MIRA 89.1% 只差 0.9 点被 90% 硬门槛冤杀。
    _ctrl: list[float] = []
    for x in cs:
        try:
            _oi = float(x.get("open_interest") or 0)
            _tl = float(x.get("top_long_size") or 0)
            _ts = float(x.get("top_short_size") or 0)
        except (TypeError, ValueError):
            continue
        if _oi > 0 and (_tl > 0 or _ts > 0):
            _ctrl.append(min(100.0, (_tl + _ts) / _oi * 100.0))
    if len(_ctrl) >= 8:
        _ctrl.sort()
        _ctrl_base_put(sym, {
            "base": round(statistics.median(_ctrl), 1),
            "p80": round(_ctrl[int(0.8 * (len(_ctrl) - 1))], 1),
            "p95": round(_ctrl[int(0.95 * (len(_ctrl) - 1))], 1),
            "n": len(_ctrl), "ts": int(time.time())})
    if len(rs) < 8:
        return None
    rs.sort()
    return {"base": round(statistics.median(rs), 3),
            "p90": round(rs[int(0.9 * (len(rs) - 1))], 2),
            "n": len(rs), "ts": int(time.time())}


def refresh_voi_base(cfg: dict, symbols: list[str], limit: int = 12, ttl: int = 86400) -> int:
    """候选池里缺基线/过期的币，每轮补最多 limit 个（每个币 2 个请求，别把预算吃光）。"""
    cache = _voi_base_load()
    now = int(time.time())
    todo = [x for x in symbols
            if (not (cache.get(x) and now - int((cache.get(x) or {}).get("ts") or 0) < ttl))
            or _ctrl_base_get(x) is None][:limit]
    n = 0
    for x in todo:
        try:
            row = _voi_base_calc(cfg, x)
        except Exception:  # noqa: BLE001
            row = None
        if row:
            cache[x] = row
            n += 1
    if n:
        _voi_base_save(cache)
        print(f"  [基线] Vol/OI + 控盘率 新增/更新 {n} 个（Vol/OI 库内 {len(cache)} 个、"
              f"控盘库内 {len(_ctrl_base_load())} 个）")
    return n


def _voi_cache_reset() -> None:
    global _VOI_CACHE
    _VOI_CACHE = None


def _ctrl_base_load() -> dict:
    try:
        with open(CTRL_BASE_PATH, "r", encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _ctrl_base_save(d: dict) -> None:
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = CTRL_BASE_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(d, fh, ensure_ascii=False, separators=(",", ":"))
        os.replace(tmp, CTRL_BASE_PATH)
    except OSError:
        pass


_CTRL_CACHE: dict | None = None


def _ctrl_cache() -> dict:
    global _CTRL_CACHE
    if _CTRL_CACHE is None:
        _CTRL_CACHE = _ctrl_base_load()
    return _CTRL_CACHE


def _ctrl_cache_reset() -> None:
    global _CTRL_CACHE
    _CTRL_CACHE = None


def _ctrl_base_get(sym: str, cache: dict | None = None) -> dict | None:
    d = cache if cache is not None else _ctrl_cache()
    row = d.get(sym)
    if not isinstance(row, dict):
        return None
    try:
        if int(time.time()) - int(row.get("ts") or 0) > 86400 * 7:
            return None
    except (TypeError, ValueError):
        return None
    return row


def _ctrl_base_put(sym: str, row: dict) -> None:
    d = _ctrl_base_load()
    d[sym] = row
    _ctrl_base_save(d)
    _ctrl_cache_reset()


def _ctrl_gate(cr: float | None, sym: str, f: dict, cache: dict | None = None) -> tuple[bool, str]:
    """控盘率门槛因币而异（主人 2026-12-15：不要一刀切）。

    绝对 90% 的问题：它只对「天生分散」的大盘币成立——BTC 大户持仓 11-16%，永远过不了；
    而对一直 95% 的老庄盘，90% 又等于没门槛。真正该问的是「这个币现在比它自己平时
    集中多少」——庄家收筹是相对异动，不是绝对数值。

    判定 = 绝对地板（默认 50%，排除做市商对冲盘）
         + 不低于该币自身 30 日控盘中位的 ctrl_rel_min 倍（默认 0.95）
    实测基线（2026-12-15）：BTC 11.2%、MIRA 98.6%、WOO 100%、SAPIEN 97.9%、MON 97.9%。
    效果：BTC 15% → 地板淘汰；MIRA 89.1%（自身 98.6%，0.90×）→ 淘汰，不是冤杀，
          是控盘掉了 9.5 个点、大户在撤；WOO 99%（1.00×）→ 通过。
    比「绝对 90%」真正多出来的能力：抓到「绝对还高、但相对自己在掉」的派发盘。
    """
    if cr is None:
        return False, "控盘率数据缺失"
    floor = float(f.get("ctrl_abs_floor", 50.0))
    if cr < floor:
        return False, f"控盘 {cr:.0f}% < 绝对地板 {floor:.0f}%（做市商盘，不是庄盘）"
    b = _ctrl_base_get(sym, cache)
    if b is None:
        _nm = float(f.get("ctrl_new_min", 85.0))
        return cr >= _nm, f"控盘 {cr:.0f}%（无基线，新币门槛 {_nm:.0f}%）"
    try:
        _base = float(b.get("base") or 0.0)
    except (TypeError, ValueError):
        _base = 0.0
    if _base <= 0:
        _cm = float(f.get("control_min", 90.0))
        return cr >= _cm, f"控盘 {cr:.0f}%（基线缺失，按 {_cm:.0f}%）"
    _rel = float(f.get("ctrl_rel_min", 0.95))
    _ratio = cr / _base
    ok = cr >= floor and _ratio >= _rel
    if ok:
        return True, f"控盘 {cr:.0f}%（自身 30 日中位 {_base:.0f}%，{_ratio:.3f}×）"
    return False, (f"控盘 {cr:.0f}%（自身 30 日中位 {_base:.0f}%，{_ratio:.3f}×"
                   f" < {_rel:.2f}× —— 控盘相对下降，庄家在撤）")


def _voi_gate(voi: float | None, sym: str, f: dict, cache: dict | None = None) -> tuple[bool, str]:
    """妖币门槛：绝对异动 + 相对自身基线，两条都要；极端刷量（≥20）单独放行。

    行业口径（PANews 妖币自查手册）：正常代币 Vol/OI 在 3~8，>20 说明相当一部分成交是刷的。
    但这是「绝对值」口径，只在同一流动性档内成立；换成「该币自己的倍数」才是因币而异。
    """
    if voi is None:
        return False, "OI 数据缺失（拿不到持仓量）"
    floor = float(f.get("voi_floor", 1.0))
    rel_min = float(f.get("voi_rel_min", 3.0))
    hard = float(f.get("voi_abs_hard", 20.0))
    if voi >= hard:
        return True, f"Vol/OI {voi:.1f}（≥{hard:.0f}，极端刷量）"
    b = _voi_base_get(sym, cache)
    if b is None:
        _an = float(f.get("voi_abs_new", 8.0))
        return voi >= _an, f"Vol/OI {voi:.1f}（无基线，新币门槛 {_an:.0f}）"
    rel = voi / b
    # 相对倍数为主、绝对地板为辅：WOO 今天 3.8 只有全市场 p96，但对它自己是 14 倍基线，
    # 这就是妖；SOL 0.8 是 1.9 倍基线，对它自己不算反常，也不该算妖。
    ok = voi >= floor and rel >= rel_min
    return ok, f"Vol/OI {voi:.1f}（基线 {b:.2f}，{rel:.1f}×）"


def _control_rate(hit: dict, cfg: dict) -> tuple[float | None, str]:
    """控盘率（0-100）。

    主口径：大户持仓占比 = (top_long_size + top_short_size) / open_interest，直接 ×100。
    这是 Gate contract_stats 的真实字段，实测能清晰分层：BTC/DOGE/PEPE 只有 11-16%，
    高控盘小币（如 WIF）能到 94%——正是妖币和大盘币的分水岭。

    降级口径：拿不到大户持仓字段时，用「Vol/OI 对倒强度 60% + OI/流通市值 40%」代理。
    """
    f = cfg["filters"]
    top_share = hit.get("top_share")
    vol_oi = _vol_oi(hit)
    oi_usd = hit.get("oi_usd")
    mcap = hit.get("mcap")

    if top_share is not None:
        # top_long_size + top_short_size 是双向持仓，会超过总持仓（实测最高 107.8%），cap 到 100
        cr = min(100.0, max(0.0, float(top_share) * 100))
        parts = [f"大户持仓占比 {cr:.1f}%"]
        if vol_oi is not None:
            parts.append(f"Vol/OI {vol_oi:.1f}")
        return cr, "；".join(parts)

    score = 0.0
    weight = 0.0
    parts = []
    if vol_oi is not None:
        score += 0.60 * min(1.0, max(0.0, vol_oi / max(1e-9, float(f.get("vol_oi_min", 20.0)))))
        weight += 0.60
        parts.append(f"Vol/OI {vol_oi:.1f}")
    if oi_usd and mcap:
        ratio = float(oi_usd) / float(mcap)
        score += 0.40 * min(1.0, max(0.0, ratio / max(1e-9, float(f.get("control_oi_mcap_ref", 0.05)))))
        weight += 0.40
        parts.append(f"OI/市值 {ratio * 100:.2f}%")
    if weight <= 0:
        return None, "控盘率数据缺失"
    return score / weight * 100, "代理口径（无大户持仓字段）｜" + "；".join(parts)


def _narrative(hit: dict, cfg: dict) -> tuple[list[str], int]:
    """叙事标签与热度分：AI / Meme / 名人喊单，另看新闻标题命中。"""
    base = str(hit.get("base") or "").upper()
    tags: list[str] = []
    if base in MEME_WORDS:
        tags.append("Meme")
    if base in AI_WORDS:
        tags.append("AI")
    if base in CELEB_WORDS:
        tags.append("名人")

    blob = " ".join(
        str(x) for x in ([hit.get("news") or ""] + list(hit.get("news_titles") or []))
    ).lower()
    for tag, kws in NARRATIVE_NEWS_KW.items():
        if tag not in tags and any(k in blob for k in kws):
            tags.append(tag)

    heat = 30
    if "名人" in tags:
        heat = 95
    elif "Meme" in tags:
        heat = 90
    elif "AI" in tags:
        heat = 85
    if len(tags) >= 2:
        heat = min(100, heat + 5)
    return tags, heat


def _stage(hit: dict, cfg: dict) -> tuple[str, str, str]:
    """阶段判定：潜伏期 / 起爆期 / 派发期 / 观察期。返回 (阶段, emoji, 依据)。"""
    f = cfg["filters"]
    vol_ratio = float(hit.get("vol_ratio") or 0)
    vol_oi = _vol_oi(hit)
    ch24 = float(hit.get("change_24h") or 0)
    ch15 = float(hit.get("change_15m") or 0)
    fr = hit.get("funding_rate")
    oi_tf = hit.get("oi_tf") or {}
    h1oi = (oi_tf.get("h1") or {}).get("oi")
    liq = (hit.get("liq_long_usd") or 0) + (hit.get("liq_short_usd") or 0)
    qv = float(hit.get("quote_volume_24h") or 0)

    # 派发期：价格高位但 1h 持仓量在掉，或出现巨量清算
    if ch24 >= 25 and ((h1oi is not None and h1oi <= -2) or (qv > 0 and liq > qv * 0.01)):
        why = []
        if h1oi is not None and h1oi <= -2:
            why.append(f"1h-OI {h1oi:+.1f}% 下降")
        if qv > 0 and liq > qv * 0.01:
            why.append(f"清算 ${human_amount(liq)}")
        return "派发期", "⚠️", "；".join(why) or "高位滞涨"

    # 起爆期：15m 暴力放量 / Vol-OI 飙升 / 费率极负
    fire = []
    if vol_ratio >= float(f.get("stage_fire_vol_ratio", 2.0)):
        fire.append(f"15m 量比 {vol_ratio:.1f}×")
    if vol_oi is not None and vol_oi >= float(f.get("stage_fire_vol_oi", 15.0)):
        fire.append(f"Vol/OI {vol_oi:.1f}")
    if fr is not None and fr <= float(f.get("stage_fire_funding", -0.0003)):
        fire.append(f"费率 {fr * 100:.3f}% 极负")
    if fire and (vol_ratio >= 1.8 or abs(ch15) >= 2.0 or (fr is not None and fr <= -0.0003)):
        return "起爆期", "🔥", "；".join(fire)

    # 潜伏期：缩量、影线乱飞、OI 缓增
    if vol_ratio <= float(f.get("stage_hide_vol_ratio", 1.3)) and abs(ch24) <= 15:
        h1o = (oi_tf.get("h1") or {}).get("oi")
        if h1o is None or -3 <= h1o <= 10:
            return "潜伏期", "🌙", f"缩量 {vol_ratio:.2f}×、24h {ch24:+.1f}%、OI 未大幅流出"

    return "观察期", "👀", f"量比 {vol_ratio:.2f}×、24h {ch24:+.1f}%"


def _yao_index(hit: dict, cfg: dict) -> int:
    """妖指（0-100）= 控盘率 60% + 叙事热度 40%。"""
    cr = hit.get("control_rate")
    heat = hit.get("narrative_heat") or 30
    if cr is None:
        return int(round(heat * 0.6))
    return int(round(float(cr) * 0.6 + heat * 0.4))


# ---------------------------------------------------------------------------
# 股票 / 指数代币（Gate 的 SPY/TSLA/NVDA 这类美股永续）
#
# 它们和山寨币是两个物种，用妖币那套指标必然全灭：
#   · Vol/OI 中位数 1.8（做市商对冲，不是庄家对倒），全市场 32 个没有一个过 20
#   · 振幅中位数 5.3%，比加密币的 8.0% 还小，没有"暴力起爆"
#   · 有开收盘时间，周末休市，隔夜跳空是主要风险
# 所以单独一套：看美股时段、看跳空、看相对量，不看控盘率。
# ---------------------------------------------------------------------------
def _is_stock(base: str) -> bool:
    return str(base or "").upper() in STOCK_BASES


def _us_dst(d) -> bool:
    """美东是否处于夏令时：3 月第二个周日 ~ 11 月第一个周日。"""
    from datetime import date as _date, timedelta as _td
    mar1 = _date(d.year, 3, 1)
    second_sun = mar1 + _td(days=(6 - mar1.weekday()) % 7 + 7)
    nov1 = _date(d.year, 11, 1)
    first_sun = nov1 + _td(days=(6 - nov1.weekday()) % 7)
    return second_sun <= d < first_sun


def _us_minutes() -> int:
    """美东当前时间换算成当天第几分钟（0-1439），用于判断盘中流动性窗口。"""
    from datetime import timedelta as _td
    now_utc = datetime.now(timezone.utc)
    off = 4 if _us_dst(now_utc.date()) else 5
    et = now_utc - _td(hours=off)
    return et.hour * 60 + et.minute


def _us_session(cfg: dict | None = None) -> tuple[str, bool, str]:
    """返回 (时段名, 能否新开仓, 说明)。全部按美东时间算，周末一律不新开。"""
    from datetime import timedelta as _td
    now_utc = datetime.now(timezone.utc)
    off = 4 if _us_dst(now_utc.date()) else 5
    et = now_utc - _td(hours=off)
    hm = et.hour * 60 + et.minute
    tag = "夏令时" if off == 4 else "冬令时"
    # 北京 = UTC+8。夏令时 ET=UTC-4 → 北京 = ET+12；冬令时 ET=UTC-5 → 北京 = ET+13。
    # 固定写 +13 会让夏令时那半年里所有卡片上的北京时间都差一小时。
    bj = (et + _td(hours=12 if off == 4 else 13)).strftime("%H:%M")
    if et.weekday() >= 5:
        return "周末休市", False, f"美股周末休市（美东 {et.strftime('%a %H:%M')}）"
    if 4 * 60 <= hm < 9 * 60 + 30:
        return "盘前", True, f"美股盘前（美东 {et.strftime('%H:%M')} / 北京 {bj}）"
    if 9 * 60 + 30 <= hm < 16 * 60:
        return "盘中", True, f"美股盘中（美东 {et.strftime('%H:%M')} / 北京 {bj}，{tag}）"
    if 16 * 60 <= hm < 20 * 60:
        return "盘后", False, f"美股盘后（美东 {et.strftime('%H:%M')}），只管理已有仓位不新开"
    return "休市", False, f"美股休市（美东 {et.strftime('%H:%M')}）"


def _stock_stage(hit: dict, cfg: dict, session: str) -> tuple[str, str, str]:
    """股票代币阶段：用相对量 + 跳空 + 时段判断，替代妖币的控盘/对倒逻辑。"""
    f = cfg["filters"].get("stock_token") or {}
    vol_ratio = float(hit.get("vol_ratio") or 0)
    ch24 = float(hit.get("change_24h") or 0)
    ch15 = float(hit.get("change_15m") or 0)
    gap = float(hit.get("gap_pct") or 0)
    fire_vr = float(f.get("fire_vol_ratio", 1.8))

    # 派发：大幅跳空高开后回落（开盘冲高被卖）
    if gap >= float(f.get("gap_chase_pct", 6.0)) and ch15 <= -0.5:
        return "派发期", "⚠️", f"跳空 {gap:+.1f}% 后 15m 回落 {ch15:.1f}%，高开被卖"
    # 起爆：盘中放量 + 突破（正股口径：15m 走 0.5% 或 1h 涨 0.8% 就算启动，
    # 不能套山寨币的 1.0%——股票代币 15m 走 1% 基本只有财报日才有）
    _ch1h = float(hit.get("change_1h") or 0)
    if session in ("盘中", "盘前") and vol_ratio >= fire_vr and (
        hit.get("breakout_1h") or abs(ch15) >= 0.5 or abs(_ch1h) >= 0.8
    ):
        bits = [f"{session}量比 {vol_ratio:.1f}×"]
        if hit.get("breakout_1h"):
            bits.append("突破 1h 20 根高点")
        if abs(gap) >= 2:
            bits.append(f"跳空 {gap:+.1f}%")
        return "起爆期", "🔥", "；".join(bits)
    # 潜伏：盘前有量但没突破
    if session == "盘前" and vol_ratio >= float(f.get("premarket_vol_ratio", 1.0)):
        return "潜伏期", "🌙", f"盘前量比 {vol_ratio:.1f}×，等开盘确认方向"
    return "观察期", "👀", f"{session}量比 {vol_ratio:.1f}×、24h {ch24:+.1f}%"


def stock_prefilter(hit: dict, cfg: dict) -> tuple[bool, str]:
    """股票代币专用前置筛选。和妖币筛选并行，互不干扰。"""
    f = cfg["filters"].get("stock_token") or {}
    if not f.get("enabled", True):
        return False, "股票代币推送已关闭"

    qv = float(hit.get("quote_volume_24h") or 0)
    min_qv = float(f.get("min_quote_volume_24h", 5_000_000))
    if qv < min_qv:
        return False, f"24h 额 ${human_amount(qv)} < ${human_amount(min_qv)}（流动性不够，滑点大）"

    session, can_open, sess_txt = _us_session(cfg)
    hit["us_session"] = session
    hit["us_session_txt"] = sess_txt

    # 隔夜跳空：今日开盘 vs 昨日收盘
    gap = hit.get("gap_pct")
    if gap is not None and abs(float(gap)) >= float(f.get("gap_block_pct", 8.0)):
        return False, f"隔夜跳空 {float(gap):+.1f}% 超过 {f.get('gap_block_pct', 8.0):.0f}%，开盘价已失真"

    vol_oi = _vol_oi(hit)
    hit["vol_oi"] = vol_oi
    if vol_oi is not None:
        if vol_oi < float(f.get("vol_oi_min", 0.3)):
            return False, f"Vol/OI {vol_oi:.1f} 过低（几乎没换手，死水）"
        if vol_oi > float(f.get("vol_oi_max", 30.0)):
            return False, f"Vol/OI {vol_oi:.1f} 异常偏高（疑似插针或清算）"

    stage, emoji, why = _stock_stage(hit, cfg, session)
    hit["stage"] = stage
    hit["stage_emoji"] = emoji
    hit["stage_why"] = why
    # 股票代币没有"妖指"，改动能分：量比 + 相对强弱 + 跳空绝对值
    ch24 = abs(float(hit.get("change_24h") or 0))
    vr = float(hit.get("vol_ratio") or 0)
    hit["yao_index"] = int(min(100, 40 + min(30, vr * 8) + min(20, ch24 * 2) + min(10, abs(float(gap or 0)) * 2)))
    hit["control_rate"] = None
    hit["control_txt"] = "不适用（做市商对冲，无庄家控盘）"
    hit["narrative"] = ["股票代币"]
    hit["narrative_heat"] = 50

    if stage == "派发期":
        return False, f"派发期不追（{why}）"
    if not can_open:
        return False, f"{sess_txt}，不新开仓"

    # Vol/OI 可能拿不到（OI 数据缺失），不能直接 :.1f，否则整轮扫描崩在这里
    _voi_txt = f"{vol_oi:.1f}" if vol_oi is not None else "—"
    _yi = hit.get("yao_index")
    _yi_txt = f"{int(_yi)}" if _yi is not None else "—"
    return True, f"📈 {session}｜量比 {vr:.1f}×｜Vol/OI {_voi_txt}｜{stage}｜动能 {_yi_txt}"


def _sr_double_test(hit: dict, cfg: dict) -> dict | None:
    """二次试探支撑/压力位（主人 2026-12-17 定的左侧挂单逻辑）。

    做多（底部二次探底不破）：近 60 根 1h 里，价格 ≥2 次独立下探到同一支撑带
      都收回，或出现「假跌破」（最低破位但收盘迅速拉回）→ 在支撑上沿挂多。
    做空（顶部二次冲高不过）：镜像——≥2 次独立上冲同一压力带都不过，或假突破
      收回 → 在压力下沿挂空。

    为什么用 1h：主人原话「最近 1 小时 2 根 K 线以上，或者 4 小时 K 线突破不了压力位」，
    1h 是主口径；60 根 1h 覆盖 2.5 天，足够看出「反复试探同一个位置」。hit 里已有
    _k1h 缓存（build_hit 时就拉好 60 根），这里零额外请求。

    三道防单边行情的护栏（没有这三道，下跌途中的每一次新低都会被当成「探底」）：
      ① 必须离开结构带（最后一根已不在带内）→ 不是正在破位
      ② 每次探访后收盘都站回结构位上方 0.3% → 是「破不了」不是「破了又跌」
      ③ 最近 5 根必须有过 band×1.5 的反弹 → 排除单边阴跌
    """
    f = cfg["filters"]
    if not f.get("sr_double_test_enabled", True):
        return None
    _k = hit.get("_k1h") or []
    if len(_k) < 30:
        return None
    px = float(hit.get("price") or 0)
    if px <= 0:
        return None
    band = float(f.get("sr_band_pct", 2.0)) / 100.0
    reach = float(f.get("sr_max_dist_pct", 4.0)) / 100.0
    near = float(f.get("sr_min_dist_pct", 0.8)) / 100.0
    min_touch = int(f.get("sr_min_touches", 2))
    rb_mult = float(f.get("sr_rebound_mult", 0.8))
    rows = _k[-60:]
    lows = [float(b[3]) for b in rows]
    highs = [float(b[2]) for b in rows]
    closes = [float(b[4]) for b in rows]
    n = len(rows)

    def _runs(vals, lo, hi):
        """数「独立探访」次数：连续几根落在同一区间只算一次（横盘不是反复试探）。"""
        cnt, inside = 0, False
        for v in vals:
            if lo <= v <= hi:
                if not inside:
                    cnt += 1
                    inside = True
            else:
                inside = False
        return cnt

    # ---------- 做多：底部二次探底不破 ----------
    _lo = min(lows)
    if _lo > 0 and px >= _lo * (1 + near) and (px - _lo) / _lo <= reach:
        _zh = _lo * (1 + band)
        _touch = _runs(lows, _lo, _zh)
        # 每次探到支撑带后收盘站回支撑上方 0.3% 以上，才算「破不了」
        _hold = sum(1 for i in range(n)
                    if _lo <= lows[i] <= _zh and closes[i] >= _lo * 1.003)
        # 假跌破：最低破了支撑，但收盘拉回支撑上方 0.3% 以上
        _fake = sum(1 for i in range(n)
                    if lows[i] < _lo * 0.999 and closes[i] >= _lo * 1.003)
        # 「探底完成」的判据是「最新一根收盘站回支撑上方 0.3%」，不是「离开整个 2% 带」。
        # 用后者要等价格涨过 _lo×1.02 才算数，那时挂单价（贴在 _lo）已经买不到了——
        # BARD 实测：等它离开 2% 带要到 12-16 14:00（0.0686），而 0.065 的挂单
        # 在 12-15 之后就没再被触及，整波 +29% 全程空手。按收盘站回判，
        # 12-15 06:00 就能挂上（0.0663），当晚回踩 0.0649 成交。
        _left = closes[-1] >= _lo * 1.003
        # 最后一次探访的位置：必须在最近 sr_recent_bars 根内，否则那是「旧底」不是「刚探完」
        _last_t = max((i for i in range(n) if _lo <= lows[i] <= _zh), default=-1)
        _first_t = min((i for i in range(n) if _lo <= lows[i] <= _zh), default=n)
        _recent = _last_t >= n - int(f.get("sr_recent_bars", 12))
        # 支撑必须是「早就形成的」：首次触及至少 6 根 1h 之前。
        # 否则「刚刚才创出来的 60 根新低」也会被当成支撑——那正是下跌途中接刀。
        _settled = _first_t <= n - int(f.get("sr_settle_bars", 6))
        # 反弹幅度看最近 5 根 1h 的高点（不看「探底之后」——探底那根往往就是最后一根，
        # 那样永远只剩一根可看，等于要求「探完底立刻涨 3%」，把最佳入场点全挡掉）
        _rebound = (max(highs[-5:]) - _lo) / _lo >= band * rb_mult
        if (_touch >= min_touch and _hold >= min_touch and _left and _recent
                and _rebound and _settled):
            # 挂单价取支撑带内偏上（+0.15%）：挂在带下沿可能被瞬间穿过而不成交
            _px = _lo * (1 + 0.0015)
            _why = (f"二次探底不破 {fmt_price(_lo)}"
                    f"（{_touch} 次试探 / {_hold} 次收回"
                    f"{f' / 假跌破 {_fake} 次' if _fake else ''}）")
            return {"dir": "做多", "px": _px, "sup": _lo, "res": 0.0,
                    "touches": _touch, "fake": _fake, "why": _why}

    # ---------- 做空：顶部二次冲高不过 ----------
    _hi = max(highs)
    if _hi > 0 and px <= _hi * (1 - near) and (_hi - px) / _hi <= reach:
        _zl = _hi * (1 - band)
        _touch = _runs(highs, _zl, _hi)
        _hold = sum(1 for i in range(n)
                    if _zl <= highs[i] <= _hi and closes[i] <= _hi * 0.997)
        _fake = sum(1 for i in range(n)
                    if highs[i] > _hi * 1.001 and closes[i] <= _hi * 0.997)
        _left = closes[-1] <= _hi * 0.997
        _last_t = max((i for i in range(n) if _zl <= highs[i] <= _hi), default=-1)
        _first_t = min((i for i in range(n) if _zl <= highs[i] <= _hi), default=n)
        _recent = _last_t >= n - int(f.get("sr_recent_bars", 12))
        # 压力位同理：必须是早已存在的压力，不是这一波刚顶出来的新高
        _settled = _first_t <= n - int(f.get("sr_settle_bars", 6))
        _rebound = (_hi - min(lows[-5:])) / _hi >= band * rb_mult
        if (_touch >= min_touch and _hold >= min_touch and _left and _recent
                and _rebound and _settled):
            _px = _hi * (1 - 0.0015)
            _why = (f"二次冲高不过 {fmt_price(_hi)}"
                    f"（{_touch} 次试探 / {_hold} 次收回"
                    f"{f' / 假突破 {_fake} 次' if _fake else ''}）")
            return {"dir": "做空", "px": _px, "sup": 0.0, "res": _hi,
                    "touches": _touch, "fake": _fake, "why": _why}
    return None


def yao_prefilter(hit: dict, cfg: dict) -> tuple[bool, str]:
    """妖币前置筛选器（硬性）：控盘率 / Vol-OI / 阶段。不过就淘汰，不进后续分析。"""
    f = cfg["filters"]
    # 股票代币和山寨币是两套物种，走各自的闸门
    if hit.get("is_stock"):
        return stock_prefilter(hit, cfg)
    if not f.get("yao_enabled", True):
        return True, ""

    vol_oi = _vol_oi(hit)
    hit["vol_oi"] = vol_oi
    cr, cr_txt = _control_rate(hit, cfg)
    hit["control_rate"] = cr
    hit["control_txt"] = cr_txt
    tags, heat = _narrative(hit, cfg)
    hit["narrative"] = tags
    hit["narrative_heat"] = heat
    stage, emoji, why = _stage(hit, cfg)
    hit["stage"] = stage
    hit["stage_emoji"] = emoji
    hit["stage_why"] = why
    hit["yao_index"] = _yao_index(hit, cfg)

    # 榜单通道（主人 2026-12-14）：涨/跌幅榜前 100 是点名要看的，不做妖币硬门槛——
    # 控盘率 90%/Vol-OI 20 是「庄家对倒」的尺子，主流币天然过不了，卡它等于整个通道作废。
    # 但风险信号照旧：派发期不追、安全体检不过不推（那是风险，不是风格）。
    if hit.get("rank_side"):
        if stage == "派发期":
            return False, "%s但派发期不追（%s）" % (hit["rank_side"], why)
        return True, "%s第 %d｜24h %+.1f%%｜Vol/OI %.1f｜控盘 %.0f%%" % (
            hit["rank_side"], int(hit.get("rank_pos") or 0), float(hit.get("rank_chg") or 0),
            vol_oi if vol_oi is not None else 0.0, cr if cr is not None else 0.0)

    _vf = f
    _cf = f
    # 小所独有的币：深度差、滑点大，门槛比主流币再抬一档，只在结构极凶时才推
    if hit.get("gate_only"):
        _vf = dict(f)
        _vf["voi_floor"] = float(f.get("voi_floor", 1.0)) * 1.5
        _vf["voi_rel_min"] = float(f.get("voi_rel_min", 3.0)) * 1.3
        _cf = dict(f)
        _cf["control_min"] = max(float(f.get("control_min", 90.0)),
                                 float(f.get("non_major_min_control", 90.0)))
        _cf["ctrl_abs_floor"] = float(f.get("ctrl_abs_floor", 50.0)) * 1.2
    if vol_oi is None:
        return False, "OI 数据缺失（拿不到持仓量，无法判断对倒强度）"
    _sym_v = hit.get("symbol") or ""
    # 没有基线不能等于「放水到 8」：先现算一次（2 个请求），算不出来才走新币门槛
    if _voi_base_get(_sym_v) is None:
        try:
            _row = _voi_base_calc(cfg, _sym_v)
            if _row:
                _c = _voi_base_load()
                _c[_sym_v] = _row
                _voi_base_save(_c)
                _voi_cache_reset()
        except Exception:  # noqa: BLE001
            pass
    _vok, _vtxt = _voi_gate(vol_oi, _sym_v, _vf)
    if not _vok:
        # 2026-12-17 主人：妖币门槛只管「现在凶不凶」，管不住「刚才凶过、现在缩量
        # 回踩到启动位」。缩量回踩期正是真支撑长出来的地方，也是妖币门槛最爱冤杀的位置
        # （BARD 12-14 15:07~12-15 00:31 连续 5 轮 Vol/OI 9~10 被淘汰，正好是 0.065
        # 三次探底，两天后放量 +29%）。二次试探结构成立 → 放行走左侧挂单通道。
        _sr = _sr_double_test(hit, cfg)
        if _sr:
            hit["_sr_setup"] = _sr
            return True, f"{_sr['why']}｜左侧通道放行（绕过 Vol/OI {vol_oi:.1f}）"
        return False, f"{_vtxt} —— 对倒不够凶（要≥基线 {_vf.get('voi_rel_min', 3):.1f} 倍且 Vol/OI≥{_vf.get('voi_floor', 1):.1f}）"

    # 控盘率：因币而异（绝对地板 + 相对自身 30 日 p80），不再一刀切 90%
    _sym_c = hit.get("symbol") or ""
    if _ctrl_base_get(_sym_c) is None and vol_oi is not None:
        try:
            _voi_base_calc(cfg, _sym_c)  # 顺带写控盘基线，零额外请求
        except Exception:  # noqa: BLE001
            pass
    _cok, _ctxt = _ctrl_gate(cr, _sym_c, _cf)
    if not _cok:
        # 同上：控盘率是「筹码集中度」的代理，缩量回踩期成交萎缩会把控盘率算低，
        # 但结构位成立时这个代理失效——按结构放行。
        _sr = _sr_double_test(hit, cfg)
        if _sr:
            hit["_sr_setup"] = _sr
            return True, f"{_sr['why']}｜左侧通道放行（绕过控盘率 {cr:.0f}%）"
        return False, _ctxt

    if stage == "派发期":
        return False, f"派发期不追（{why}）"

    _tag = "⚠️仅Gate｜" if hit.get("gate_only") else ""
    return True, f"{_tag}{_ctxt}｜Vol/OI {vol_oi:.1f}｜{stage}｜妖指 {hit['yao_index']}"


def _adaptive_pct(closed: list, f: dict) -> float:
    """按该币自身近期波动率给 5m 异动门槛：静市用低门槛，躁动用高门槛。"""
    base = float(f.get("surge_15m_pct", 0.8))
    vals = []
    for k in closed[-20:]:
        try:
            o, c = float(k[1]), float(k[4])
        except (TypeError, ValueError, IndexError):
            continue
        if o > 0:
            vals.append(abs(c / o - 1) * 100)
    if not vals:
        return base
    need = _avg(vals) * float(f.get("surge_15m_sigma", 3.0))
    return max(base * 0.5, min(base * 1.5, need))


def trigger_scan(cfg: dict, k5: list) -> dict | None:
    """第一层漏斗：只看 15m 量价（妖币起爆周期），不达标直接丢，省掉后续所有请求与算力。

    参数名 k5 是历史命名，实际传入的是 15m K 线。
    """
    f = cfg["filters"]
    lookback = int(f["surge_15m_lookback"])
    if not k5 or len(k5) < lookback + 3:
        return None
    closed = k5[:-1]
    cur = closed[-1]
    try:
        o, c, v = float(cur[1]), float(cur[4]), float(cur[5])
        base = _avg([float(k[5]) for k in closed[-(lookback + 1):-1]])
    except (TypeError, ValueError, IndexError):
        return None
    if base <= 0 or o <= 0:
        return None
    change = (c / o - 1) * 100
    ratio = v / base
    need = _adaptive_pct(closed, f)
    off, sig_chg, sig_ratio, need = _pick_sig_bar(closed, f)
    if sig_ratio > 0:
        return {"change_5m": sig_chg, "vol_ratio_5m": sig_ratio, "mode": "single", "bar_offset": off}
    if ratio >= f["surge_15m_vol_mult"] and abs(change) >= need:
        return {"change_5m": change, "vol_ratio_5m": ratio, "mode": "single"}

    # 慢速行情：单根不够猛，但连续几根持续放量同向推进，也算异动
    n = int(f.get("surge_15m_cum_bars", 3))
    if n >= 2 and len(closed) >= n + 2:
        seg = closed[-n:]
        try:
            cum_v = sum(float(x[5]) for x in seg)
            seg_open = float(seg[0][1])
            seg_close = float(seg[-1][4])
        except (TypeError, ValueError):
            return None
        if base > 0 and seg_open > 0:
            cum_ratio = cum_v / (base * n)
            cum_chg = (seg_close / seg_open - 1) * 100
            if cum_ratio >= f.get("surge_15m_cum_vol_mult", 1.6) and abs(cum_chg) >= need * f.get("surge_15m_cum_pct_mult", 1.5):
                return {"change_5m": change, "vol_ratio_5m": ratio, "mode": "cum", "cum_chg": cum_chg}
    return None


# ---------------------------------------------------------------------------
# 可下单白名单：只在币安 / 欧易 / Bybit 真能交易的币里选（避免小所独有币）
# ---------------------------------------------------------------------------
TRADABLE_CACHE = Path(__file__).with_name("data") / "tradable.json"
TRADABLE_VER = 2   # 缓存格式版本，改白名单逻辑就 +1，强制重拉


def _binance_spot_symbols(cfg: dict) -> set[str]:
    d = _safe_get(f"{cfg['market']['base_url']}/api/v3/exchangeInfo", timeout=60, quiet=True) or {}
    return {
        s.get("symbol") for s in (d.get("symbols") or [])
        if s.get("status") == "TRADING" and str(s.get("symbol") or "").endswith("USDT")
    }


def _binance_futures_symbols(cfg: dict) -> set[str]:
    """币安 USDT 永续（能开合约的币）。"""
    base = str(cfg["market"].get("binance_futures_base") or "https://fapi.binance.com").rstrip("/")
    d = _safe_get(f"{base}/fapi/v1/exchangeInfo", timeout=30, quiet=True) or {}
    return {
        s.get("symbol") for s in (d.get("symbols") or [])
        if s.get("status") == "TRADING"
        and str(s.get("contractType") or "") == "PERPETUAL"
        and str(s.get("quoteAsset") or "") == "USDT"
    }


def _okx_swap_symbols(cfg: dict) -> set[str]:
    d = _safe_get(f"{OKX_BASE}/api/v5/public/instruments", {"instType": "SWAP"}, timeout=20, quiet=True) or {}
    return {
        str(t["instId"]).replace("-USDT-SWAP", "") + "USDT"
        for t in (d.get("data") or [])
        if str(t.get("instId") or "").endswith("-USDT-SWAP") and t.get("state") == "live"
    }


def _bybit_linear_symbols(cfg: dict) -> set[str]:
    d = _safe_get(f"{BYBIT_BASE}/v5/market/instruments-info",
                  {"category": "linear", "limit": 1000}, timeout=20, quiet=True) or {}
    return {
        t.get("symbol") for t in ((d.get("result") or {}).get("list") or [])
        if str(t.get("symbol") or "").endswith("USDT") and t.get("status") == "Trading"
    }


def fetch_tradable(cfg: dict) -> dict[str, list[str]]:
    """{symbol: [能下单的交易所...]}。缓存一天，避免每轮拉 18MB 的 exchangeInfo。"""
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    cache: dict = {}
    if TRADABLE_CACHE.exists():
        try:
            cache = json.loads(TRADABLE_CACHE.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            cache = {}
    if cache.get("date") == today and cache.get("ver") == TRADABLE_VER and cache.get("map"):
        return cache["map"]

    m: dict[str, list[str]] = {}
    for name, fn in (("币安现货", _binance_spot_symbols), ("币安合约", _binance_futures_symbols),
                     ("欧易", _okx_swap_symbols), ("Bybit", _bybit_linear_symbols)):
        try:
            got = fn(cfg)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 拉 {name} 可交易列表失败：{err}")
            got = set()
        print(f"可下单白名单 · {name}：{len(got)} 个 USDT 交易对")
        for sym in got:
            m.setdefault(sym, []).append(name)
    if m:
        try:
            TRADABLE_CACHE.parent.mkdir(parents=True, exist_ok=True)
            TRADABLE_CACHE.write_text(
                json.dumps({"date": today, "ver": TRADABLE_VER, "map": m}, ensure_ascii=False),
                encoding="utf-8")
        except OSError:
            pass
    return m


def _binance_spot_24h(cfg: dict) -> dict[str, float]:
    """币安现货 24h 涨幅，用于和 Gate 交叉校验（单源数据错了不推）。"""
    d = _safe_get(f"{cfg['market']['base_url']}/api/v3/ticker/24hr", timeout=25, quiet=True) or []
    out: dict[str, float] = {}
    for t in d:
        try:
            out[t["symbol"]] = float(t["priceChangePercent"])
        except (KeyError, TypeError, ValueError):
            continue
    return out


def probe_sources(cfg: dict) -> int:
    """逐个源探活：能不能拉 ticker + K 线。用来在 GitHub Actions 上确认哪个源可用。"""
    print("=" * 60)
    for src in ("gate_futures", "binance_futures", "binance_spot", "okx_swap", "bybit_linear"):
        c2 = json.loads(json.dumps(cfg))
        c2["market"]["source"] = src
        try:
            tk = fetch_tickers(c2)
            k5 = fetch_klines(c2, "BTCUSDT", "15m", 3)
            print(f"  [{src}] OK · ticker {len(tk)} 个 · 5m K线 {len(k5)} 根"
                  + (f" · 最新 {k5[-1][4]}" if k5 else ""))
        except Exception as err:  # noqa: BLE001
            print(f"  [{src}] FAIL · {str(err)[:160]}")
    for name, fn in (("币安现货列表", _binance_spot_symbols), ("币安合约列表", _binance_futures_symbols),
                     ("欧易永续列表", _okx_swap_symbols),
                     ("Bybit 永续列表", _bybit_linear_symbols)):
        try:
            print(f"  [{name}] OK · {len(fn(cfg))} 个")
        except Exception as err:  # noqa: BLE001
            print(f"  [{name}] FAIL · {str(err)[:160]}")
    print("=" * 60)
    return 0


def screen(tickers: list[dict], cfg: dict, market_map: dict[str, dict]) -> list[dict]:
    f = cfg["filters"]
    # Vol/OI 基线：每个币自己的 30 日中位数。整轮只读一次文件，后面都传引用。
    _VOI_C = _voi_base_load()
    coarse = [t for t in tickers if passes_coarse_filter(t, cfg)]
    raw_n = len(coarse)

    # 可下单白名单：币安/欧易/Bybit 能交易的正常放行。
    # 两个例外，都必须留到分析阶段：
    #  1) 股票代币：Gate 独有产品，按白名单剔等于整个品类屏蔽
    #  2) 标注型口子：小所独有的强妖币（ZETA 这类），Vol/OI 和成交额都够凶的才留，
    #     卡片上标「仅 Gate 可下单」，让主人自己决定要不要在别处找替代
    if f.get("tradable_required", True):
        allowed = fetch_tradable(cfg)
        if allowed:
            _q = len(cfg["market"]["quote_asset"])
            _allow_minor = bool(f.get("allow_non_major_yao", True))
            _min_qv = float(f.get("non_major_min_quote_volume", 10_000_000))
            dropped, minor = [], []
            kept: list[dict] = []
            for t in coarse:
                sym = t["symbol"]
                base = sym[:-_q]
                if sym in allowed or _is_stock(base):
                    kept.append(t)
                    continue
                # 小所独有：用 ticker 自带的额和持仓量做零成本预筛，够凶才放进来
                _qv = float(t.get("_gate_qv") or t.get("quoteVolume") or 0)
                _oi = float(t.get("_gate_oi") or t.get("openInterest") or 0)
                _voi = (_qv / _oi) if _oi > 0 else 0.0
                _vok2, _vtxt2 = _voi_gate(_voi, sym, f, _VOI_C)
                if _allow_minor and _qv >= _min_qv and _vok2:
                    t["_gate_only"] = True
                    kept.append(t)
                    minor.append(f"{sym}({_vtxt2})")
                else:
                    dropped.append(sym)
            coarse = kept
            if dropped:
                print(f"  白名单剔除 {len(dropped)} 个（币安/欧易/Bybit 都没有）："
                      + "、".join(dropped[:8]) + ("…" if len(dropped) > 8 else ""))
            if minor:
                print(f"  [小所独有] 保留 {len(minor)} 个强妖币（标注「仅 Gate」）：" + "、".join(minor[:5]))

    # 交叉校验：主源涨幅和币安现货差太多 → 数据可疑，跳过
    if f.get("cross_check_enabled", True) and coarse and _market_source(cfg) != "binance_spot":
        ref = _binance_spot_24h(cfg)
        if ref:
            keep = []
            for t in coarse:
                r = ref.get(t["symbol"])
                if r is None:
                    keep.append(t)
                    continue
                diff = abs(float(t["priceChangePercent"]) - r)
                if diff > float(f.get("cross_check_max_diff_pct", 15)):
                    print(f"  [skip] {t['symbol']} 主源 24h {float(t['priceChangePercent']):+.1f}% "
                          f"vs 币安现货 {r:+.1f}%，偏差 {diff:.1f}% 过大，疑似数据异常")
                    continue
                keep.append(t)
            coarse = keep
    coarse.sort(key=lambda x: float(x["quoteVolume"]), reverse=True)
    limit = int(f.get("funnel_prefilter_limit") or 0) or int(f["candidate_limit"])
    if limit > 0 and len(coarse) > limit:
        # 候选池按「妖币优先」入池：真妖币成交额小，纯按成交额降序会被 BTC/ETH 这类挤光，
        # 15m 异动根本轮不到它们。改成 Vol/OI 高的先占 2/3 名额，成交额大的补 1/3。
        _voi_min_oi = float(f.get("candidate_voi_min_oi_usd", 50_000))

        def _voi(t: dict) -> float:
            oi = float(t.get("openInterest") or 0)
            qv = float(t.get("quoteVolume") or 0)
            return qv / oi if oi >= _voi_min_oi else 0.0

        _quota = int(f.get("candidate_voi_quota") or 0) or max(1, limit * 2 // 3)
        by_voi = sorted(coarse, key=_voi, reverse=True)[:_quota]
        merged: list[dict] = []
        seen: set[str] = set()
        for t in by_voi + coarse:
            if t["symbol"] in seen:
                continue
            seen.add(t["symbol"])
            merged.append(t)
            if len(merged) >= limit:
                break
        coarse = merged
        print(f"  候选池 {len(merged)} 个：Vol/OI 优先 {len(by_voi)} 个 + 成交额补足")

    # 2026-12-14 主人要求：币安涨幅榜/跌幅榜前 100 纳入监控。
    # 独立配额补在候选池定型之后，不跟妖币抢名额；进不进分析还是看 15m/1h 那套判定。
    _mv = pick_rank_movers(tickers, cfg)
    if _mv:
        _has = {t["symbol"] for t in coarse}
        _new = [t for t in _mv if t["symbol"] not in _has]
        if _new:
            coarse.extend(_new)
            print("  榜单通道补入 %d 个（涨/跌榜前 %d 名）"
                  % (len(_new), int(f.get("rank_movers_top", 100) or 0)))

    # 候选池里缺基线/过期的币补算（每轮限个数，别把请求预算吃光）
    try:
        refresh_voi_base(cfg, [t["symbol"] for t in coarse[:80]],
                         limit=int(f.get("voi_base_refresh_per_round", 12) or 0))
        global _VOI_CACHE
        _VOI_CACHE = None
        _VOI_C = _voi_cache()
        _ctrl_cache_reset()
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] Vol/OI 基线刷新失败：{str(err)[:100]}")

    funnel = bool(f.get("funnel_enabled", True))
    stats = {"coarse": len(coarse), "triggered": 0, "analysed": 0, "raw": raw_n}
    hits: list[dict] = []

    # 第一层漏斗并发拉 15m K 线（顺序拉 100+ 个币太慢，会拖垮一轮 cron）
    def _pull(t: dict):
        try:
            return t, fetch_klines(cfg, t["symbol"], "15m", 120)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 拉取 {t['symbol']} 15m K线失败：{err}")
            return t, None

    workers = max(1, int(f.get("funnel_workers", 8)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        prefetched = list(pool.map(_pull, coarse))

    for t, k5 in prefetched:
        sym = t["symbol"]
        base = sym[: -len(cfg["market"]["quote_asset"])]
        _mi = market_map.get(base) or {}
        mcap = _mi.get("market_cap") or None
        if not k5:
            continue

        # 妖币通道：Vol/OI 异常高说明庄家在疯狂对倒，这类币在潜伏期本来就没有 15m 异动，
        # 用「有没有异动」卡它等于把真妖币全筛掉。对倒强度够的直接进分析，交给 _stage 判阶段。
        _oi_t = float(t.get("_gate_oi") or t.get("openInterest") or 0)
        _qv_t = float(t.get("_gate_qv") or t.get("quoteVolume") or 0)
        _voi_t = (_qv_t / _oi_t) if _oi_t > 0 else 0.0
        _is_stk = _is_stock(base)
        # 股票代币不走妖币通道：它们的 Vol/OI 天然偏高（做市商对冲口径），
        # 放进来等于绕过自己的量能门槛，缩量也会被硬拉进分析
        _yao_ok, _yao_txt = _voi_gate(_voi_t, sym, f, _VOI_C)
        is_yao = _yao_ok and not _is_stk
        # 榜单通道：24h 已经在榜上，15m 这一刻没新异动是常态，不能拿异动门槛把它筛掉
        is_rank = bool(t.get("_rank_side"))

        # 第一层：15m 量价不达标且不是妖币通道 → 直接跳过，不拉 1h、不体检、不搜消息
        # 股票代币走自己的触发门槛（正股口径），不用山寨币的 2.5%
        if funnel and not is_yao and not is_rank:
            _trig = stock_trigger_scan(cfg, k5) if _is_stk else trigger_scan(cfg, k5)
            if not _trig:
                continue
            if _is_stk:
                print(f"  [股票通道] {sym} 15m {_trig['change_5m']:+.2f}% 量比 {_trig['vol_ratio_5m']:.1f}×"
                      f"（{_trig['mode']}）")
        stats["triggered"] += 1

        try:
            k1h = fetch_klines(cfg, sym, "1h", 60)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 拉取 {sym} 1h K线失败：{err}")
            continue
        hit = analyse_symbol(t, k5, k1h, cfg, mcap, force=(is_yao or is_rank))
        if hit:
            hit["name"] = _mi.get("name") or base
            hit["is_stock"] = _is_stk
            hit["gate_only"] = bool(t.get("_gate_only"))
            hit["oi_usd_ticker"] = _oi_t
            hit["yao_channel"] = is_yao
            if t.get("_rank_side"):
                hit["rank_side"] = t["_rank_side"]
                hit["rank_pos"] = t.get("_rank_pos")
                hit["rank_chg"] = t.get("_rank_chg")
                hit["logic"] = ("【%s第 %d｜24h %+.1f%%】" % (
                    t["_rank_side"], int(t.get("_rank_pos") or 0),
                    float(t.get("_rank_chg") or 0))) + str(hit.get("logic") or "")
            if is_yao:
                print(f"  [妖币通道] {sym} {_yao_txt}（无异动也进分析）")
            hits.append(hit)
            stats["analysed"] += 1

    hits.sort(key=lambda x: abs(x["change_15m"]), reverse=True)
    RUN_STATS.update({"skip": False, "coarse": stats["coarse"], "triggered": stats["triggered"],
                      "analysed": stats["analysed"]})
    print(
        f"漏斗：粗筛 {stats['coarse']}（原始 {stats.get('raw', stats['coarse'])}） → 15m 触发 {stats['triggered']}"
        f" → 成立 {stats['analysed']}（拦截 {stats['coarse'] - stats['triggered']} 个）"
    )
    return hits


# ---------------------------------------------------------------------------
# 合约安全体检（GoPlus）
def stock_trigger_scan(cfg: dict, k15: list) -> dict | None:
    """股票代币专用第一层：门槛按正股口径，不能套山寨币的 2.5%。

    正股日内涨 2% 已经是异动级别，代币 15m 涨 2.5% 几乎只有财报日才有。
    这里用「15m 涨跌 >= trigger_pct 且量比 >= trigger_vol_ratio」或「突破前 8 根区间 + 温和放量」。
    """
    f = cfg["filters"].get("stock_token") or {}
    if not k15 or len(k15) < 12:
        return None
    closed = k15[:-1]
    cur = closed[-1]
    try:
        o, c, v = float(cur[1]), float(cur[4]), float(cur[5])
        base = _avg([float(k[5]) for k in closed[-9:-1]])
        prev_hi = max(float(k[2]) for k in closed[-9:-1])
        prev_lo = min(float(k[3]) for k in closed[-9:-1])
    except (TypeError, ValueError, IndexError):
        return None
    if base <= 0 or o <= 0:
        return None
    chg = (c / o - 1) * 100
    ratio = v / base
    need_pct = float(f.get("trigger_pct", 0.8))
    need_vr = float(f.get("trigger_vol_ratio", 1.5))
    if abs(chg) >= need_pct and ratio >= need_vr:
        return {"change_5m": chg, "vol_ratio_5m": ratio, "mode": "stock"}
    # 突破区间：价格站上前 8 根高点（做多）或跌破低点（做空），量能只要不缩就认
    if ratio >= 1.2 and c > prev_hi and prev_hi > 0:
        return {"change_5m": chg, "vol_ratio_5m": ratio, "mode": "stock_break_up"}
    if ratio >= 1.2 and c < prev_lo and prev_lo > 0:
        return {"change_5m": chg, "vol_ratio_5m": ratio, "mode": "stock_break_down"}
    return None


# ---------------------------------------------------------------------------
def coingecko_platforms(cfg: dict, coin_id: str) -> dict[str, str]:
    if not coin_id:
        return {}
    data = _safe_get(
        f"{cfg['enrich']['coingecko_base_url']}/coins/{coin_id}",
        {
            "localization": "false",
            "tickers": "false",
            "market_data": "false",
            "community_data": "false",
            "developer_data": "false",
        },
        timeout=15,
    )
    if not data:
        return {}
    return {k: v for k, v in (data.get("platforms") or {}).items() if v}


def goplus_check(cfg: dict, chain_id: int, address: str) -> dict | None:
    data = _safe_get(
        f"{cfg['enrich']['goplus_base_url']}/api/v1/token_security/{chain_id}",
        {"contract_addresses": address.lower()},
        timeout=15,
    )
    if not data or data.get("code") != 1:
        return None
    return (data.get("result") or {}).get(address.lower())


def assess_security(hit: dict, cfg: dict, market_map: dict[str, dict]) -> None:
    """给 hit 补充 risk_level / risk_detail / risk_high。"""
    hit["risk_level"] = "未检测"
    hit["risk_detail"] = ""
    hit["risk_high"] = False

    if not cfg["enrich"]["goplus_enabled"]:
        hit["risk_detail"] = "已关闭合约体检"
        return

    coin = market_map.get(hit["base"]) or {}
    time.sleep(float(cfg["enrich"].get("coingecko_delay", 1.5)))
    platforms = coingecko_platforms(cfg, coin.get("id", ""))
    if not platforms:
        hit["risk_detail"] = "未匹配到链上合约，跳过体检"
        return

    for platform, address in platforms.items():
        chain_id = CHAIN_IDS.get(platform)
        if not chain_id or not address:
            continue
        sec = goplus_check(cfg, chain_id, address)
        if not sec:
            continue

        flags: list[str] = []
        if str(sec.get("is_honeypot")) == "1":
            hit["risk_level"] = "貔貅（拦截）"
            hit["risk_high"] = True
            flags.append("貔貅盘，买入无法卖出")
        if str(sec.get("is_mintable")) == "1":
            if hit["risk_level"] in ("未检测", "安全"):
                hit["risk_level"] = "警惕增发"
            flags.append("可增发")
        if str(sec.get("is_open_source")) == "0":
            if hit["risk_level"] in ("未检测", "安全"):
                hit["risk_level"] = "未开源（谨慎）"
            flags.append("合约未开源")
        if str(sec.get("cannot_sell_all")) == "1":
            flags.append("无法全额卖出")
        buy_tax = sec.get("buy_tax")
        sell_tax = sec.get("sell_tax")
        try:
            # 买入税同样吃利润，一起算；买卖双边加起来 >=10% 就提示
            if buy_tax is not None and float(buy_tax) >= 0.1:
                flags.append(f"买入税 {float(buy_tax) * 100:.0f}%")
                hit["risk_high"] = hit["risk_high"] or float(buy_tax) >= 0.2
            if sell_tax is not None and float(sell_tax) >= 0.1:
                flags.append(f"卖出税 {float(sell_tax) * 100:.0f}%")
                hit["risk_high"] = hit["risk_high"] or float(sell_tax) >= 0.2
        except (TypeError, ValueError):
            pass

        if hit["risk_level"] == "未检测":
            hit["risk_level"] = "安全"
        hit["risk_detail"] = f"{platform} · " + ("，".join(flags) if flags else "未发现高危项")
        return

    hit["risk_detail"] = "GoPlus 未返回该合约数据"


# ---------------------------------------------------------------------------
# 消息面（可选：需要搜索 API Key）
# ---------------------------------------------------------------------------
def _news_search(cfg: dict, query: str) -> list[dict]:
    e = cfg["enrich"]
    provider = (e.get("news_provider") or "auto").lower()
    timeout = e["news_timeout"]

    serper = os.environ.get("SERPER_API_KEY", "").strip()
    tavily = os.environ.get("TAVILY_API_KEY", "").strip()
    bocha = os.environ.get("BOCHA_API_KEY", "").strip()

    if provider in ("auto", "serper") and serper:
        try:
            resp = SESSION.post(
                "https://google.serper.dev/search",
                headers={"X-API-KEY": serper, "Content-Type": "application/json"},
                json={"q": query, "tbs": "qdr:d", "num": 10},
                timeout=timeout,
            )
            if resp.status_code >= 400:
                raise RuntimeError(f"{resp.status_code} {resp.url} -> {resp.text[:200]}")
            return [
                {"title": i.get("title", ""), "source": i.get("source") or i.get("link", "")}
                for i in (resp.json().get("organic") or [])
            ]
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] Serper 搜索失败：{err}")

    if provider in ("auto", "tavily") and tavily:
        try:
            resp = SESSION.post(
                "https://api.tavily.com/search",
                json={
                    "api_key": tavily,
                    "query": query,
                    "topic": "news",
                    "days": 1,
                    "max_results": 10,
                },
                timeout=timeout,
            )
            if resp.status_code >= 400:
                raise RuntimeError(f"{resp.status_code} {resp.url} -> {resp.text[:200]}")
            return [
                {"title": i.get("title", ""), "source": i.get("url", "")}
                for i in (resp.json().get("results") or [])
            ]
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] Tavily 搜索失败：{err}")

    if provider in ("auto", "bocha") and bocha:
        try:
            resp = SESSION.post(
                "https://api.bochaai.com/v1/web-search",
                headers={"Authorization": f"Bearer {bocha}", "Content-Type": "application/json"},
                json={"query": query, "freshness": "oneDay", "count": 10, "summary": False},
                timeout=timeout,
            )
            if resp.status_code >= 400:
                raise RuntimeError(f"{resp.status_code} {resp.url} -> {resp.text[:200]}")
            pages = (((resp.json().get("data") or {}).get("webPages") or {}).get("value")) or []
            return [{"title": p.get("name", ""), "source": p.get("siteName", "")} for p in pages]
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 博查搜索失败：{err}")

    return []


def fetch_binance_announcements(cfg: dict) -> list[dict]:
    """币安公告中心（新币上架 / 最新动态），公开接口，无需 Key。"""
    e = cfg["enrich"]
    if not e.get("binance_announce_enabled", True):
        return []
    urls = [
        "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query",
        "https://www.binance.com/bapi/composite/v2/public/cms/article/list/query",
    ]
    params = {"type": 1, "pageNo": 1, "pageSize": 20}
    last = ""
    for url in urls:
        try:
            resp = SESSION.get(url, params=params, timeout=e["news_timeout"],
                               headers={"Accept": "application/json", "lang": "en"})
            if resp.status_code >= 400:
                last = f"HTTP {resp.status_code}"
                continue
            payload = resp.json() or {}
            data = payload.get("data") or {}
            out: list[dict] = []
            for cat in data.get("catalogs") or []:
                for art in cat.get("articles") or []:
                    title = (art.get("title") or "").strip()
                    if title:
                        out.append({"title": title, "catalog": cat.get("catalogName") or "最新"})
            for art in data.get("articles") or []:
                title = (art.get("title") or "").strip()
                if title:
                    out.append({"title": title, "catalog": art.get("catalogName") or "最新"})
            if out:
                return out
            last = f"code={payload.get('code')} keys={list(data.keys())[:5]}"
        except Exception as err:  # noqa: BLE001
            last = str(err)
    if last:
        print(f"  [warn] 币安公告未取到内容：{last}")
    return []


def fetch_tree_news(cfg: dict) -> list[str]:
    """Tree News 快讯频道（公开网页版，无需 Key），取最近若干条。"""
    e = cfg["enrich"]
    if not e.get("tree_news_enabled", True):
        return []
    channel = e.get("tree_news_channel") or "TreeNewsFeed"
    try:
        resp = SESSION.get(f"https://t.me/s/{channel}", timeout=e["news_timeout"])
        if resp.status_code >= 400:
            return []
        body = resp.text
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] Tree News 抓取失败：{err}")
        return []
    blocks = re.findall(r'tgme_widget_message_text[^>]*>(.*?)</div>', body, re.S)
    out: list[str] = []
    for b in blocks[-40:]:
        txt = re.sub(r"<br\s*/?>", " ", b)
        txt = re.sub(r"<[^>]+>", "", txt)
        txt = html_unescape(txt).strip()
        txt = re.sub(r"\s+", " ", txt)
        if txt:
            out.append(txt)
    return out


def fetch_rss_news(cfg: dict) -> list[tuple[str, str]]:
    """免费 RSS 新闻源（主流加密媒体，无需 Key），返回 [(标题, 来源)]。"""
    e = cfg["enrich"]
    if not e.get("rss_enabled", True):
        return []
    out: list[tuple[str, str]] = []
    for feed in e.get("rss_feeds") or []:
        if "::" not in feed:
            continue
        name, url = feed.split("::", 1)
        try:
            resp = SESSION.get(url, timeout=e["news_timeout"],
                               headers={"User-Agent": "Mozilla/5.0 (compatible; crypto-alert-bot)"})
            if resp.status_code >= 400:
                continue
            items = re.findall(r"<item[^>]*>(.*?)</item>", resp.text, re.S)[:25]
            if not items:
                items = re.findall(r"<entry[^>]*>(.*?)</entry>", resp.text, re.S)[:25]
            for it in items:
                m = re.search(r"<title[^>]*>(.*?)</title>", it, re.S)
                if not m:
                    continue
                title = html_unescape(re.sub(r"<[^>]+>", "", m.group(1))).strip()
                title = re.sub(r"\s+", " ", title)
                if title:
                    out.append((title, f"{name} RSS"))
        except Exception:  # noqa: BLE001
            continue
    return out


def fetch_cryptopanic(cfg: dict, base: str) -> dict | None:
    """CryptoPanic 社区情绪投票，需要 CRYPTOPANIC_TOKEN（免费档即可）。"""
    e = cfg["enrich"]
    token = os.environ.get("CRYPTOPANIC_TOKEN", "").strip()
    if not e.get("cryptopanic_enabled", True) or not token:
        return None
    try:
        resp = SESSION.get(
            "https://cryptopanic.com/api/v1/posts/",
            params={"auth_token": token, "currencies": base, "public": "true", "kind": "news"},
            timeout=e["news_timeout"],
        )
        if resp.status_code >= 400:
            print(f"  [warn] CryptoPanic 返回 {resp.status_code}")
            return None
        results = (resp.json() or {}).get("results") or []
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] CryptoPanic 抓取失败：{err}")
        return None
    pos = neg = imp = 0
    titles: list[str] = []
    for post in results[:10]:
        votes = post.get("votes") or {}
        pos += int(votes.get("positive") or 0)
        neg += int(votes.get("negative") or 0)
        imp += int(votes.get("important") or 0)
        if post.get("title"):
            titles.append(post["title"])
    return {"pos": pos, "neg": neg, "important": imp, "titles": titles}


def _kw_hits(blob: str, words: list[str]) -> list[str]:
    return [w for w in words if w.lower() in blob]


def list_bot_chats(cfg: dict) -> int:
    """列出机器人所在的所有群（用于核对 chat_id）。"""
    token = _get_tenant_token(cfg)
    base = cfg["feishu"]["open_base_url"]
    page = ""
    total = 0
    while True:
        params = {"page_size": 50}
        if page:
            params["page_token"] = page
        resp = SESSION.get(
            f"{base}/open-apis/im/v1/chats",
            params=params,
            headers={"Authorization": f"Bearer {token}"},
        )
        payload = resp.json() or {}
        if payload.get("code") != 0:
            print(f"HTTP {resp.status_code} code={payload.get('code')} msg={payload.get('msg')}")
            print(resp.text[:300])
            return 1
        data = payload.get("data") or {}
        for item in data.get("items") or []:
            total += 1
            print(f"  {item.get('chat_id')}  {item.get('name')}  members={item.get('member_count')}")
        page = data.get("page_token") or ""
        if not data.get("has_more"):
            break
    print(f"共 {total} 个群")
    return 0


def add_bot_to_extra(cfg: dict) -> int:
    """尝试用应用自身 token 把机器人拉进附加群（需要 im:chat.members:write_only）。"""
    chat_id = os.environ.get(cfg["feishu"]["extra_chat_id_env"], "").strip()
    app_id = os.environ.get(cfg["feishu"]["app_id_env"], "").strip()
    if not chat_id:
        print("未配置附加群 chat_id，跳过。")
        return 1
    token = _get_tenant_token(cfg)
    base = cfg["feishu"]["open_base_url"]
    resp = SESSION.post(
        f"{base}/open-apis/im/v1/chats/{chat_id}/members",
        params={"member_id_type": "app_id"},
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        json={"id_list": [app_id]},
    )
    print(f"HTTP {resp.status_code} -> {resp.text[:400]}")
    return 0 if resp.status_code < 400 and (resp.json() or {}).get("code") == 0 else 1


def fetch_open_interest(cfg: dict, symbol: str) -> dict | None:
    """合约持仓量 5m 变化。优先 Binance 合约接口（美国 IP 会被 451 拦），失败回落 Gate。"""
    base = symbol[: -len(cfg["market"]["quote_asset"])]
    timeout = cfg["enrich"]["news_timeout"]

    # 1) Binance 合约（原生，但美国 IP 被墙）
    data = _safe_get(
        "https://fapi.binance.com/futures/data/openInterestHist",
        {"symbol": symbol, "period": "5m", "limit": 6},
        timeout=timeout,
        quiet=True,   # 美国 IP 固定 451，属预期降级，不刷日志
    )
    if isinstance(data, list) and len(data) >= 2:
        try:
            seq = [float(x["sumOpenInterest"]) for x in data]
            if seq[0] > 0:
                return {"change_pct": (seq[-1] / seq[0] - 1) * 100, "source": "Binance", "short_liq": 0.0, "long_liq": 0.0}
        except Exception:  # noqa: BLE001
            pass

    # 2) Gate 永续（含多空清算量，可交叉验证空头挤压）
    rows = None
    try:
        resp = SESSION.get(
            "https://api.gateio.ws/api/v4/futures/usdt/contract_stats",
            params={"contract": f"{base}_USDT", "interval": "15m", "limit": 200},
            timeout=timeout,
        )
        if resp.status_code < 400:
            rows = resp.json()
        elif "CONTRACT_NOT_FOUND" not in resp.text:
            print(f"  [warn] Gate 持仓量失败：{resp.status_code} {resp.text[:120]}")
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] Gate 持仓量请求失败：{err}")
    if isinstance(rows, list) and len(rows) >= 2:
        try:
            rows = sorted(rows, key=lambda r: int(r.get("time") or 0))
            seq = [float(r["open_interest"]) for r in rows]
            if seq[0] > 0:
                last = rows[-1]
                first = rows[0]

                def _f(row, key):
                    try:
                        val = row.get(key)
                        return float(val) if val not in (None, "") else None
                    except (TypeError, ValueError):
                        return None

                # 再拉一条日线序列，用于 1d 维度的大户双多空比与 OI 变化
                rows1d = []
                try:
                    resp1 = SESSION.get(
                        "https://api.gateio.ws/api/v4/futures/usdt/contract_stats",
                        params={"contract": f"{base}_USDT", "interval": "1d", "limit": 10},
                        timeout=timeout,
                    )
                    if resp1.status_code < 400:
                        r1 = resp1.json()
                        if isinstance(r1, list):
                            rows1d = sorted(r1, key=lambda r: int(r.get("time") or 0))
                except Exception:  # noqa: BLE001
                    rows1d = []
                def _num(row, key):
                    try:
                        val = row.get(key)
                        return float(val) if val not in (None, "") else None
                    except (TypeError, ValueError):
                        return None

                oi_now = _num(last, "open_interest")
                oi_usd = _num(last, "open_interest_usd")
                tl = _num(last, "top_long_size")
                ts_ = _num(last, "top_short_size")
                # 控盘率原料：前 N 名大户持仓 / 全市场持仓
                top_share = None
                if oi_now and oi_now > 0 and (tl is not None or ts_ is not None):
                    top_share = ((tl or 0) + (ts_ or 0)) / oi_now
                return {
                    "change_pct": (seq[-1] / seq[0] - 1) * 100,
                    "source": "Gate",
                    "rows5m": rows,
                    "rows1d": rows1d,
                    "oi_usd": oi_usd,
                    "oi": oi_now,
                    "top_long_size": tl,
                    "top_short_size": ts_,
                    "top_share": top_share,
                    "long_users": _num(last, "long_users"),
                    "short_users": _num(last, "short_users"),
                    "short_liq": sum(float(r.get("short_liq_size") or 0) for r in rows),
                    "long_liq": sum(float(r.get("long_liq_size") or 0) for r in rows),
                    "top_lsr": _f(last, "top_lsr_account"),
                    "top_lsr_prev": _f(rows[-4] if len(rows) >= 4 else first, "top_lsr_account"),
                    "top_lsr_size": _f(last, "top_lsr_size"),
                    "taker_ratio": _median([x for x in (_f(r, "lsr_taker") for r in rows) if x and 0 < x <= 5]),
                    "funding": _f(last, "last_funding_rate"),
                    "long_liq_usd": sum(float(r.get("long_liq_usd") or 0) for r in rows),
                    "short_liq_usd": sum(float(r.get("short_liq_usd") or 0) for r in rows),
                }
        except Exception:  # noqa: BLE001
            pass

    # 3) Bybit 永续兜底（覆盖 Gate 没上合约的币）
    try:
        resp = SESSION.get(
            "https://api.bybit.com/v5/market/open-interest",
            params={"category": "linear", "symbol": f"{base}USDT", "intervalTime": "5min", "limit": 6},
            timeout=timeout,
        )
        if resp.status_code < 400:
            rows = ((resp.json() or {}).get("result") or {}).get("list") or []
            if len(rows) >= 2:
                rows = sorted(rows, key=lambda r: int(r.get("timestamp") or 0))
                seq = [float(r["openInterest"]) for r in rows]
                if seq[0] > 0:
                    return {
                        "change_pct": (seq[-1] / seq[0] - 1) * 100,
                        "source": "Bybit",
                        "short_liq": 0.0,
                        "long_liq": 0.0,
                    }
    except Exception:  # noqa: BLE001
        pass
    return None


def assess_oi(hit: dict, cfg: dict) -> None:
    """合约持仓量激增 + 现货没量 → 疑似空头挤压/诱多，写入 traps。"""
    f = cfg["filters"]
    hit["oi_change"] = None
    if not f.get("oi_enabled", True):
        return
    oi = fetch_open_interest(cfg, hit["symbol"])
    if not oi:
        return
    hit["oi_change"] = oi["change_pct"]
    hit["oi_source"] = oi["source"]
    hit["top_lsr"] = oi.get("top_lsr")
    hit["top_lsr_prev"] = oi.get("top_lsr_prev")
    hit["top_lsr_size"] = oi.get("top_lsr_size")
    hit["taker_ratio"] = oi.get("taker_ratio")
    if oi.get("rows5m"):
        bars = {
            "m15": int(cfg["filters"].get("tf_bars_15m", 3)),
            "h1": int(cfg["filters"].get("tf_bars_1h", 3)),
            "d1": int(cfg["filters"].get("tf_bars_1d", 7)),
        }
        hit["oi_tf"] = _oi_multi_tf(oi["rows5m"], oi.get("rows1d") or [], bars)
    hit["liq_long_usd"] = oi.get("long_liq_usd")
    hit["liq_short_usd"] = oi.get("short_liq_usd")
    hit["oi_usd"] = oi.get("oi_usd")
    hit["oi_raw"] = oi.get("oi")
    hit["top_share"] = oi.get("top_share")
    hit["top_long_size"] = oi.get("top_long_size")
    hit["top_short_size"] = oi.get("top_short_size")
    hit["long_users"] = oi.get("long_users")
    hit["short_users"] = oi.get("short_users")
    if oi.get("funding") is not None:
        hit["funding_rate"] = oi["funding"]
    fake = f["fake_volume_ratio"]
    if oi["change_pct"] >= f["oi_spike_pct"] and (
        hit["vol_ratio_5m"] < fake or hit["vol_ratio"] < fake
    ):
        hit.setdefault("traps", []).append(
            f"持仓量 5m +{oi['change_pct']:.1f}%（{oi['source']}）但现货没放量，疑似空头挤压/诱多"
        )
    elif oi["short_liq"] > oi["long_liq"] * 2 and oi["short_liq"] > 0:
        hit.setdefault("notes", []).append(
            f"近 30 分钟空头清算 {oi['short_liq']:.0f} 张 > 多头 {oi['long_liq']:.0f} 张，空头挤压"
        )


def diag_sources(cfg: dict) -> None:
    """自检各消息源的连通性（排查区域封锁 / 接口改版）。"""
    probe = [
        "https://www.binance.com/bapi/composite/v1/public/cms/article/list/query?type=1&pageNo=1&pageSize=5",
        "https://www.binance.com/bapi/apex/v1/public/apex/cms/article/list/query?type=1&pageNo=1&pageSize=5",
        "https://www.binance.com/en/support/announcement",
        "https://api.allorigins.win/raw?url=https%3A%2F%2Fwww.binance.com%2Fbapi%2Fcomposite%2Fv1%2Fpublic%2Fcms%2Farticle%2Flist%2Fquery%3Ftype%3D1%26pageNo%3D1%26pageSize%3D5",
        "https://t.me/s/BinanceAnnouncements",
        "https://t.me/s/binance_announcements",
    ]
    for url in probe:
        try:
            resp = SESSION.get(url, timeout=12, headers={"Accept": "*/*"})
            print(f"[diag] {resp.status_code} len={len(resp.content)} {url[:70]}")
            if "bapi" in url and resp.status_code < 400:
                print(f"       body: {resp.text[:400]}")
        except Exception as err:  # noqa: BLE001
            print(f"[diag] ERR {url[:60]} -> {err}")


def assess_resonance(hit: dict) -> None:
    """消息面 × 量能 共振判定。"""
    level = hit.get("news_level") or "无"
    up_volume = hit["vol_ratio"] >= 1.5
    if level == "重大利好":
        if up_volume and not hit.get("traps"):
            hit["resonance"] = "强烈做多"
        else:
            hit["resonance"] = "诱多风险"
    elif level == "重大利空":
        hit["resonance"] = "强烈做空" if hit["change_15m"] < 0 else "诱空风险"
    else:
        hit["resonance"] = ""


def score_hit(hit: dict) -> int:
    """异动评分（0-100）：信号类型 + 量能 + 消息面 - 风控扣分。"""
    score = max((TYPE_BASE_SCORE.get(t, 20) for t in hit["types"]), default=20)
    score += min(20.0, hit["vol_ratio"] * 8)
    level = hit.get("news_level")
    if level in ("重大利好", "重大利空"):
        score += 25
    elif level == "多空交织":
        score += 8
    elif level == "一般":
        score += 5
    if hit.get("traps"):
        score -= 10
    if hit.get("resonance") in ("诱多风险", "诱空风险"):
        score -= 15
    if hit.get("risk_high"):
        score -= 30
    return int(max(0, min(100, score)))


# ---------------------------------------------------------------------------
# 宏观鹰鸽姿态（2026-12-12 主人要求：按重要消息动态调，不只看日历）
#
# 为什么要有这个：日历只能给「事件风险折价」（FOMC 前后减仓），给不出方向。
# 官员讲话的口风（通胀是粘性还是回落、要不要急着降息）才是方向——
# 鹰派 = 压风险偏好、对币圈是逆风；鸽派 = 托底。原来模型里没有这一层，
# 等于默认「照着降息预期给多头加分」，这是错的。
#
# 口径：
#   1) 每条消息用词典打分（鹰 +、鸽 −），先扣掉鹰派词组再扫鸽派，
#      避免「不急于降息」被算成鸽（「降息」这个词在里面）。
#   2) 单条证据的 delta = clamp(净分/6, ±0.6) × 来源权重（官方讲话 1.2 / 新闻 1.0）。
#   3) 姿态 = Σ delta × 0.5^(年龄/半衰期)，夹到 [-1, 1]。
#      一条强鹰讲话 ≈ +0.5，两天后剩 ≈ +0.31，一周后剩 ≈ +0.09，自然回中性。
#   4) 落盘 data/macro.json，每轮只追加新证据（按文本指纹去重），
#      删掉这个文件 = 回到中性。
# ---------------------------------------------------------------------------
MACRO_HAWK = (
    ("不急于降息", 3.0), ("不急于加息", 3.0), ("不降息", 2.5),
    ("通胀粘性", 3.0), ("粘性通胀", 3.0), ("sticky inflation", 3.0),
    ("超额需求", 2.5), ("excess demand", 2.5),
    ("加息", 3.0), ("鹰派", 3.0), ("hawkish", 3.0), ("rate hike", 3.0),
    ("higher for longer", 3.0), ("推迟降息", 2.5), ("降息推迟", 2.5),
    ("通胀高于预期", 2.0), ("通胀反弹", 2.0), ("通胀回升", 2.0),
    ("紧缩", 2.0), ("缩表", 2.0), ("taper", 2.0),
    ("限制性", 1.5), ("restrictive", 1.5), ("抗通胀", 1.5),
    ("cpi 超预期", 2.0), ("hot inflation", 2.0), ("inflation concern", 2.0),
)
MACRO_DOVE = (
    # 2026-12-15 补：加息周期的「收尾」说法必须先于「加息」被识别，
    # 否则「市场预期加息在 2027Q1 收尾」会被判成强鹰（只看「加息」两个字）。
    ("加息周期结束", 2.5), ("加息周期收尾", 2.5),
    ("结束加息", 2.5), ("加息结束", 2.5), ("完成加息", 2.0),
    ("收尾", 1.2), ("接近尾声", 1.2),
    ("降息", 2.5), ("鸽派", 3.0), ("dovish", 3.0), ("rate cut", 2.5),
    ("宽松", 2.0), ("qe", 1.5), ("刺激", 1.5),
    ("通胀回落", 2.5), ("通胀降温", 2.5), ("cooling inflation", 2.0),
    ("就业走弱", 2.5), ("失业率上升", 2.5), ("劳动力市场降温", 2.5),
    ("衰退", 1.5), ("经济下行", 1.5), ("硬着陆", 1.5),
    ("降息预期升温", 2.5), ("暂停加息", 2.0), ("停止加息", 2.0),
)
# 来源权重：联储/官方口径的话比媒体标题更重
MACRO_SRC_IMP = {
    "手动": 1.5, "FOMC": 1.5, "Tree News": 1.2,
    # 2026-12-15 加：券商/媒体调查（美银、CME FedWatch 这类）记的是「市场预期」，
    # 不是官方表态。权重压在 RSS 同档，免得一条调查把一串联储讲话的鹰派分全抵消。
    "调查": 1.0,
}


def _macro_path() -> Path:
    return Path(__file__).with_name("data") / "macro.json"


def _macro_load() -> dict:
    p = _macro_path()
    if p.exists():
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
            if isinstance(d, dict):
                d.setdefault("stance", 0.0)
                d.setdefault("evidence", [])
                return d
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] data/macro.json 读不出来（{err}），按中性处理")
    return {"updated_at": "", "stance": 0.0, "evidence": []}


def _macro_save(d: dict) -> None:
    p = _macro_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(d, ensure_ascii=False, indent=1), encoding="utf-8")


def _macro_score_text(text: str) -> tuple[float, list[str]]:
    """返回 (鹰−鸽 净分, 命中词)。

    2026-12-15 改：按词长降序统一扫描，不再「先扫完鹰派再扫鸽派」。
    原因是复合短语必须优先于它的子串——「加息周期结束」是鸽，但旧逻辑会先命中
    鹰派的「加息」+3.0 并把它抹掉，后半截「周期结束」永远匹配不到，一条
    「市场预期加息在 2027Q1 收尾」就被判成强鹰。长词优先能同时照顾
    「不急于降息」「不降息」「降息推迟」这类否定/转折语境。
    """
    t = (text or "").lower()
    net = 0.0
    hits: list[str] = []
    words = sorted(
        [(w, wt, "鹰") for w, wt in MACRO_HAWK] + [(w, wt, "鸽") for w, wt in MACRO_DOVE],
        key=lambda x: (-len(x[0]), x[2]),
    )
    for w, wt, tag in words:
        if w in t:
            net += wt if tag == "鹰" else -wt
            hits.append(tag + ":" + w)
            t = t.replace(w, " ")
    return net, hits


def _macro_scan(texts: list[tuple[str, str]], dry_run: bool = False) -> list[dict]:
    """把新消息按词典打分写进证据池（按文本指纹去重）。返回本轮新增证据。"""
    st = _macro_load()
    seen = {e.get("h") for e in st.get("evidence") or []}
    added: list[dict] = []
    now = datetime.now(TZ_CN)
    for text, src in texts:
        text = (text or "").strip()
        if len(text) < 8:
            continue
        net, hits = _macro_score_text(text)
        if abs(net) < 2.0 or not hits:
            continue
        h = hashlib.md5(text[:200].encode("utf-8")).hexdigest()[:12]
        if h in seen:
            continue
        seen.add(h)
        imp = float(MACRO_SRC_IMP.get(src, 1.0))
        delta = max(-0.6, min(0.6, net / 6.0)) * imp
        added.append({
            "ts": now.isoformat(timespec="seconds"),
            "src": src,
            "tag": "鹰" if delta > 0 else "鸽",
            "delta": round(delta, 3),
            "h": h,
            "text": text[:140],
            "hits": hits[:6],
        })
    if added and not dry_run:
        st["evidence"] = (st.get("evidence") or []) + added
        _macro_save(st)
    return added


def _macro_stance(cfg: dict, dry_run: bool = False, now: datetime | None = None) -> tuple[float, dict]:
    """按半衰期把证据合成姿态 ∈ [-1,1]（正=鹰、负=鸽），顺手淘汰过期证据。"""
    st = _macro_load()
    hl = max(6.0, float(cfg["filters"].get("macro_stance_half_life_h", 72.0)))
    cap = int(cfg["filters"].get("macro_stance_max_evidence", 200))
    now = now or datetime.now(TZ_CN)
    tot = 0.0
    keep: list[dict] = []
    for ev in st.get("evidence") or []:
        try:
            t = datetime.fromisoformat(ev["ts"])
        except Exception:  # noqa: BLE001
            continue
        if t.tzinfo is None:
            t = t.replace(tzinfo=TZ_CN)
        age = max(0.0, (now - t).total_seconds() / 3600.0)
        if age > hl * 24:          # 24 个半衰期后权重 ≈ 0，直接淘汰
            continue
        tot += float(ev.get("delta") or 0.0) * (0.5 ** (age / hl))
        keep.append(ev)
    if len(keep) > cap:
        keep = keep[-cap:]
    # 软饱和：三条鹰派标题不该直接把姿态顶到 +1（硬 clamp 会让一次新闻潮锁死方向）
    stance = max(-1.0, min(1.0, math.tanh(tot * 0.7)))
    st["evidence"] = keep
    st["stance"] = round(stance, 3)
    st["updated_at"] = now.isoformat(timespec="seconds")
    if not dry_run:
        _macro_save(st)
    return stance, st


def _macro_label(stance: float) -> str:
    if stance >= 0.5:
        return "强鹰"
    if stance >= 0.15:
        return "偏鹰"
    if stance <= -0.5:
        return "强鸽"
    if stance <= -0.15:
        return "偏鸽"
    return "中性"


def _macro_round(cfg: dict, dry_run: bool = False) -> float:
    """每轮跑一次：抓宏观消息 → 打分入库 → 合成姿态 → 喂给预测模型。"""
    if not cfg["filters"].get("macro_stance_enabled", True):
        return 0.0
    texts: list[tuple[str, str]] = []
    try:
        for txt in fetch_tree_news(cfg):
            texts.append((txt, "Tree News"))
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 宏观快讯抓取失败：{err}")
    try:
        for title, src in fetch_rss_news(cfg):
            texts.append((title, src))
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 宏观 RSS 抓取失败：{err}")
    added = _macro_scan(texts, dry_run=dry_run)
    stance, st = _macro_stance(cfg, dry_run=dry_run)
    if forecast_mod is not None:
        forecast_mod.set_macro_stance(stance)
    _lab = _macro_label(stance)
    _line = f"  [宏观] 鹰鸽姿态 {stance:+.2f}（{_lab}）｜证据 {len(st.get('evidence') or [])} 条"
    if added:
        _line += f"｜本轮新增 {len(added)} 条：" + "；".join(
            f"{e['tag']}{e['delta']:+.2f}「{e['text'][:28]}」" for e in added[:3])
    print(_line)
    return stance


def assess_news(hit: dict, cfg: dict) -> None:
    e = cfg["enrich"]
    hit["news_level"] = "无"
    hit["news_source"] = ""
    if not e["news_enabled"]:
        hit["news"] = "已关闭消息面检索"
        hit["resonance"] = ""
        hit["score"] = score_hit(hit)
        return

    base = hit["base"]
    if len(base) < int(e.get("news_match_min_len", 3)):
        pattern = None
    else:
        pattern = re.compile(rf"(?<![A-Z0-9]){re.escape(base.upper())}(?![A-Z0-9])")

    found: list[tuple[str, str]] = []   # (标题, 来源)
    sources_ok = 0

    # 1) 币安官方公告（最权威）
    ann = fetch_binance_announcements(cfg)
    if ann:
        sources_ok += 1
    if pattern:
        for art in ann:
            if pattern.search(art["title"].upper()):
                found.append((art["title"], f"币安公告·{art['catalog']}"))

    # 2) Tree News 突发快讯（最快）
    tree = fetch_tree_news(cfg)
    if tree:
        sources_ok += 1
    if pattern:
        for txt in tree:
            if pattern.search(txt.upper()):
                found.append((txt[:120], "Tree News"))

    # 3) CryptoPanic 聚合 + 情绪投票
    cp = fetch_cryptopanic(cfg, base) if pattern else None
    if cp is not None:
        sources_ok += 1
    if cp:
        for title in cp["titles"]:
            if pattern.search(title.upper()):
                found.append((title, "CryptoPanic"))

    # 4) 免费 RSS 主流媒体（无需 Key）
    rss = fetch_rss_news(cfg)
    if rss:
        sources_ok += 1
    if pattern:
        for title, src in rss:
            if pattern.search(title.upper()):
                found.append((title[:120], src))

    # 5) 通用搜索兜底（有 Key 才跑）
    if not found and any(
        os.environ.get(k, "").strip() for k in ("SERPER_API_KEY", "TAVILY_API_KEY", "BOCHA_API_KEY")
    ):
        items = _news_search(cfg, f"{base} 币 新闻 公告")
        for it in items[: cfg["enrich"]["news_max_items"]]:
            if it.get("title"):
                found.append((it["title"], "全网搜索"))

    blob = " ".join(t for t, _ in found).lower()
    bull = _kw_hits(blob, MAJOR_BULL_WORDS)
    bear = _kw_hits(blob, MAJOR_BEAR_WORDS)
    if bull and not bear:
        level = "重大利好"
    elif bear and not bull:
        level = "重大利空"
    elif bull and bear:
        level = "多空交织"
    elif found:
        level = "一般"
    else:
        level = "无"

    # 情绪：CryptoPanic 投票优先，其次关键词
    sentiment = ""
    if cp and (cp["pos"] or cp["neg"]):
        if cp["pos"] > cp["neg"] * 1.2:
            sentiment = f"社区看涨 {cp['pos']}/{cp['neg']}"
        elif cp["neg"] > cp["pos"] * 1.2:
            sentiment = f"社区看跌 {cp['neg']}/{cp['pos']}"
        else:
            sentiment = f"多空分歧 {cp['pos']}/{cp['neg']}"
    if not sentiment and bull and not bear:
        sentiment = "偏利好"
    elif not sentiment and bear and not bull:
        sentiment = "偏利空"

    hit["news_ok"] = sources_ok > 0
    hit["news_level"] = level
    if found:
        title, source = found[0]
        hit["news_source"] = source
        head = title if len(title) <= 60 else title[:60] + "…"
        hit["news"] = f"{sentiment}｜{source}：{head}" if sentiment else f"{source}：{head}"
    elif sentiment:
        hit["news"] = f"{sentiment}｜暂无对应快讯"
    else:
        hit["news"] = "24h 内无对应公告/快讯，偏向纯资金炒作"

    assess_resonance(hit)
    hit["score"] = score_hit(hit)


# ---------------------------------------------------------------------------
# 庄家行为分析（胜率模型 / 短长周期）
# ---------------------------------------------------------------------------
def fetch_daily_stats(cfg: dict, symbol: str) -> dict | None:
    """20 日基准：日均成交额 + 区间高低点（用于量价权重与吸筹/派发判断）。"""
    try:
        k = fetch_klines(cfg, symbol, "1d", 21)
    except Exception:  # noqa: BLE001
        return None
    if not k or len(k) < 15:
        return None
    closed = k[:-1][-20:]
    try:
        vols = [float(x[7]) for x in closed]
        highs = [float(x[2]) for x in closed]
        lows = [float(x[3]) for x in closed]
    except Exception:  # noqa: BLE001
        return None
    return {"vol_avg": _avg(vols), "hi": max(highs), "lo": min(lows), "days": len(closed)}


def fetch_funding_rate(cfg: dict, base: str) -> float | None:
    """Gate 永续资金费率（小数，0.0001 = 0.01%）。"""
    try:
        resp = SESSION.get(
            f"https://api.gateio.ws/api/v4/futures/usdt/contracts/{base}_USDT",
            timeout=cfg["enrich"]["news_timeout"],
        )
        if resp.status_code >= 400:
            return None
        rate = (resp.json() or {}).get("funding_rate")
        if rate is not None:
            return float(rate)
    except Exception:  # noqa: BLE001
        pass
    try:
        resp = SESSION.get(
            "https://api.bybit.com/v5/market/tickers",
            params={"category": "linear", "symbol": f"{base}USDT"},
            timeout=cfg["enrich"]["news_timeout"],
        )
        if resp.status_code < 400:
            rows = ((resp.json() or {}).get("result") or {}).get("list") or []
            if rows and rows[0].get("fundingRate") not in (None, ""):
                return float(rows[0]["fundingRate"])
    except Exception:  # noqa: BLE001
        pass
    return None


MAX_LEV_CACHE: dict[str, float] = {}


def fetch_max_lev(cfg: dict | None, base: str) -> float | None:
    """该币在 Gate 永续能开的最大杠杆（leverage_max）。查不到返回 None。"""
    b = (base or "").upper()
    if not b:
        return None
    if b in MAX_LEV_CACHE:
        return MAX_LEV_CACHE[b]
    host = _gate_base(cfg) if cfg else "https://api.gateio.ws/api/v4"
    timeout = float((cfg or {}).get("enrich", {}).get("news_timeout", 8))
    try:
        resp = SESSION.get(f"{host}/futures/usdt/contracts/{b}_USDT", timeout=timeout)
        if resp.status_code < 400:
            v = (resp.json() or {}).get("leverage_max")
            if v not in (None, ""):
                val = float(v)
                MAX_LEV_CACHE[b] = val
                return val
    except Exception:  # noqa: BLE001
        pass
    return None


def _stop_pct_by_wr(winrate: float, f: dict, min_wr: float = 70.0) -> float:
    """胜率 → 价格止损百分比（10%~30%），与杠杆完全无关。

    止损% = clamp(100 - 胜率, 10, 30)：70% → 30%、80% → 20%、90% 及以上 → 10%。
    连续插值，胜率浮动多少，止损就浮动多少，不会硬跳档。
    predict_only 模式 min_wr 降到 55%；低于门槛返回 0。
    """
    wr = float(winrate or 0)
    if wr < float(min_wr):
        return 0.0
    lo = float(f.get("stop_pct_min", 10.0))
    hi = float(f.get("stop_pct_max", 30.0))
    return float(min(hi, max(lo, 100.0 - wr)))
def _lev_ratio_by_wr(winrate: float, f: dict, min_wr: float = 70.0) -> float:
    """胜率 → 杠杆比例：≥90%→50%、80-90%→40%、70-80%→30%；predict_only 下 ≥min_wr→25%（仅预测用）。"""
    wr = float(winrate or 0)
    tiers = list(f.get("lev_ratio_tiers") or [[90.0, 0.5], [80.0, 0.4], [70.0, 0.3]])
    for wr_min, ratio in tiers:
        if wr >= float(wr_min):
            return float(ratio)
    if float(min_wr) < 70.0 and wr >= float(min_wr):
        return 0.25
    return 0.0


def _plan_lev(hit: dict, f: dict, cfg: dict | None = None, min_wr: float = 70.0) -> int:
    """这笔该开几倍杠杆 = 该币最大杠杆 × 胜率档比例，再受硬上限约束。

    两道约束（取最小）：
      1. max_lev × 25%/30%/40%/50%（胜率越高越敢用）
      2. lev_hard_cap（默认 6x）
    predict_only 模式下 min_wr=55%，给 25% 比例仅用于预测幅度估计，不真下单。
    """
    wr = float(hit.get("winrate") or 0.0)
    ratio = _lev_ratio_by_wr(wr, f, min_wr=min_wr)
    if ratio <= 0:
        return 0
    max_lev = hit.get("max_lev")
    if not max_lev:
        max_lev = fetch_max_lev(cfg, hit.get("base") or "")
        if max_lev:
            hit["max_lev"] = max_lev
    max_lev = float(max_lev or f.get("max_lev_default", 10.0))
    lev = max(1, int(round(max_lev * ratio)))
    return min(lev, max(1, int(f.get("lev_hard_cap", 6))))
# ---------------- per-symbol 动态参数（2026-12-13 主人第三条） ----------------
# 亏损的币要按它自己的亏损样本调它自己的参数，山寨币和股票代币分开算。
# 三条设计原则：
#   1) 不新建状态，全部从账本实时派生 → 删 data/symbol_tuned.json 就整体回滚
#   2) 只调「这个币」的参数，不动全局门槛。同一个止损容忍度套在 BTC 和一个
#      1 亿市值山寨上，本身就是错的
#   3) 股票代币阈值更早触发（样本少、日内振幅小、噪音更细），山寨币更宽松
SYM_PATH = os.path.join(DATA_DIR, "symbol_tuned.json")
_SYM_CACHE: dict | None = None


def _sym_load() -> dict:
    global _SYM_CACHE
    if _SYM_CACHE is not None:
        return _SYM_CACHE
    try:
        with open(SYM_PATH, "r", encoding="utf-8") as fh:
            d = json.load(fh)
        if not isinstance(d, dict):
            raise ValueError("bad symbol_tuned")
    except (OSError, ValueError, json.JSONDecodeError):
        d = {}
    _SYM_CACHE = d
    return d


def _sym_pol(sym: str) -> dict:
    """取某个币的调参结果；没有就返回空 dict，等于用全局参数。"""
    if not sym:
        return {}
    return _sym_load().get(sym) or {}


def _sym_autotune(cfg: dict, dry_run: bool = False) -> dict:
    """按每个币自己的了结样本算它的下单参数，写 data/symbol_tuned.json。

    规则（山寨币 / 股票代币两套阈值，都能在 cfg.filters 里改）：
      连亏 2 笔              → 胜率门槛 +6、仓位 ×0.6（先降风险，不直接停）
      连亏 ≥3 笔             → 门槛 +10、仓位 ×0.5、冷却 72h
      n≥3 且胜率 ≤33%        → 门槛 +8
      n≥4 且胜率 <25%        → 冷却 7 天（这个币长期不适合当前模型）
      盈利且胜率 ≥67%        → 门槛 −3（好币给一点优先权，不放大仓位）
    归因驱动（只看它自己的单子，别人亏的原因不算它的）：
      「止损太紧」≥2 次      → 该币止损 ×1.25（上限 sym_stop_max_mult）
      「盈亏比倒挂」≥2 次    → 该币止盈 ×1.25（上限 sym_tp_max_mult）
    """
    f = cfg.get("filters") or {}
    led = sim_load()
    now = datetime.now(TZ_CN)
    groups: dict[str, list] = {}
    for t in led.get("trades") or []:
        st = str(t.get("status") or "")
        if not st.startswith("closed"):
            continue
        groups.setdefault(t.get("symbol") or "", []).append(t)
    out: dict[str, dict] = {}
    for sym, ts in groups.items():
        if not sym:
            continue
        ts.sort(key=lambda x: str(x.get("closed_at") or ""))
        n = len(ts)
        win = sum(1 for t in ts if t.get("status") == "closed_win")
        loss = sum(1 for t in ts if t.get("status") == "closed_loss")
        pnl = sum(float(t.get("pnl") or 0.0) for t in ts)
        is_stock = bool(ts[-1].get("is_stock"))
        min_n = int(f.get("sym_stock_min_n" if is_stock else "sym_alt_min_n", 2))
        # 连亏：从最后一笔往回数
        consec = 0
        for t in reversed(ts):
            if t.get("status") == "closed_loss":
                consec += 1
            elif t.get("status") == "closed_win":
                break
        wr = (win / float(n) * 100.0) if n else 0.0
        tags = {k: 0 for k in ATTRIB_TAGS}
        for t in ts:
            al = str(t.get("attr_line") or "")
            for k in ATTRIB_TAGS:
                if k in al:
                    tags[k] += 1
        rec: dict = {"n": n, "win": win, "loss": loss, "wr": round(wr, 1),
                     "pnl": round(pnl, 2), "consec_loss": consec,
                     "is_stock": is_stock, "attr": {k: v for k, v in tags.items() if v},
                     "stop_mult": 1.0, "tp_mult": 1.0, "wr_bonus": 0,
                     "size_mult": 1.0, "block_until": "", "why": []}
        if n < min_n and consec < 2:
            continue  # 样本不够：不调，调了就是过拟合
        # 连亏
        if consec >= 3:
            rec["wr_bonus"] = int(f.get("sym_consec3_wr_bonus", 10))
            rec["size_mult"] = float(f.get("sym_consec3_size", 0.5))
            _h = int(f.get("sym_cooldown_h", 72))
            rec["block_until"] = (now + timedelta(hours=_h)).isoformat(timespec="seconds")
            rec["why"].append(f"连亏 {consec} 笔，冷却 {_h}h")
        elif consec == 2:
            rec["wr_bonus"] = int(f.get("sym_consec2_wr_bonus", 6))
            rec["size_mult"] = float(f.get("sym_consec2_size", 0.6))
            rec["why"].append("连亏 2 笔，降仓等它证明自己")
        # 长期胜率
        if n >= 3 and wr <= 33.0:
            rec["wr_bonus"] = max(rec["wr_bonus"], int(f.get("sym_lowwr_bonus", 8)))
            rec["why"].append(f"{n} 笔只赢 {win} 笔（{wr:.0f}%）")
        if n >= 4 and wr < 25.0 and not rec["block_until"]:
            _h2 = int(f.get("sym_dead_cooldown_h", 168))
            rec["block_until"] = (now + timedelta(hours=_h2)).isoformat(timespec="seconds")
            rec["why"].append(f"胜率 {wr:.0f}%，停 {_h2 // 24} 天")
        # 盈利的好币：给一点优先权，但不放大仓位（放大=在未知分布上加杠杆）
        if n >= 3 and wr >= 67.0 and pnl > 0:
            rec["wr_bonus"] = min(rec["wr_bonus"], 0) - int(f.get("sym_goodwr_bonus", 3))
            rec["why"].append(f"{n} 笔赢 {win} 笔且净赚 {pnl:+.0f}u")
        # 归因：只认它自己的单子
        if tags.get("止损太紧", 0) >= 2:
            rec["stop_mult"] = min(float(f.get("sym_stop_max_mult", 1.5)),
                                   round(1.0 + 0.25 * (tags["止损太紧"] - 1), 2))
            rec["why"].append(f"止损太紧 {tags['止损太紧']} 次")
        if tags.get("盈亏比倒挂", 0) >= 2:
            rec["tp_mult"] = min(float(f.get("sym_tp_max_mult", 1.5)),
                                 round(1.0 + 0.25 * (tags["盈亏比倒挂"] - 1), 2))
            rec["why"].append(f"盈亏比倒挂 {tags['盈亏比倒挂']} 次")
        rec["updated"] = now.isoformat(timespec="seconds")
        # 一条规则都没触发就不入库：文件里只留「真的被调过」的币，方便一眼看出动过谁
        if rec["why"]:
            out[sym] = rec
    if not dry_run:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            tmp = SYM_PATH + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(out, fh, ensure_ascii=False, indent=1, sort_keys=True)
            os.replace(tmp, SYM_PATH)
        except OSError as err:  # noqa: BLE001
            print(f"  [warn] 币种调参写入失败：{err}")
    global _SYM_CACHE
    _SYM_CACHE = out
    if out:
        _show = [f"{k} 门槛{signed(v['wr_bonus'])} 仓×{v['size_mult']:.1f}"
                 f"{' 止损×%.2f' % v['stop_mult'] if v['stop_mult'] != 1.0 else ''}"
                 f"{' 止盈×%.2f' % v['tp_mult'] if v['tp_mult'] != 1.0 else ''}"
                 f"{' 冷却到' + v['block_until'][5:16] if v['block_until'] else ''}"
                 for k, v in sorted(out.items(), key=lambda kv: kv[1]["wr_bonus"], reverse=True)[:6]]
        print("  [币种调参] " + "｜".join(_show))
    return out


def _sym_recent(led: dict, sym: str, hours: float, opposite_of: str = "") -> dict | None:
    """该币在最近 hours 小时内的了结单（可按方向过滤：opposite_of=当前方向时只找反向）。"""
    cut = datetime.now(TZ_CN) - timedelta(hours=hours)
    hit = None
    for t in led.get("trades") or []:
        if t.get("symbol") != sym:
            continue
        st = str(t.get("status") or "")
        if not st.startswith("closed"):
            continue
        try:
            ct = datetime.fromisoformat(str(t.get("closed_at")))
        except (TypeError, ValueError):
            continue
        if ct < cut:
            continue
        if opposite_of and t.get("dir") == opposite_of:
            continue
        hit = t
    return hit


def _sym_open_any(led: dict, sym: str) -> dict | None:
    """该币当前是否有任何方向的未平仓单（同币双向持仓 = 自己跟自己对着干）。"""
    for t in led.get("trades") or []:
        if t.get("symbol") == sym and t.get("status") == "open":
            return t
    return None


def signed(v: float) -> str:
    return f"{v:+.0f}" if v else "0"


def _pullback_bias(hit: dict, direction: str, f: dict | None = None) -> dict:
    """极值之后，价格更可能「回踩/反抽回来」还是「顺着继续走」？

    主人 2026-12-15（WOO 案例）：高点 0.01589、回踩到 0.014 几，挂单却挂在 0.01578
    —— 贴着极值 0.7%，二次回踩根本不会精确回到那里，成交即被套。所以挂单价必须先算
    「极值之后预期回归的幅度」，再判「回归概率 vs 延续概率」：延续概率高就别挂，摆一个
    必然不成交的单等于没有第二腿。

    返回 {ok, prob(回归概率 0-100), ratio(0.382/0.5/0.618), lo, hi(本段摆动区间), why}
    """
    f = f or {}
    out = {"ok": False, "prob": 50, "ratio": 0.382, "lo": 0.0, "hi": 0.0, "why": ""}
    price = float(hit.get("price") or 0.0)
    k = hit.get("_k15") or []
    if price <= 0 or len(k) < 6:
        return out
    seg = k[-20:]
    highs = [float(b[2]) for b in seg]
    lows = [float(b[3]) for b in seg]
    # 本段摆动 = 起点极值 → 之后的另一端极值；prev = 极值之前的那个摆动点（做多=上一高点，
    # 做空=上一低点）。主人 2026-12-15：档位要按「上一高点 + 回归概率」定，因为回踩第一站
    # 几乎总是前高（前高转支撑），而不是一个拍出来的斐波那契比例。
    if direction == "做多":
        i0 = min(range(len(seg)), key=lambda i: lows[i])
        lo = lows[i0]
        ih = max(range(i0, len(seg)), key=lambda i: highs[i])
        hi = highs[ih]
        prev = max(highs[i0:ih]) if ih > i0 else hi
    else:
        i0 = max(range(len(seg)), key=lambda i: highs[i])
        hi = highs[i0]
        il = min(range(i0, len(seg)), key=lambda i: lows[i])
        lo = lows[il]
        prev = min(lows[i0:il]) if il > i0 else lo
    if hi <= lo:
        return out

    atr = float(hit.get("atr5m") or 0.0) or price * 0.004
    ma20 = float(hit.get("ma20_5m") or 0.0)
    cp = float(hit.get("close_pos") or 0.5)
    us = float(hit.get("upper_shadow") or 0.0)
    ls = float(hit.get("lower_shadow") or 0.0)
    vr = float(hit.get("vol_ratio_5m") or 0.0)
    p = 50.0
    why: list[str] = []

    # ① 乖离：离 20MA 越远，回来的概率越高（顺着方向算，做空取负号）
    if ma20 > 0:
        dev = (price / ma20 - 1) * 100.0
        d = dev if direction == "做多" else -dev
        p += max(-18.0, min(24.0, d * 6.0))
        if abs(d) >= 1.0:
            why.append(f"离 15m 20MA {d:+.1f}%")

    # ② 收盘位置 + 影线：收在弱端、上/下影长 = 那一脚已经有人跑了
    if direction == "做多":
        p += (0.5 - cp) * 36.0
        p += min(18.0, max(0.0, us * 1.5))
        if us >= 1.0:
            why.append(f"上影 {us:.1f}%")
    else:
        p += (cp - 0.5) * 36.0
        p += min(18.0, max(0.0, ls * 1.5))
        if ls >= 1.0:
            why.append(f"下影 {ls:.1f}%")

    # ③ 连续同向根数：连涨/连跌越久，回一脚的概率越高
    streak = 0
    for b in reversed(k[-6:]):
        up = float(b[4]) >= float(b[1])
        if (direction == "做多") == up:
            streak += 1
        else:
            break
    if streak >= 3:
        p += min(15.0, (streak - 2) * 5.0)
        why.append(f"连{'涨' if direction == '做多' else '跌'} {streak} 根")

    # ④ 高位缩量 / 低位缩量：量不跟，回归概率更高
    if vr and vr < 0.8:
        near_ext = (price >= hi - 0.3 * atr) if direction == "做多" else (price <= lo + 0.3 * atr)
        if near_ext:
            p += 8.0
            why.append("高位缩量" if direction == "做多" else "低位缩量")

    # ⑤ 放量突破且收在强势端：这是「延续」不是「回归」，别等那一脚
    brk = hit.get("breakout_1h") if direction == "做多" else hit.get("breakdown_1h")
    v1h = float(hit.get("vol_ratio_1h") or 0.0)
    if brk and v1h >= 1.5 and ((direction == "做多" and cp >= 0.75) or (direction == "做空" and cp <= 0.25)):
        p -= 18.0
        why.append("放量突破收在强势端")

    p = max(5.0, min(95.0, p))
    # 档位不再死跳 0.382/0.5/0.618：回归概率连续映射到深度（40%→0.24、95%→0.78），
    # 再用「上一高点」把落点夹在前高的 0.55~1.25 倍区间——概率只决定踩在前高之上还是之下，
    # 不让它飘到一个结构上没人接的位置（主人 2026-12-15：参数太粗糙）。
    ratio = 0.24 + 0.52 * (p - 40.0) / 55.0
    span = hi - lo
    r_prev = ((hi - prev) / span) if direction == "做多" else ((prev - lo) / span)
    if 0.05 <= r_prev <= 0.95:
        ratio = max(ratio, 0.55 * r_prev)
        ratio = min(ratio, 1.25 * r_prev)
        why.append(f"前{'高' if direction == '做多' else '低'} {fmt_price(prev)}")
    # 现价已经回踩掉的比例：档位不能比它还浅（挂上去在现价上方/下方，等于没挂），
    # 也不能太深（超过 0.85 说明价格已在区间另一端，由 _retrace_px 返回 None 处理）
    r_now = ((hi - price) / span) if direction == "做多" else ((price - lo) / span)
    if 0.0 <= r_now <= 1.0:
        ratio = max(ratio, r_now + 0.06)
    ratio = max(0.18, min(0.85, ratio))
    thr = float(f.get("pullback_min_prob", 58.0))
    out.update({"ok": p >= thr, "prob": round(p), "ratio": round(ratio, 3),
                "lo": lo, "hi": hi, "prev": prev, "r_prev": round(r_prev, 3),
                "why": "、".join(why) or "量价无异常"})
    return out


def _retrace_px(pb: dict, direction: str, price: float, min_gap_pct: float):
    """把「回归位」钉在现价的正确一侧：38% 位已经被穿过，就退到 62%/75%/85%。

    价格常常已经走过了浅档回归位（比如做多时已经跌破 38% 回踩位），这时候还按 38% 挂
    就等于挂在现价上方（做多）/下方（做空），只能靠 min_gap 硬夹——又变回「贴现价」。
    所以逐档往深试，都不成立说明价格已到区间另一端，这时候挂单没有优势，返回 None。
    """
    lo, hi = float(pb["lo"]), float(pb["hi"])
    span = hi - lo
    if span <= 0:
        return None
    # 首档 = 概率+前高算出来的回归位；该位已被价格穿过就按 0.12 一档往深退，
    # 退到 85% 还不成立 = 价格已在区间另一端（挂上去等于追单）
    _r0 = float(pb["ratio"])
    _seq = sorted({round(min(0.88, _r0 + d), 3) for d in (0.0, 0.12, 0.24, 0.36)} | {0.75, 0.85})
    for r in _seq:
        if direction == "做多":
            px = hi - r * span
            if px <= price * (1 - min_gap_pct / 100.0):
                return px, r
        else:
            px = lo + r * span
            if px >= price * (1 + min_gap_pct / 100.0):
                return px, r
    return None


def _entry_zone(hit: dict, direction: str, f: dict, sup: float = 0.0, res: float = 0.0) -> tuple[float, float, str]:
    """反抽/回踩挂单区（第二腿）：挂在结构位上，不贴现价。返回 (下沿, 上沿, 依据)。

    2026-12-11 改（主人口径：入场价没优势，一波反弹直接亏）：
      老逻辑把区间死夹在现价 ±0.2%~0.6%，等于「市价卖在长阴的最低价」——
      15m 收在区间底部 30% 的放量长阴之后立刻追空，任何反抽都是浮亏（TRUST 逆向 8.44%、
      TQQQ 逆向 4.1% 都是这么来的）。
      新逻辑先找结构锚点，把区间挂在锚点附近：
        做空锚点：关键阻力 > 15m 20MA > 近 6 根高点 > 2h 高点（取最近的一个）
        做多锚点：关键支撑 > 15m 20MA > 近 6 根低点 > 2h 低点
        第一触价 = 锚点回退 0.15 ATR，但至少离现价 entry_min_gap_pct（0.25%），
        最深不超过 entry_gap_cap_pct（1.6%）——再深就是等一个不来的回踩。
      这一腿只占一半仓位（另一半现价先成交），所以「等不到」不会变成空手。

    2026-12-15 改（主人：极值位挂单太极限）：结构锚点常常就贴在极值/现价上，
    回踩幅度只有 0.25%~1.6%，而真实回踩往往一步到 3%~8%，成交即被套。现在改为：
      先判「回归概率 vs 延续概率」（_pullback_bias）→ 延续概率高就不挂这一腿；
      挂单价按「本段摆动幅度的 0.382/0.5/0.618/0.75/0.85 回归位」算，
      深度下限 0.5×ATR15、上限 2×ATR15（1 小时走得到的量级）。
    """
    price = float(hit["price"])
    atr = float(hit.get("atr5m") or 0.0) or price * 0.004
    ma20 = float(hit.get("ma20_5m") or 0.0)
    lo2, hi2 = float(hit["lo_2h"]), float(hit["hi_2h"])
    min_gap = float(f.get("entry_min_gap_pct", 0.25)) / 100.0
    cap_gap = float(f.get("entry_gap_cap_pct", 1.6)) / 100.0
    # 高分信号（≥entry_gap_cap_hi_wr）少要价格优势、多要成交概率：
    # 深度压到 0.8%，避免「90 分只吃到 30% 仓」（STRN 2026-12-12）
    _wr_z = float(hit.get("winrate") or 0.0)
    if _wr_z >= float(f.get("entry_gap_cap_hi_wr", 85.0)):
        cap_gap = min(cap_gap, float(f.get("entry_gap_cap_hi_pct", 0.8)) / 100.0)
    width = max(0.25 * atr, price * 0.001)
    # 近 6 根 15m 的摆动高/低：结构位比「2h 极值」近，反弹常在这里停
    sw_hi = sw_lo = 0.0
    _k = hit.get("_k15") or []
    if len(_k) >= 3:
        _seg = _k[-6:]
        sw_hi = max(float(b[2]) for b in _seg)
        sw_lo = min(float(b[3]) for b in _seg)

    # ---- 2026-12-15 主人：极值位挂单太极限 ----
    # WOO：高点 0.01589、回踩到 0.014 几，第二腿却挂在 0.01578（贴极值 0.7%），
    # 二次回踩不会精确回到贴着极值的位置，成交即被套。改成三步：
    #   ① 先判「回归概率 vs 延续概率」，延续概率高 → 第二腿不成立（现价 100% 进）；
    #   ② 挂单价按「极值之后预期回归的幅度」算（0.382/0.5/0.618 × 本段摆动幅度）；
    #   ③ 深度下限 0.25% → 0.5×ATR15，上限由回撤位决定（最高 pullback_depth_cap_pct）。
    pb = _pullback_bias(hit, direction, f)
    hit["pb_prob"] = pb.get("prob")
    hit["pb_ratio"] = pb.get("ratio")
    hit["pb_why"] = pb.get("why")
    if not pb.get("ok"):
        hit["no_pullback"] = True
        hit["plan_entry_low"] = price
        hit["plan_entry_high"] = price
        _w = "回踩" if direction == "做多" else "反抽"
        return 0.0, 0.0, (f"{pb.get('why')} → 等不到{_w}（回归概率 {pb.get('prob')}%），"
                          f"不挂第二腿，现价 100% 进")
    depth_min_pct = min(max(0.4, 0.5 * atr / price * 100.0), cap_gap * 100.0)
    swing_pct = (pb["hi"] - pb["lo"]) / price * 100.0
    # 上限还要受「1 小时内走得到」约束：第二腿 TTL 只有 60 分钟，
    # 等一个 10% 的深回踩等于这一腿永远不成交（2×ATR15 是 1 小时量级）
    _reach = max(1.6, 2.0 * atr / price * 100.0)
    depth_cap_pct = max(cap_gap * 100.0,
                        min(swing_pct * pb["ratio"],
                            float(f.get("pullback_depth_cap_pct", 12.0)), _reach))
    _rp = _retrace_px(pb, direction, price, depth_min_pct)
    if _rp is None:
        hit["no_pullback"] = True
        hit["plan_entry_low"] = price
        hit["plan_entry_high"] = price
        _w = "回踩" if direction == "做多" else "反抽"
        return 0.0, 0.0, (f"价格已走到本段另一端（{pb['lo']:.6g}–{pb['hi']:.6g}），"
                          f"再等{_w}就是追单，不挂第二腿，现价 100% 进")
    pull, _r = _rp
    hit["pb_ratio_used"] = _r
    if direction == "做多":
        # 结构位（真有人接的地方）比纯斐波那契靠谱，但也必须在最小深度之外、且比回归位更靠现价
        # 前高（pb.prev）也算结构位：回踩第一站常在前高，而不是一个纯斐波那契数
        _sup_c = [x for x in (sup, ma20, sw_lo, float(pb.get("prev") or 0.0))
                  if pull < x < price * (1 - depth_min_pct / 100.0)]
        if _sup_c:
            pull = min(_sup_c, key=lambda x: abs(x - pull))
        near = max(pull, price * (1 - depth_cap_pct / 100.0))
        near = min(near, price * (1 - depth_min_pct / 100.0))
        far = near - width
        ag = (1 - near / price) * 100.0
        return far, near, (f"回踩 {_r * 100:.0f}% 位距 {ag:.2f}%"
                           f"（摆动 {swing_pct:.1f}%、回归概率 {pb['prob']}%：{pb['why']}）")

    # 做空：反抽位 = 本段低点往上让出 ratio 的摆动幅度
    _res_c = [x for x in (res, ma20, sw_hi, float(pb.get("prev") or 0.0))
              if pull < x < price * (1 + depth_cap_pct / 100.0)]
    if _res_c:
        pull = min(_res_c, key=lambda x: abs(x - pull))
    near = min(pull, price * (1 + depth_cap_pct / 100.0))
    near = max(near, price * (1 + depth_min_pct / 100.0))
    far = near + width
    ag = (near / price - 1) * 100.0
    return near, far, (f"反抽 {_r * 100:.0f}% 位距 {ag:.2f}%"
                       f"（摆动 {swing_pct:.1f}%、回归概率 {pb['prob']}%：{pb['why']}）")


def _key_levels(hit: dict, direction: str) -> tuple[float, float, str]:
    """关键位：做多给支撑（破了就走）+ 阻力（站上才算右侧确认）；做空反之。"""
    price = float(hit["price"])
    lo2, hi2 = float(hit["lo_2h"]), float(hit["hi_2h"])
    if direction == "做多":
        sup = float(hit.get("hi20_1h") or 0.0) if hit.get("breakout_1h") else lo2
        if sup <= 0 or sup > price:
            sup = lo2
        res = hi2 if hi2 > price else float(hit.get("hi_24h") or price * 1.02)
        return sup, res, f"支撑 {fmt_price(sup)}（{'前高转支撑' if hit.get('breakout_1h') else '2h 低点'}）/ 阻力 {fmt_price(res)}"
    res = float(hit.get("lo20_1h") or 0.0) if hit.get("breakdown_1h") else hi2
    if res <= 0 or res < price:
        res = hi2
    sup = lo2 if lo2 < price else float(hit.get("lo_24h") or price * 0.98)
    return sup, res, f"阻力 {fmt_price(res)}（{'前低转阻力' if hit.get('breakdown_1h') else '2h 高点'}）/ 支撑 {fmt_price(sup)}"


def _side_rr(hit: dict, direction: str, f: dict) -> tuple[float, float, str]:
    """单向盈亏比估算（长短期冲突裁决用）：结构止损 vs 结构目标。

    主人 2026-12-15：一个币长短期方向相反时，不要一律观望，直接比两边赔率——
    哪个方向盈亏比高就挂哪个，冲突自然消失。
    口径必须是「交易上真实的赔率」：止损放在 2h 结构位外侧 0.3 ATR（贴着现价的结构位
    不算数，风险至少 0.8 ATR），目标用对面 2h 极值；目标比 0.5R 还近就用 2.5R 兜底。
    不能用「胜率档 18% 止损」去比，那样结构目标永远只有 0.3~0.5R，两边都会算成 1.0 平局。
    返回 (rr, 目标价, 文本)
    """
    price = float(hit.get("price") or 0.0)
    if price <= 0:
        return 0.0, 0.0, f"{direction} 数据缺失"
    atr = float(hit.get("atr5m") or 0.0) or price * 0.004
    try:
        sup, res, _ = _key_levels(hit, direction)
    except Exception:  # noqa: BLE001
        sup = res = 0.0
    if direction == "做多":
        sl = (sup - 0.3 * atr) if (0 < sup < price) else (price - 2.0 * atr)
        risk = max(price - sl, 0.8 * atr)
        tgt = res if res > price + 0.5 * risk else 0.0
        reward = max(0.0, tgt - price) if tgt > 0 else 0.0
    else:
        sl = (res + 0.3 * atr) if (res > price) else (price + 2.0 * atr)
        risk = max(sl - price, 0.8 * atr)
        tgt = sup if (0 < sup < price - 0.5 * risk) else 0.0
        reward = max(0.0, price - tgt) if tgt > 0 else 0.0
    # 目标比 0.5R 还近（结构位就在脚下）= 这个方向没有空间，直接算 0 分，
    # 不许用「ATR 兜底 2.5R」把它撑成高赔率——那等于凭空造出一个目标
    rr = reward / max(1e-9, risk)
    if tgt <= 0:
        return 0.0, 0.0, f"{direction} 空间不足（对面结构位就在 {fmt_price(res if direction == '做多' else sup)} 附近）"
    return round(rr, 2), tgt, (f"{direction} 1:{rr:.2f}"
                               f"（止损 {fmt_price(sl)} / 目标 {fmt_price(tgt)}）")


def _rebuild_plan_parts(hit: dict, direction: str, f: dict) -> None:
    """冲突裁决换了方向之后，短期那套入场文本已经作废，按新方向重拼一遍。"""
    sup, res, level_txt = _key_levels(hit, direction)
    z_low, z_high, basis = _entry_zone(hit, direction, f, sup, res)
    price = float(hit["price"])
    hit["plan_entry_low"], hit["plan_entry_high"] = z_low, z_high
    hit["plan_basis"] = basis
    hit["plan_entry_now"] = price
    _leg2 = float(f.get("entry_leg2_pct", 70.0))
    _leg1 = 100.0 - _leg2
    _w0 = "回踩" if direction == "做多" else "反抽"
    if z_high <= 0 or z_low <= 0:
        how = f"现价 100% 进，不等{_w0}（{basis}）"
    elif direction == "做多":
        how = f"现价先挂 {_leg1:.0f}%，回踩到 {fmt_price(z_high)} 再补 {_leg2:.0f}%"
    else:
        how = f"现价先挂 {_leg1:.0f}%，反抽到 {fmt_price(z_low)} 再补 {_leg2:.0f}%"
    if direction == "做多":
        chase = f"放量站稳 {fmt_price(res)} 才算右侧确认，可直接追；跌破 {fmt_price(sup)} 结构走坏，撤单"
    else:
        chase = f"放量站上 {fmt_price(res)} 就撤单（结构转强）；跌破 {fmt_price(sup)} 才确认右侧"
    hit["_plan_parts"] = {
        "level_txt": level_txt, "how": how, "chase": chase,
        "reason": f"长短期冲突按盈亏比裁决：选{direction}（{hit.get('conflict') or ''}）",
    }
    hit["_zone_done"] = False


def _stop_from_zone(z_low: float, z_high: float, direction: str, hit: dict, f: dict) -> tuple[float, float]:
    """止损 = 挂单区中值 ± 价格止损百分比（10%~30%，由胜率直接决定，与杠杆无关）。

    口径（2026-12-10 二次改）：价格止损% = clamp(100 - 胜率, 10, 30)。
    70% 胜率给 30% 容错，90% 胜率给 10%。不再用「亏多少钱 ÷ 杠杆」反推，
    因为那样 25x 的币会算出 0.4% 的止损，一根 15m 噪音就扫掉。
    亏损 u 只是派生展示：亏 u = 下单金额 × 杠杆 × 止损%。
    """
    lev = int(hit.get("plan_lev") or 0)
    # 优先用外部已定好的止损%（盈亏比护栏可能把止损收到止盈1 的距离）
    stop_pct = float(hit.get("plan_stop_price_pct") or 0.0) or _stop_pct_by_wr(float(hit.get("winrate") or 0), f)
    if lev <= 0 or stop_pct <= 0:
        return 0.0, 0.0
    price_pct = stop_pct
    mid = (z_low + z_high) / 2
    if mid <= 0:
        return 0.0, 0.0
    stop = mid * (1 - price_pct / 100) if direction == "做多" else mid * (1 + price_pct / 100)
    return stop, (stop / mid - 1) * 100
def _short_term(hit: dict, cfg: dict) -> tuple[str, str]:
    """短期（1 日内）：依据事实判做多/做空，给入场价 + ATR 止损 + 能不能现在进。"""
    f = cfg["filters"]
    btc = hit.get("btc") or {}
    # 2026-12-17 主人：左侧二次试探通道。结构位已经成立，就直接把整单挂在结构位，
    # 不等右侧确认——「右侧成立」意味着价格已从底部涨回来 10%+，那时候再挂等于放弃这波。
    # 三条风险闸不豁免（BTC 急跌 / 费率极度拥挤 / 24h 极端涨跌）：它们防的是真风险，
    # 不是防「左侧」。右侧确认（均线位置）和追高限制则整条跳过，那是右侧口径的东西。
    _srs = hit.get("_sr_setup")
    if _srs:
        _sd = _srs["dir"]
        _spx = float(_srs["px"])
        if btc.get("risk_off") and _sd == "做多":
            return "观望", f"放弃（BTC 1h {btc.get('chg_1h', 0):+.1f}% 急跌，左侧挂多也扛不住）"
        _fr0 = hit.get("funding_rate")
        if _fr0 is not None and _sd == "做多" and _fr0 >= 0.001:
            return "观望", f"放弃（费率 {_fr0*100:.3f}% 多头极度拥挤，底部挂多也会被反杀）"
        if _fr0 is not None and _sd == "做空" and _fr0 <= -0.001:
            return "观望", f"放弃（费率 {_fr0*100:.3f}% 空头极度拥挤，压力位挂空容易被轧空）"
        _ch24 = float(hit.get("change_24h") or 0)
        if _sd == "做多" and _ch24 <= -25:
            return "观望", f"不接刀（24h 跌 {abs(_ch24):.0f}%，结构位也会被砸穿）"
        if _sd == "做空" and _ch24 >= 25:
            return "观望", f"不摸顶（24h 涨 {_ch24:.0f}%，压力位会被直接顶破）"
        hit.pop("no_pullback", None)
        hit["plan_entry_now"] = _spx
        hit["plan_entry_low"] = _spx
        hit["plan_entry_high"] = _spx
        hit["plan_basis"] = _srs["why"]
        _rev = _spx * (1 - 0.015) if _sd == "做多" else _spx * (1 + 0.015)
        hit["_plan_parts"] = {
            "level_txt": (f"支撑 {fmt_price(_srs['sup'])}" if _sd == "做多"
                          else f"压力 {fmt_price(_srs['res'])}"),
            "how": f"整单挂在 {fmt_price(_spx)}（{_srs['why']}）",
            "chase": (f"跌破 {fmt_price(_rev)} 说明结构破了，撤单" if _sd == "做多"
                      else f"站上 {fmt_price(_rev)} 说明结构破了，撤单"),
            "reason": f"左侧二次试探通道：{_srs['why']}",
        }
        hit["_zone_done"] = True
        return _sd, (f"左侧挂单 {fmt_price(_spx)}｜{_srs['why']}"
                     f"｜整单挂结构位，不等右侧确认")
    if btc.get("risk_off") and hit.get("change_15m", 0) >= 0:
        return "观望", f"放弃（BTC 1h {btc.get('chg_1h', 0):+.1f}% 急跌，山寨做多假突破高发）"

    direction, reason = decide_direction(hit)
    if direction == "观望":
        return "观望", reason

    fr = hit.get("funding_rate")
    # 反向单豁免费率否决：诱多陷阱本身就长成「费率深负 + OI 暴增 + 现货无量」，
    # 同一个信号不能既当陷阱证据、又当否决理由（否则反向通道永远进不去）。
    _is_rev = bool(hit.get("reverse_note"))
    if fr is not None and direction == "做多" and fr >= 0.001 and not _is_rev:
        return "观望", f"放弃（费率 {fr*100:.3f}% 多头极度拥挤，做多易被反杀）"
    if fr is not None and direction == "做空" and fr <= -0.001 and not _is_rev:
        return "观望", f"放弃（费率 {fr*100:.3f}% 空头极度拥挤，做空易被轧空）"

    if direction == "做多":
        if hit["change_24h"] >= f["max_chase_24h_pct"]:
            return "观望", f"不追高（24h 已涨 {hit['change_24h']:.0f}%），等回踩 {fmt_price(hit['lo_2h'])}"
        if hit["change_5m"] >= f["max_5m_pump_pct"]:
            return "观望", f"等回踩（单根 5m 已涨 {hit['change_5m']:.1f}%，追进去容易被套）"
        if hit["change_24h"] <= -25 and not hit.get("breakout_1h"):
            return "观望", f"不接刀（24h 跌 {abs(hit['change_24h']):.0f}%，缩量反抽不是右侧）"
        if not hit.get("above_ma20_5m") and not hit.get("breakout_1h"):
            # 妖币通道的潜伏/起爆期本来就在均线附近反复洗，不能要求右侧成立才给方向，
            # 否则前置筛选过的真妖币永远被判观望，整条链路白做。
            if not (hit.get("yao_channel") and hit.get("stage") in ("潜伏期", "起爆期")):
                return "观望", "价格仍在 15m 20 均线下方，右侧没成立"
    else:  # 做空
        if hit["change_24h"] <= -f["max_dump_24h_pct"]:
            return "观望", f"不追杀（24h 已跌 {abs(hit['change_24h']):.0f}%，低位做空赔率差），等反抽 {fmt_price(hit['hi_2h'])}"
        if hit["change_5m"] <= -f["max_5m_pump_pct"]:
            return "观望", f"等反抽（单根 5m 已跌 {abs(hit['change_5m']):.1f}%，追空容易被打脸）"
        if hit["change_24h"] >= 25 and not hit.get("breakdown_1h"):
            return "观望", f"不摸顶（24h 涨 {hit['change_24h']:.0f}%，没有 4h 破位不做空）"
        if hit.get("above_ma20_5m") and not hit.get("breakdown_1h"):
            if not (hit.get("yao_channel") and hit.get("stage") in ("潜伏期", "起爆期")):
                return "观望", "价格还在 15m 20 均线上方，做空右侧没成立"

    sup, res, level_txt = _key_levels(hit, direction)
    z_low, z_high, basis = _entry_zone(hit, direction, f, sup, res)
    price = float(hit["price"])
    hit["plan_entry_low"] = z_low
    hit["plan_entry_high"] = z_high
    hit["plan_basis"] = basis
    # 第一腿：现价先挂。方向已确认就先拿一半仓位，避免「等一个不来的回踩」空手。
    hit["plan_entry_now"] = price
    _leg2 = float(f.get("entry_leg2_pct", 70.0))
    _leg1 = 100.0 - _leg2
    _w0 = "回踩" if direction == "做多" else "反抽"
    if z_high <= 0 or z_low <= 0:
        # 回归概率不够：第二腿不成立，别摆一个「挂单 0–0」的空区间
        how = f"现价 100% 进，不等{_w0}（{basis}）"
    elif direction == "做多":
        how = f"现价先挂 {_leg1:.0f}%，回踩到 {fmt_price(z_high)} 再补 {_leg2:.0f}%"
    else:
        how = f"现价先挂 {_leg1:.0f}%，反抽到 {fmt_price(z_low)} 再补 {_leg2:.0f}%"
    if direction == "做多":
        chase = f"放量站稳 {fmt_price(res)} 才算右侧确认，可直接追；跌破 {fmt_price(sup)} 结构走坏，撤单"
    else:
        chase = f"放量站上 {fmt_price(res)} 就撤单（结构转强）；跌破 {fmt_price(sup)} 才确认右侧"
    # 止损 / 止盈 / 杠杆都要等胜率算完才能定（杠杆 = max_lev × 胜率档比例），
    # 而胜率要等量价/合约/消息/位置四块算完才知道，所以这里只备料，
    # 由 _finalize_plan 在胜率出来后统一算完并拼成 st_plan。
    hit["_plan_parts"] = {"level_txt": level_txt, "how": how, "chase": chase, "reason": reason}
    _zone_txt = (f"挂单 {fmt_price(z_low)}–{fmt_price(z_high)}（{basis}）"
                 if z_high > 0 and z_low > 0 else f"现价进（{basis}）")
    return direction, (f"{_zone_txt}｜{level_txt}｜{how}｜{chase}｜{reason}")


def _finalize_plan(hit: dict, cfg: dict) -> None:
    """胜率算完之后才定止损 / 止盈 / 杠杆，并拼出完整的 st_plan。

    2026-12-10 二次改（用户口径）：全部以**价格百分比**为指标，不再用「亏多少 u」当输入。
      止损% = clamp(100 - 胜率, 10, 30)        —— 与杠杆无关，永远落在 10%~30%
      止盈1 = 1R、止盈2 = 2R（R = 止损%）       —— 另受日振幅可达性约束
      杠杆  = 该币最大杠杆 × 30% / 40% / 50%    —— 硬上限 10x
      下单  = 当前权益 × 10%                    —— 随权益浮动
    亏损 u 只是派生展示：亏 u = 下单 × 杠杆 × 止损%。
    """
    f = cfg["filters"]
    direction = hit.get("st_dir")
    if direction not in ("做多", "做空"):
        return
    parts = hit.get("_plan_parts") or {}
    if hit.get("sm_block"):
        hit["st_dir"] = "观望"
        hit["st_plan"] = f"放弃（{hit['sm_block']}）"
        return
    _predict_only = bool(cfg.get("predict_only"))
    _min_wr = float(cfg.get("predict_min_winrate", 55)) if _predict_only else float(f.get("push_min_winrate", 70))
    wr = float(hit.get("winrate") or 0)
    stop_pct = _stop_pct_by_wr(wr, f, min_wr=_min_wr)
    lev = _plan_lev(hit, f, cfg, min_wr=_min_wr)
    # 2026-12-17 左侧二次试探通道：豁免胜率门槛。
    # 胜率模型算的是「右侧追进去」的历史胜率（量价 30 + 消息 30 + 合约 25 + 位置 15），
    # 而左侧挂单赌的是「结构位不被破」，两者不是一件事——左侧单恰恰长在缩量回踩期，
    # 量价和消息因子天然低分（实测这批币算出来 31~65%），照 70% 卡等于永远不做。
    # 赔率这边是硬的：止损锚结构位外 4%、目标 1.71×止损 → 胜率 40% 时期望
    # = 0.4×1.71 - 0.6×1 = +0.084R，仍然正。主人原话「不用等攒出样本了，直接先做 1」。
    if hit.get("_sr_setup") and (lev <= 0 or stop_pct <= 0):
        stop_pct = stop_pct or float(f.get("sr_stop_buf_pct", 4.0))
        _ml0 = float(hit.get("max_lev") or f.get("max_lev_default", 10.0))
        lev = max(1, min(int(f.get("sr_lev_cap", 3)), int(round(_ml0 * 0.2))))
        print(f"  [左侧通道] {hit.get('symbol')} 胜率 {wr:.0f}% 不到门槛，"
              f"按结构位赔率给 {lev}x（止损锚结构位，不靠胜率定仓位）")
    hit["_lev0"] = lev
    if lev <= 0 or stop_pct <= 0:
        if _predict_only and wr >= 40:
            # predict_only：wr 40%+ 也给预测用虚拟止损/杠杆（不真下单）
            stop_pct = max(12.0, min(30.0, 100.0 - wr))
            _ml = float(hit.get("max_lev") or f.get("max_lev_default", 10.0))
            lev = max(1, min(3, int(round(_ml * 0.2))))
            hit["_lev0"] = lev
            print(f"  [predict] {hit.get('symbol')} wr={wr:.0f}% 低胜率，给预测用虚拟 {lev}x/止损 {stop_pct:.0f}%")
        elif _predict_only:
            hit["st_dir"] = "观望"
            hit["st_plan"] = f"胜率 {hit.get('winrate', 0)}% 极低（<40%），无预测价值"
            return
        else:
            hit["st_dir"] = "观望"
            hit["st_plan"] = f"胜率 {hit.get('winrate', 0)}% 不到 70%，没有止损档，不做"
            return
    hit["plan_lev"] = lev

    # 止盈：1R / 2R，再受日振幅可达性约束（写一个永远走不到的目标等于没有止盈）
    r_mul = f.get("tp_r_multiples") or [1.0, 2.0]
    tp1_pct = stop_pct * float(r_mul[0])
    tp2_pct = stop_pct * float(r_mul[1])
    amp24 = float(hit.get("amplitude") or 0.0)
    cap_note = ""
    _px_now = float(hit.get("price") or 0.0)
    atr15_pct = (float(hit.get("atr5m") or 0.0) / _px_now * 100.0) if _px_now > 0 else 0.0
    if hit.get("is_stock") and amp24 > 0:
        # 2026-12-12 归因驱动（修「止损太紧」「盈亏比倒挂」）：
        # 旧逻辑把止损压到 振幅×0.5 当天花板，NET 只剩 1.42%、XAU 10% 止损配 1.08% 止盈（rr 0.11）。
        # 复盘显示这些止损全被日内噪音扫掉、事后还走 2.2~9.1%。
        # 新逻辑：止损放在「日内振幅 80% 之外」（含 1.5×ATR15 噪声带），止盈1 至少等于振幅本身。
        _old_stop = stop_pct
        _floor = max(float(f.get("stock_stop_min_pct", 2.5)),
                     amp24 * float(f.get("stock_stop_amp_mult", 0.8)),
                     1.5 * atr15_pct)
        stop_pct = min(_floor, float(f.get("stock_stop_max_pct", 35.0)))
        tp1_pct = max(stop_pct, amp24 * float(f.get("stock_tp_amp_mult", 1.0)))
        tp2_pct = max(tp1_pct * 1.2, tp1_pct * 2.0)
        # 止损放宽 → 按比例降杠杆，单笔亏损 u 保持原样（不放宽风险敞口）
        if stop_pct > _old_stop + 1e-9 and _old_stop > 0:
            _new_lev = max(1, int(math.floor(lev * _old_stop / stop_pct)))
            if _new_lev < lev:
                hit["plan_lev"] = _new_lev
                cap_note = f"（振幅 {amp24:.1f}% 定档，杠杆 {lev}x→{_new_lev}x 保持亏损额不变）"
                lev = _new_lev
            else:
                cap_note = f"（振幅 {amp24:.1f}% 定档）"
        else:
            cap_note = f"（振幅 {amp24:.1f}% 定档）"
    elif amp24 > 0:
        cap1 = amp24 * float(f.get("tp_amp_cap_mult", 1.2))
        if tp1_pct > cap1 + 1e-9:
            tp1_pct = cap1
            tp2_pct = min(tp2_pct, cap1 * 2)
            cap_note = "（受日振幅限制）"
    # ---- 2026-12-15 主人：按交易周期定目标，不再按「100−胜率」定 ----
    # 周期由 _classify_tf 给出（4h/1d/1w/1M），目标和止损都取「日振幅 × 该档系数」。
    # 这样目标距离和持有时间天生自洽：4h 档目标 0.6 个日振幅，24h 时间止损内大概率能到；
    # 旧口径 76% 胜率反推出 24% 止损、24% 目标，而 4h 实际波动中位只有 3.1%，
    # 等于要求价格在 7.7 个 4h 周期里一路不回头——两笔实盘就卡在这里。
    _cyc = str(hit.get("fc_tf") or "")
    if _cyc not in CYCLE_TABLE:
        _cyc = "4h"
    _cp = CYCLE_TABLE[_cyc]
    hit["plan_cycle"] = _cyc
    hit["plan_cycle_label"] = _cp["label"]
    hit["plan_cycle_span"] = _cp["span"]
    hit["plan_max_hold_h"] = _cp["hold_h"]
    hit["plan_leg2_ttl_min"] = _cp["ttl_min"]
    if amp24 > 0:
        _os2, _ot2 = stop_pct, tp1_pct
        # 夹住上下限：日振幅 30% 的币走 1M 档算出来是「止损 96% / 目标 165%」，
        # 止损 96% 等于归零，目标 165% 等于不设目标。止损收到 30%（股票 35%）后，
        # 目标按同档盈亏比回推，保证 rr 不变。
        _s_raw = amp24 * float(_cp["stop"])
        _s_cap = 35.0 if hit.get("is_stock") else 30.0
        _s_floor = max(1.0 if hit.get("is_stock") else 0.8, 2.0 * atr15_pct)
        stop_pct = round(max(_s_floor, min(_s_raw, _s_cap)), 2)
        tp1_pct = round(stop_pct / float(_cp["stop"]) * float(_cp["tp"]), 2)
        tp2_pct = round(tp1_pct * 1.8, 2)
        cap_note = (f"（{_cp['label']}档：日振幅 {amp24:.1f}% → 止损 {stop_pct:.1f}%、"
                    f"目标1 {tp1_pct:.1f}%、目标2 {tp2_pct:.1f}%；"
                    f"旧口径为 {_os2:.1f}%/{_ot2:.1f}%）")
        print(f"  [周期定档] {hit.get('symbol')} {_cyc} 振幅 {amp24:.1f}% → "
              f"止损 {_os2:.1f}%→{stop_pct:.1f}%、目标1 {_ot2:.1f}%→{tp1_pct:.1f}%")
        # 2026-12-16 主人要求「盯档位分布」：每轮把定档结果落进 runs.jsonl，
        # 否则四档里到底哪几档在用、1d/1w/1M 是不是形同虚设，只能靠猜。
        try:
            RUN_STATS.setdefault("cycles", []).append({
                "sym": hit.get("symbol"), "cyc": _cyc,
                "amp": round(amp24, 1), "stop": stop_pct, "tp1": tp1_pct,
                "tf": hit.get("fc_tf"), "res": int(hit.get("fc_resonance") or 0),
            })
        except Exception:  # noqa: BLE001
            pass

    # 2026-12-17 左侧二次试探通道：止损锚结构位，不用振幅系数。
    # 「二次探底不破」这个判断本身就规定了「破了就是错」，所以止损只能放在
    # 「再破一次就真坏了」的位置——支撑/压力外侧留 sr_stop_buf_pct 的假跌破空间。
    if hit.get("_sr_setup"):
        # 杠杆也要统一压到结构单上限。止损既然锚在结构位（破位就走），仓位就不该按
        # 「右侧追进去有多确定」来给——OKB 那笔胜率够门槛，走了原逻辑 6x，配 4% 结构位
        # 止损等于单笔亏 24% 保证金，比它的信号强度大得多。左侧单没有右侧确认，
        # 唯一的假设就是「这个位置破不了」，容错空间本来就窄，杠杆必须压住。
        _cap0 = max(1, int(f.get("sr_lev_cap", 3)))
        if int(lev) > _cap0:
            print(f"  [左侧通道] {hit.get('symbol')} 杠杆 {lev}x→{_cap0}x"
                  f"（结构单无右侧确认，压到上限）")
            lev = _cap0
            hit["plan_lev"] = lev
        _srbuf = max(float(f.get("sr_stop_buf_pct", 4.0)), 1.5 * atr15_pct)
        _osr, _otr = stop_pct, tp1_pct
        stop_pct = round(min(_srbuf, 12.0), 2)
        tp1_pct = round(stop_pct / float(_cp["stop"]) * float(_cp["tp"]), 2)
        tp2_pct = round(tp1_pct * 1.8, 2)
        cap_note = (f"（左侧结构位止损：{_osr:.1f}%→{stop_pct:.1f}%、"
                    f"目标1 {_otr:.1f}%→{tp1_pct:.1f}%；给假跌破留空间）")
        # 挂单有效期也跟着改：等的是「下一次回踩结构位」，4h 档的 240 分钟不够
        # （BARD 12-15 00:31 挂 0.0674，当晚 05:00 才回踩）。卡片文案和结算用同一个值，
        # 否则卡片写「4 小时不成交就撤」、实际却在等一天。
        hit["plan_leg2_ttl_min"] = int(float(f.get("sr_wait_ttl_min", 1440)))
        print(f"  [左侧结构止损] {hit.get('symbol')} 止损 {_osr:.1f}%→{stop_pct:.1f}%、"
              f"目标1 {_otr:.1f}%→{tp1_pct:.1f}%")

    floor_pct = float(f.get("tp_min_pct", 0.8))
    tp1_pct = max(floor_pct, tp1_pct)
    tp2_pct = max(tp1_pct * 1.2, tp2_pct)

    # ② 再修盈亏比（顺序很重要：护栏必须在止损定档之后跑，否则会把结构位重新撑回去）。
    # 目标比止损还近 = 目标当天根本走不到 1R，这种单子赢小亏大。
    #   股票代币：抬止盈1 到止损距离（止损已锚在正股振幅上，不能为了配比把止损放大）
    #   其它币  ：把止损收到止盈1 的距离，下限 stop_pct_min
    if tp1_pct + 1e-9 < stop_pct:
        if hit.get("is_stock"):
            tp1_pct = stop_pct
            tp2_pct = max(tp2_pct, tp1_pct * 1.2)
            cap_note = (cap_note or "") + "（止盈1 抬到 1R，保证至少 1:1）"
        else:
            # 非股票：把止损收到目标距离，但止损不能收到噪音里（2% 或 2×ATR15 兜底）。
            # 旧写法 max(stop_pct_min=10, tp1) 在「振幅小 + 目标被振幅压过」时反而把
            # 止损撑回 10%，BTC 这种就是 rr 0.87 的倒挂单。
            _floor_stop = max(float(f.get("stop_pct_floor_pct", 2.0)), 2.0 * atr15_pct)
            stop_pct = max(min(stop_pct, tp1_pct), min(_floor_stop, tp1_pct))
            cap_note = (cap_note or "") + "（止损同步收到目标距离，保证至少 1:1）"
    # 兜底：止损已到噪声地板还是比目标远 → 抬目标，绝不留下倒挂单（主人底线 1:1）
    if tp1_pct + 1e-9 < stop_pct:
        tp1_pct = stop_pct
        tp2_pct = max(tp2_pct, tp1_pct * 1.2)
        cap_note = (cap_note or "") + "（止盈1 抬到 1R）"
    # ---- per-symbol 动态参数：只调这个币自己的止损/止盈倍数 ----
    # 依据是它自己历史单子的归因（止损太紧 / 盈亏比倒挂），不是别人的。
    _pol2 = _sym_pol(hit.get("symbol") or "")
    _smu = float(_pol2.get("stop_mult") or 1.0)
    _tmu = float(_pol2.get("tp_mult") or 1.0)
    if _smu != 1.0 or _tmu != 1.0:
        _old_s = stop_pct
        if _smu != 1.0:
            stop_pct = min(stop_pct * _smu, float(f.get("sym_stop_max_pct", 45.0)))
        if _tmu != 1.0:
            tp1_pct *= _tmu
            tp2_pct *= _tmu
        if stop_pct > _old_s + 1e-9 and _old_s > 0:
            _nl = max(1, int(math.floor(lev * _old_s / stop_pct)))
            if _nl < lev:
                lev = _nl
                hit["plan_lev"] = _nl
        cap_note = (cap_note or "") + (
            f"（{hit['symbol']} 自身样本调参：止损 ×{_smu:.2f}、止盈 ×{_tmu:.2f}"
            f"{f'，杠杆降到 {lev}x 保亏损额不变' if lev < int(hit.get('_lev0') or lev) else ''}）")
        hit["sym_tuned"] = True

    # ---- 2026-12-13 主人口径：止损按「下单金额的百分比」定，止盈按币价 ----
    # 亏多少 = 下单金额 × stop_loss_pct_of_margin%，所以杠杆不是拍出来的，是解出来的：
    #   lev = stop_loss_pct_of_margin / 价格止损%
    # 价格止损仍由结构位/噪声地板/1:1 护栏定（止盈按币价走，不看 u），
    # 这样「每单最多亏下单金额的 X%」变成恒定风险，不会因为某个币 ATR 大就意外亏一大笔。
    # 代价：高波动币的杠杆会被压得比较低（止损 30% → 1x），收益也同比缩小——这是主人
    # 明确要的风险优先口径，旧的「杠杆=max_lev×胜率档」只作为上限参与 min。
    _risk_m = float(f.get("stop_loss_pct_of_margin", 50.0))
    if _risk_m > 0 and stop_pct > 0:
        _lev_r = max(1, int(math.floor(_risk_m / stop_pct)))
        if _lev_r < lev:
            _l0 = lev
            lev = _lev_r
            hit["plan_lev"] = lev
            cap_note = (cap_note or "") + (
                f"（止损 = 下单金额 {_risk_m:.0f}%：价格止损 {stop_pct:.1f}% → 杠杆 {_l0}x→{lev}x）")
            hit["plan_tp_cap_note"] = cap_note

    hit["plan_tp_cap_note"] = cap_note

    # ---- 2026-12-13 修时序 bug ----
    # _short_term_plan 调 _entry_zone 时胜率还没算出来（winrate 在量价/合约/消息/位置
    # 四块跑完之后才有），所以「≥85 分第二腿收到 0.8%」永远走默认 1.6%。
    # 铁证：CORE 88 分、MON 85 分的第二腿都精确挂在 -1.60%。
    # 胜率到这里已经定了，用同一套结构锚点重算一次第二腿深度。
    if not hit.get("_zone_done"):
        # 胜率出来后重算一次第二腿：先把上一次的「不挂第二腿」标记清掉，
        # 否则一次误判会把 70% 仓位永久压成现价腿
        hit.pop("no_pullback", None)
        _sup2, _res2, _ = _key_levels(hit, direction)
        _zl2, _zh2, _zb2 = _entry_zone(hit, direction, f, _sup2, _res2)
        _ol = float(hit.get("plan_entry_low") or 0.0)
        _oh = float(hit.get("plan_entry_high") or 0.0)
        if _zl2 > 0 and _zh2 > 0 and (
                abs(_zl2 - _ol) > 1e-12 or abs(_zh2 - _oh) > 1e-12):
            hit["plan_entry_low"], hit["plan_entry_high"] = _zl2, _zh2
            hit["plan_basis"] = _zb2
            _p2 = hit.get("_plan_parts") or {}
            _w2 = "回踩" if direction == "做多" else "反抽"
            _tgt = _zh2 if direction == "做多" else _zl2
            _l2 = float(f.get("entry_leg2_pct", 70.0))
            _p2["how"] = (f"现价先挂 {100 - _l2:.0f}%，{_w2}到 {fmt_price(_tgt)} 再补 {_l2:.0f}%"
                          f"（按极值后回归位挂，不再贴现价）")
            hit["_plan_parts"] = _p2
            print(f"  [第二腿修正] {hit.get('symbol')} 胜率 {hit.get('winrate')}% → "
                  f"{fmt_price(_ol)}–{fmt_price(_oh)} 改为 {fmt_price(_zl2)}–{fmt_price(_zh2)}")
        hit["_zone_done"] = True

    hit["plan_stop_price_pct"] = round(stop_pct, 1)

    # ---- 两段入场：现价腿 + 结构腿 ----
    now_px = float(hit.get("plan_entry_now") or hit["price"])
    deep_px = float(hit["plan_entry_high"] if direction == "做多" else hit["plan_entry_low"])
    leg2_pct = float(f.get("entry_leg2_pct", 70.0))
    # 2026-12-17 左侧二次试探通道：整单 100% 挂在结构位，不留现价腿。
    # 两腿都指向同一个挂单价，止损止盈按它算；sim_open 里 leg1=0 → filled=False，
    # 只有价格真的回到结构位才成交——这才叫「挂单」，而不是挂上去就当成已成交。
    _srs2 = hit.get("_sr_setup")
    if _srs2:
        now_px = deep_px = float(_srs2["px"])
        leg2_pct = 100.0
    # 已经走完一段（空头：离 15m 20MA 超过 entry_extend_atr 个 ATR）时把现价腿压到很小：
    # 这时候追空就是卖在坑底，样本里这一档追空 4h 期望 -0.52%、胜率 36%；
    # 但完全不给现价腿会漏掉一半信号（等不到反抽就空手），所以留 10% 保成交。
    weak = False
    if direction == "做空":
        _atr = float(hit.get("atr5m") or 0.0) or now_px * 0.004
        _ma20 = float(hit.get("ma20_5m") or 0.0)
        if _ma20 > 0 and _atr > 0:
            weak = (_ma20 - now_px) / _atr >= float(f.get("entry_extend_atr", 2.0))
    if weak and f.get("entry_weak_leg2_only", True):
        leg2_pct = max(leg2_pct, float(f.get("entry_extend_leg2_pct", 90.0)))
        hit["plan_entry_note"] = "已走完一段，大头等反抽"
    # 回归概率不够（价格更可能顺着走）：第二腿不挂，全额现价进——
    # 摆一个等不到的回踩单，等于 70% 仓位永远不成交（主人 2026-12-15）
    if hit.get("no_pullback"):
        # 做空例外：反抽概率低 + 已经走完一段 = 追空，样本里这一档 4h 期望 -0.52%、
        # 胜率 36%（卖在坑底），这种不做，不是把 70% 挪到现价上硬追
        if direction == "做空" and weak:
            hit["st_dir"] = "观望"
            hit["st_plan"] = (f"观望（反抽概率只有 {hit.get('pb_prob')}%，等不到反抽；"
                              f"且价格已走完一段，追空容易卖在坑底，宁可不做）")
            return
        leg2_pct = 0.0
        hit["plan_entry_note"] = (hit.get("plan_entry_note") or "") + "回归概率低，不挂第二腿"
    leg2_pct = max(0.0, min(100.0, leg2_pct))
    leg1_pct = 100.0 - leg2_pct
    hit["plan_entry_leg1_pct"] = round(leg1_pct, 0)
    hit["plan_entry_leg2_pct"] = round(leg2_pct, 0)
    avg_px = (now_px * leg1_pct + deep_px * leg2_pct) / 100.0
    hit["plan_entry_avg"] = avg_px

    # 止损/止盈都以两腿成交后的均价为基准（只成交一腿时均价就是那一腿）
    stop, sl_pct = _stop_from_zone(avg_px, avg_px, direction, hit, f)
    if stop <= 0:
        return
    hit["plan_stop"] = stop
    hit["plan_stop_pct"] = sl_pct

    # 下单金额随权益浮动（权益 1000u → 100u；2000u → 200u）
    eq_now = float(f.get("_equity_now") or 0.0) or float(f.get("order_base_u", 1000.0))
    margin_pct = float(f.get("order_margin_pct", 10.0))
    margin_u = round(eq_now * margin_pct / 100.0, 1)
    # per-symbol 仓位折价：连亏 2 笔的币按 0.6 倍下，卡片和账本都用这个数
    _szm = float((_sym_pol(hit.get("symbol") or "").get("size_mult") or 1.0))
    if _szm != 1.0:
        margin_u = round(margin_u * _szm, 1)
    # 单笔亏损上限（2026-12-13 修）：杠杆和止损是两条独立算出来的线，乘起来没人管。
    # 实测 MON 10x 配 15% 止损 = 单笔计划亏 176u（15% 权益）、STRN 6x 配 28% = 197u（17%），
    # 而「单笔亏 3%~9% 权益」才是本来的口径。止损位置是结构定的不能动，只能压杠杆。
    _mlp = float(f.get("max_loss_pct_of_equity", 6.0))
    if margin_u > 0 and stop_pct > 0 and lev > 0 and eq_now > 0:
        _cap_u = eq_now * _mlp / 100.0
        _loss_now = margin_u * lev * stop_pct / 100.0
        if _loss_now > _cap_u + 1e-9:
            _nl3 = max(1, int(math.floor(_cap_u / (margin_u * stop_pct / 100.0))))
            if _nl3 < lev:
                _l0 = lev
                lev = _nl3
                hit["plan_lev"] = _nl3
                cap_note = (cap_note or "") + (
                    f"（单笔计划亏 {_loss_now:.0f}u 超 {_mlp:.0f}% 权益上限，"
                    f"杠杆 {_l0}x→{_nl3}x 收到 {margin_u * _nl3 * stop_pct / 100.0:.0f}u）")
                hit["plan_tp_cap_note"] = cap_note
    hit["plan_equity_u"] = round(eq_now, 1)
    hit["plan_margin_u"] = margin_u
    hit["plan_total_pct"] = round(margin_pct * lev, 1)   # 名义占权益%（下单×杠杆）
    # 亏损 u 是派生值：名义 = 下单 × 杠杆，价格走 stop_pct% 就亏 名义 × stop_pct%
    hit["plan_loss_u"] = round(margin_u * lev * stop_pct / 100.0, 1)
    hit["plan_loss_pct"] = round(stop_pct, 1)

    base_px = avg_px
    # ---- 止盈吸附结构位（2026-12-14 主人：不是「我设多少就是多少」，要按行情结构定档）----
    # 1R 的机械目标只是骨架，真正的止盈要挂在市场认的价位上（近 20 根极值/20MA/前高前低）。
    # 只吸附 0.6~1.6 倍距离的档位：更近的结构位会把盈亏比做坏，更远的等于没吸附。
    _tp1_nominal = tp1_pct
    try:
        _supS, _resS, _ = _key_levels(hit, direction)
    except Exception:  # noqa: BLE001
        _supS = _resS = 0.0
    _lvl = float((_resS if direction == "做多" else _supS) or 0.0)
    # 2026-12-15：结构位吸附只给 4h / 1d 两档用。
    # _key_levels 给的是近 2 小时 / 24 小时极值，拿它当周线、月线的目标位是把长周期做成了短周期
    # ——实测 1w 档目标 5.2% 被 2 小时低点压回 4.0%，1M 档也一样。长周期目标只按振幅定。
    if _cyc not in ("4h", "1d"):
        _lvl = 0.0
    if _lvl > 0 and base_px > 0 and ((_lvl > base_px) if direction == "做多" else (_lvl < base_px)):
        _d_pct = abs(_lvl / base_px - 1) * 100
        if 0.6 * _tp1_nominal <= _d_pct <= 1.6 * _tp1_nominal:
            tp1_pct = round(_d_pct, 2)
            tp2_pct = max(tp2_pct, tp1_pct * 2.0)   # 结构位把 1R 拉近了，2R 跟着抬，保住 2:1
            cap_note = (cap_note or "") + (
                f"（止盈1 吸附结构位 {fmt_price(_lvl)}：{_tp1_nominal:.1f}%→{tp1_pct:.1f}%）")
            hit["plan_tp_cap_note"] = cap_note
    if direction == "做多":
        hit["plan_tp1"] = base_px * (1 + tp1_pct / 100)
        hit["plan_tp2"] = base_px * (1 + tp2_pct / 100)
    else:
        hit["plan_tp1"] = base_px * (1 - tp1_pct / 100)
        hit["plan_tp2"] = base_px * (1 - tp2_pct / 100)
    hit["plan_tp1_pct"] = round(tp1_pct, 2)
    hit["plan_tp2_pct"] = round(tp2_pct, 2)
    hit["plan_tp1_u"] = round(margin_u * lev * tp1_pct / 100.0, 1)
    hit["plan_tp2_u"] = round(margin_u * lev * tp2_pct / 100.0, 1)

    # ---- 盈亏比闸门（2026-12-14 主人：盈利要大于或者远远大于亏损）----
    # 用真实止损距离算，不用「计划止损%」的展示值：赢面（止盈2）覆盖不了输面的单子，
    # 做一百次也只是把手续费和滑点喂给交易所。
    # sl_pct 是带符号的（做多为负、做空为正），盈亏比只看距离，必须取绝对值，
    # 否则所有做多单的 rr 都会算成 0、被闸门全拦成观望（12-14 首次上线就踩到）
    _sl_abs = abs(sl_pct)
    _rr = (tp2_pct / _sl_abs) if _sl_abs > 0 else 0.0
    hit["plan_rr"] = round(_rr, 2)
    hit["plan_rr_txt"] = f"{_rr:.2f}:1"
    _min_rr = float(f.get("min_rr", 2.0) or 0.0)
    if _min_rr > 0 and _rr < _min_rr - 1e-6:
        hit["st_dir"] = "观望"
        hit["st_plan"] = (
            f"观望（盈亏比 {_rr:.2f}:1 < {_min_rr:.1f}:1：止盈2 只有 {tp2_pct:.1f}%、"
            f"止损 {_sl_abs:.1f}%，赢面不够覆盖输面，宁可不做）")
        hit["rr_block"] = round(_rr, 2)
        print(f"  [盈亏比] {hit.get('symbol')} {direction} {_rr:.2f}:1 不到 {_min_rr:.1f}:1 → 观望")
        return

    # 持有周期：目标距离 ÷ 日振幅（一天走完一个日振幅的速度），得出预计天数
    days = (tp1_pct / amp24) if amp24 > 0 else 3.0
    stage = hit.get("stage") or "观察期"
    # 2026-12-15 主人：持有档直接跟交易周期走，不再按天数二次推断
    hold = {"4h": "1D", "1d": "3D", "1w": "1W", "1M": "1M"}.get(_cyc, "3D")
    hit["plan_hold"] = hold
    hit["plan_days_est"] = round(days, 1)

    # ---- 每单必须带三样东西（主人 2026-12-15）----
    # ① 周期级别（这笔按哪个时间级别的信号开）② 预计盈利时间（到止盈1）
    # ③ 方向概率 + 反向概率（空 30% = 多 70%，互补，不许两头都给高概率）
    #
    # 2026-12-15 晚 主人第二次点：标签和预计时间必须自洽。
    # 旧写法 tf_label 直接取 _classify_tf 的波动率分类——日波动 20% 的币被判「分钟级」
    # → 卡片写「15m 级」，可 days = 止盈距离/日振幅 算出来是 2 天，同一行又写「预计 48 小时」。
    # 标 15 分钟却要等两天，这个标签就是骗自己的。现在改成：写多少小时就标什么级别，
    # 级别由预计天数反推；预计时间给区间不给点值（预测不可能精确到小时）。
    # 周期标签直接用交易周期档（4h/1d/1w/1M）：目标已经是按周期定的，两者必然自洽。
    # 反过来用 days 推周期，会在目标被振幅上限压过时推出一个假的短周期。
    hit["tf_label"] = _cyc
    _hours = max(0.5, float(hit.get("plan_days_est") or 0.0) * 24.0)
    hit["eta_hours"] = round(_hours, 1)
    _lo, _hi = _hours * 0.6, _hours * 1.6
    # 4h 档的持有期本来就在一天以内，用「天」显示会出现「0.4~1.1 天」这种读不顺的写法
    if _cyc == "4h" or _hi < 24:
        hit["eta_txt"] = f"{max(0.5, _lo):.0f}~{min(_hi, 24):.0f} 小时"
    else:
        hit["eta_txt"] = f"{_lo / 24:.1f}~{_hi / 24:.1f} 天"
    hit["dir_prob"] = int(round(wr))
    hit["dir_prob_opp"] = int(round(100 - wr))
    hit["loss_prob"] = hit["dir_prob_opp"]

    head = hit.get("st_head") or ""
    if hit.get("conflict_resolved"):
        head = f"⚖️ 长短期冲突按盈亏比选{direction}"
    _word = "回踩" if direction == "做多" else "反抽"
    if leg2_pct <= 0:
        _entry_txt = f"现价 100% 进（{_word}概率低，不挂第二腿）"
    elif leg1_pct > 0:
        _entry_txt = (f"挂单 {fmt_price(now_px)}（现价 {leg1_pct:.0f}%）"
                      f"+ {_word} {fmt_price(deep_px)}（{leg2_pct:.0f}%）")
    else:
        _entry_txt = f"挂单 {fmt_price(deep_px)}（只等{_word}，不追现价）"
    # 第二腿挂单有效期按交易周期给（4h 档 4 小时、1d 档 24 小时、1w 档 48 小时、1M 档 4 天）
    _ttl_min = int(hit.get("plan_leg2_ttl_min") or f.get("order_ttl_min", 60))
    _ttl_txt = (f"挂单 {_ttl_min} 分钟" if _ttl_min < 120
                else f"挂单 {_ttl_min / 60:.0f} 小时")
    txt = (
        f"{_entry_txt}（{hit.get('plan_basis') or ''}）"
        f"｜止损 {fmt_price(stop)}（{sl_pct:+.1f}% → 亏 {hit['plan_loss_u']:.0f}u）{hit.get('plan_tp_cap_note') or ''}"
        f"｜{parts.get('level_txt', '')}｜{parts.get('how', '')}｜{parts.get('chase', '')}"
        f"｜{hit['tf_label']} 级入场｜预计 {hit['eta_txt']}到止盈1"
        f"｜{'多' if direction == '做多' else '空'} {hit['dir_prob']}% / 反向 {hit['dir_prob_opp']}%"
        f"｜{_ttl_txt}不成交就撤｜{parts.get('reason', '')}"
    )
    hit["st_plan"] = (head + "｜" + txt) if head else txt

def _smart_intent(hit: dict) -> dict:
    """庄家意图概率：高位派发 / 即将拉升 各 0-100 分，外加交易者情绪温度。

    指标全部来自公开盘口数据，不猜消息（消息面另有 news 模块单独加权）：
      1) 持仓结构：大户多空比、1h 大户账户数 / 持仓量变化
         —— 账户数增、持仓量降 = 散户进场接盘、大户减仓，最典型的派发
         —— 账户数降、持仓量增 = 大户集中加仓、散户离场，最典型的拉升前
      2) 量价行为：量比、长上影 / 长下影、收盘在区间的位置、24h 位置、24h 涨幅
         —— 放量滞涨 + 长上影 + 收在区间下沿 = 出货；放量收在上沿 = 有人在抢
      3) 合约情绪：资金费率、主动买卖比、OI 增速、控盘率 / Vol-OI
         —— 费率过高 = 多头拥挤（谁在给谁抬轿子）；OI 增而价格不涨 = 增仓滞涨
    情绪温度看参与度：量比 ≥3 或 振幅 ≥12% 且主动买 ≥60% = 火热；
    量比 <0.8 且振幅 <3% = 冰冷；其余温和。
    """
    dis = 0.0
    up = 0.0
    why: list[str] = []

    ch24 = float(hit.get("change_24h") or 0)
    ch1h = float(hit.get("change_1h") or 0)
    amp = float(hit.get("amplitude") or 0)
    pos = hit.get("pos_20d")
    pos = float(pos) if pos is not None else None
    vr = float(hit.get("vol_vs_20d") or 0)
    up_sh = float(hit.get("upper_shadow") or 0)
    close_pos = float(hit.get("close_pos") or 0.5)
    oi_ch = float(hit.get("oi_change") or 0)
    lsr = float(hit.get("top_lsr") or 0)
    taker = float(hit.get("taker_ratio") or 0)
    fr = hit.get("funding_rate")
    smart = hit.get("smart") or {}
    bias = float(smart.get("bias") or 0)
    phase = smart.get("phase") or ""
    h1 = ((smart.get("oi_tf") or {}).get("h1") or {})
    acct_d = h1.get("acct_d")
    size_d = h1.get("size_d")

    # ---------- 高位派发 ----------
    if ch24 >= 25:
        dis += 12
        why.append(f"24h 已涨 {ch24:.0f}%")
    if "派发" in phase:
        dis += 20
        why.append("1h 放量下杀（高位派发形态）")
    if acct_d is not None and size_d is not None and acct_d > 0.02 and size_d < -0.02:
        dis += 18
        why.append("1h 大户账户增/持仓降（散户接盘）")
    if 0 < lsr < 0.8:
        dis += 10
        why.append(f"大户多空比 {lsr:.2f} 偏空")
    if 0 < taker < 0.45:
        dis += 8
        why.append(f"主动卖占 {(1 - taker) * 100:.0f}%")
    if up_sh >= 0.45 and close_pos <= 0.5:
        dis += 12
        why.append(f"长上影 {up_sh * 100:.0f}%")
    if fr is not None and float(fr) >= 0.0005:
        dis += 10
        why.append(f"费率 {float(fr) * 100:.3f}% 多头拥挤")
    if oi_ch > 2 and ch1h <= 0:
        dis += 10
        why.append("OI 增而价不涨（增仓滞涨）")
    if amp >= 15 and pos is not None and pos >= 0.8:
        dis += 8
        why.append(f"振幅 {amp:.0f}% 且 20 日位置 {pos * 100:.0f}%")
    if bias <= -2:
        dis += 8
        why.append("多周期行为偏空")

    # ---------- 即将拉升 ----------
    if acct_d is not None and size_d is not None and acct_d < -0.02 and size_d > 0.02:
        up += 18
        why.append("1h 大户集中加仓（账户降/持仓增）")
    if oi_ch > 2 and abs(ch1h) < 1.0:
        up += 12
        why.append("OI 增而价横（蓄势）")
    if vr >= 2 and close_pos >= 0.6:
        up += 12
        why.append(f"量比 {vr:.1f}× 且收在上沿")
    if taker > 0.55:
        up += 8
        why.append(f"主动买占 {taker * 100:.0f}%")
    ctrl = hit.get("control_rate")
    voi = hit.get("vol_oi")
    if ctrl is not None and float(ctrl) >= 90 and voi is not None and float(voi) >= 20:
        up += 15
        why.append(f"控盘 {float(ctrl):.0f}% / Vol-OI {float(voi):.0f}×（妖币结构）")
    if pos is not None and pos <= 0.4:
        up += 8
        why.append(f"20 日位置 {pos * 100:.0f}%（低位）")
    if "主升" in phase or "反抽" in phase:
        up += 10
        why.append(phase)
    if bias >= 2:
        up += 8
        why.append("多周期行为偏多")

    if vr >= 3 or (amp >= 12 and taker >= 0.6):
        mood = "火热"
    elif vr < 0.8 and amp < 3:
        mood = "冰冷"
    else:
        mood = "温和"

    return {
        "dis": int(round(max(0.0, min(100.0, dis)))),
        "up": int(round(max(0.0, min(100.0, up)))),
        "mood": mood,
        "why": "、".join(why) or "无显著信号",
    }


def _apply_smart_money(hit: dict, f: dict) -> None:
    """把庄家意图折进胜率（±8 分封顶），派发概率过高直接放弃。"""
    sm = _smart_intent(hit)
    hit["sm"] = sm
    if not f.get("smart_money_enabled", True):
        return
    tilt = max(-8.0, min(8.0, (sm["up"] - sm["dis"]) / 8.0))
    if abs(tilt) >= 0.5:
        before = float(hit.get("winrate") or 0)
        hit["winrate"] = int(round(max(0.0, min(100.0, before + tilt))))
        hit["winrate_sm_tilt"] = round(tilt, 1)
        hit["winrate_detail"] = (hit.get("winrate_detail") or "") + (
            f"；庄家意图 {tilt:+.0f}（派发 {sm['dis']}% / 拉升 {sm['up']}% / 情绪{sm['mood']}）"
        )
    if sm["dis"] >= float(f.get("smart_money_block_dis", 70)):
        hit["sm_block"] = f"庄家高位派发概率 {sm['dis']}%（{sm['why']}）"


def _apply_tp_split(hit: dict, f: dict) -> None:
    """按持有周期定分批比例（1D 30/40/30 推保本、3D 20/30/50、1W 10/20/70）。

    只负责「分几批、每批多少、最后一档怎么走」这一件事。
    仓位/止损/止盈/杠杆的唯一来源是 _finalize_plan——这里以前还会顺手再算一遍
    并拼一段 hit["plan"] 文案，那段文案描述的是早就废掉的「总仓 30% 本金分 3 批」，
    卡片又不渲染它，等于每天算一份没人看、还和 st_plan 打架的旧口径。
    """
    if not f.get("position_plan_enabled", True):
        return
    if hit.get("st_dir") not in ("做多", "做空"):
        return
    tp_plans = {
        "1D": (30, 40, 30, "推保本"),
        "3D": (20, 30, 50, "跌破 1h 10EMA 走"),
        "1W": (10, 20, 70, "跌破 1h 20MA 走"),
    }
    hit["plan_tp_split"] = tp_plans.get(hit.get("plan_hold") or "3D", tp_plans["3D"])

def _long_view(hit: dict, daily: dict | None, cfg: dict) -> tuple[str, str]:
    """长期（1-2 周）：先按位置/结构判吸筹 or 派发，再用多周期庄家行为加权修正。"""
    f = cfg["filters"]
    pos = None
    if daily and daily["hi"] > daily["lo"]:
        pos = (hit["price"] - daily["lo"]) / (daily["hi"] - daily["lo"])
        hit["pos_20d"] = pos
    if hit.get("breakout_1h"):
        lt_dir, stage = "看多", "吸筹完成、右侧突破"
    elif hit.get("breakdown_1h"):
        lt_dir, stage = "看空", "派发完成、右侧破位"
    elif pos is not None:
        if pos >= 0.8 and hit["change_24h"] >= 15:
            lt_dir, stage = "看空", "派发 · 20 日高位 + 24h 大涨，警惕借利好出货"
        elif pos >= 0.7:
            lt_dir, stage = "看空", "派发 · 20 日区间高位滞涨"
        elif pos <= 0.4:
            lt_dir, stage = "看多", "吸筹 · 20 日区间低位"
        else:
            lt_dir, stage = "看多", "吸筹 · 区间中部蓄势"
    elif hit["change_24h"] >= 0:
        lt_dir, stage = "看多", "吸筹 · 1h 结构偏强，日线数据缺失"
    else:
        lt_dir, stage = "看空", "派发 · 1h 结构偏弱，日线数据缺失"

    # ---- 庄家行为加权（1d 放量方向 / 4h 当下动作 / 大户持仓趋势）----
    sm = hit.get("smart") or {}
    tf = sm.get("tf") or {}
    d1 = tf.get("d1") or {}
    h4 = tf.get("h1") or {}
    d1_chg = float(d1.get("chg") or 0.0)
    d1_vol = float(d1.get("vol") or 0.0)
    h4_chg = float(h4.get("chg") or 0.0)
    h4_vol = float(h4.get("vol") or 0.0)
    h4oi = (sm.get("oi_tf") or {}).get("h1") or {}
    acct_d = h4oi.get("acct_d")
    size_d = h4oi.get("size_d")
    notes: list[str] = []
    score = 0
    if d1_chg > 8 and d1_vol >= 1.3:
        score += 1
        notes.append(f"1d 放量 {d1_vol:.1f}× 累涨 {d1_chg:+.1f}%（日线级别在收筹）")
    elif d1_chg < -8 and d1_vol >= 1.3:
        score -= 1
        notes.append(f"1d 放量 {d1_vol:.1f}× 累跌 {d1_chg:+.1f}%（日线级别在出货）")
    if h4_chg > 2.5 and h4_vol >= 1.1:
        score += 1
        notes.append(f"4h 放量 {h4_vol:.1f}× 累涨 {h4_chg:+.1f}%（当下仍在拉）")
    elif h4_chg < -2.5 and h4_vol >= 1.1:
        score -= 1
        notes.append(f"4h 放量 {h4_vol:.1f}× 累跌 {h4_chg:+.1f}%（当下仍在砸）")
    if size_d is not None:
        if size_d > 0.02 and (acct_d is None or acct_d < 0.02):
            score += 1
            notes.append(f"大户持仓 {size_d:+.2f} 增、账户未同步增（筹码向少数人集中）")
        elif size_d < -0.02:
            score -= 1
            notes.append(f"大户持仓 {size_d:+.2f} 减（长期筹码流出）")
    if score >= 2:
        lt_dir = "看多"
        stage = f"{stage}｜庄家行为加持"
    elif score <= -2:
        lt_dir = "看空"
        stage = f"{stage}｜庄家行为转弱"

    # 低位 ≠ 吸筹：20 日区间低位只说明「跌下来了」，还得有「跌不动」的证据才算有人在收筹。
    # 以前 pos<=0.4 一律判吸筹看多，结果单边下跌里价格永远在区间底部 → 长期永远看多 →
    # 所有顺势做空都被判「与长期方向冲突」强制观望（ZHONGJI 82 分连判 14 轮就是这么来的），
    # 而同一张卡片的逻辑行还写着「1h/1d 仍下行，偏诱多」——自己跟自己打架。
    # 判据：还在跌（24h 跌超 3%）且没有「日线放量收筹」加持 → 下跌延续，不是吸筹。
    _need_stop = bool(f.get("long_view_need_stop_fall", True))
    _down_24h = float(hit.get("change_24h") or 0.0)
    if (_need_stop and lt_dir == "看多" and stage.startswith("吸筹") and score < 2
            and _down_24h <= -float(f.get("long_view_downtrend_24h", 3.0))):
        lt_dir = "看空"
        stage = f"下跌延续 · 20 日低位但未止跌（24h {_down_24h:+.1f}%）"
    hit["lt_smart_score"] = score
    hit["lt_smart"] = "；".join(notes)
    return lt_dir, stage


def _insider_hint(hit: dict) -> str:
    """老鼠仓 / 抢跑的代理指标（用公开数据推，不是真的知道谁在建仓）。"""
    vr5 = hit.get("vol_ratio_5m") or 0
    c5 = hit.get("change_5m") or 0
    oi = hit.get("oi_change")
    v20 = hit.get("vol_vs_20d")
    c15 = hit.get("change_15m") or 0

    if vr5 >= 3 and abs(c5) < 0.5:
        return "5m 巨量但价格几乎不动，疑似对倒/老鼠仓试盘"
    if v20 is not None and v20 >= 2 and oi is not None and oi < 1:
        return "现货放量但合约未增仓，疑似知情资金抢跑（消息可能还没公开）"
    if oi is not None and oi >= 5 and abs(c15) < 1:
        return "合约增仓但价格横盘，疑似提前埋伏建仓"
    return ""


def _stock_assess(hit: dict, cfg: dict) -> None:
    """股票代币独立胜率模型：量能 35 + 位置 30 + 时段 20 + 趋势 15。

    股票代币没有庄家控盘、没有真实持仓量（做市商对冲出来的），妖币那套
    「控盘率 + Vol/OI + 妖指」在这里全是噪声。正股口径真正决定胜率的是：
    ① 当天有没有资金（量比）② 进的位置贵不贵（距日内高低点）③ 是不是美股
    真正在交易的时段（盘后流动性断崖，隔夜跳空直接打穿止损）④ 1h 和 24h 同不同向。
    """
    f = cfg["filters"].get("stock_token") or {}
    parts: dict[str, str] = {}
    raw = 0
    missing = 0

    price = float(hit["price"])
    vr = float(hit.get("vol_ratio") or 0)
    ch15 = float(hit.get("change_15m") or 0)
    ch1h = float(hit.get("change_1h") or 0)
    ch24 = float(hit.get("change_24h") or 0)
    gap = float(hit.get("gap_pct") or 0)
    amp = float(hit.get("amplitude") or 0)
    sess = hit.get("us_session") or ""
    hi24 = hit.get("hi_24h")
    lo24 = hit.get("lo_24h")

    # ---------- 方向：1h 定趋势，15m 定扣动扳机 ----------
    if ch1h >= 0.3 and ch15 >= -0.15:
        d = "做多"
    elif ch1h <= -0.3 and ch15 <= 0.15:
        d = "做空"
    else:
        d = "观望"
    # 没量就没有行情：量比不到 1.2 的股票代币，方向再漂亮也不做
    _min_vr = float(f.get("min_vol_ratio", 1.2))
    if vr < _min_vr:
        d = "观望"
    hit["st_dir"] = d
    hit["lt_dir"] = "看多" if ch1h > 0 else ("看空" if ch1h < 0 else "中性")
    hit["lt_stage"] = "上升趋势" if ch1h >= 0.8 else ("下降趋势" if ch1h <= -0.8 else "横盘")

    # ---------- A 量能 35 ----------
    if vr >= 3.0:
        a = 35; a_txt = f"量比 {vr:.1f}× 爆量"
    elif vr >= 2.2:
        a = 28; a_txt = f"量比 {vr:.1f}× 显著放量"
    elif vr >= 1.8:
        a = 22; a_txt = f"量比 {vr:.1f}× 放量"
    elif vr >= 1.3:
        a = 15; a_txt = f"量比 {vr:.1f}× 温和放量"
    elif vr >= 1.0:
        a = 8; a_txt = f"量比 {vr:.1f}× 平量"
    else:
        a = 2; a_txt = f"量比 {vr:.1f}× 缩量（没人接）"
    raw += a; parts["量能"] = f"{a}/35（{a_txt}）"

    # ---------- B 位置 30：日内高低点位置 + 振幅 ----------
    pos = None
    if hi24 and lo24 and float(hi24) > float(lo24):
        pos = (price - float(lo24)) / (float(hi24) - float(lo24))
    if pos is None:
        missing += 30
        parts["位置"] = "缺失/30"
    else:
        if d == "做多":
            # 做多要「不追在天花板」：0.45-0.70 是最舒服的区间（有回踩空间，又不算追高）
            if 0.45 <= pos <= 0.70:
                b = 30
            elif 0.30 <= pos < 0.45:
                b = 24          # 偏低，可能还在下跌中继
            elif 0.70 < pos <= 0.85:
                b = 14          # 追高，但没到极端
            elif pos < 0.30:
                b = 16          # 低位，趋势没走出来
            else:
                b = 4           # 贴着 24h 高点，回撤概率高
        elif d == "做空":
            if 0.30 <= pos <= 0.55:
                b = 30
            elif 0.55 < pos <= 0.70:
                b = 24
            elif 0.15 <= pos < 0.30:
                b = 14
            elif pos > 0.70:
                b = 16
            else:
                b = 4           # 贴着 24h 低点做空，反弹风险大
        else:
            b = 15
        raw += b
        parts["位置"] = f"{b}/30（日内 {pos*100:.0f}% 位）"

    # ---------- C 时段 20：盘后流动性断崖，直接不给分 ----------
    # 美股日内流动性是 U 形：开盘 30 分钟和收盘 30 分钟最厚，午盘（美东 12-14 点）最薄
    _c_txt = sess or "—"
    if sess == "盘中":
        _hm = _us_minutes()
        if _hm is not None and (570 <= _hm <= 600 or 930 <= _hm <= 960):
            c = 20; _c_txt = "盘中·开盘/收盘黄金窗口"
        elif _hm is not None and 720 <= _hm <= 840:
            c = 12; _c_txt = "盘中·午盘低流动性"
        else:
            c = 17; _c_txt = "盘中"
    elif sess == "盘前":
        c = 14
    elif sess == "盘后":
        c = 4
    else:
        c = 0
    raw += c; parts["时段"] = f"{c}/20（{_c_txt}）"

    # ---------- D 趋势 15：1h 与 24h 同向 ----------
    same = (ch1h > 0 and ch24 > 0) or (ch1h < 0 and ch24 < 0)
    dd = 15 if same else 7
    raw += dd
    parts["趋势"] = f"{dd}/15（1h {ch1h:+.2f}% / 24h {ch24:+.1f}%，{'同向' if same else '背离'}）"

    # ---------- 扣分项 ----------
    pen = 0
    if abs(gap) >= 3.0:
        pen += 10
        parts["跳空"] = f"-10（隔夜跳空 {gap:+.1f}%）"
    if amp >= 15:
        pen += 6
        parts["振幅"] = f"-6（24h 振幅 {amp:.1f}%，异常）"
    if ch24 > 80:
        pen += 12
        parts["涨幅"] = f"-12（24h 已涨 {ch24:+.0f}%，追高即接盘）"
    raw -= pen

    denom = max(1, 100 - missing)
    hit["winrate"] = int(round(max(0.0, min(100.0, raw / denom * 100))))
    hit["winrate_brief"] = " · ".join(f"{k} {v}" for k, v in parts.items()) + (
        f"（{denom} 分制折算）" if missing else ""
    )
    hit["conflict"] = ""
    hit["st_head"] = f"股票代币 {sess}｜量比 {vr:.1f}×｜日内 {('%.0f%%' % (pos*100)) if pos is not None else '—'} 位"
    # 动能分：量比 + 15m 动能 + 振幅，不给到 100 是因为股票代币波动天花板低
    hit["yao_index"] = int(min(100, 30 + min(30, vr * 9) + min(25, abs(ch15) * 12) + min(15, amp * 1.2)))
    hit["control_rate"] = None
    hit["control_txt"] = "不适用（做市商对冲，无庄家控盘）"


_CG_TREND: set | None = None


def _cg_trending(cfg: dict) -> set:
    """CoinGecko 热搜币种（新币评估用）：每轮只拉一次，失败就当空集，不拖慢主流程。"""
    global _CG_TREND
    if _CG_TREND is not None:
        return _CG_TREND
    _CG_TREND = set()
    if not cfg["filters"].get("cg_trending_enabled", True):
        return _CG_TREND
    try:
        data = _safe_get("https://api.coingecko.com/api/v3/search/trending", quiet=True) or {}
        for it in (data.get("coins") or []):
            sym = str(((it.get("item") or {}).get("symbol") or "")).upper()
            if sym:
                _CG_TREND.add(sym)
        print(f"热搜源 CoinGecko：{len(_CG_TREND)} 个")
    except Exception:  # noqa: BLE001
        pass
    return _CG_TREND


_CG_PROFILE: dict = {}


def _cg_profile(cfg: dict, base: str) -> dict:
    """项目底细（新币评估用，主人第六条点名要看的「公司官网/社区」）。

    CoinGecko 两步：search 拿到 id，再取 /coins/{id} 的官网链接与社群人数。
    只在单个币第一次遇到时拉，失败就返回空 dict，绝不影响主流程。
    """
    base = str(base or "").upper()
    if not base:
        return {}
    if base in _CG_PROFILE:
        return _CG_PROFILE[base]
    prof: dict = {}
    _CG_PROFILE[base] = prof
    if not cfg["filters"].get("cg_profile_enabled", True):
        return prof
    try:
        res = _safe_get("https://api.coingecko.com/api/v3/search",
                        {"query": base}, quiet=True) or {}
        cid = ""
        for c in (res.get("coins") or []):
            if str(c.get("symbol") or "").upper() == base:
                cid = c.get("id") or ""
                break
        if not cid:
            return prof
        d = _safe_get(f"https://api.coingecko.com/api/v3/coins/{cid}",
                      {"localization": "false", "tickers": "false",
                       "market_data": "false", "community_data": "true",
                       "developer_data": "false"}, quiet=True) or {}
        links = d.get("links") or {}
        homes = [u for u in (links.get("homepage") or []) if u]
        cd = d.get("community_data") or {}
        prof = {
            "id": cid,
            "has_site": bool(homes),
            "site": homes[0] if homes else "",
            "twitter": int(cd.get("twitter_followers") or 0),
            "telegram": int(cd.get("telegram_channel_user_count") or 0),
            "reddit": int(cd.get("reddit_subscribers") or 0),
            "categories": (d.get("categories") or [])[:3],
        }
        _CG_PROFILE[base] = prof
        print(f"项目底细 {base}：官网 {'有' if prof['has_site'] else '无'}"
              f"｜推特 {prof['twitter']}｜电报 {prof['telegram']}")
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 项目底细取不到 {base}：{err}")
    return prof


def assess_forecast(hit: dict, cfg: dict) -> None:
    """多尺度预测（2026-12-11 新增）：10 个周期方向 + 关键位 + 把握度，并把胜率与预测绑定。

    口径（主人定的）：预测有把握就是高胜率，看不清就是低胜率——
    所以胜率不是「因子加总后硬凑到 70」，而是「因子分 + 预测把握度修正」：
        修正 = clamp((把握度 - 60) × 0.35, -12, +8)
        预测方向与本次交易方向相反 → 再 -8
    这样「因子说能做、预测说看不清」的单子会自己掉到门槛以下，不再硬推。
    """
    if forecast_mod is None or not cfg["filters"].get("forecast_enabled", True):
        return
    try:
        hit["cg_trending"] = str(hit.get("base") or "").upper() in _cg_trending(cfg)
        fc = forecast_mod.build(cfg, hit, fetch_klines)
        # 项目底细（官网/推特/电报）只给新币拉：成熟币不看这个，省 CoinGecko 请求配额
        if fc.get("ok") and fc.get("partial") and not hit.get("cg_profile"):
            hit["cg_profile"] = _cg_profile(cfg, hit.get("base"))
            if hit["cg_profile"]:
                fc = forecast_mod.build(cfg, hit, fetch_klines)   # 重算一次，把官网/社群算进热度
    except Exception as err:  # noqa: BLE001
        hit["fc"] = {"ok": False, "why": f"预测失败：{err}"}
        return
    hit["fc"] = fc
    if not fc.get("ok"):
        return
    # 预测一出来就记账（不是等下单才记）：没成交的预测也是样本，否则只统计「做了的单」，
    # 准确率会被「只做自己爱做的方向」污染，永远看不到真实基线。
    _fc_log(hit, fc)
    try:
        _shadow_log(hit, cfg)          # 影子模式：只记账，不影响胜率/下单
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 影子因子记账失败：{err}")
    # 与「适合这个币的交易周期」对应的那一档预测，才是这次交易的判据
    key = TF_KEY.get(fc.get("best_tf") or "", "4h")
    r = (fc.get("horizons") or {}).get(key) or {}
    hit["fc_key"] = key
    hit["fc_dir"] = r.get("dir")
    hit["fc_conf"] = r.get("conf")
    hit["fc_tf"] = fc.get("best_tf")
    hit["fc_tf_why"] = fc.get("best_tf_why")
    hit["fc_bounce"] = fc.get("bounce_prob")

    # ---- 2026-12-15 主人：长周期定方向，短周期只找位 ----
    # 1 周 + 1 日两档都跟本次方向相反 → 直接观望，不做。
    # 依据：271 条回检里 1h 看多 0/7、4h 看多 4/15，全是逆着大周期做多被埋。
    _hz0 = fc.get("horizons") or {}
    _h1w = (_hz0.get("1w") or {}).get("dir")
    _h1d = (_hz0.get("1d") or {}).get("dir")
    hit["fc_1w"] = _h1w
    hit["fc_1d"] = _h1d
    if hit.get("st_dir") in ("做多", "做空"):
        _want0 = "看多" if hit["st_dir"] == "做多" else "看空"
        _res_cnt = sum(1 for _x in (_h1w, _h1d) if _x == _want0)
        _opp_cnt = sum(1 for _x in (_h1w, _h1d) if _x in ("看多", "看空") and _x != _want0)
        hit["fc_resonance"] = _res_cnt
        if _opp_cnt >= 2:
            hit["st_dir"] = "观望"
            hit["st_plan"] = (f"观望（1周{_h1w}、1日{_h1d}，都跟{_want0}相反："
                              f"逆大周期不做）")
            hit["res_block"] = True
            print(f"  [共振] {hit.get('symbol')} 1w={_h1w} 1d={_h1d} vs {_want0} → 观望")

    d = hit.get("st_dir")
    if d in ("做多", "做空"):
        want = "看多" if d == "做多" else "看空"
        align = 1 if r.get("dir") == want else (-1 if r.get("dir") in ("看多", "看空") else 0)
        adj = max(-12.0, min(8.0, (float(r.get("conf") or 0) - 60.0) * 0.35))
        if align < 0:
            adj -= 8.0
        hit["fc_align"] = align
        hit["winrate_pre_fc"] = hit.get("winrate")
        hit["winrate_fc_adj"] = round(adj, 1)
        hit["winrate"] = int(round(max(30.0, min(96.0, float(hit.get("winrate") or 0) + adj))))
        if align < 0:
            hit["fc_conflict"] = f"预测（{r.get('label', key)}）{r.get('dir')} 与本次{d}相反"
        # 走到止盈1 大概要多久（随机游走口径，给「预计盈利时间」用）
        _tp1 = float(hit.get("plan_tp1") or 0)
        _base = float(hit.get("plan_entry_avg") or hit.get("price") or 0)
        if _tp1 > 0 and _base > 0:
            hit["fc_eta_tp1"] = forecast_mod.eta_text(abs(_tp1 / _base - 1) * 100, fc)
    if os.environ.get("ALERT_DEBUG"):
        print(f"  [debug] {hit['symbol']} fc={hit.get('fc_key')} {hit.get('fc_dir')} "
              f"{hit.get('fc_conf')}% 胜率 {hit.get('winrate_pre_fc')}→{hit.get('winrate')}")


def assess_guru(hit: dict, cfg: dict) -> None:
    """胜率模型（0-100）：量价 30 + 消息 30 + 合约 25 + 位置风险 15。

    妖币实战权重：叙事/消息和量价同等重要（妖币靠故事起飞），合约结构次之，位置只做否决参考。

    数据缺失的维度从分母里剔除（重新归一化），避免"取不到消息就永远不及格"。
    """
    f = cfg["filters"]
    notes: list[str] = []

    # 先定方向，后面的每个维度都要和方向比对（顺势加分、逆势归零）
    hit["st_dir"], hit["st_plan"] = _short_term(hit, cfg)
    direction = hit["st_dir"]
    # 原始方向单独留一份：后面「长短期冲突/妖币铁律」会把 st_dir 改成观望，
    # 覆盖掉之后就再也算不出「如果按原方向做，4h 后是赚还是亏」—— 拦截质量回检全靠它
    hit["st_dir_raw"] = direction

    daily = fetch_daily_stats(cfg, hit["symbol"])
    pos = None
    if daily and daily["hi"] > daily["lo"]:
        pos = (hit["price"] - daily["lo"]) / (daily["hi"] - daily["lo"])
        hit["pos_20d"] = pos

    missing = 0          # 缺失维度的满分之和
    parts: dict[str, str] = {}

    # ---------- A 量价结构 30 = 量能 10 + 结构 11 + 15m 量能 4 + 换手 5 ----------
    if daily and daily["vol_avg"] > 0:
        ratio = hit["quote_volume_24h"] / daily["vol_avg"]
        hit["vol_vs_20d"] = ratio
        if ratio >= 2:
            vol_score = 10
        elif ratio >= 1.5:
            vol_score = 8
        elif ratio >= 1.0:
            vol_score = 6
        elif ratio >= 0.7:
            vol_score = 3
        else:
            vol_score = 2
        vol_txt = f"量能 {ratio:.2f}×20日均量"
        if ratio >= 10:
            vol_txt += "（当心刚上币/已爆量）"
        # 妖币通道的标的在潜伏期/起爆前夜，日量能还没放大是正常的，
        # 但 Vol/OI 高本身就是庄家对倒的硬证据，量能维度直接给满分。
        _voi_a = hit.get("vol_oi") or 0
        if hit.get("yao_channel") and _voi_a >= float(f.get("vol_oi_min", 20.0)) and vol_score < 10:
            vol_score = 10
            vol_txt = f"Vol/OI {_voi_a:.1f} 倍对倒（日量能仅 {ratio:.2f}×，妖币通道豁免）"
    else:
        hit["vol_vs_20d"] = None
        vol_score = 0
        missing += 10
        vol_txt = "量能 数据缺失"
        notes.append("20 日均量数据缺失")

    align_raw, align_txt = _vp_align(hit, direction)
    struct_score = {20: 11, 12: 7, 8: 4, 0: 0}.get(align_raw, 4)

    vr5 = max(hit.get("vol_ratio_5m") or 0, (hit.get("vol_ratio_5m_cum") or 0) * 0.9)
    v5_score = 4 if vr5 >= 3 else (3 if vr5 >= 2 else (2 if vr5 >= 1.5 else (2 if vr5 >= 1 else 1)))

    turnover = hit.get("turnover")
    if turnover:
        turn_score = 5 if turnover >= 20 else (4 if turnover >= 10 else (3 if turnover >= 5 else 1))
        turn_txt = f"换手 {turnover:.0f}%"
    else:
        turn_score = 0
        missing += 5
        turn_txt = "换手 数据缺失"

    score_vp = vol_score + struct_score + v5_score + turn_score
    parts["量价"] = f"{score_vp}/30（{vol_txt} + {align_txt} + 15m量 {vr5:.1f}× + {turn_txt}）"

    # ---------- B 合约 25 = OI 8 + 大户多空比 8 + 主动买卖比 5 + 费率 4 ----------
    oi = hit.get("oi_change")
    fr = hit.get("funding_rate")
    if fr is None:
        fr = fetch_funding_rate(cfg, hit["base"])
        hit["funding_rate"] = fr
    lsr = hit.get("top_lsr")
    taker = hit.get("taker_ratio")

    if oi is None:
        oi_score = 0
        missing += 8
        oi_txt = "OI 数据缺失"
        notes.append("持仓量数据缺失")
    elif oi >= 5:
        oi_score, oi_txt = 8, f"OI {oi:+.1f}% 大增仓"
    elif oi >= 3:
        oi_score, oi_txt = 7, f"OI {oi:+.1f}% 增仓"
    elif oi >= 1:
        oi_score, oi_txt = 5, f"OI {oi:+.1f}% 温和增仓"
    elif oi >= 0:
        oi_score, oi_txt = 4, f"OI {oi:+.1f}% 基本持平"
    else:
        oi_score, oi_txt = 2, f"OI {oi:+.1f}% 减仓"

    if lsr is None:
        lsr_score = 0
        missing += 8
        lsr_txt = "大户多空比 数据缺失"
        notes.append("大户多空比数据缺失")
    else:
        if direction == "做多":
            lsr_score = 8 if lsr >= 1.5 else (6 if lsr >= 1.2 else (4 if lsr >= 0.9 else 0))
        elif direction == "做空":
            lsr_score = 8 if lsr <= 0.8 else (6 if lsr <= 0.9 else (4 if lsr <= 1.1 else 0))
        else:
            lsr_score = 4
        lsr_txt = f"大户多空比 {lsr:.2f}"

    if taker is None:
        taker_score = 0
        missing += 5
        taker_txt = "主动买卖比 数据缺失"
    else:
        if direction == "做多":
            taker_score = 5 if taker >= 1.5 else (3 if taker >= 1.2 else (2 if taker >= 0.85 else 0))
        elif direction == "做空":
            taker_score = 5 if taker <= 0.7 else (3 if taker <= 0.85 else (2 if taker <= 1.15 else 0))
        else:
            taker_score = 2
        taker_txt = f"主动买卖比 {taker:.2f}"

    if fr is None:
        fr_score = 0
        missing += 4
        fr_txt = "费率 数据缺失"
        notes.append("资金费率数据缺失")
    elif abs(fr) <= 0.0005:
        fr_score, fr_txt = 4, f"费率 {fr*100:.3f}% 正常"
    elif (fr > 0 and direction == "做空") or (fr < 0 and direction == "做多"):
        fr_score, fr_txt = 4, f"费率 {fr*100:.3f}% 反向有利"
    else:
        fr_score, fr_txt = 1, f"费率 {fr*100:.3f}% 同向拥挤"

    score_oi = oi_score + lsr_score + taker_score + fr_score
    parts["合约"] = f"{score_oi}/25（{oi_txt}、{lsr_txt}、{taker_txt}、{fr_txt}）"
    hit["contract_detail"] = f"{oi_txt}；{lsr_txt}；{taker_txt}；{fr_txt}"

    # ---------- C 消息 30 ----------
    level = hit.get("news_level") or "无"
    resonance = hit.get("resonance") or ""
    if not hit.get("news_ok"):
        news_score = 0
        missing += 30
        news_txt = "消息 数据缺失"
        notes.append("消息源数据缺失")
    elif resonance in ("强烈做多", "强烈做空"):
        same = (resonance == "强烈做多" and direction == "做多") or (resonance == "强烈做空" and direction == "做空")
        if same:
            news_score, news_txt = 30, f"消息 {level} 与方向共振"
        elif direction == "观望":
            news_score, news_txt = 18, f"消息 {level}"
        else:
            news_score, news_txt = 0, f"消息 {level} 与方向相悖"
    elif resonance in ("诱多风险", "诱空风险"):
        news_score, news_txt = 0, f"消息 {resonance}"
    elif level in ("重大利好", "重大利空"):
        same = (level == "重大利好" and direction == "做多") or (level == "重大利空" and direction == "做空")
        news_score, news_txt = (24, f"消息 {level} 顺向") if same else (0, f"消息 {level} 与方向相悖")
    elif level == "多空交织":
        news_score, news_txt = 12, "消息 多空交织"
    elif level == "一般":
        news_score, news_txt = 18, "消息 有相关报道"
    else:
        news_score, news_txt = 9, "消息 24h 内无对应快讯"
    parts["消息"] = f"{news_score}/30（{news_txt}）"

    # ---------- D 位置与风险 15 = 位置 6 + 幅度 5 + 流动性 4 ----------
    if pos is None:
        pos_score = 0
        missing += 6
        pos_txt = "20 日位置 数据缺失"
    elif direction == "做多":
        pos_score = 6 if pos <= 0.3 else (5 if pos <= 0.5 else (4 if pos <= 0.7 else (2 if pos <= 0.85 else 1)))
        pos_txt = f"20 日位置 {pos*100:.0f}%"
    elif direction == "做空":
        pos_score = 6 if pos >= 0.7 else (5 if pos >= 0.5 else (4 if pos >= 0.3 else (2 if pos >= 0.15 else 1)))
        pos_txt = f"20 日位置 {pos*100:.0f}%"
    else:
        pos_score, pos_txt = 3, f"20 日位置 {pos*100:.0f}%"

    ch24 = abs(hit.get("change_24h") or 0)
    amp_score = 5 if ch24 <= 10 else (4 if ch24 <= 20 else (3 if ch24 <= 35 else (1 if ch24 <= 50 else 0)))
    amp_txt = f"24h 振幅 {ch24:.0f}%"

    qv = hit["quote_volume_24h"]
    liq_score = 4 if qv >= 5e7 else (3 if qv >= 2e7 else (3 if qv >= 1e7 else (2 if qv >= 5e6 else 1)))
    liq_txt = f"24h 额 ${human_amount(qv)}"

    score_pos = pos_score + amp_score + liq_score
    parts["位置"] = f"{score_pos}/15（{pos_txt}、{amp_txt}、{liq_txt}）"

    # ---------- 汇总（缺失维度重新归一化）----------
    raw = score_vp + score_oi + news_score + score_pos
    # 妖币溢价：过了前置筛选（控盘 >90%、Vol/OI >20、非派发期）本身就是极强的结构信号，
    # 而这类币在潜伏期消息面往往一片空白，不加溢价会被「消息 9/30」直接拖死。
    _yao_bonus = 0
    if hit.get("yao_index") is not None and float(hit["yao_index"]) >= 70:
        _yao_bonus = 8
        raw += _yao_bonus
        parts["妖币溢价"] = f"+{_yao_bonus}（妖指 {hit['yao_index']}%）"
    denom = max(1, 100 - missing)
    hit["winrate"] = int(round(min(100.0, raw / denom * 100)))
    hit["winrate_raw"] = raw
    hit["winrate_denom"] = denom
    hit["score_parts"] = parts
    detail = "；".join(parts.values())
    if missing:
        detail += f"（已剔除 {missing} 分缺失维度，按 {denom} 分制折算）"
    hit["winrate_detail"] = detail
    hit["winrate_brief"] = " · ".join(
        (f"{name} {v.split('/')[0]}/{v.split('/')[1].split('（')[0]}" if "/" in v else f"{name} {v}")
        for name, v in parts.items()
    ) + (f"（{denom} 分制折算）" if missing else "")

    hit["position_cap"] = qv * float(f.get("position_pct_of_volume", 0.005))

    # 时间戳（触发 K 线开盘时间，本地时区）
    ts = hit.get("candle_time")
    if ts:
        hit["event_time"] = datetime.fromtimestamp(ts / 1000, TZ_CN).strftime("%Y-%m-%d %H:%M")
    else:
        hit["event_time"] = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M")

    # 长周期
    hit["lt_dir"], hit["lt_stage"] = _long_view(hit, daily, cfg)

    # 妖币铁律：长短期方向冲突（长吸筹短做空 / 长派发短做多）→ 强制观望
    hit["conflict"] = ""
    # 「长期下跌 + 短期做多」在起爆期不算冲突——妖币最典型的形态就是从长期下跌里暴力反转，
    # 这种第一波恰恰是赔率最高的做多位置。真正要拦的是「长期吸筹/派发」与短期反向。
    _yao_reversal = (
        hit.get("stage") == "起爆期"
        and hit["lt_dir"] == "看空"
        and hit["st_dir"] == "做多"
    )
    # 2026-12-17 左侧二次试探通道：这是「结构位能不能破」的短线赌注，不是「长期吸筹/派发
    # 该做哪边」的阶段判断，两者不在一个尺度上。实测被这条冲突逻辑改掉方向的案例：
    # XLM 二次冲高不过（做空）→ 长期看多 → 被改判做多 → 又被 1w/1d 共振拦掉，
    # 两头不是人。左侧单只认结构位，不参与冲突重判。
    _sr_skip_conflict = bool(hit.get("_sr_setup"))
    if not _yao_reversal and not _sr_skip_conflict and (
        (hit["lt_dir"] == "看多" and hit["st_dir"] == "做空")
        or (hit["lt_dir"] == "看空" and hit["st_dir"] == "做多")
    ):
        # 2026-12-15 主人：长短期打架就比盈亏比，谁高做谁，别一律观望。
        # 「长期吸筹/派发」是阶段判断，不等于这一笔的交易方向——它只能通过赔率参与决策。
        _st_side = hit["st_dir"]
        _lt_side = "做多" if hit["lt_dir"] == "看多" else "做空"
        _rr_st, _t_st, _txt_st = _side_rr(hit, _st_side, f)
        _rr_lt, _t_lt, _txt_lt = _side_rr(hit, _lt_side, f)
        hit["conflict_rr"] = {_st_side: _rr_st, _lt_side: _rr_lt}
        _cmin = float(f.get("conflict_min_rr", 1.5))
        if max(_rr_st, _rr_lt) >= _cmin:
            _pick = _st_side if _rr_st >= _rr_lt else _lt_side
            _pw = "短期" if _pick == _st_side else "长期"
            hit["conflict"] = (f"长期{hit['lt_dir']}（{hit['lt_stage']}）vs 短期{_st_side}"
                               f" → 按盈亏比选{_pick}（{_pw}：{_txt_st if _pick == _st_side else _txt_lt}"
                               f"，另一边 {min(_rr_st, _rr_lt):.2f}）")
            hit["conflict_pick"] = _pick
            hit["conflict_resolved"] = True
            if _pick != _st_side:
                hit["st_dir"] = _pick
                hit["st_dir_switched"] = True
                _rebuild_plan_parts(hit, _pick, f)
        else:
            hit["conflict"] = (f"长期{hit['lt_dir']}（{hit['lt_stage']}）与短期{_st_side}方向冲突，"
                               f"两边盈亏比都不够（{_st_side} {_rr_st:.2f} / {_lt_side} {_rr_lt:.2f}"
                               f" < {_cmin:.1f}）")
            hit["st_dir"] = "观望"
    # 股票代币整段重算：妖币那套控盘/对倒指标对它全是噪声
    if _is_stock(hit.get("base") or ""):
        _stock_assess(hit, cfg)

    # 多尺度预测（10 个周期方向 + 关键位 + 把握度）：胜率在这里和预测绑定
    # 2026-12-17 左侧二次试探通道跳过这一步，两个理由：
    #   ① 成本：它要拉 15m/1h/4h/1d 共 1700 根 K 线，是单币最贵的一步。左侧通道一轮
    #      放行 16 个币，实测把单轮从 3 分钟拖到 22 分钟（cron 间隔 15 分钟，持续积压）。
    #   ② 语义：预测里的「1w+1d 双反向 → 观望」是「逆大周期不做」的顺势逻辑，
    #      而左侧单赌的是「这个位置破不了」——大周期反向时支撑位反而更容易被反复试探，
    #      正是这条通道要找的形态。拿顺势闸卡逆势单，方向就拧了。
    # 左侧单的方向由结构位定、胜率已豁免门槛、杠杆走 sr_lev_cap，不依赖预测。
    if not hit.get("_sr_setup"):
        assess_forecast(hit, cfg)
    # 庄家意图（派发/拉升概率 + 情绪温度）：折进胜率，派发过重直接放弃
    _apply_smart_money(hit, f)
    # 胜率、方向、长短期冲突都定了 → 这时才能算杠杆（= 最大杠杆 × 胜率档）和止损/止盈
    _finalize_plan(hit, cfg)

    if os.environ.get("ALERT_DEBUG"):
        print(f"  [debug] {hit['symbol']} st={hit['st_dir']} lt={hit['lt_dir']}/{hit['lt_stage']} "
              f"stage={hit.get('stage')} yao={hit.get('yao_index')} conflict={hit['conflict'] or '-'}")

    # 核心逻辑：一句话，只用已拿到的数据
    logic: list[str] = []
    if hit.get("breakout_1h"):
        logic.append(f"1h 放量突破 20 根高点（量 {hit['vol_ratio_1h']:.1f}×）")
    elif hit.get("breakdown_1h"):
        logic.append(f"1h 放量破 20 根低点（量 {hit['vol_ratio_1h']:.1f}×）")
    elif any(str(t).startswith("连续放量") for t in hit["types"]):
        logic.append(
            f"15m 连续 {int(f.get('surge_15m_cum_bars', 3))} 根累计放量 "
            f"{hit.get('vol_ratio_5m_cum', 0):.1f}×、累计 {hit.get('cum_chg_5m', 0):+.1f}%"
        )
    elif hit.get("vol_ratio_5m", 0) >= f["surge_15m_vol_mult"]:
        c5v = hit.get("change_5m", 0)
        word = "拉升" if c5v >= 0.5 else ("砸盘" if c5v <= -0.5 else "异动")
        logic.append(f"15m 放量 {hit['vol_ratio_5m']:.1f}× {word} {c5v:+.1f}%")
    elif "底部放量" in hit["types"]:
        logic.append(f"15m 放量 {hit['vol_ratio']:.1f}× 拉升")
    elif "缩量假跌" in hit["types"]:
        logic.append(f"缩量回踩（量仅 {hit['vol_ratio']:.2f}×），抛压不重")
    else:
        logic.append(" / ".join(hit["types"]))
    if level == "重大利好":
        logic.append(f"消息面利好（{hit.get('news_source') or '公告'}）")
    elif level == "重大利空":
        logic.append("消息面利空")
    if oi is not None:
        logic.append(f"OI {oi:+.1f}%")
    hint = _insider_hint(hit)
    if hint:
        hit["insider"] = hint
        logic.append(hint)
    if notes:
        logic.append("、".join(notes))
    stage_word = "吸筹" if hit["lt_dir"] == "看多" else "派发"
    if hit["st_dir"] == "观望":
        if hit.get("conflict") and not hit.get("conflict_resolved"):
            logic.append(f"{hit['conflict']}，强制观望")
        elif hit.get("conflict_resolved"):
            logic.append(f"{hit['conflict']}，但胜率 {hit.get('winrate')}% 不到门槛，不做")
        else:
            logic.append(f"庄家{stage_word}迹象，但短期不满足入场条件，观望")
    # 「长期吸筹 + 短期做空」这一对在上面的冲突规则里已经被改成观望，走不到这里；
    # 唯一能带着反方向活下来的是「长期下跌 + 短期做多」的起爆期反转（_yao_reversal）。
    elif hit.get("conflict_resolved"):
        logic.append(f"{hit['conflict']}，按赔率高的那边做")
    elif hit["lt_dir"] == "看空" and hit["st_dir"] == "做多":
        logic.append("高位派发阶段的超跌反抽，多头只能短打，不宜恋战")
    elif hit["st_dir"] == "做多":
        logic.append(f"庄家{stage_word}明显，短期顺势做多")
    else:
        logic.append(f"庄家{stage_word}明显，短期顺势做空")
    hit["logic"] = "，".join(logic) + "。"
    _apply_tp_split(hit, f)
    hit["score"] = score_hit(hit)


def _trap_side(msg: str) -> str:
    """陷阱属于哪一侧：砸盘被买回 / 多头洗盘 只否决做空，其余否决做多。"""
    if "下影" in msg or "洗盘" in msg:
        return "做空"
    return "做多"


def _contract_bias(hit: dict) -> tuple[int, int, list[str], list[str]]:
    """合约面打分：大户多空比、主动买卖比、资金费率、清算、增仓方向。"""
    lp = sp = 0
    why_l: list[str] = []
    why_s: list[str] = []
    oi = hit.get("oi_change")
    fr = hit.get("funding_rate")
    lsr = hit.get("top_lsr")
    taker = hit.get("taker_ratio")
    up = hit.get("change_15m", 0) >= 0

    if oi is not None:
        if oi >= 3:
            if up:
                lp += 2
                why_l.append(f"OI {oi:+.1f}% 增仓上行")
            else:
                sp += 2
                why_s.append(f"OI {oi:+.1f}% 增仓下行")
    if lsr is not None:
        if lsr >= 1.5:
            lp += 2
            why_l.append(f"大户多空比 {lsr:.2f} 净多")
        elif lsr <= 0.8:
            sp += 2
            why_s.append(f"大户多空比 {lsr:.2f} 净空")
    if taker is not None:
        if taker >= 1.5:
            lp += 1
            why_l.append(f"主动买卖比 {taker:.2f} 买方主导")
        elif taker <= 0.7:
            sp += 1
            why_s.append(f"主动买卖比 {taker:.2f} 卖方主导")
    if fr is not None:
        if fr >= 0.0005:
            sp += 1
            why_s.append(f"费率 {fr*100:.3f}% 多头拥挤易多杀多")
        elif fr <= -0.0005:
            lp += 1
            why_l.append(f"费率 {fr*100:.3f}% 空头拥挤易轧空")
    sl = float(hit.get("short_liq") or 0)
    ll = float(hit.get("long_liq") or 0)
    if sl >= ll * 2 and sl > 0:
        lp += 1
        why_l.append(f"空头清算 {human_amount(sl)} 远大于多头")
    elif ll >= sl * 2 and ll > 0:
        sp += 1
        why_s.append(f"多头清算 {human_amount(ll)} 远大于空头")
    return lp, sp, why_l, why_s


def _vp_align(hit: dict, direction: str) -> tuple[int, str]:
    """量价结构是否配合方向（0-20 分）。做多要放量上行结构，做空要放量下行结构。"""
    types = hit["types"]
    strong_l = any(t in types for t in ("右侧突破（1h）", "短线异动（5m放量）", "底部放量"))
    strong_s = any(t in types for t in ("右侧破位（1h）", "短线砸盘（15m放量）", "放量下跌"))
    weak_l = "缩量假跌" in types or ("换手率激增" in types and hit.get("change_15m", 0) > 0)
    weak_s = "换手率激增" in types and hit.get("change_15m", 0) < 0

    if direction == "做多":
        if strong_l and not strong_s:
            return 20, "量价结构多头配合"
        if strong_l and strong_s:
            return 12, "多空结构并存（冲高回落或砸盘反抽）"
        if weak_l:
            return 12, "缩量回踩，抛压不重"
        if strong_s:
            return 0, "量价结构与做多相反"
        return 8, "量价结构中性的"
    if direction == "做空":
        if strong_s and not strong_l:
            return 20, "量价结构空头配合"
        if strong_s and strong_l:
            return 12, "多空结构并存（冲高回落或砸盘反抽）"
        if weak_s:
            return 12, "换手激增且价格下行"
        if strong_l:
            return 0, "量价结构与做空相反"
        return 8, "量价结构中性的"
    return 8, "量价结构中性的"


def _score_sides(hit: dict) -> tuple[int, int, list[str], list[str]]:
    """多空双向打分：量价结构 + 合约面 + 消息面，谁分高做谁。"""
    types = hit["types"]
    lp = sp = 0
    why_l: list[str] = []
    why_s: list[str] = []

    if "右侧突破（1h）" in types:
        lp += 3
        why_l.append(f"4h 突破 20 根高点（量 {hit.get('vol_ratio_1h', 0):.1f}×）")
    if "右侧破位（1h）" in types:
        sp += 3
        why_s.append(f"4h 破 20 根低点（量 {hit.get('vol_ratio_1h', 0):.1f}×）")
    if "短线异动（5m放量）" in types:
        lp += 2
        why_l.append(f"15m 放量 {hit.get('vol_ratio_5m', 0):.1f}× 拉升 {hit.get('change_5m', 0):+.1f}%")
    if "短线砸盘（5m放量）" in types:
        sp += 2
        why_s.append(f"15m 放量 {hit.get('vol_ratio_5m', 0):.1f}× 砸盘 {hit.get('change_5m', 0):+.1f}%")
    if "放量下跌" in types:
        sp += 2
        why_s.append(f"15m 放量下跌 {hit['change_15m']:+.1f}%")
    if "底部放量" in types:
        lp += 2
        why_l.append(f"15m 放量拉升 {hit['change_15m']:+.1f}%")
    if "缩量假跌" in types:
        lp += 1
        why_l.append("缩量回踩抛压轻")
    if "换手率激增" in types and abs(hit["change_15m"]) >= 1:
        if hit["change_15m"] > 0:
            lp += 1
            why_l.append(f"换手 {hit['turnover']:.0f}% 且价格上行")
        else:
            sp += 1
            why_s.append(f"换手 {hit['turnover']:.0f}% 且价格下行")

    cl, cs, cwl, cws = _contract_bias(hit)
    lp += cl
    sp += cs
    why_l.extend(cwl)
    why_s.extend(cws)

    sm = hit.get("smart") or {}
    bias = int(sm.get("bias") or 0)
    if bias > 0:
        lp += bias
        why_l.append(sm.get("tag") or "庄家行为偏多")
    elif bias < 0:
        sp += -bias
        why_s.append(sm.get("tag") or "庄家行为偏空")

    res = hit.get("resonance") or ""
    if res == "强烈做多":
        lp += 3
        why_l.append("消息利好共振")
    elif res == "强烈做空":
        sp += 3
        why_s.append("消息利空共振")
    return lp, sp, why_l, why_s


def decide_direction(hit: dict) -> tuple[str, str]:
    """依据事实判定做多还是做空（谁胜率高做谁），被陷阱否决则观望。"""
    if hit.get("risk_high"):
        return "观望", "合约有高危项（貔貅或高税），放弃"
    resonance = hit.get("resonance") or ""
    if resonance in ("诱多风险", "诱空风险"):
        # 主人 2026-12-14：识别出「多头是假的」不该等于不参与。
        # DYM 连拦 19 次（OI 5m +260~390% 但现货没量 + 费率 -0.17%），事后跌 10%，
        # 方向判对了却一分没赚——所以这里改成反向评估：诱多→看做空证据，诱空→看做多。
        # 反向单本质是逆预测，胜率打 reverse_wr_discount 折（默认 6 分），
        # 折完过不了门槛就还是观望，避免把「拦得对」变成「瞎反手」。
        _rev = "做空" if resonance == "诱多风险" else "做多"
        # 不管这次能不能直接反手，都留个「反向观察」标记：交给优势位挂单池挂条件单，
        # 跌破/涨破触发位才动手（DYM 那种「判对了却一分没赚」的场景就靠这条兜住）。
        hit["reverse_watch"] = {"dir": _rev, "why": resonance}
        _lp, _sp, _wl, _ws = _score_sides(hit)
        _edge = _sp if _rev == "做空" else _lp
        _other = _lp if _rev == "做空" else _sp
        if _edge >= _other + 2 and _edge >= 3:
            _disc = float(hit.get("reverse_wr_discount", 6) or 0)
            hit["reverse_note"] = f"反向单（{'诱多' if _rev == '做空' else '诱空'}确认）"
            hit["winrate_raw_rev"] = hit.get("winrate")
            hit["winrate"] = max(0, round(float(hit.get("winrate") or 0) - _disc))
            _rs = _ws if _rev == "做空" else _wl
            return _rev, "反向：" + ("、".join(_rs[:3]) or f"{_rev}结构占优")
        return "观望", ("有消息没放量，警惕诱多" if resonance == "诱多风险" else "利空但价格抗跌，警惕诱空")

    lp, sp, why_l, why_s = _score_sides(hit)
    if lp == sp:
        if hit["change_15m"] > 0.5:
            lp += 1
            why_l.append("15m 方向向上")
        elif hit["change_15m"] < -0.5:
            sp += 1
            why_s.append("15m 方向向下")
    if lp == sp:
        return "观望", "多空证据打平，等方向明朗"

    direction = "做多" if lp > sp else "做空"
    blocked = [t for t in (hit.get("traps") or []) if _trap_side(t) == direction]
    if blocked:
        return "观望", f"放弃（{blocked[0]}）"
    reasons = why_l if direction == "做多" else why_s
    return direction, "、".join(reasons[:3]) or ("多头结构占优" if direction == "做多" else "空头结构占优")


# ---------------------------------------------------------------------------
# 去重状态
# ---------------------------------------------------------------------------
def load_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            return {"pushed": {}}
    return {"pushed": {}}


def save_state(state: dict) -> None:
    STATE_FILE.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")


def filter_recent(hits: list[dict], cfg: dict, state: dict) -> list[dict]:
    """只做冷却过滤，不打戳。

    打戳必须等「真的推出去」之后再做（mark_pushed）。旧写法在过滤阶段就打戳，
    结果被「每轮上限」或「同方向并发上限」挡下来的币也被标成已推，冷却期内
    再也不参与竞争——排队待入就废了，被挡的那批直接消失。
    """
    cooldown = cfg["dedup"]["cooldown_hours"] * 3600
    now = time.time()
    pushed = state.setdefault("pushed", {})

    for sym in [s for s, ts in pushed.items() if now - ts > cooldown]:
        pushed.pop(sym, None)

    return [h for h in hits if now - pushed.get(h["symbol"], 0) >= cooldown]


def mark_pushed(hits: list[dict], state: dict) -> None:
    """真正推出去之后才打冷却戳。"""
    now = time.time()
    pushed = state.setdefault("pushed", {})
    for h in hits:
        pushed[h["symbol"]] = now


def _drawdown_tier(led: dict, cfg: dict) -> tuple[float, int, float, str]:
    """账户回撤分三档，越亏越收紧，第三档停手。

    为什么必须有这个：同方向最多 3 个、每个打止损亏 6%~9% 权益，一轮全错就是 -18%~-27%，
    一轮就能打到二档。回撤阶梯不改胜率，它防的是「相关性连锁止损
    把账户打穿」——单笔风控做了，账户级风控也得做，否则前面所有筛选都白搭。

    档位（config 的 drawdown_tiers，按回撤从浅到深，命中取最深那档）：
      ≥10% → 同方向上限 2 个（收紧）
      ≥20% → 同方向 1 个 + 胜率门槛抬到 77%
      ≥30% → 停止开新仓（只结算、只复盘），等回撤收回来再恢复
    """
    eq = float(led.get("equity") or 0.0)
    peak = float(led.get("peak") or eq or 0.0)
    dd = (peak - eq) / peak * 100.0 if peak > 0 else 0.0
    f = cfg["filters"]
    base_cap = int(f.get("max_same_dir_open", 3))
    base_wr = float(f.get("push_min_winrate", 70))
    tiers = (_eff_sim(cfg, "drawdown_tiers", None) or []) or [
        [10.0, 2, 0.0, "回撤一档：同方向降到 2 个"],
        [20.0, 1, 72.0, "回撤二档：同方向 1 个 + 门槛 72%"],
        [30.0, 0, 0.0, "回撤三档：停止开新仓"],
    ]
    cap, wr, label = base_cap, base_wr, ""
    for t in tiers:
        if dd >= float(t[0]):
            cap = int(t[1])
            wr = max(base_wr, float(t[2] or 0))
            label = str(t[3]) if len(t) > 3 else f"回撤 {float(t[0]):.0f}% 档"
    return dd, cap, wr, label


def select_push(fresh: list[dict], cfg: dict, led: dict, state: dict,
                dir_cap: int | None = None, min_wr: float | None = None) -> tuple[list[dict], list[dict]]:
    """从候选里挑出本轮真正要推的，其余进排队池。

    四道闸门（按顺序卡）：
      0) min_wr —— 账户回撤时抬高的胜率门槛（回撤二档用）
      1) max_trades_per_day —— 每日做单总量。一天最多 5 单，用完就停，
         不看信号多少。高频交易在胜率不变时只会放大手续费和情绪成本。
      2) max_new_per_round —— 单轮上限，宁可排队也别一次灌满
      3) max_same_dir_open —— 同方向未平仓上限。多个同方向的币是同一个赌注，
         不是多个独立机会；组合层面的相关性风险必须在这里卡住。
         dir_cap=0 表示回撤三档，本轮全部不开。
    fresh 必须已按胜率降序排好。
    """
    cap = int(cfg["filters"].get("max_same_dir_open", 3)) if dir_cap is None else int(dir_cap)
    wr_floor = float(cfg["filters"].get("push_min_winrate", 70)) if min_wr is None else float(min_wr)
    round_cap = int(_eff_sim(cfg, "max_new_per_round", 2))
    day_cap = int(_eff_sim(cfg, "max_trades_per_day", 5))
    day_used = trades_today(led)
    day_quota = max(0, day_cap - day_used)
    # 单日亏损熔断：每日 5 单 × 单笔亏 6%~9% 权益 = 最坏 -30%~-45%，熔断线 10%（连错 1-2 单）。
    # 每日单量限制了次数，但没限制「最坏一天亏多少」，这条补上。
    loss_cap = float(cfg["filters"].get("max_daily_loss_pct", 10.0))
    # 2026-12-14 主人：模拟盘取消单日上限，接实盘时再启用。
    # 理由：模拟盘要跑大量样本调参数，一天亏 10% 就停手等于把数据采集掐断；
    # 真金白银阶段这条必须开着（下面 live 判定用两道闸，改配置也不会误放开）。
    if bool(cfg["filters"].get("daily_loss_cap_live_only", True)) and not _live_mode(cfg):
        loss_cap = 0.0
    day_pnl = daily_realized_pnl(led)
    eq_now = float(led.get("equity") or 0.0)
    day_start_eq = eq_now - day_pnl
    day_loss_pct = (-day_pnl / day_start_eq * 100.0) if (day_pnl < 0 and day_start_eq > 0) else 0.0
    day_block = ""
    if loss_cap > 0 and day_loss_pct >= loss_cap:
        day_quota = 0
        day_block = f"今日已亏 {day_loss_pct:.1f}% 触及单日上限 {loss_cap:.0f}%"
        print(f"  ⚠️ {day_block}，今天不再开新仓")
    elif day_quota <= 0:
        day_block = f"今日已做 {day_used}/{day_cap} 单，额度用完"
    elif loss_cap <= 0 and day_loss_pct > 0:
        print(f"  [模拟盘] 今日已亏 {day_loss_pct:.1f}%，单日上限只在实盘生效，继续开仓")
    # 权限第 4 条：硬限额写进代码（不写在文档里靠自觉）。
    # 单笔 6% / 日 5 单 / 日亏 10% / 同向 3 之外，再卡组合层面的两条：
    #   总名义敞口（所有未平仓的 保证金×杠杆 之和）≤ 权益 × max_gross_notional_pct%
    #   单币名义敞口 ≤ 权益 × max_symbol_notional_pct%
    # 同向 3 单只管「几个赌注」，管不住「每个赌注多大」——2026-12-13 实测四笔持仓
    # 名义敞口一度到权益 300%，这就是只有单笔限额、没有组合限额的漏洞。
    gross_cap = float(cfg["filters"].get("max_gross_notional_pct", 200.0))
    sym_cap = float(cfg["filters"].get("max_symbol_notional_pct", 40.0))
    gross_now = 0.0
    sym_now: dict[str, float] = {}
    for _t0 in led.get("trades") or []:
        if _t0.get("status") != "open":
            continue
        # 2026-12-17 修（主人指出 BARDUSDT wr=78 被错杀）：名义敞口原来一律按「满仓」算，
        # 但两段入场的第一腿只占 30%（leg1_w），第二腿没成交时真实敞口只有三成。
        # 用满仓假设去量三成仓的单，等于自己给自己上了一道过严的闸。
        # 改为按「已成交权重 × 剩余比例」算真实名义（ARK 那笔 96.6×3×30% = 86.9u，
        # 与账本 size×entry = 626.82×0.1387 = 86.94u 完全对上）。
        _fw0 = float(_t0.get("leg1_w") or 100.0)
        _lg0 = _t0.get("leg2") or {}
        if _lg0.get("filled"):
            _fw0 += float(_lg0.get("w") or 0.0)
        _nm = (float(_t0.get("margin") or 0.0) * float(_t0.get("lev") or 1)
               * max(0.0, _fw0) / 100.0
               * float(_t0.get("remaining", 0.0)) / 100.0)
        gross_now += _nm
        sym_now[str(_t0.get("symbol") or "")] = sym_now.get(str(_t0.get("symbol") or ""), 0.0) + _nm
    if _halted():
        print("  ⛔ data/TRADING_HALT 存在：只监控、不开新仓（删掉该文件即恢复）")
        day_quota = 0
        day_block = "Kill switch 生效中（data/TRADING_HALT）"
    have = open_by_dir(led)
    picked: list[dict] = []
    queued: list[dict] = []
    new_by_dir = {"做多": 0, "做空": 0}
    # 该方向已有的「左侧未成交挂单」数（open_by_dir 不算它们占名额，这里单独限堆叠）
    _wait_dir = {"做多": 0, "做空": 0}
    for _t3 in led.get("trades") or []:
        if (_t3.get("status") == "open" and _t3.get("sr_setup")
                and not _t3.get("filled")):
            _wait_dir[_t3.get("dir") or "做多"] += 1
    _wait_cap = int(cfg["filters"].get("sr_max_wait_per_dir", 4))
    for h in fresh:
        d = h.get("st_dir") or "做多"
        _sym = h.get("symbol") or ""
        _pol = _sym_pol(_sym)
        # ⓪ 左侧挂单堆叠上限（同方向）。妖币同涨同跌，挂太多等于同一个赌注押多遍。
        if h.get("_sr_setup"):
            if _wait_dir.get(d, 0) >= _wait_cap:
                h["_block"] = (f"左侧{d}挂单已有 {_wait_dir.get(d, 0)} 笔"
                               f"（上限 {_wait_cap}），等回踩消化完再挂")
                queued.append(h)
                print(f"  排队待入 {_sym}（{d}）：{h['_block']}")
                continue
            _wait_dir[d] = _wait_dir.get(d, 0) + 1
        # ① 同币单方向锁：已有未平仓单（任何方向）→ 本轮不开
        _op = _sym_open_any(led, _sym)
        if _op:
            h["_block"] = f"同币已有未平仓 {_op.get('dir')}（{_op.get('opened_at', '')[:16]}），不加仓也不反手"
            queued.append(h)
            print(f"  排队待入 {_sym}（{d} 胜率 {h.get('winrate', 0)}%）：已持有 {_op.get('dir')}，同币不开第二单")
            continue
        # ② 该币自己的冷却（连亏 / 长期低胜率 → 停一段时间）
        _bu = str(_pol.get("block_until") or "")
        if _bu:
            try:
                if datetime.fromisoformat(_bu) > datetime.now(TZ_CN):
                    h["_block"] = f"该币冷却到 {_bu[5:16]}（{'、'.join(_pol.get('why') or [])}）"
                    queued.append(h)
                    print(f"  排队待入 {_sym}（{d} 胜率 {h.get('winrate', 0)}%）：{h['_block']}")
                    continue
            except (TypeError, ValueError):
                pass
        # ③ 反手 / 重复溢价：这个币 24h 内刚做过反方向（或刚做过同方向）→ 要更高分
        _flip_h = float(cfg["filters"].get("symbol_flip_lock_h", 24))
        _flip_add = float(cfg["filters"].get("symbol_flip_wr_bonus", 8))
        _rep_add = float(cfg["filters"].get("symbol_repeat_wr_bonus", 5))
        _tag = ""
        _opp = _sym_recent(led, _sym, _flip_h, opposite_of=d)
        if _opp:
            _tag = f"反手（{_flip_h:.0f}h 内刚平 {_opp.get('dir')} {float(_opp.get('pnl') or 0):+.1f}u）"
            h["_sym_tag"] = "反手"
        else:
            _same = _sym_recent(led, _sym, _flip_h)
            if _same:
                _tag = f"重复（{_flip_h:.0f}h 内已做过 {_same.get('dir')}）"
                h["_sym_tag"] = "重复"
        _wrf = wr_floor + float(_pol.get("wr_bonus") or 0) + (
            _flip_add if h.get("_sym_tag") == "反手" else (_rep_add if h.get("_sym_tag") == "重复" else 0))
        # 2026-12-17 左侧二次试探通道：胜率门槛在这里也要豁免。
        # 上面主循环已经放过一批，但排队池（_pick）还会按胜率再卡一次——
        # 实测第二轮 12 个左侧单全部倒在「胜率 69% < 该币门槛 70%」，
        # 通道白打通。左侧单的赔率由结构位固定（止损锚结构位外 4%、目标 1.71R），
        # 不靠胜率定仓位，这里统一放行。
        if float(h.get("winrate") or 0) < _wrf and not h.get("_sr_setup"):
            h["_block"] = (f"胜率 {h.get('winrate', 0)}% < 该币门槛 {_wrf:.0f}%"
                           f"{'（' + _tag + '）' if _tag else ''}")
            queued.append(h)
            print(f"  排队待入 {_sym}（{d} 胜率 {h.get('winrate', 0)}%）：{h['_block']}")
            continue
        if float(h.get("winrate") or 0) < wr_floor and not h.get("_sr_setup"):
            h["_block"] = f"排队：低于回撤档门槛 {wr_floor:.0f}%"
            queued.append(h)
            print(f"  排队待入 {h['symbol']}（{d} 胜率 {h.get('winrate', 0)}%）：低于回撤档门槛 {wr_floor:.0f}%")
            continue
        if len(picked) >= day_quota:
            h["_block"] = f"排队：{day_block or f'今日已做 {day_used}/{day_cap} 单，额度用完'}"
            queued.append(h)
            _why = day_block or f"今日已做 {day_used}/{day_cap} 单，额度用完"
            print(f"  排队待入 {h['symbol']}（{d} 胜率 {h.get('winrate', 0)}%）：{_why}")
            continue
        if len(picked) >= round_cap:
            h["_block"] = f"排队：本轮已满 {round_cap} 个"
            queued.append(h)
            print(f"  排队待入 {h['symbol']}（{d} 胜率 {h.get('winrate', 0)}%）：本轮已满 {round_cap} 个")
            continue
        if cap <= 0:
            h["_block"] = "排队：账户回撤三档，停止开新仓"
            queued.append(h)
            print(f"  排队待入 {h['symbol']}（{d} 胜率 {h.get('winrate', 0)}%）：账户回撤三档，停止开新仓")
            continue
        if have.get(d, 0) + new_by_dir.get(d, 0) >= cap:
            h["_block"] = f"排队：{d} 已有 {have.get(d, 0)} 个未平仓，上限 {cap}"
            queued.append(h)
            print(f"  排队待入 {h['symbol']}（{d} 胜率 {h.get('winrate', 0)}%）："
                  f"{d} 已有 {have.get(d, 0)} 个未平仓，上限 {cap}")
            continue
        # 组合限额：总名义敞口 / 单币名义敞口
        # 2026-12-17：_need 原来按「两腿全额名义」判（margin×lev），但第一腿只占 leg1_w%，
        # 真实开仓敞口只有全额的三成。BARD 96.6u×6x=580u 被判超 386u，实际第一腿仅 174u。
        # 组合限额改为按第一腿实际名义判；第二腿补仓前在 sim_settle 里再校验一次。
        _l1w0 = h.get("plan_entry_leg1_pct")
        _l1w0 = 50.0 if _l1w0 is None else float(_l1w0)
        _l1w0 = max(0.0, min(100.0, _l1w0))
        _need = (float(h.get("plan_margin_u") or 0.0) * float(h.get("plan_lev") or 1)
                 * _l1w0 / 100.0)
        if gross_cap > 0 and eq_now > 0 and _need > 0:
            _gcap_u = eq_now * gross_cap / 100.0
            if gross_now + _need > _gcap_u + 1e-9:
                h["_block"] = (f"排队：总名义敞口 {gross_now + _need:.0f}u 超上限 "
                               f"{_gcap_u:.0f}u（{gross_cap:.0f}% 权益）")
                queued.append(h)
                print(f"  排队待入 {_sym}（{d} 胜率 {h.get('winrate', 0)}%）：{h['_block']}")
                continue
        if sym_cap > 0 and eq_now > 0 and _need > 0:
            _scap_u = eq_now * sym_cap / 100.0
            if sym_now.get(_sym, 0.0) + _need > _scap_u + 1e-9:
                h["_block"] = (f"排队：{_sym} 名义敞口 {sym_now.get(_sym, 0.0) + _need:.0f}u 超上限 "
                               f"{_scap_u:.0f}u（{sym_cap:.0f}% 权益）")
                queued.append(h)
                print(f"  排队待入 {_sym}（{d} 胜率 {h.get('winrate', 0)}%）：{h['_block']}")
                continue
        _bits = []
        if h.get("_sym_tag") == "反手":
            _bits.append(f"🔁 反手单（{_flip_h:.0f}h 内刚平了反方向，门槛抬到 {_wrf:.0f}%）")
        elif h.get("_sym_tag") == "重复":
            _bits.append(f"🔁 重复单（{_flip_h:.0f}h 内做过同方向，门槛抬到 {_wrf:.0f}%）")
        if _pol and (float(_pol.get("wr_bonus") or 0) or float(_pol.get("size_mult") or 1) != 1.0):
            _bits.append(f"🎚️ {_sym} 自身样本：门槛 {signed(float(_pol.get('wr_bonus') or 0))}、"
                         f"仓位 ×{float(_pol.get('size_mult') or 1):.1f}（{'、'.join(_pol.get('why') or [])}）")
        if _bits:
            h["_sym_card"] = "　".join(_bits)
        picked.append(h)
        new_by_dir[d] = new_by_dir.get(d, 0) + 1
    return picked, queued


def trades_today(led: dict) -> int:
    """今天（北京时间）已经下了几单。

    口径：只要挂出去就算一单，包括还没成交的挂单——挂单本身已经占用了当天的
    交易机会，价格回来就成交了。只有「挂满 60 分钟没成交、被系统撤掉」的不算，
    因为它从来没变成过仓位。
    """
    today = datetime.now(TZ_CN).strftime("%Y-%m-%d")
    n = 0
    for t in led.get("trades") or []:
        if t.get("status") == "unfilled":
            continue
        if str(t.get("opened_at") or "")[:10] == today:
            n += 1
    return n


def daily_realized_pnl(led: dict) -> float:
    """今天（北京时间）已经了结的单子净盈亏，单位 u。"""
    today = datetime.now(TZ_CN).strftime("%Y-%m-%d")
    total = 0.0
    for t in led.get("trades") or []:
        # 手动平仓（closed_manual）也是真金白银的亏损，必须进日亏熔断口径
        if not str(t.get("status") or "").startswith("closed"):
            continue
        if str(t.get("closed_at") or "")[:10] == today:
            total += float(t.get("pnl") or 0.0)
    return total


def open_by_dir(led: dict) -> dict:
    """账本里还没了结的单子，按方向数。同方向的多个币是同一个赌注，不是多个机会。

    2026-12-18 修：左侧挂单通道（sr_setup=True 且还没成交）不占同方向名额。
    这类单是「挂在结构位等回踩」，可能挂一整天都碰不到价——实测 OKB/NEAR/PEPE
    三笔挂出去两小时，一个都没成交。让一张没成交的挂单占掉同方向名额，
    等于用「还没下注的赌注」把真实机会挤出门：PUMPUSDT 二次冲高不过的信号
    就是这么被 OKB+NEAR 两笔挂单挡下的（日志：做空 已有 2 个未平仓，上限 2）。
    成交后（filled=True）立刻恢复正常占名额；总名义敞口另有 max_gross_notional_pct 兜底，
    真正的持仓风险不受影响。
    """
    cnt = {"做多": 0, "做空": 0}
    for t in led.get("trades") or []:
        if t.get("status") != "open":
            continue
        if t.get("sr_setup") and not t.get("filled"):
            continue
        cnt[t.get("dir") or "做多"] = cnt.get(t.get("dir") or "做多", 0) + 1
    return cnt


# ---------------------------------------------------------------------------
# 飞书推送
# ---------------------------------------------------------------------------
def _sign(secret: str, timestamp: int) -> str:
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(string_to_sign.encode("utf-8"), b"", hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


def fmt_price(p: float) -> str:
    """按量级选择小数位，避免小币价格变成科学计数法。"""
    if p >= 1000:
        return f"{p:,.2f}"
    if p >= 1:
        d = 4
    elif p >= 0.01:
        d = 6
    elif p >= 0.0001:
        d = 8
    else:
        d = 10
    return f"{p:.{d}f}".rstrip("0").rstrip(".")


DIR_EMOJI = {"做多": "🟢", "做空": "🔴", "观望": "🟡"}
STAGE_EMOJI = {"潜伏期": "🌙", "起爆期": "🔥", "派发期": "⚠️", "观察期": "👀"}
SEP = "━━━━━━━━━━━━━━━━━━"


def _fmt_signed(v: float | None, digits: int = 1) -> str:
    if v is None:
        return "—"
    return f"{v:+.{digits}f}"


# ---------------------------------------------------------------------------
# 模拟交易账本（1000u 起步，亏完自动重置）
#
# 每轮扫描先把未平仓的单子按最新 K 线结算（止盈/止损/保本），再开新单。
# 结算结果拼成一段复盘，随推送一起发出去——没有账本的信号是没有反馈的信号，
# 永远不知道自己错在哪。
# ---------------------------------------------------------------------------
SIM_PATH = os.path.join(DATA_DIR, "sim_trades.json")
# 权限第 5 条：审计日志（只追加，每轮回写，可 git 追溯）
AUDIT_PATH = os.path.join(DATA_DIR, "orders_audit.jsonl")
BLOCK_LOG_PATH = os.path.join(DATA_DIR, "blocks.jsonl")      # 被拦下的候选（没做的单）
BLOCK_AUDIT_PATH = os.path.join(DATA_DIR, "block_audit.json")  # 拦截质量：拦后 4h 走了多少
# 权限第 6 条：Kill switch（文件存在 = 只监控不开仓，删掉即恢复）
HALT_PATH = os.path.join(DATA_DIR, "TRADING_HALT")
# 手动操作的待播报队列：本地没有 LARK 凭证时，先把话存下来，下一轮 Actions 播出去
NOTICE_PATH = os.path.join(DATA_DIR, "manual_notice.json")
_NOTICE_ROUND: list[str] = []
_DRY = False   # --dry-run 时连审计日志也不写（空跑不该留下「动过钱」的痕迹）
_RUNLOG_ON = False   # 只有真正跑了一轮才写 runs.jsonl（import 这个模块不该留下空轮记录）
SIM_START = 1000.0


def sim_load() -> dict:
    """读账本；不存在或损坏就按 1000u 重新开。"""
    try:
        with open(SIM_PATH, "r", encoding="utf-8") as fh:
            led = json.load(fh)
        if not isinstance(led, dict) or "equity" not in led:
            raise ValueError("bad ledger")
    except (OSError, ValueError, json.JSONDecodeError):
        led = {}
    led.setdefault("equity", SIM_START)
    led.setdefault("start_equity", SIM_START)
    led.setdefault("peak", led["equity"])
    led.setdefault("resets", 0)
    led.setdefault("trades", [])
    led.setdefault("stats", {"n": 0, "win": 0, "loss": 0, "be": 0, "pnl": 0.0})
    return led


def sim_save(led: dict) -> None:
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = SIM_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(led, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, SIM_PATH)
    except OSError as err:  # noqa: BLE001
        print(f"  [warn] 模拟账本写入失败：{err}")


def _sim_close_leg(t: dict, pct: float, px: float, why: str) -> float:
    """平掉 remaining 里的 pct%，返回本笔已实现盈亏（USDT）。"""
    pct = max(0.0, min(pct, t.get("remaining", 0.0)))
    if pct <= 0:
        return 0.0
    sign = 1.0 if t["dir"] == "做多" else -1.0
    pnl = t["size"] * pct / 100.0 * (px - t["entry"]) * sign
    t.setdefault("fills", []).append({"pct": round(pct, 1), "px": px, "why": why, "pnl": round(pnl, 2)})
    t["remaining"] = round(t.get("remaining", 0.0) - pct, 1)
    t["pnl"] = round(t.get("pnl", 0.0) + pnl, 2)
    _audit("close_leg", t, px, pct, why)
    return pnl


def _ema_series(vals: list[float], n: int = 10) -> list[float]:
    """指数移动平均序列（首值播种，k = 2/(n+1)），用于给最后一档仓位做追踪止损。"""
    if not vals:
        return []
    k = 2.0 / (n + 1)
    out = [float(vals[0])]
    for v in vals[1:]:
        out.append(out[-1] + (float(v) - out[-1]) * k)
    return out


def _distribution_signs(bars: list, is_long: bool) -> tuple[int, str]:
    """最近几根 15m 里庄家出货（做多）/ 反抽被接（做空）的迹象。返回 (命中条数, 说明)。

    三条经典痕迹，都只用 K 线本身，不依赖额外请求：
      长上影 / 长下影 —— 冲高被打回，说明上面有人在卖
      放量滞涨       —— 量放到 1.8 倍均价但收盘还在区间下沿，买盘被吃光
      连阴量增       —— 三根依次走低且量一根比一根大，边跌边出货
    """
    if len(bars) < 4:
        return 0, ""
    seg = bars[-4:]
    vols = [float(b[5]) for b in seg]
    notes: list[str] = []
    n = 0
    last = seg[-1]
    o, h, l, c = float(last[1]), float(last[2]), float(last[3]), float(last[4])
    rng = max(1e-12, h - l)
    up_sh = (h - max(o, c)) / rng
    lo_sh = (min(o, c) - l) / rng
    close_pos = (c - l) / rng
    base_v = sum(vols[:-1]) / max(1, len(vols) - 1)
    if is_long:
        if up_sh >= 0.45 and close_pos <= 0.5:
            n += 1
            notes.append(f"长上影 {up_sh * 100:.0f}%")
        if base_v > 0 and vols[-1] >= 1.8 * base_v and close_pos <= 0.4:
            n += 1
            notes.append("放量滞涨")
        cl = [float(b[4]) for b in seg[-3:]]
        if cl[0] > cl[1] > cl[2] and vols[-1] > vols[-2] > vols[-3]:
            n += 1
            notes.append("连阴量增")
    else:
        if lo_sh >= 0.45 and close_pos >= 0.5:
            n += 1
            notes.append(f"长下影 {lo_sh * 100:.0f}%")
        if base_v > 0 and vols[-1] >= 1.8 * base_v and close_pos >= 0.6:
            n += 1
            notes.append("放量拉升被接")
        cl = [float(b[4]) for b in seg[-3:]]
        if cl[0] < cl[1] < cl[2] and vols[-1] > vols[-2] > vols[-3]:
            n += 1
            notes.append("连阳量增")
    return n, "、".join(notes)


def sim_settle(cfg: dict, led: dict, verbose: bool = True) -> list[dict]:
    """按 15m K 线结算所有未平仓单。返回本轮有变动的单子列表。"""
    if bool(cfg.get("predict_only")):
        if verbose:
            print("  ⏸  predict_only：跳过盯盘结算，账本冻结（旧 8 笔仓位保留原状，不盯盘不结算）")
        return []
    events: list[dict] = []
    for t in led["trades"]:
        if t.get("status") != "open":
            continue
        # 按持有周期决定拉多少根 15m K 线：1W 需要 168h = 672 根，
        # 固定拉 300 根（75h）会让一周单在第 4 天之后的行情完全看不见，漏掉止损。
        _hold_h = HOLD_HOURS.get(t.get("hold", "1D"), 24)
        _need = max(300, int(_hold_h * 4) + 80)
        try:
            bars = fetch_klines(cfg, t["symbol"], "15m", min(1000, _need))
        except Exception as err:  # noqa: BLE001
            if verbose:
                print(f"  [warn] 结算 {t['symbol']} 拉 K 线失败：{err}")
            continue
        if not bars:
            continue
        start_ts = int(t.get("opened_ts") or 0)
        p1, p2, p3 = (t.get("tp_split") or [30, 40, 30])[:3]
        before_pnl = t.get("pnl", 0.0)
        _is_long = t["dir"] == "做多"
        _ema10 = _ema_series([float(b[4]) for b in bars], 10)
        # 挂单只挂 order_ttl_min 分钟，超时不成交就作废（和卡片上写的一致）
        if t.get("sr_setup"):
            _ttl_ms = int(float(cfg["filters"].get("sr_wait_ttl_min", 1440))) * 60_000
        else:
            _ttl_ms = int(float(cfg["filters"].get("order_ttl_min", 60))) * 60_000
        # 只扫「上次结算之后」的 K 线：止损上移后如果把历史整段重扫，
        # 早于上移时刻的老 K 线会把新止损打掉（HOOD 就这么在 71.4 的行情里
        # 按 68.98 的成本价"移动止盈"出场，白丢 3%）。
        _scan_from = int(t.get("last_bar_ts") or 0) or start_ts
        for _bi, bar in enumerate(bars):
            _ts = int(bar[0])
            if _ts < start_ts or _ts <= _scan_from:
                continue
            t["last_bar_ts"] = _ts
            hi, lo = float(bar[2]), float(bar[3])
            # ---- 成交判定：限价单必须先被价格触及才算开仓 ----
            # 不判这个，模拟就会把「价格一路跑掉、挂单从没成交」的信号也算成盈利单，胜率虚高
            if not t.get("filled"):
                touched = (lo <= t["entry"]) if _is_long else (hi >= t["entry"])
                if touched:
                    t["filled"] = True
                    t["filled_at"] = _ts
                    # 成交当根不再判止损/止盈：15m 粒度下「刚挂上就被同一根 K 线的下影扫掉」
                    # 是回测幻觉（真实成交在盘中某点，未必走到极值）
                    continue
                else:
                    # 市价补只对做多成立：做多的限价在现价下方，价格不回头、往上跑才需要追
                    # （CRCL 差 0.3% 没成交、错过 +11% 就是这么来的）。
                    # 做空的限价在现价上方，价格往下跑说明挂单根本没成交——老代码在这里按
                    # 「更低的收盘价」记账，等于凭空给空单一个更好的入场，成交率和收益都是虚的。
                    # 左侧二次试探单不许市价补：挂单价就是「我认的价格」，
                    # 价格往上跑说明结构没被重新测试，这时候追进去等于又变成右侧追多
                    # ——正是主人要避开的那件事。
                    _chase = (0.0 if t.get("sr_setup")
                              else (float(cfg["filters"].get("entry_chase_pct", 0.2)) / 100.0
                                    if _is_long else 0.0))
                    _cl = float(bar[4])
                    _dev = (_cl / t["entry"] - 1) if _is_long else 0.0
                    if _chase > 0 and 0 < _dev <= _chase:
                        _old = t["entry"]
                        t["entry"] = _cl
                        t["size"] = round(t["margin"] * t["lev"] / _cl, 8)
                        t["filled"] = True
                        t["filled_at"] = _ts
                        t["chase_pct"] = round(_dev * 100, 2)
                        print(f"  [模拟市价补] {t['symbol']} 没回踩，追 {_dev * 100:.2f}% 市价补 "
                              f"@ {fmt_price(_cl)}（原挂 {fmt_price(_old)}）")
                        continue
                    if _ts - start_ts > _ttl_ms:
                        t["status"] = "unfilled"
                        t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                        break
                    continue
            # ---- 第二腿：反抽/回踩到结构位再补，不追价 ----
            _lg = t.get("leg2")
            if _lg and not _lg.get("filled") and not _lg.get("expired"):
                _deep = float(_lg.get("px") or 0)
                _hit2 = (_deep > 0) and ((lo <= _deep) if _is_long else (hi >= _deep))
                if _hit2:
                    # 2026-12-17：第一腿已按「第一腿名义」过闸，第二腿补上会变成满仓，
                    # 这里补一次组合限额校验——补了会超上限就不补，让这张腿自然过期。
                    # 不能「先放进来再靠事后风控兜」，那样限额就形同虚设。
                    _gcap2 = float(cfg["filters"].get("max_gross_notional_pct", 200.0))
                    _scap2 = float(cfg["filters"].get("max_symbol_notional_pct", 40.0))
                    _eq2 = float(led.get("equity") or 0.0)
                    _full_nm = float(t.get("margin") or 0.0) * float(t.get("lev") or 1)
                    _g_now = 0.0
                    for _t9 in (led.get("trades") or []):
                        if _t9.get("status") != "open" or _t9 is t:
                            continue
                        _fw9 = float(_t9.get("leg1_w") or 100.0)
                        _lg9 = _t9.get("leg2") or {}
                        if _lg9.get("filled"):
                            _fw9 += float(_lg9.get("w") or 0.0)
                        _g_now += (float(_t9.get("margin") or 0.0) * float(_t9.get("lev") or 1)
                                   * max(0.0, _fw9) / 100.0
                                   * float(_t9.get("remaining", 0.0)) / 100.0)
                    _over2 = ""
                    if _gcap2 > 0 and _eq2 > 0 and _g_now + _full_nm > _eq2 * _gcap2 / 100.0 + 1e-9:
                        _over2 = f"总名义 {_g_now + _full_nm:.0f}u 超 {_eq2 * _gcap2 / 100.0:.0f}u"
                    elif _scap2 > 0 and _eq2 > 0 and _full_nm > _eq2 * _scap2 / 100.0 + 1e-9:
                        _over2 = f"单币名义 {_full_nm:.0f}u 超 {_eq2 * _scap2 / 100.0:.0f}u"
                    if _over2:
                        _lg["expired"] = True
                        print(f"  [模拟补仓跳过] {t['symbol']} 补腿后{_over2}，只保留第一腿")
                    else:
                        _lg["filled"] = True
                        _lg["filled_ts"] = _ts
                        _w2 = float(_lg.get("w") or 0)
                        _w1 = float(t.get("leg1_w") or (100.0 - _w2))
                        _p1 = float(t.get("leg1_px") or t["entry"])
                        t["entry"] = round((_p1 * _w1 + _deep * _w2) / max(1e-9, (_w1 + _w2)), 10)
                        t["size"] = round(t["margin"] * t["lev"] / t["entry"], 8)   # 两腿到齐 = 满仓
                        print(f"  [模拟补仓] {t['symbol']} {'回踩' if _is_long else '反抽'}到 "
                              f"{fmt_price(_deep)} 补 {_w2:.0f}%，均价 {fmt_price(t['entry'])}")
                        continue
                # 2026-12-15：第二腿有效期按交易周期给（4h 单 4 小时、1d 单 24 小时…）。
                # 旧口径统一 60 分，比价格走到结构位的时间还短——MEME 第二腿挂在 0.0003624，
                # 过期后价格才跌到 0.0003551，等于白挂一张单。
                _ttl2_ms = int(float(t.get("leg2_ttl_min")
                                     or cfg["filters"].get("order_ttl_min", 60))) * 60_000
                if _ts - start_ts > _ttl2_ms:
                    _lg["expired"] = True

            # 同一根 K 线内先判止损（最坏假设），避免高估胜率
            hit_stop = (lo <= t["stop"]) if _is_long else (hi >= t["stop"])
            if hit_stop:
                why = "止损" if t["stop"] == t.get("stop0") else "移动止盈"
                _sim_close_leg(t, t.get("remaining", 0.0), t["stop"], why)
                t["status"] = "closed_loss" if why == "止损" else "closed_win"
                t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                break
            # 2026-12-15：预测止盈（摸到支撑/阻力就全平）已删除。
            # 它是「1 分钟级」出口，会让 4h/1d 单在 0.8% 的波动里就了结，
            # 与「按预测持有到目标」直接冲突。现在只认 TP1/TP2/移动止盈/止损/时间止损。
            if t.get("remaining", 0) > 0 and not t.get("tp1_done"):
                reached = (hi >= t["tp1"]) if _is_long else (lo <= t["tp1"])
                if reached:
                    _sim_close_leg(t, p1, t["tp1"], "止盈1")
                    t["tp1_done"] = True
                    if cfg["filters"].get("trail_after_tp1", True):
                        # 止盈1 到手 → 止损收到成本，这笔最差也就打平（XAU 就是死在这里）
                        t["stop"] = t["entry"]
                    if cfg["filters"].get("runner_after_tp1", True):
                        # 2026-12-12 归因驱动（修「止损上移过早」）：
                        # HOOD 保本出局后行情又走 6.7%（8h +9.1%）、TRUST +4.9%。
                        # 保本不等于离场：剩下的腿交给 15m 10EMA 追踪，趋势真结束才走。
                        t["runner"] = True
            if t.get("remaining", 0) > 0 and not t.get("tp2_done"):
                reached = (hi >= t["tp2"]) if _is_long else (lo <= t["tp2"])
                if reached:
                    _sim_close_leg(t, p2, t["tp2"], "止盈2")
                    t["tp2_done"] = True
                    # 止盈2 之后止损移到止盈1：锁定 1R，而不是退回保本白坐一趟
                    t["stop"] = t["tp1"] if cfg["filters"].get("trail_after_tp1", True) else t["entry"]
                    if t.get("remaining", 0) <= 0:
                        t["status"] = "closed_win"
                        t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                        break
            # ---- 峰值回撤止盈（2026-12-14 主人：方向对了让它跑，出现反抽迹象才止盈）----
            # 机制：记录这笔单「最有利的那个价」（多=最高价，空=最低价），换算成 R。
            # 浮盈到过 giveback_arm_r（默认 2R）之后才启用，从峰值回吐 giveback_pct（默认 40%）
            # 就在当根收盘平掉剩余全部仓位 —— 这是「一不对立马止盈」，不等下一根 K 线。
            # 与 10EMA 追踪不冲突：行情真结束，先被这条扫出来，回吐更少。
            if t.get("status") == "open" and t.get("remaining", 0) > 0:
                _best = float(t.get("peak_px") or 0.0)
                if _is_long:
                    _best = max(_best, hi) if _best > 0 else hi
                else:
                    _best = min(_best, lo) if _best > 0 else lo
                t["peak_px"] = _best
                _ent0 = float(t["entry"])
                _st0 = float(t.get("stop0") or t["stop"] or 0.0)
                _r0 = abs(_ent0 - _st0)
                if _r0 > 0 and _best > 0:
                    _max_r = ((_best - _ent0) if _is_long else (_ent0 - _best)) / _r0
                    _cl_now = float(bar[4])
                    _cur_r = ((_cl_now - _ent0) if _is_long else (_ent0 - _cl_now)) / _r0
                    _arm_r = float(cfg["filters"].get("giveback_arm_r", 2.0) or 0.0)
                    _gb_pct = float(cfg["filters"].get("giveback_pct", 40.0) or 0.0)
                    if _max_r >= _arm_r > 0 and _gb_pct > 0 and _cur_r < _max_r:
                        _gb = (_max_r - _cur_r) / _max_r * 100.0
                        if _gb >= _gb_pct:
                            _sim_close_leg(
                                t, t.get("remaining", 0.0), _cl_now,
                                f"回撤止盈（峰值 {_max_r:.1f}R → 现在 {_cur_r:.1f}R，回吐 {_gb:.0f}%）")
                            t["status"] = "closed_win" if t.get("pnl", 0) >= 0 else "closed_loss"
                            t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                            print(f"  [回撤止盈] {t['symbol']} 峰值 {_max_r:.1f}R 回吐 {_gb:.0f}% → 全平")
                            break
            # 庄家出货迹象：有浮盈时命中 2 条以上（长上影 / 放量滞涨 / 连阴量增）
            # 就提前平仓出局 —— 高位派发经常一根 K 线把浮盈全吐回去，等不到止损也等不到止盈。
            if t.get("status") == "open" and t.get("remaining", 0) > 0 and not t.get("signs_done"):
                _cl = float(bar[4])
                _prof = (_cl - t["entry"]) if _is_long else (t["entry"] - _cl)
                _prof_pct = _prof / t["entry"] * 100 if t["entry"] > 0 else 0.0
                _tp1_pct = abs(t["tp1"] / t["entry"] - 1) * 100 if t["entry"] > 0 else 0.0
                # 浮盈至少到止盈1 的 20% 才允许被"迹象"劝退：刚翻红就砍等于把利润奔跑变成抖动
                if _prof_pct >= 0.2 * _tp1_pct and _prof_pct > 0:
                    _sn, _snote = _distribution_signs(bars[:_bi + 1], _is_long)
                    # 预测模型说支撑/阻力那边只有 <40% 概率大幅反抽 → 这种小反抽是洗盘，
                    # 连保本位都摸不到，砍在这里等于把后面的利润让掉（主人口径：拿住放大利润）
                    _bp = (t.get("fc") or {}).get("bounce")
                    _small = (_bp is not None
                              and float(_bp) < float(cfg["filters"].get("bounce_exit_min_prob", 40.0)))
                    if _small:
                        t["signs_skip"] = int(t.get("signs_skip") or 0) + 1
                    if _sn >= int(cfg["filters"].get("smart_money_exit_signs", 2)) and not _small:
                        _why = "派发迹象出局" if _is_long else "反抽迹象出局"
                        # 迹象只砍 50%（2026-12-12 从 70% 降下来）：假迹象太多
                        # （LINEA 砍完又跌 6.4%、SNXX 砍完又涨 18.7%，归因两笔都是「迹象出局太早」），
                        # 剩 50% 换成追踪，趋势真结束会被 10EMA 带出来，真反转也只是打平。
                        _cutp = min(float(cfg["filters"].get("signs_exit_cut_pct", 50.0)),
                                    t.get("remaining", 0.0))
                        _sim_close_leg(t, _cutp, _cl, f"{_why}（{_snote}）")
                        t["signs_done"] = True
                        if t.get("remaining", 0.0) > 0:
                            t["runner"] = True
                            t["stop"] = t["entry"]
                            continue
                        t["status"] = "closed_win" if t.get("pnl", 0) >= 0 else "closed_loss"
                        t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                        break
            # 最后一档追踪：跌破 15m 10EMA（做空为站上）就走，不再死守成本
            if (t.get("runner") and t.get("remaining", 0) > 0
                    and _bi < len(_ema10) and _ema10[_bi] > 0):
                _cl = float(bar[4])
                if (_is_long and _cl < _ema10[_bi]) or ((not _is_long) and _cl > _ema10[_bi]):
                    _sim_close_leg(t, t.get("remaining", 0.0), _cl, "跌破 15m 10EMA 出局")
            if t.get("remaining", 0) <= 0:
                t["status"] = "closed_win"
                t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                break
        # 超过持有周期还没了结 → 按最后一根收盘强制平仓（只算已成交的单）
        if t.get("status") == "open" and t.get("filled") and bars:
            _last_ts = int(bars[-1][0])
            age_h = (_last_ts - start_ts) / 3_600_000
            if age_h >= _hold_h:
                last_px = float(bars[-1][4])
                _sim_close_leg(t, t.get("remaining", 0.0), last_px, f"到期平仓（{t.get('hold')}）")
                t["status"] = "closed_win" if t.get("pnl", 0) >= 0 else "closed_loss"
                t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
        # 还开着的单子记一下最新收盘价，复盘里能显示浮动盈亏（K 线本来就拉了，不额外花请求）
        if t.get("status") == "open" and t.get("filled") and bars:
            t["last_px"] = float(bars[-1][4])
        delta = t.get("pnl", 0.0) - before_pnl
        if abs(delta) > 1e-9 or t.get("status") != "open":
            events.append(t)
    # ---- 延迟归因：平仓当轮拿不到「出局后 4h」的行情，等 4h 后那轮补一句回看 ----
    _now_ms = int(datetime.now(TZ_CN).timestamp() * 1000)
    for t in led["trades"]:
        if not str(t.get("status", "")).startswith("closed") or t.get("attr_done"):
            continue
        # 兜底补 closed_at：早期版本「到期平仓」这条路径漏写 closed_at（CHIP 20261212 就这样），
        # 没有它归因永远算不出来、复盘窗口也数错，直接用最后一根 K 线的时间补上
        if not t.get("closed_at") and t.get("last_bar_ts"):
            try:
                t["closed_at"] = datetime.fromtimestamp(
                    int(t["last_bar_ts"]) / 1000.0, TZ_CN).isoformat(timespec="seconds")
            except (TypeError, ValueError, OSError):
                pass
        try:
            _c = int(datetime.fromisoformat(str(t.get("closed_at"))).timestamp() * 1000)
        except (TypeError, ValueError):
            continue
        if _now_ms - _c < 4 * 3_600_000:
            continue
        if int(t.get("attr_tries") or 0) >= 3:   # 数据源一直取不到就别每轮都试，省请求
            continue
        _line = _sim_attr_line(t, cfg)
        # 取不到数据不算结论，别把「数据源无返回」当成归因结果写死
        if not _line or _line.startswith("归因：数据源") or _line.startswith("归因：K 线取不到"):
            t["attr_tries"] = int(t.get("attr_tries") or 0) + 1
            continue
        t["attr_line"] = _line
        t["attr_done"] = True
        if t not in events:
            events.append(t)

    # 账本更新：已实现盈亏（含未平仓单已经落袋的部分止盈）都计入净值
    realized = sum(t.get("pnl", 0.0) for t in led["trades"])
    led["equity"] = round(led["start_equity"] + realized, 2)
    led["peak"] = max(led.get("peak", led["equity"]), led["equity"])
    st = led["stats"]
    # 只统计真正成交并了结的单；「挂单没成交」不算胜负，否则胜率被白送的平局稀释
    done = [t for t in led["trades"] if str(t.get("status", "")).startswith("closed")]
    st["n"] = len(done)
    st["win"] = sum(1 for t in done if t.get("pnl", 0) > 0)
    st["loss"] = sum(1 for t in done if t.get("pnl", 0) < 0)
    st["be"] = sum(1 for t in done if abs(t.get("pnl", 0)) < 1e-9)
    st["pnl"] = round(sum(t.get("pnl", 0.0) for t in done), 2)
    # 亏完自动重置
    if led["equity"] <= 0:
        led["resets"] = int(led.get("resets", 0)) + 1
        led["start_equity"] = SIM_START
        led["equity"] = SIM_START
        led["peak"] = SIM_START
        print(f"  [模拟] 本金亏完，重置为 {SIM_START:.0f}u（第 {led['resets']} 次）")
    return events


def sim_open(hit: dict, cfg: dict, led: dict) -> dict | None:
    """把一次推送落成模拟单。返回新开的单子。"""
    d = hit.get("st_dir")
    if d not in ("做多", "做空"):
        return None
    # 两段入场：第一腿现价（立即成交），第二腿挂在反抽阻力/回踩支撑（等价格到才补）
    entry_now = float(hit.get("plan_entry_now") or hit["price"])
    deep = float(hit.get("plan_entry_high") if d == "做多" else hit.get("plan_entry_low"))
    l1 = hit.get("plan_entry_leg1_pct")
    l1 = 50.0 if l1 is None else float(l1)
    l2 = max(0.0, 100.0 - l1)
    entry = entry_now if l1 > 0 else deep
    stop = hit.get("plan_stop")
    tp1, tp2 = hit.get("plan_tp1"), hit.get("plan_tp2")
    lev = int(hit.get("plan_lev") or 2)
    gross_pct = float(hit.get("plan_total_pct") or 10.0)
    if not entry or not stop or not tp1 or not tp2:
        return None
    # 止损等于入场价说明计划没算出来（卡片会回落成现价），这种假单不能记
    if abs(float(stop) - float(entry)) / max(1e-12, float(entry)) < 1e-4:
        print(f"  [模拟] {hit['symbol']} 止损与入场价相同，计划无效，跳过记账")
        return None
    # 同一标的已有未平仓单 → 不重复开，而且不分方向。
    # 2026-12-13 主人指出「同一个币两个相反方向的单子」：旧逻辑只挡同方向，
    # 于是 STRN 空 08:02 平掉、19:04 又开多，账面上是两次独立机会，
    # 实际是同一个赌注押了两遍，而且第二遍还是反着押。同币同时持双向更是纯送手续费。
    if _halted():
        print(f"  [KILL] data/TRADING_HALT 存在，{hit['symbol']} 不开新仓（只监控）")
        return None
    _op = _sym_open_any(led, hit["symbol"])
    if _op:
        print(f"  [模拟] {hit['symbol']} 已有未平仓 {_op.get('dir')}，不再开 {d}")
        return None
    # 下单金额 = 卡片上那个「下单 xxu」（当前权益 × 10%），和卡片严格一致。
    # 老口径用 gross_pct/lev 反推，权益 1032 时会变成 103.22u，和卡片对不上。
    margin = round(float(hit.get("plan_margin_u") or 0) or
                   led["equity"] * gross_pct / 100.0 / lev, 2)
    if margin <= 0:
        return None
    # 只成交第一腿时仓位就是一半：size 必须跟着成交权重走，否则第二腿没补上却按满仓记盈亏
    size = margin * lev / float(entry) * ((l1 if l1 > 0 else 100.0) / 100.0)
    t = {
        "id": f"{hit['symbol']}-{datetime.now(TZ_CN).strftime('%Y%m%dT%H%M')}",
        "symbol": hit["symbol"],
        "base": hit.get("base"),
        "name": hit.get("name"),
        "is_stock": bool(hit.get("is_stock")),
        "dir": d,
        "entry": float(entry),
        "leg1_px": round(float(entry_now), 10),
        "leg1_w": round(l1, 1),
        "leg2": ({"px": round(deep, 10), "w": round(l2, 1), "filled": False}
                 if (l2 > 0 and l1 > 0) else None),
        "stop": float(stop),
        "stop0": float(stop),
        "tp1": float(tp1),
        "tp2": float(tp2),
        "lev": lev,
        "gross_pct": gross_pct,
        "margin": margin,
        "size": round(size, 8),
        "tp_split": list(hit.get("plan_tp_split") or [30, 40, 30])[:3],
        "remaining": 100.0,
        "opened_at": datetime.now(TZ_CN).isoformat(timespec="seconds"),
        "opened_ts": int(datetime.now(timezone.utc).timestamp() * 1000),
        "status": "open",
        # 第一腿是现价挂，开出即成交；只有「只等反抽」（l1=0）时才算未成交，等价格触及
        "filled": bool(l1 > 0),
        "filled_at": int(datetime.now(timezone.utc).timestamp() * 1000) if l1 > 0 else None,
        "fills": [],
        "pnl": 0.0,
        "stage": hit.get("stage"),
        "winrate": hit.get("winrate"),
        "hold": hit.get("plan_hold", "1D"),
        # 预测快照：开仓那一刻的预测方向/把握度/反抽概率，出场时按它判断「该不该被小反抽劝退」
        "fc": {
            "key": hit.get("fc_key"), "dir": hit.get("fc_dir"), "conf": hit.get("fc_conf"),
            "bounce": hit.get("fc_bounce"),
            "sup": (hit.get("fc") or {}).get("support"),
            "res": (hit.get("fc") or {}).get("resist"),
        },
        "tf_class": hit.get("fc_tf"),
        "eta_tp1": hit.get("fc_eta_tp1"),
        # 2026-12-15：这笔按哪个周期做、最多持多久、第二腿挂多久（全部由周期档决定）
        "plan_cycle": hit.get("plan_cycle"),
        "cycle_span": hit.get("plan_cycle_span"),
        "max_hold_h": hit.get("plan_max_hold_h"),
        "leg2_ttl_min": hit.get("plan_leg2_ttl_min"),
        # 2026-12-17 左侧二次试探通道开的单：整单挂结构位、无现价腿、不许市价补、
        # 挂单有效期按 sr_wait_ttl_min 给（默认一天）
        "sr_setup": bool(hit.get("_sr_setup")),
    }
    # 2026-12-15：不再设 tp_bounce（预测止盈出口已删）。
    # 反抽概率 ≥40% 现在只作为「第二腿挂不挂」的判断依据，不再用来提前平仓。
    led["trades"].append(t)
    _audit("open", t, float(entry), 100.0,
           f"胜率 {hit.get('winrate')}% · {hit.get('stage')} · 计划亏 "
           f"{hit.get('plan_loss_u')}u（价格止损 {hit.get('plan_loss_pct')}%）")
    print(f"  [模拟开仓] {t['symbol']} {d} {lev}x 入场 {fmt_price(entry)} 止损 {fmt_price(stop)} "
          f"保证金 {margin:.1f}u 名义 {margin * lev:.0f}u")
    return t


def _sim_attr_line(t: dict, cfg: dict, require_post: bool = True) -> str:
    """逐笔归因：出局之后价格还朝同方向走了多少，反推这个出场点是「早」还是「对」。

    这套口径对所有品类一视同仁（妖币 / 主流币 / 股票代币），只看价格事后证明什么：
      止损被扫、事后又走一大段  → 止损太紧
      迹象出局、事后又走一大段  → 迹象出局太早
      移动止盈出场、事后又走一段 → 止损上移过早
      到期平仓还亏着            → 到期无保护裸持
      止盈2 走完                → 按计划走完
    亏了又归不了因的，明说「数据不可用」，不编原因。
    """
    if not t.get("filled"):
        return ""
    f_at = int(t.get("filled_at") or t.get("opened_ts") or 0)
    c_at = 0
    try:
        c_at = int(datetime.fromisoformat(str(t.get("closed_at"))).timestamp() * 1000)
    except (TypeError, ValueError):
        c_at = 0
    # 拉多少根 15m：必须覆盖「持仓期 + 出局后 8h」。固定 300 根（75h）在 3D/1W 的单子上
    # 根本够不着出局那一刻，p4 永远算不出来 → 重试 3 次后静默放弃，长单等于没有归因。
    _span_h = (max(0.0, (c_at - f_at) / 3_600_000.0) if c_at else 0.0) + 8.0
    _limit = int(min(1000, max(300, _span_h * 4 + 40)))
    try:
        bars = fetch_klines(cfg, t["symbol"], "15m", _limit)
    except Exception as err:  # noqa: BLE001
        return f"归因：K 线取不到（{str(err)[:40]}），这笔不做结论"
    if not bars:
        return "归因：数据源无返回（接口/网络），这笔不做结论"
    is_long = t["dir"] == "做多"
    entry = float(t["entry"] or 0)
    if entry <= 0:
        return ""
    fills = t.get("fills") or []
    ex = float(fills[-1]["px"]) if fills else entry
    why = str(fills[-1].get("why") or "") if fills else ""
    # 持仓期最大顺/逆（事后看这段行情到底给了多少空间）
    hi_max = lo_min = None
    for b in bars:
        ts = int(b[0])
        if ts < f_at or (c_at and ts > c_at):
            continue
        h, lo = float(b[2]), float(b[3])
        hi_max = h if hi_max is None else max(hi_max, h)
        lo_min = lo if lo_min is None else min(lo_min, lo)
    mfe = mae = 0.0
    if hi_max is not None:
        mfe = ((hi_max - entry) if is_long else (entry - lo_min)) / entry * 100
        mae = ((lo_min - entry) if is_long else (entry - hi_max)) / entry * 100
    # 出局之后同方向还能走多少（4h / 8h）
    post: dict[int, float | None] = {}
    for hrs in (4, 8):
        best = None
        for b in bars:
            ts = int(b[0])
            if not c_at or ts <= c_at or ts > c_at + hrs * 3_600_000:
                continue
            h, lo = float(b[2]), float(b[3])
            v = (h - ex) if is_long else (ex - lo)
            best = v if best is None else max(best, v)
        post[hrs] = round(best / ex * 100, 2) if (best is not None and ex > 0) else None
    p4, p8 = post.get(4), post.get(8)
    # 归因靠「出局之后」的行情，刚平仓时这段还不存在——硬算会把「出局太早」误判成「按计划走完」。
    # 所以默认要求出局后 4h 数据齐了才给结论，不齐就留空，等 4h 后那轮回看补上。
    if require_post and p4 is None:
        return ""
    stop0 = float(t.get("stop0") or 0)
    tp1 = float(t.get("tp1") or 0)
    stop_pct = abs(stop0 / entry - 1) * 100 if stop0 else 0.0
    tp1_pct = abs(tp1 / entry - 1) * 100 if tp1 else 0.0
    tail = f"出局后 4h 又顺 {p4:+.1f}%" if p4 is not None else "出局后走势未取到"
    if p8 is not None and p8 > (p4 or 0) + 0.3:
        tail += f"、8h {p8:+.1f}%"
    if "止损" in why and p4 is not None and p4 >= max(0.5 * stop_pct, 0.3):
        verdict = f"止损太紧（{stop_pct:.1f}% 的止损被扫，事后又走 {p4:.1f}%）"
    elif "迹象" in why and p4 is not None and p4 >= max(0.4 * tp1_pct, 0.5):
        verdict = f"迹象出局太早（只砍到 {tp1_pct:.1f}% 目标附近，事后又走 {p4:.1f}%）"
    elif "迹象" in why:
        verdict = "迹象出局及时（事后没再走远）"
    elif "移动止盈" in why and p4 is not None and p4 >= max(0.4 * tp1_pct, 0.5):
        verdict = f"止损上移过早（事后又走 {p4:.1f}%）"
    elif "到期" in why:
        verdict = "到期平仓：止盈1 之后没保护，裸持到期限" if (t.get("pnl") or 0) < 0 else "到期平仓：按计划走完"
    elif t.get("tp2_done") and (t.get("remaining") or 0) <= 0:
        verdict = "按计划走完（止盈2 全出）"
    else:
        verdict = "按计划走完"
    if tp1 and stop0 and tp1_pct + 1e-9 < stop_pct:
        verdict += f"；盈亏比倒挂（止盈1 {tp1_pct:.1f}% < 止损 {stop_pct:.1f}%）"
    return f"归因：{verdict} ｜ 持仓期最多顺 {mfe:+.1f}% / 逆 {mae:+.1f}% ｜ {tail}"


# ---------------------------------------------------------------------------
# 归因闭环：统计 → 找最大漏钱口子 → 自动挪一格参数（带冷却/上限/可回滚）
# 主人 2026-12-12 指出的问题：归因只打印不动作，等于白做。这里把它接上执行端。
# ---------------------------------------------------------------------------
ATTRIB_TAGS = ("止损太紧", "迹象出局太早", "止损上移过早", "到期平仓", "盈亏比倒挂", "按计划走完")
# 归因类 → (参数名, 每次调整量, 下限, 上限)
ATTRIB_TUNE = {
    "止损太紧": ("stock_stop_amp_mult", 0.2, 0.6, 1.4),
    "迹象出局太早": ("signs_exit_cut_pct", -10.0, 30.0, 60.0),
    "止损上移过早": ("be_at_r", 0.5, 1.0, 3.0),
    "盈亏比倒挂": ("stock_tp_amp_mult", 0.2, 1.0, 1.6),
}
# 只统计「当前口径」下单的子：老单是旧规则生成的（止损压到振幅×0.5、止盈被压扁），
# 它们永远归因成「止损太紧/倒挂」，拿它们调参等于给已经修掉的问题反复挪参数。
ATTRIB_SINCE = "2026-12-12T06:30:00+08:00"
ATTRIB_MIN_N = 8          # 归因样本少于这个数不下结论（7 单就说「止损太紧」是过拟合）
ATTRIB_TOP_RATIO = 0.35   # 最大口子占比阈值
ATTRIB_COOLDOWN_H = 72    # 同一参数 72h 内只调一次，防止一轮行情把参数推到底


def _tuned_path() -> str:
    return os.path.join(DATA_DIR, "tuned.json")


def _tuned_load() -> dict:
    try:
        with open(_tuned_path(), "r", encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def _tuned_save(d: dict) -> None:
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(_tuned_path(), "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, indent=2)
    except Exception as err:  # noqa: BLE001
        print(f"  [归因] tuned.json 写入失败：{err}")


def _apply_tuned(cfg: dict) -> dict:
    """把 data/tuned.json 里的参数覆盖进 cfg["filters"]（只认已知键，不做任意注入）。"""
    d = _tuned_load()
    params = d.get("params") or {}
    if not params:
        return cfg
    base = DEFAULTS.get("filters") or {}
    f = dict(cfg.get("filters") or {})
    for k, v in params.items():
        if k not in base and k not in f:
            continue
        try:
            f[k] = float(v)
        except (TypeError, ValueError):
            continue
    cfg["filters"] = f
    print(f"  [归因] 已加载自动调参 overlay：{', '.join(f'{k}={f[k]:g}' for k in params if k in f)}")
    return cfg


def _attrib_digest(cfg: dict, led: dict) -> list[str]:
    """归因统计 + 闭环动作，返回要贴进复盘的几行。"""
    f = cfg.setdefault("filters", {})
    _since = 0.0
    try:
        _since = datetime.fromisoformat(ATTRIB_SINCE).timestamp()
    except (TypeError, ValueError):
        _since = 0.0
    trades = []
    for t in led.get("trades", []):
        if t.get("status") in ("open", "unfilled"):
            continue
        try:
            if _since and datetime.fromisoformat(str(t.get("closed_at"))).timestamp() < _since:
                continue
        except (TypeError, ValueError):
            pass
        trades.append(t)
    cnt = {k: 0 for k in ATTRIB_TAGS}
    for t in trades:
        al = str(t.get("attr_line") or "")
        for k in ATTRIB_TAGS:
            if k in al:
                cnt[k] += 1
    n_attr = sum(1 for t in trades if str(t.get("attr_line") or "").strip())
    rec: dict[str, Any] = {
        "updated_at": datetime.now(TZ_CN).isoformat(timespec="seconds"),
        "since": ATTRIB_SINCE,
        "closed": len(trades),
        "attributed": n_attr,
        "counts": cnt,
        "params": {k: f.get(k) for k in ("stock_stop_amp_mult", "stock_tp_amp_mult",
                                         "signs_exit_cut_pct", "be_at_r", "lock_at_r",
                                         "runner_after_tp1")},
    }
    lines: list[str] = []
    _hit = [f"{k} {v}" for k, v in cnt.items() if v]
    if _hit:
        lines.append("归因统计：" + " / ".join(_hit))

    def _flush(msg: str) -> list[str]:
        rec["verdict"] = msg
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(os.path.join(DATA_DIR, "attrib.json"), "w", encoding="utf-8") as fp:
                json.dump(rec, fp, ensure_ascii=False, indent=2)
        except Exception as err:  # noqa: BLE001
            print(f"  [归因] attrib.json 写入失败：{err}")
        lines.append("归因闭环：" + msg)
        return lines

    if n_attr < ATTRIB_MIN_N:
        return _flush(f"当前口径归因样本 {n_attr}/{ATTRIB_MIN_N}（{ATTRIB_SINCE[:10]} 之后的单子），"
                      f"不下结论、不动参数（样本不够就调参数=过拟合）")

    # 「按计划走完」是好结果，不是漏钱口子，不参与 TOP1 评选（只参与展示）
    _cand = {k: v for k, v in cnt.items() if k != "按计划走完"}
    top_k, top_v = max(_cand.items(), key=lambda kv: (kv[1], -ATTRIB_TAGS.index(kv[0])))
    ratio = top_v / n_attr
    rec["top"] = top_k
    rec["top_ratio"] = round(ratio, 3)
    if top_v == 0:
        return _flush("没有可归因的口子，维持参数")
    if ratio < ATTRIB_TOP_RATIO:
        return _flush(f"最大口子 {top_k} {top_v}/{n_attr}（{ratio * 100:.0f}%）未到 "
                      f"{ATTRIB_TOP_RATIO * 100:.0f}% 阈值，维持参数")
    if top_k not in ATTRIB_TUNE:
        return _flush(f"最大口子 {top_k} {top_v}/{n_attr}（{ratio * 100:.0f}%），该类没有自动调参规则，"
                      f"留人工判断（改入场端，不是挪止损/止盈）")

    param, delta, lo, hi = ATTRIB_TUNE[top_k]
    cur = float(f.get(param, (DEFAULTS.get("filters") or {}).get(param, lo)))
    new = max(lo, min(hi, round(cur + delta, 4)))
    tuned = _tuned_load()
    tuned.setdefault("params", {})
    tuned.setdefault("history", [])
    last_ts = 0.0
    for h in tuned["history"]:
        if h.get("param") != param:
            continue
        try:
            last_ts = max(last_ts, datetime.fromisoformat(str(h.get("ts"))).timestamp())
        except (TypeError, ValueError):
            pass
    cooling = bool(last_ts) and (time.time() - last_ts) < ATTRIB_COOLDOWN_H * 3600
    head = f"最大口子 {top_k} {top_v}/{n_attr}（{ratio * 100:.0f}%）"
    if cooling:
        return _flush(f"{head} → {param}={cur:g} 冷却中（{ATTRIB_COOLDOWN_H}h 内已调过），本轮不动")
    if abs(new - cur) < 1e-9:
        return _flush(f"{head} → {param}={cur:g} 已到边界（{lo:g}~{hi:g}），不再挪，"
                      f"剩下的要在入场端解决")
    tuned["params"][param] = new
    tuned["history"].append({
        "ts": datetime.now(TZ_CN).isoformat(timespec="seconds"),
        "param": param, "from": cur, "to": new,
        "reason": f"{top_k} {top_v}/{n_attr}",
    })
    tuned["history"] = tuned["history"][-40:]
    _tuned_save(tuned)
    f[param] = new
    rec["action"] = {"param": param, "from": cur, "to": new}
    return _flush(f"{head} → 自动调 {param} {cur:g} → {new:g}（下一轮生效，"
                  f"{ATTRIB_COOLDOWN_H}h 内不再重复调；删 data/tuned.json 即回滚）")


def sim_report(events: list[dict], led: dict, cfg: dict | None = None) -> str:
    """本轮结算复盘文本（lark_md）。没有事件返回空串。"""

    st = led.get("stats") or {}
    eq = led.get("equity", SIM_START)
    start = led.get("start_equity", SIM_START)
    ret = (eq / start - 1) * 100 if start else 0.0
    lines: list[str] = []
    _shown = [t for t in events if t.get("status") != "unfilled"]
    _unfilled = [t for t in events if t.get("status") == "unfilled"]
    if _shown or _unfilled:
        lines.append(f"📊 **模拟交易复盘**　总资金 **{eq:.2f}u**（{ret:+.1f}%）")
        lines.append("━━━━━━━━━━━━━━━━━━")
        for t in _shown:
            pnl = t.get("pnl", 0.0)
            still_open = t.get("status") == "open"
            # 只走了一部分止盈的，还没落袋为安，不能算赢，标黄
            if still_open:
                icon = "🟡"
            else:
                icon = "✅" if pnl > 0 else ("❌" if pnl < 0 else "➖")
            tag = "📈股票 " if t.get("is_stock") else ""
            legs = "、".join(f"{f['why']}" for f in (t.get("fills") or [])[-2:])
            tail = f"　剩余持仓 {t.get('remaining', 0):.0f}%（止损已推 {fmt_price(t['stop'])}）" if still_open else ""
            lines.append(f"{icon} {tag}**{t['base']}** {t['dir']} {t['lev']}x ｜ {pnl:+.2f}u ｜ {legs}{tail}")
            # 每笔了结单都要给一句归因：为什么早/为什么晚/为什么亏，归不了因就明说
            if not still_open:
                _attr = str(t.get("attr_line") or "")
                if _attr:
                    lines.append(f"　└ {_attr}")
                elif cfg:
                    lines.append("　└ 归因：等出局后 4h 回看（刚平仓，后续行情还没走完）")
        # 挂单没成交的不算输赢，但要让主人知道「推了但没接到」这个事实
        if _unfilled:
            names = "、".join(t["base"] for t in _unfilled[:5])
            lines.append(f"⏭️ 挂单未成交（价格没回到入场区间）：{names}")
    n_open = sum(1 for t in led.get("trades", []) if t.get("status") == "open")
    if n_open:
        lines.append(f"持仓中 **{n_open}** 单：")
        for t in led.get("trades", []):
            if t.get("status") != "open":
                continue
            lp = float(t.get("last_px") or 0.0)
            if lp > 0 and t.get("filled"):
                sign = 1.0 if t["dir"] == "做多" else -1.0
                rem = float(t.get("remaining", 0.0)) / 100.0
                fl_u = float(t.get("size", 0.0)) * (lp - float(t["entry"])) * sign * rem
                fl_pct = (lp / float(t["entry"]) - 1) * 100 * sign * float(t.get("lev") or 1)
                icon = "🟢" if fl_u > 0 else ("🔴" if fl_u < 0 else "⚪")
                lines.append(
                    f"{icon} **{t['base']}** {t['dir']} {t.get('lev')}x ｜ 入场 {fmt_price(t['entry'])}"
                    f" ｜ 现价 {fmt_price(lp)} ｜ 浮动 **{fl_u:+.2f}u**（{fl_pct:+.1f}%）"
                )
            else:
                lines.append(f"⏳ **{t['base']}** {t['dir']} ｜ 挂单 {fmt_price(t['entry'])} 未成交")
    n = st.get("n", 0)
    if n:
        wr = (st.get("win", 0) / n * 100) if n else 0
        lines.append("━━━━━━━━━━━━━━━━━━")
        lines.append(
            f"累计 **{n}** 单：胜 {st.get('win', 0)} / 负 {st.get('loss', 0)} / 平 {st.get('be', 0)}"
            f"　｜　胜率 **{wr:.1f}%**　｜　累计 **{st.get('pnl', 0.0):+.2f}u**"
        )
        if led.get("resets"):
            lines.append(f"（本金已重置 {led['resets']} 次）")
        # 根因统计 → 闭环：统计完必须落到参数上，否则复盘等于只解释不改进
        if cfg:
            lines.extend(_attrib_digest(cfg, led))
        else:
            _cnt = {k: 0 for k in ATTRIB_TAGS}
            for _t in led.get("trades", []):
                _al = str(_t.get("attr_line") or "")
                for _k in ATTRIB_TAGS:
                    if _k in _al:
                        _cnt[_k] += 1
            _hit = [f"{k} {v}" for k, v in _cnt.items() if v]
            if _hit:
                lines.append("归因统计：" + " / ".join(_hit))
    # 复盘有内容时，才顺带贴「拦截质量」：只解释做过的单，永远不知道观望在保护还是误杀
    if lines:
        lines.extend(_block_quality_lines())
        lines.extend(_fc_quality_lines())
        lines.extend(_shadow_lines())
    return "\n".join(lines)


def sim_report_due(events: list[dict], cfg: dict, state: dict) -> bool:
    """复盘推送节奏：有了结事件才推；没有事件只在每日固定时段推一次日报。

    之前是「只要本轮没信号就推一条复盘」，实测 12-09 一天 12 轮里 7 轮没信号 →
    群里 7 条复盘对 1 条信号，信号被复盘刷掉了。复盘的价值在「有结果」，
    没有结果的时候把同一份持仓状态重复播 7 遍没有信息量。
    """
    # 有待播报的手动操作 → 不管有没有了结事件、是不是战报时间，都要推出去
    if _NOTICE_ROUND:
        return True
    now = datetime.now(TZ_CN)
    today = now.strftime("%Y-%m-%d")
    hour = int(float((cfg.get("filters") or {}).get("sim_daily_report_hour", 8) or 8))
    daily_due = now.hour >= hour and state.get("sim_daily_date") != today
    if not events and not daily_due:
        return False
    if daily_due:
        state["sim_daily_date"] = today
        print(f"  [复盘] 每日战报（{hour}:00 后首轮）")
    return True


def sim_round(cfg: dict, dry_run: bool = False) -> tuple[str, list[dict]]:
    """每轮固定跑一次：结算历史单 → 落盘 → 打印 → 返回（复盘文本, 本轮了结事件）。

    predict_only 模式：完全跳过——不盯盘、不结算、不落账、不生成任何交易复盘卡片，
    连旧仓位的「持仓中 X 单」状态都不播，界面只保留预测报告。
    """
    _po = bool(cfg.get("predict_only"))
    if _po:
        print("  ⏸  predict_only：模拟交易/挂单/复盘卡片全部关停，界面只保留预测报告。")
        return "", []
    led = sim_load()
    events = sim_settle(cfg, led)
    if not dry_run:
        sim_save(led)
    _open_n = sum(1 for t in led["trades"] if t.get("status") == "open")
    print(f"  [模拟] 总资金 {led['equity']:.2f}u ｜ 未平仓 {_open_n} 单 ｜ 本轮了结 {len(events)} 单")
    rep = sim_report(events, led, cfg)
    # 手动操作（如主人指令砍仓）的播报：本地推不出去时存过盘，这里补进去并强制推一条
    _nt = _notice_take()
    if _nt:
        rep = (rep + "\n\n" + "\n\n".join(_nt)) if rep else "\n\n".join(_nt)
    # 主人 2026-12-14：1000u 做到 100000u（100 倍）时提醒给币安 Key 上实盘（只提醒一次，写进账本防重复）
    _mult = float((cfg.get("filters") or {}).get("live_api_reminder_mult", 100.0))
    _st_eq = float(led.get("start_equity") or SIM_START)
    if (_mult > 0 and _st_eq > 0 and not led.get("live_reminded")
            and float(led.get("equity") or 0.0) >= _st_eq * _mult):
        led["live_reminded"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
        _line = (f"🔔 **总仓位已翻 {_mult:.0f} 倍**（{_st_eq:.0f}u → {led['equity']:.0f}u）："
                 f"按你 12-14 的指令，到这一步该给币安 API Key 了 —— 只读+合约交易、禁提币、"
                 f"不设 IP 白名单、子账户小额。接上之后我直接下单，不再逐笔问你。")
        rep = (rep + "\n" + _line) if rep else _line
        if not dry_run:
            sim_save(led)
    if rep:
        for _ln in rep.split("\n"):
            print("  " + _ln)
    return rep, events


def build_card_object(hits: list[dict], keyword: str, compact: bool = False) -> dict:
    """飞书卡片：严格按「妖币猎手」固定模板输出，一个币一块，符号不改。"""
    blocks: list[str] = []
    for h in hits:
        d = h.get("st_dir") or "观望"
        emoji = DIR_EMOJI.get(d, "🟡")
        stage = h.get("stage") or "观察期"
        s_emoji = STAGE_EMOJI.get(stage, "👀")
        name = h.get("name") or h.get("base") or ""
        base = h.get("base") or ""
        price = fmt_price(h["price"])
        ch24 = _fmt_signed(h.get("change_24h"), 1)
        wr = h.get("winrate", "—")
        yao = h.get("yao_index", "—")

        lines: list[str] = []
        # 股票代币必须一眼看出来：它跟美股走、有收盘时间、隔夜会跳空，交易方式和山寨币完全不同
        if h.get("is_stock"):
            _sess = h.get("us_session") or ""
            _tag = "📈 **股票代币**" + (f"｜{_sess}" if _sess else "")
            lines.append(f"{_tag}")
            lines.append(f"🏛️ 标的：**{name} ({base})**　现价：**${price}**　(24h: {ch24}%)")
        else:
            lines.append(f"🪙 币种：**{name} ({base})**　现价：**${price}**　(24h: {ch24}%)")
        # 小所独有的币必须标出来：币安/欧易搜不到，下单只能去 Gate 或自己找替代
        if h.get("gate_only"):
            lines.append("⚠️ **仅 Gate 可下单**（币安/欧易无此合约，下单前请自行确认深度）")
        lines.append(SEP)
        lines.append(f"{emoji} 方向：**{d}** ｜ 胜率：**{wr}%**")
        # 同币锁/反手/该币调参触发时才多一行；平时不占版面
        if h.get("_sym_card"):
            lines.append(str(h["_sym_card"]))
        _idx_label = "动能" if h.get("is_stock") else "妖指"
        lines.append(f"{s_emoji} 阶段：**{stage}** ｜ {_idx_label}：**{yao}%**")
        _sm = h.get("sm") or {}
        if _sm:
            lines.append(
                f"🌡️ 情绪：**{_sm.get('mood', '温和')}** ｜ 派发：**{_sm.get('dis', 0)}%**"
                f" ｜ 拉升：**{_sm.get('up', 0)}%**"
            )
        # 多尺度预测（2026-12-11 新增）：10 个周期的方向/把握度 + 关键位 + 交易周期 + 预计时间
        _fc = h.get("fc") or {}
        if forecast_mod is not None and _fc and not _fc.get("ok") and _fc.get("why"):
            lines.append(f"🔮 预测：**数据不足**（{_fc['why']}）——这单按原有因子分，未和预测绑定")
        if _fc.get("ok") and forecast_mod is not None:
            lines.append(f"🔮 预测：{forecast_mod.horizon_line(_fc)}")
            _l2 = forecast_mod.horizon_line(_fc, keys=("3M", "6M", "1Y"))
            if _l2:
                lines.append(f"　　　　{_l2}")
            _lvl = forecast_mod.level_line(_fc, float(h["price"]))
            if _lvl:
                lines.append(f"📐 关键位：{_lvl}")
            if h.get("fc_tf"):
                lines.append(f"⏱️ 交易周期：**{h['fc_tf']}** ｜ {h.get('fc_tf_why') or ''}")
            if h.get("fc_eta_tp1"):
                lines.append(f"⏳ 预计到止盈1：**{h['fc_eta_tp1']}**")
            if _fc.get("degraded"):
                lines.append(f"　　（{_fc['degraded']}）")
        # 2026-12-15：固定文案换成实际档位（4h/1d/1w/1M），并写清「信号周期」不是持有期
        _cs = h.get("plan_cycle")
        if _cs:
            lines.append(f"周期档：**{_cs}**（{h.get('plan_cycle_span') or ''}）"
                         f" ｜ 挂单有效期 **{int(h.get('plan_leg2_ttl_min') or 0)} 分钟**"
                         f" ｜ 时间止损 **{int(h.get('plan_max_hold_h') or 0)} 小时**")
        else:
            lines.append("周期：日内1D / 3天3D / 一周1W")
        # 每单必须标清：按哪个级别开的、多久到止盈1、反方向概率多大（主人 2026-12-15）
        if h.get("tf_label") or h.get("dir_prob") is not None:
            _dd = "多" if d == "做多" else ("空" if d == "做空" else "方向")
            _pb = (f" ｜ {_dd} **{h.get('dir_prob')}%** / 反向 **{h.get('dir_prob_opp')}%**"
                   f"（亏概率 {h.get('loss_prob')}%）") if h.get("dir_prob") is not None else ""
            lines.append(f"🏷️ 级别 **{h.get('tf_label') or '—'}** ｜ 预计 **{h.get('eta_txt') or '—'}**"
                         f" 到止盈1{_pb}")
        lines.append(SEP)

        if d in ("做多", "做空"):
            # 主限价与 1R/2R 的基准一致：做多用区间上沿（先成交先轻仓），做空用区间下沿
            # 两段入场：现价腿（立即成交）+ 结构腿（反抽阻力/回踩支撑）
            _l1 = float(h.get("plan_entry_leg1_pct") or 0)
            _l2 = float(h.get("plan_entry_leg2_pct") or 0)
            _now_px = h.get("plan_entry_now") or h["price"]
            _deep_px = h.get("plan_entry_high") if d == "做多" else h.get("plan_entry_low")
            _w = "回踩" if d == "做多" else "反抽"
            if _l1 > 0 and _l2 > 0:
                entry = f"**${fmt_price(_now_px)}** {_l1:.0f}% + {_w} **${fmt_price(_deep_px)}** {_l2:.0f}%"
            elif _l2 > 0:
                entry = f"只等{_w} **${fmt_price(_deep_px)}**（不追现价）"
            elif _l1 > 0:
                entry = f"**${fmt_price(_now_px)}**"
            else:
                # 改造前落的单没有分腿字段，退回显示结构腿的挂单价
                entry = f"**${fmt_price(_deep_px)}**"
            stop = fmt_price(h.get("plan_stop") or h["price"])
            sl_pct = h.get("plan_stop_pct") or 0
            p1, p2, p3, move_txt = h.get("plan_tp_split") or (30, 40, 30, "推保本")
            r1 = fmt_price(h.get("plan_tp1") or h["price"])
            r2 = fmt_price(h.get("plan_tp2") or h["price"])
            lev = h.get("plan_lev") or 1
            loss = h.get("plan_loss_pct") or 0
            _sl_signed = -abs(sl_pct) if d == "做多" else abs(sl_pct)
            lines.append(f"入场：{entry}　止损：**${stop}** ({_sl_signed:+.1f}%)")
            # 股票代币的目标位不是止损的 R 倍数（止损 10-30%，目标按正股日振幅定），
            # 写 1R/2R 会让人按止损距离去反推，所以换成止盈1/止盈2。山寨币模板不动。
            _lb1, _lb2 = "止盈1", "止盈2"
            _t1u = h.get("plan_tp1_u")
            _t2u = h.get("plan_tp2_u")
            _t1p = h.get("plan_tp1_pct") or 0
            _t2p = h.get("plan_tp2_pct") or 0
            _usfx1 = f"（+{_t1p:.0f}%，浮盈{_t1u:.0f}u）" if _t1u else ""
            _usfx2 = f"（+{_t2p:.0f}%，浮盈{_t2u:.0f}u）" if _t2u else ""
            lines.append(
                f"止盈：{_lb1}(${r1})平{p1}%{_usfx1} ｜ {_lb2}(${r2})平{p2}%{_usfx2}"
                f" ｜ 剩余{p3}%{move_txt}"
            )
            # 反抽概率 + 优势位（2026-12-11）：小幅反抽碰不到保本位就别砍，等真反抽再止盈
            _bp = h.get("fc_bounce")
            if _bp is not None:
                _bp_txt = "≥40% → 支撑位提前止盈" if float(_bp) >= 40 else "<40% → 小幅反抽不动，拿住放大利润"
                lines.append(f"反抽概率：**{float(_bp):.0f}%**（{_bp_txt}）")
            _adv = (_fc.get("adv") or {}) if _fc.get("ok") else {}
            if _adv.get("ok") and forecast_mod is not None:
                lines.append(f"优势位：{forecast_mod.adv_line(_adv)}")
            _mu = h.get("plan_margin_u")
            _lu = h.get("plan_loss_u")
            if _mu and _lu:
                _eq = h.get("plan_equity_u") or 0
                _eqsfx = f"（权益 {_eq:.0f}u 的 10%）" if _eq else ""
                lines.append(
                    f"仓位：全仓 **{lev}x** ｜ 下单 **{_mu:.0f}u**{_eqsfx}"
                    f" ｜ 止损 {loss:.0f}% → 亏 **{_lu:.0f}u**"
                )
            else:
                lines.append(f"仓位：全仓 **{lev}x** ｜ 最大亏损 **{loss:.1f}%** 总仓位")
        else:
            why = h.get("conflict") or h.get("st_plan") or "短期不满足入场条件"
            if len(why) > 46:
                why = why[:46] + "…"
            lines.append(f"入场：观望（{why}）")
            lines.append("止盈：—")
            lines.append("仓位：—")
        lines.append(SEP)

        # 核心数据
        cr = h.get("control_rate")
        voi = h.get("vol_oi")
        h1oi = ((h.get("oi_tf") or {}).get("h1") or {}).get("oi")
        arrow = "↑" if (h1oi or 0) > 0 else ("↓" if (h1oi or 0) < 0 else "→")
        lsr = h.get("top_lsr")
        if lsr is None:
            big = "—"
        elif float(lsr) >= 1.1:
            big = "加仓↑"
        elif float(lsr) <= 0.9:
            big = "减仓↓"
        else:
            big = "持平"
        tf = h.get("tf") or {}
        v15 = (tf.get("m15") or {}).get("verdict") or "—"
        v1h = (tf.get("h1") or {}).get("verdict") or "—"
        lines.append("核心数据")
        if h.get("is_stock"):
            # 股票代币没有庄家控盘和真实持仓量（做市商对冲出来的），换成正股口径的指标
            _vr = float(h.get("vol_ratio") or 0)
            _gap = h.get("gap_pct")
            _amp = h.get("amplitude")
            _amp_txt = f"{_amp:.1f}%" if _amp is not None else "—"
            _gap_txt = f"{float(_gap):+.1f}%" if _gap is not None else "—"
            _voi_txt = f"**{voi:.1f}倍**" if voi is not None else "—"
            lines.append(f"• 量比：**{_vr:.1f}×** ｜ Vol/OI：{_voi_txt}")
            lines.append(f"• 24h振幅：{_amp_txt} ｜ 隔夜跳空：{_gap_txt}")
            lines.append(f"• 交易时段：{h.get('us_session') or '—'} ｜ 收盘前必须平仓")
        else:
            lines.append(
                f"• 控盘率：**{cr:.0f}%** ｜ Vol/OI：**{voi:.1f}倍**" if cr is not None and voi is not None
                else f"• 控盘率：**{cr:.0f}%** ｜ Vol/OI：—" if cr is not None
                else f"• 控盘率：— ｜ Vol/OI：**{voi:.1f}倍**" if voi is not None
                else "• 控盘率：— ｜ Vol/OI：—"
            )
            lines.append(f"• 1h-OI：{arrow} {_fmt_signed(h1oi, 1)}% ｜ 大户：{big}")
            lines.append(f"• 15m庄家：{v15} ｜ 1h庄家：{v1h}")
        lines.append(SEP)

        # 一句话：妖币特征 + 动作
        bits: list[str] = []
        if h.get("is_stock"):
            _vr2 = float(h.get("vol_ratio") or 0)
            bits.append(f"量比 {_vr2:.1f}×")
            if h.get("amplitude") is not None:
                bits.append(f"振幅 {float(h['amplitude']):.1f}%")
        else:
            if cr is not None:
                bits.append(f"控盘 {cr:.0f}%")
            if voi is not None:
                bits.append(f"Vol/OI {voi:.1f} 倍")
            tags = h.get("narrative") or []
            if tags:
                bits.append("+".join(tags) + " 叙事")
        stage_phrase = {
            "起爆期": "15m 暴力起爆" if not h.get("is_stock") else "正股放量启动",
            "潜伏期": "缩量潜伏待启动",
            "派发期": "高位派发警惕出货",
            "观察期": "结构未明确",
        }.get(stage, "结构未明确")
        action = {"做多": "右侧追多", "做空": "反弹做空", "观望": "等结构确认再动手"}.get(d, "等结构确认")
        one = "，".join(bits + [stage_phrase, action]) if bits else f"{stage_phrase}，{action}"
        btc = h.get("btc") or {}
        if btc.get("risk_off"):
            one = f"BTC 1h {btc.get('chg_1h', 0):+.1f}% 急跌，山寨假突破高发；" + one
        if h.get("risk_high"):
            one = f"{h.get('risk_level')}（高危，不参与）；" + one
        lines.append(f"一句话：{one}")

        blocks.append("\n".join(lines))

    now = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M")
    elements: list[dict] = []
    for i, block in enumerate(blocks):
        if i:
            elements.append({"tag": "hr"})
        elements.append({"tag": "div", "text": {"tag": "lark_md", "content": block}})
    elements.append(
        {"tag": "note", "elements": [{"tag": "plain_text", "content": f"{keyword} · {now} · 规则模型，非投资建议"}]}
    )
    dirs = [h.get("st_dir") for h in hits]
    if dirs and all(d == "做空" for d in dirs):
        tpl = "red"
    elif dirs and all(d == "做多" for d in dirs):
        tpl = "green"
    else:
        tpl = "blue"
    card = {
        "config": {"wide_screen_mode": True},
        "header": {"template": tpl, "title": {"tag": "plain_text", "content": "异动｜妖币猎手监控"}},
        "elements": elements,
    }
    return card


def build_webhook_payload(card: dict) -> dict:
    return {"msg_type": "interactive", "card": card}


def _get_tenant_token(cfg: dict) -> str:
    app_id = os.environ.get(cfg["feishu"]["app_id_env"], "").strip()
    app_secret = os.environ.get(cfg["feishu"]["app_secret_env"], "").strip()
    if not app_id or not app_secret:
        raise RuntimeError("未设置 LARK_APP_ID / LARK_APP_SECRET 环境变量")
    base = cfg["feishu"]["open_base_url"]
    resp = SESSION.post(
        f"{base}/open-apis/auth/v3/tenant_access_token/internal",
        json={"app_id": app_id, "app_secret": app_secret},
        timeout=15,
    )
    if resp.status_code >= 400:
        raise RuntimeError(f"飞书返回 {resp.status_code}：{resp.text[:300]}")
    resp.raise_for_status()
    data = resp.json()
    if data.get("code") != 0:
        raise RuntimeError(f"获取 tenant_access_token 失败: {data}")
    return data["tenant_access_token"]


def push_via_app(card: dict, cfg: dict, chat_id: str | None = None) -> None:
    chat_id = chat_id or os.environ.get(cfg["feishu"]["chat_id_env"], "").strip()
    if not chat_id:
        raise RuntimeError(f"未设置环境变量 {cfg['feishu']['chat_id_env']}")
    token = _get_tenant_token(cfg)
    base = cfg["feishu"]["open_base_url"]
    resp = SESSION.post(
        f"{base}/open-apis/im/v1/messages?receive_id_type=chat_id",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "receive_id": chat_id,
            "msg_type": "interactive",
            "content": json.dumps(card, ensure_ascii=False),
        },
        timeout=15,
    )
    if resp.status_code >= 400:
        raise RuntimeError(f"飞书返回 {resp.status_code}：{resp.text[:300]}")
    resp.raise_for_status()
    data = resp.json()
    if data.get("code") != 0:
        raise RuntimeError(f"飞书应用机器人返回错误: {data}")


def push_via_webhook(card: dict, cfg: dict, webhook: str | None = None) -> None:
    webhook = webhook or os.environ.get(cfg["feishu"]["webhook_env"], "").strip()
    if not webhook:
        raise RuntimeError(f"未设置环境变量 {cfg['feishu']['webhook_env']}")
    payload = build_webhook_payload(card)

    secret = os.environ.get(cfg["feishu"]["sign_secret_env"], "").strip()
    if secret:
        timestamp = int(time.time())
        payload["timestamp"] = str(timestamp)
        payload["sign"] = _sign(secret, timestamp)

    resp = SESSION.post(webhook, json=payload, timeout=15)
    if resp.status_code >= 400:
        raise RuntimeError(f"飞书返回 {resp.status_code}：{resp.text[:300]}")
    resp.raise_for_status()
    data = resp.json()
    if data.get("code", 0) not in (0, None):
        raise RuntimeError(f"飞书返回错误: {data}")


def push_text(md: str, cfg: dict, keyword: str | None = None) -> None:
    """推一条纯文本卡片（用于持仓复盘这类没有信号的播报）。"""
    kw = keyword or cfg["feishu"]["keyword"]
    card = {
        "config": {"wide_screen_mode": True},
        "header": {"template": "blue", "title": {"tag": "plain_text", "content": "模拟交易复盘"}},
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": md}},
            {"tag": "note", "elements": [{"tag": "plain_text",
                                          "content": f"{kw} · {datetime.now(TZ_CN).strftime('%Y-%m-%d %H:%M')} · 模拟盘，非投资建议"}]},
        ],
    }
    if cfg["feishu"].get("mode", "app") == "webhook":
        push_via_webhook(card, cfg)
    else:
        push_via_app(card, cfg)


def push_feishu(hits: list[dict], cfg: dict, keyword_override: str | None = None) -> None:
    kw = keyword_override or cfg["feishu"]["keyword"]
    card = build_card_object(hits, kw)
    mode = cfg["feishu"].get("mode", "app")

    if mode == "webhook":
        push_via_webhook(card, cfg)
        extra = os.environ.get(cfg["feishu"]["extra_webhook_env"], "").strip()
        if extra:
            try:
                push_via_webhook(card, cfg, extra)
                print("已同步推送到附加群（webhook）。")
            except Exception as err:  # noqa: BLE001
                print(f"[warn] 附加群推送失败（主群已发出）：{err}")
    else:
        push_via_app(card, cfg)
        extra_chat = os.environ.get(cfg["feishu"]["extra_chat_id_env"], "").strip()
        print(f"附加目标：{extra_chat[:12]}…" if extra_chat else "附加目标：未配置（只推主群）")
        if extra_chat:
            extra_hits = hits
            if cfg["feishu"].get("extra_skip_watch", True):
                extra_hits = [h for h in hits if h.get("direction") in ("做多", "做空")]
            if not extra_hits:
                print("附加群：本轮只有观望信号，已跳过不打扰。")
            else:
                extra_card = build_card_object(
                    extra_hits,
                    kw,
                    compact=bool(cfg["feishu"].get("extra_compact", True)),
                )
                try:
                    push_via_app(extra_card, cfg, extra_chat)
                    print(f"已同步推送到附加群（{len(extra_hits)} 个，仅做多/做空）。")
                except Exception as err:  # noqa: BLE001
                    # 附加群失败不能影响主群推送结果
                    print(f"[warn] 附加群推送失败（主群已发出）：{err}")


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def explain_symbol(raw_sym: str, cfg: dict) -> int:
    """单币全链路体检：把「为什么没推」按闸门顺序摊开。

    复盘里最容易卡住的问题就是「82 分连判 14 轮观望，不知道是哪条规则干的」。
    这个模式按主流程完全相同的顺序跑一遍，每道闸门都打印判定与具体数值，
    不做任何推送、不写状态。
    """
    f = cfg["filters"]
    sym = raw_sym.strip().upper()
    if not sym.endswith(cfg["market"]["quote_asset"]):
        sym += cfg["market"]["quote_asset"]
    print(f"[explain] {sym}｜行情源 {_market_source(cfg)}")
    tickers = fetch_tickers(cfg)
    t = next((x for x in tickers if x.get("symbol") == sym), None)
    if not t:
        print(f"  ✗ ticker 里没有 {sym}（该源未上架或已下架）")
        return 1
    base = sym[: -len(cfg["market"]["quote_asset"])]
    price = float(t.get("lastPrice") or 0)
    qv = float(t.get("quoteVolume") or 0)
    oi = float(t.get("openInterest") or 0)
    chg = float(t.get("priceChangePercent") or 0)
    voi = (qv / oi) if oi > 0 else 0.0
    print(f"  现价 {fmt_price(price)}｜24h {chg:+.2f}%｜成交额 {qv/1e6:.1f}M｜OI {oi/1e6:.2f}M｜Vol/OI {voi:.1f}")

    # ---- 闸门 0：粗筛 ----
    _fail = []
    if qv < f["min_quote_volume_24h"]:
        _fail.append(f"成交额 {qv/1e6:.1f}M < {f['min_quote_volume_24h']/1e6:.1f}M")
    if chg < f["min_24h_change_pct"] or chg > f["max_24h_change_pct"]:
        _fail.append(f"24h {chg:+.1f}% 不在 [{f['min_24h_change_pct']}, {f['max_24h_change_pct']}]")
    if price < f["min_price"] or price > f["max_price"]:
        _fail.append(f"价格 {fmt_price(price)} 不在 [{f['min_price']}, {f['max_price']}]")
    if base in cfg["market"]["exclude_base"]:
        _fail.append("在 exclude_base 黑名单")
    if _fail:
        print("  ① 粗筛 ✗ " + "；".join(_fail) + "（主流程到这里就丢了，不会进分析）")
    else:
        print("  ① 粗筛 ✓")

    # ---- 可下单白名单 ----
    allowed = fetch_tradable(cfg)
    _is_stk = _is_stock(base)
    if _is_stk:
        print("  ② 白名单 ✓（股票代币豁免）")
    elif sym in allowed:
        print("  ② 白名单 ✓")
    else:
        _allow_minor = bool(f.get("allow_non_major_yao", True))
        _ok_minor = (_allow_minor and qv >= float(f.get("non_major_min_quote_volume", 10_000_000))
                     and voi >= float(f.get("non_major_min_vol_oi", 30.0)))
        print(f"  ② 白名单 {'✓（标注型口子）' if _ok_minor else '✗ 不在币安/欧易/Bybit，且没够到标注型口子门槛'}"
              f"（{len(allowed)} 个可下单）")

    # ---- 闸门 1：15m 触发 ----
    k5 = fetch_klines(cfg, sym, "15m", 120)
    if not k5:
        print("  ③ 15m K 线取不到，无法继续")
        return 1
    _yao_ok, _yao_txt = _voi_gate(voi, sym, f)
    is_yao = _yao_ok and not _is_stk
    trig = None
    if _is_stk:
        trig = stock_trigger_scan(cfg, k5)
    else:
        trig = trigger_scan(cfg, k5)
    if trig:
        print(f"  ③ 15m 触发 ✓ {trig['change_5m']:+.2f}% 量比 {trig['vol_ratio_5m']:.1f}×（{trig['mode']}）")
    elif is_yao:
        print(f"  ③ 15m 触发 —（无，但 {_yao_txt}，走妖币通道强制进分析）")
    else:
        print(f"  ③ 15m 触发 ✗（量价不够，也不够妖币通道：{_yao_txt}）"
              "——真实流程会在这里丢掉，下面继续跑只为看后面闸门的判定")

    # ---- 建 hit（force 保证一定建出来，方便看后面的闸门） ----
    k1h = fetch_klines(cfg, sym, "1h", 60)
    market_map = build_market_map(cfg) if cfg["enrich"].get("coingecko_enabled") else {}
    # analyse_symbol 里还有一道「成交额 < 2M 直接忽略」的兜底，诊断模式要能穿过去看后面的闸门
    _qv_save = f["min_quote_volume_24h"]
    f["min_quote_volume_24h"] = 0
    try:
        hit = analyse_symbol(t, k5, k1h, cfg, (market_map.get(base) or {}).get("market_cap"), force=True)
    finally:
        f["min_quote_volume_24h"] = _qv_save
    if not hit:
        print("  ④ analyse_symbol 返回空（K 线不足或价格异常）")
        return 1
    hit["name"] = (market_map.get(base) or {}).get("name") or base
    hit["is_stock"] = _is_stk
    hit["oi_usd_ticker"] = oi
    hit["yao_channel"] = is_yao

    # ---- 闸门 2：妖币前置筛选 ----
    assess_security(hit, cfg, market_map)
    assess_oi(hit, cfg)
    ok, why = yao_prefilter(hit, cfg)
    print(f"  ④ 妖币前置 {'✓ ' if ok else '✗ '}{why}")

    # ---- 闸门 3：多周期 / 消息 / 庄家意图 / 最终计划 ----
    _smart_money(hit, cfg)
    assess_news(hit, cfg)
    assess_guru(hit, cfg)
    if not _is_stk:
        tags, heat = _narrative(hit, cfg)
        hit["narrative"], hit["narrative_heat"] = tags, heat
        hit["yao_index"] = _yao_index(hit, cfg)
    sm = hit.get("smart") or {}
    print(f"  ⑤ 周期相位 {sm.get('phase') or '—'}｜方向偏向 {sm.get('bias')}｜妖指 {hit.get('yao_index')}%"
          f"｜叙事 {'/'.join(hit.get('narrative') or []) or '—'}")
    print(f"  ⑥ 长线 {hit.get('lt_dir')}（{hit.get('lt_stage')}）｜短线 {hit.get('st_dir')}｜阶段 {hit.get('stage')}"
          f"｜胜率 {hit.get('winrate')}%（{hit.get('winrate_raw')}/{hit.get('winrate_denom')}）")
    if hit.get("sm_block"):
        print(f"  ⑦ 庄家拦截：{hit['sm_block']}")
    if hit.get("conflict"):
        print(f"  ⑦ 长短期冲突：{hit['conflict']}")
    print(f"  ⑧ 杠杆 {hit.get('plan_lev')}x｜止损 {hit.get('plan_stop_price_pct')}%｜"
          f"止盈 {hit.get('plan_tp1_pct')}%/{hit.get('plan_tp2_pct')}%｜分批 {hit.get('plan_tp_split')}")
    print(f"  ⑨ 结论 {hit.get('st_dir')}｜{hit.get('st_plan')}")
    print(f"  逻辑：{hit.get('logic')}")
    print(f"  明细：{hit.get('winrate_detail')}")
    _blk = hit.get("sm_block") or (
        (hit.get("conflict") or "") if hit.get("st_dir") == "观望" else "") or (
        "" if hit.get("st_dir") != "观望" else "短期条件不足（见上）")
    if _blk:
        print(f"  → 会被判观望的原因：{_blk}")
    elif float(hit.get("winrate") or 0) < float(f.get("push_min_winrate", 70)):
        print(f"  → 会被判观望的原因：胜率 {hit.get('winrate')}% < 门槛 {f.get('push_min_winrate', 70)}%")
    else:
        print("  → 这道币当前是达标可推状态")
    return 0


def _adv_pullback_px(hit: dict, direction: str, px: float, stop: float, tgt: float,
                     adv: dict, f: dict):
    """优势位挂单别贴在极值上：按「极值之后预期反抽/回踩的位置」把挂单价拉回合理区。

    主人 2026-12-15（WOO）：高点 0.01589、回踩到 0.014 几，却把单子挂在 0.01578
    —— 贴极值 0.7%，二次回归不会精确到那里。原来的 adv 直接取「20 日极值 ×0.999/×1.001」，
    本质是等价格二次打到历史极值，成交概率极低，成交了也常是刚破位。
    规则：回归概率够（≥pullback_min_prob）才挂，挂在 38%~85% 回归位；不够/回归位已失效
    就返回 None = 这单不成立。返回 (px, stop, tgt, rr, note) 或 None。
    """
    price = float(hit.get("price") or 0.0)
    if price <= 0 or px <= 0:
        return None
    pb = _pullback_bias(hit, direction, f)
    hit["pb_prob"] = pb.get("prob")
    hit["pb_ratio"] = pb.get("ratio")
    hit["pb_why"] = pb.get("why")
    if not pb.get("ok"):
        print(f"  [挂单池] {hit.get('symbol')} 回归概率只有 {pb.get('prob')}%（{pb.get('why')}）"
              f"→ 优势位挂单不成立，不摆必然不成交的单")
        return None
    min_gap_pct = float(f.get("entry_min_gap_pct", 0.25))
    _rp = _retrace_px(pb, direction, price, min_gap_pct)
    if _rp is None:
        print(f"  [挂单池] {hit.get('symbol')} 价格已在区间另一端"
              f"（{pb['lo']:.6g}–{pb['hi']:.6g}）→ 优势位挂单不成立")
        return None
    want, _ru = _rp
    hit["pb_ratio_used"] = _ru
    atr_d = price * float(adv.get("atr_d_pct") or 0.0) / 100.0
    lo, hi = float(pb["lo"]), float(pb["hi"])
    if direction == "做空":
        # 不许贴极值：离本段高点至少 0.2 日 ATR（贴上去等于等一个「刚破位」的成交）
        new_px = want
        if atr_d > 0:
            new_px = min(new_px, hi - 0.2 * atr_d)
        if new_px < price * (1 + min_gap_pct / 100.0):
            return None
        new_stop = new_px + (stop - px)           # 止损距离不变
        if not (new_stop > new_px > tgt * 1.0005):
            return None
        rr = (new_px - tgt) / max(1e-9, new_stop - new_px)
        note = f"反抽 {_ru * 100:.0f}% 位（回归概率 {pb['prob']}%）"
    else:
        new_px = want
        if atr_d > 0:
            new_px = max(new_px, lo + 0.2 * atr_d)
        if new_px > price * (1 - min_gap_pct / 100.0):
            return None
        new_stop = new_px - (px - stop)
        if not (new_stop < new_px < tgt * 0.9995):
            return None
        rr = (tgt - new_px) / max(1e-9, new_px - new_stop)
        note = f"回踩 {_ru * 100:.0f}% 位（回归概率 {pb['prob']}%）"
    if rr < float(f.get("adv_min_rr", 1.5)):
        return None
    return new_px, new_stop, tgt, round(rr, 1), note


# ============ 优势位挂单池（2026-12-11 新增）============
# 主人第四条：买在优势位，可以挂一周到一个月等成交，盈亏比 1:1 是底线、1:10000 是上限，最多挂 5 单。
# 做法：预测模型给出「近 20 日极值 + 结构止损 + 远端目标」，够底线就进池挂着，
# 价格真回到那个位置才开仓（模拟），没到就等，超过 TTL 或结构失效就撤。
PENDING_PATH = os.path.join(DATA_DIR, "pending.json")


def pending_load() -> dict:
    try:
        with open(PENDING_PATH, "r", encoding="utf-8") as fh:
            d = json.load(fh)
    except (OSError, ValueError):
        d = {}
    if not isinstance(d.get("orders"), list):
        d["orders"] = []
    return d


def pending_save(d: dict) -> None:
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        tmp = PENDING_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(d, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, PENDING_PATH)
    except OSError as err:
        print(f"  [挂单池] 写入失败：{err}")


def _cancel_orders(cfg: dict, syms: str, dry_run: bool = False) -> int:
    """撤销挂单池里指定币的未成交挂单。

    主人 2026-12-15：换版本清仓时，旧参数算出来的挂单不能留着——WOO 那张是按旧的
    Vol/OI 口径 + lev 2 + 4.3R 目标挂的，新版本下它的 Vol/OI 0.26 连地板都过不了。
    """
    want = [x.strip().upper() for x in (syms or "").split(",") if x.strip()]
    if not want:
        print("没给币种，例：python main.py --cancel WOOUSDT")
        return 2
    d = pending_load()
    n = 0
    for o in d.get("orders") or []:
        if str(o.get("status")) != "pending":
            continue
        _s = str(o.get("symbol") or "").upper()
        _b = str(o.get("base") or "").upper()
        if any(_s == w or _s == w + "USDT" or _b == w for w in want):
            o["status"] = "cancelled"
            o["cancel_reason"] = "主人指令：换新版本，旧参数挂单全部撤销"
            o["cancelled_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
            n += 1
            print(f"[撤单] {_s} {o.get('dir')} @{o.get('px')} 已撤")
    if not dry_run and n:
        pending_save(d)
    print(f"[撤单] 共撤 {n} 张")
    return 0 if n else 1


def pending_round(cfg: dict, led: dict, tickers: list, hits: list, dry_run: bool = False) -> list:
    """每轮：① 检查池里的单有没有成交/过期；② 把新的优质优势位加进池（最多 5 单）。"""
    f = cfg["filters"]
    if not f.get("adv_enabled", True):
        return []
    d = pending_load()
    orders = d["orders"]
    px_map = {}
    for t in tickers:
        try:
            px_map[t["symbol"]] = float(t.get("lastPrice") or 0)
        except (TypeError, ValueError):
            pass
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    notes = []

    # ① 池内检查
    for o in orders:
        if o.get("status") != "pending":
            continue
        # 过期检查要放在取价之前：退市/改名拿不到价格的单子不能永远挂在池里
        if now_ms - int(o.get("created_ts") or now_ms) > int(o.get("ttl_days") or 7) * 86_400_000:
            o["status"] = "expired"
            notes.append(f"⏳ **{o['symbol']}** 优势位挂单 {o.get('ttl_days')} 天没到，撤单")
            continue
        px = px_map.get(o["symbol"])
        if not px:
            continue
        # 普通优势位单是「回踩买 / 反抽卖」的限价单：做空挂在现价上方，价格涨到才成交。
        # 反向条件单（rev）是突破单：做空要等跌破触发位，方向相反，不能套同一套判断。
        if o.get("rev"):
            touched = px <= float(o["px"]) if o["dir"] == "做空" else px >= float(o["px"])
        else:
            touched = px >= float(o["px"]) if o["dir"] == "做空" else px <= float(o["px"])
        if touched:
            fake = {
                "symbol": o["symbol"], "base": o.get("base"), "name": o.get("base"),
                "price": float(o["px"]), "st_dir": o["dir"],
                "plan_entry_now": float(o["px"]),
                "plan_entry_high": float(o["px"]), "plan_entry_low": float(o["px"]),
                "plan_entry_leg1_pct": 100, "plan_entry_leg2_pct": 0,
                "plan_stop": float(o["stop"]), "plan_tp1": float(o["tp1"]), "plan_tp2": float(o["tp2"]),
                "plan_lev": int(o.get("lev") or 3), "plan_total_pct": 10.0,
                "plan_margin_u": round(led["equity"] * 0.10, 2),
                "plan_tp_split": [30, 40, 30], "plan_hold": o.get("hold", "1W"),
                "stage": "优势位", "winrate": o.get("conf"), "fc_tf": o.get("tf"),
                "fc_bounce": o.get("bounce"),
                "fc": {"support": o.get("sup"), "resist": o.get("res")},
            }
            tr = sim_open(fake, cfg, led)
            if tr:
                tr["source"] = "adv"
                tr["adv_rr"] = o.get("rr")
                o["status"] = "filled"
                o["filled_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                notes.append(f"🎯 **{o['symbol']}** {o['dir']} 优势位挂单成交 @{fmt_price(float(o['px']))}"
                             f"（1:{o.get('rr')}，挂了 {_age_days(o, now_ms):.0f} 天）")
            else:
                o["status"] = "skipped"

    # ② 新单入池：预测把握度够 + 盈亏比 ≥ adv_min_rr（默认 1:1）+ 离现价不算离谱
    live = [o for o in orders if o.get("status") == "pending"]
    cap = int(f.get("adv_max_orders", 5))
    have = {o["symbol"] for o in live} | {
        t["symbol"] for t in led["trades"] if t.get("status") == "open"}
    for h in hits:
        if len(live) >= cap:
            break
        # 反向观察单：诱多→跌破近 2h 低点做空；诱空→涨破近 2h 高点做多。
        # 只挂条件单，不立刻进场——「多头是假的」要靠价格自己确认，确认了才动手。
        _rw = h.get("reverse_watch")
        if _rw and h.get("symbol") not in have:
            _d = _rw.get("dir")
            _trig = float(h.get("lo_2h") or 0) if _d == "做空" else float(h.get("hi_2h") or 0)
            _live_px = float(h.get("price") or 0)
            if _trig > 0 and _live_px > 0 and abs(_trig / _live_px - 1) * 100 <= 8.0:
                _sp = _trig * (1.02 if _d == "做空" else 0.98)
                _t1 = _trig * (0.98 if _d == "做空" else 1.02)
                _t2 = _trig * (0.96 if _d == "做空" else 1.04)
                orders.append({
                    "id": f"{h['symbol']}-REV-{datetime.now(TZ_CN).strftime('%Y%m%dT%H%M')}",
                    "symbol": h["symbol"], "base": h.get("base"), "dir": _d,
                    "px": round(_trig, 10), "stop": round(_sp, 10),
                    "tp1": round(_t1, 10), "tp2": round(_t2, 10),
                    "rr": 2.0, "conf": round(float(h.get("winrate") or 0)), "tf": "日内级",
                    "hold": "3D", "lev": 2, "bounce": 0,
                    "sup": h.get("lo_2h"), "res": h.get("hi_2h"),
                    "ttl_days": 2, "status": "pending",
                    "created_at": datetime.now(TZ_CN).isoformat(timespec="seconds"),
                    "created_ts": now_ms, "rev": True,
                    "why": f"反向观察（{_rw.get('why')}）：{'跌破' if _d == '做空' else '涨破'}"
                           f" {fmt_price(_trig)} 才动手",
                })
                have.add(h["symbol"])
                notes.append(f"🪤 **{h['symbol']}** {_rw.get('why')} → 挂反向条件单："
                             f"{'跌破' if _d == '做空' else '涨破'} {fmt_price(_trig)} {_d}（2 天有效）")
                continue
        fc = h.get("fc") or {}
        adv = fc.get("adv") or {}
        if not adv.get("ok") or h.get("symbol") in have:
            continue
        if h.get("st_dir") not in ("做多", "做空"):
            continue
        side = "short" if h["st_dir"] == "做空" else "long"
        x = adv.get(side) or {}
        rr = float(x.get("rr") or 0)
        conf = float(h.get("fc_conf") or 0)
        if rr < float(f.get("adv_min_rr", 1.5)) or conf < float(f.get("adv_min_conf", 60)):
            continue
        if abs(float(x.get("dist") or 0)) > float(f.get("adv_max_dist_pct", 40.0)):
            continue
        px, stop, tgt = float(x["px"]), float(x["stop"]), float(x["tgt"])
        if (h["st_dir"] == "做空" and not (stop > px > tgt)) or (h["st_dir"] == "做多" and not (stop < px < tgt)):
            continue
        # 极值位挂单太极限（主人 2026-12-15）：按预期反抽/回踩位把价格拉回合理区，
        # 回归概率不够就整单不成立
        _adj = _adv_pullback_px(h, h["st_dir"], px, stop, tgt, adv, f)
        if _adj is None:
            continue
        px, stop, tgt, rr, _pb_note = _adj
        ttl = min(int(adv.get("ttl_days") or 7), int(f.get("adv_ttl_days", 30)))
        # 持仓档位按「走到目标要多久」算（远端目标不能按 1D 到期平掉）
        hold = x.get("hold") or {"分钟级": "1D", "小时级": "1D", "日内级": "3D", "周级": "1W",
                                 "月级": "1M", "季度级": "3M", "半年级": "6M", "年级": "1Y"}.get(
                                     h.get("fc_tf"), "1W")
        orders.append({
            "id": f"{h['symbol']}-{datetime.now(TZ_CN).strftime('%Y%m%dT%H%M')}",
            "symbol": h["symbol"], "base": h.get("base"), "dir": h["st_dir"],
            "px": px, "stop": stop, "tp1": px + (tgt - px) * 0.5, "tp2": tgt,
            "rr": round(rr, 1), "conf": round(conf), "tf": h.get("fc_tf"), "hold": hold,
            "lev": int(h.get("plan_lev") or 3), "bounce": h.get("fc_bounce"),
            "sup": fc.get("support"), "res": fc.get("resist"),
            "ttl_days": ttl, "status": "pending",
            # 每单都要能读出「按哪个级别开的 / 多久到止盈 / 亏的概率多大」（主人 2026-12-15）
            "tf_label": h.get("tf_label"), "eta": h.get("eta_txt"),
            "dir_prob": h.get("dir_prob"), "loss_prob": h.get("loss_prob"),
            "pb_prob": h.get("pb_prob"), "pb_ratio": h.get("pb_ratio_used"),
            "conflict": h.get("conflict") or "",
            "created_at": datetime.now(TZ_CN).isoformat(timespec="seconds"),
            "created_ts": now_ms,
            "why": (f"{h.get('fc_key')} {h.get('fc_dir')} {h.get('fc_conf')}%，{_pb_note} "
                    f"{fmt_price(px)}，1:{rr:.0f}｜{h.get('tf_label') or '—'} 级"
                    f"｜预计 {h.get('eta_txt') or '—'}｜亏概率 {h.get('loss_prob') or '—'}%"),
        })
        have.add(h["symbol"])
        live.append(orders[-1])
        notes.append(f"📌 新增优势位挂单：**{h['symbol']}** {h['st_dir']} @{fmt_price(px)}"
                     f"（{_pb_note}，离现价 {(px / float(h['price']) - 1) * 100:+.1f}%，1:{rr:.0f}，挂 {ttl} 天"
                     f"｜{h.get('tf_label') or '—'} 级｜预计 {h.get('eta_txt') or '—'} 到止盈"
                     f"｜{'多' if h['st_dir'] == '做多' else '空'} {h.get('dir_prob') or '—'}%"
                     f"（亏概率 {h.get('loss_prob') or '—'}%））")

    d["orders"] = orders[-80:]
    if not dry_run:
        pending_save(d)
    for n in notes:
        print(f"  [挂单池] {n}")
    return notes


def _age_days(o: dict, now_ms: int) -> float:
    try:
        return (now_ms - int(o.get("created_ts") or now_ms)) / 86_400_000
    except (TypeError, ValueError):
        return 0.0


def monitor_positions(cfg: dict, led: dict, minutes: float, dry_run: bool = False) -> list:
    """持仓 1 分钟级跟踪（主人第一条）：每 60 秒拉一次行情，按预测调止损止盈。

    GitHub Actions 一轮 15 分钟，开仓后就在这一轮里盯 12 分钟，比等下一轮 15m K 线
    收盘早 14 分钟发现破位；止损上移（保本 / 锁 1R）也在这里做。
    """
    if not cfg["filters"].get("intraday_monitor", True):
        return []
    opened = [t for t in led["trades"] if t.get("status") == "open"]
    if not opened:
        return []
    deadline = time.time() + max(0.0, float(minutes)) * 60
    events = []
    while time.time() < deadline:
        try:
            tickers = fetch_tickers(cfg)
        except Exception as err:  # noqa: BLE001
            print(f"  [盯盘] 拉行情失败：{err}")
            time.sleep(60)
            continue
        px_map = {}
        for t in tickers:
            try:
                px_map[t["symbol"]] = float(t.get("lastPrice") or 0)
            except (TypeError, ValueError):
                pass
        for t in opened:
            if t.get("status") != "open":
                continue
            px = px_map.get(t["symbol"])
            if not px or not t.get("filled"):
                continue
            _is_long = t["dir"] == "做多"
            t["last_px"] = px
            # ① 先判止损/止盈（最坏假设优先）；分批止盈1 没走过就先补上，别把 20% 那份也按 tp2 记
            _p1 = min(float((t.get("tp_split") or [30])[0]), t.get("remaining", 0.0))
            _tp1_hit = (not _is_long and px <= t["tp1"]) or (_is_long and px >= t["tp1"])
            if (not _is_long and px >= t["stop"]) or (_is_long and px <= t["stop"]):
                _sim_close_leg(t, t.get("remaining", 0.0), t["stop"], "盘中止损（1 分钟级）")
                t["status"] = "closed_loss" if t["stop"] == t.get("stop0") else "closed_win"
            elif (not _is_long and px <= t["tp2"]) or (_is_long and px >= t["tp2"]):
                if not t.get("tp1_done") and _tp1_hit and _p1 > 0:
                    _sim_close_leg(t, _p1, t["tp1"], "盘中止盈1（1 分钟级）")
                    t["tp1_done"] = True
                _sim_close_leg(t, t.get("remaining", 0.0), t["tp2"], "盘中止盈2（1 分钟级）")
                t["status"] = "closed_win"
            # 2026-12-15 主人：删掉「盘中预测止盈」这个 1 分钟级出口。
            # 铁证 AAOIUSDT：22:55 开空，22:59 摸到 15m 支撑位就全平，4 分钟赚 0.31u（0.8%），
            # 而同一张单 TP1 定的是 -14.1%。目标写着跌 14%、实际操作跌 0.8% 就跑，
            # 等于把「按预测持有到目标」这条主线自己废掉。
            elif _tp1_hit and not t.get("tp1_done") and _p1 > 0:
                _sim_close_leg(t, _p1, t["tp1"], "盘中止盈1（1 分钟级）")
                t["tp1_done"] = True
                t["stop"] = t["tp1"] if cfg["filters"].get("trail_after_tp1", True) else t["entry"]
            elif (_tst := _time_stop_hit(t, px, cfg)):
                _th, _tr = _tst
                _sim_close_leg(t, t.get("remaining", 0.0), px,
                               f"时间止损（持 {_th:.0f}h 只走到 {_tr:+.2f}R）")
                t["status"] = "closed_win" if t.get("pnl", 0) >= 0 else "closed_loss"
                print(f"  [时间止损] {t['symbol']} 持 {_th:.0f}h 仅 {_tr:+.2f}R，撤")
            else:
                # ② 止损上移：到 be_at_r(1.5R) 保本、到 lock_at_r(3R) 锁 1R（预测方向没变才移）
                _r = abs(t["tp1"] - t["entry"]) / max(1e-12, abs(t["stop0"] - t["entry"])) if t.get("tp1") else 1.0
                _prof = (t["entry"] - px) if not _is_long else (px - t["entry"])
                if _prof > 0 and _r > 0:
                    _rr = _prof / max(1e-12, abs(t["stop0"] - t["entry"]))
                    _new = None
                    if _rr >= float(cfg["filters"].get("lock_at_r", 3.0)):
                        _new = t["tp1"]
                    elif _rr >= float(cfg["filters"].get("be_at_r", 1.5)):
                        _new = t["entry"]
                    if _new is not None:
                        _better = (not _is_long and _new < t["stop"]) or (_is_long and _new > t["stop"])
                        if _better:
                            print(f"  [盯盘] {t['symbol']} 止损上移 {fmt_price(t['stop'])} → {fmt_price(_new)}"
                                  f"（浮盈 {_rr:.1f}R）")
                            t["stop"] = _new
                            t["stop_moved_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
            if t.get("status") != "open":
                t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
                events.append(t)
                print(f"  [盯盘] {t['symbol']} 了结 {t.get('pnl', 0):+.2f}u（{t['status']}）")
        # 记账刷新
        if events:
            realized = sum(x.get("pnl", 0.0) for x in led["trades"])
            led["equity"] = round(led["start_equity"] + realized, 2)
            led["peak"] = max(led.get("peak", led["equity"]), led["equity"])
            if not dry_run:
                sim_save(led)
        if all(x.get("status") != "open" for x in opened):
            break
        time.sleep(60)
    return events


def _queue_prune(state: dict, hits: list, cfg: dict) -> dict:
    """清理排队池：TTL 过期、或本轮已不在候选里的，一律作废。

    2026-12-15 修：原来这段清理只写在 select_push 之后的正常路径上，而「0 达标」
    和「全在冷却期」两条分支在它之前就 return 了——结果 state.json 里能留着
    14 小时前的排队项（TSLA/SPCX），看着像还有单在等位，实际价格早就跑没了。
    """
    _q = state.get("queue") or {}
    _now = time.time()
    _ttl = float(cfg["filters"].get("queue_ttl_hours", 4)) * 3600
    _still = {h.get("symbol") for h in hits}
    _q = {k: v for k, v in _q.items()
          if _now - float(v.get("ts", 0)) < _ttl and k in _still}
    state["queue"] = _q
    return _q


def _monitor_tail(cfg: dict, dry_run: bool, led: dict | None = None) -> None:
    """轮末盯盘：有持仓才跑，1 分钟一次，最长 monitor_minutes 分钟。
    predict_only 模式：完全跳过（不读账本、不盯盘、不推消息）。"""
    if dry_run or bool(cfg.get("predict_only")):
        return
    _l = led if led is not None else sim_load()
    _ev = monitor_positions(cfg, _l, float(cfg["filters"].get("monitor_minutes", 8)))
    if _ev:
        _lines = [f"⏱️ **盘中跟踪（1 分钟级）**", ""]
        for t in _ev:
            _lines.append(f"{t['symbol']} {t['dir']} {t.get('pnl', 0):+.2f}u"
                          f"（{t.get('status')}）")
        push_text("\n".join(_lines), cfg)


def cli_forecast(cfg: dict, sym: str) -> int:
    """单独跑预测模型，用于验证/调参：不推送、不下单。"""
    if forecast_mod is None:
        print("forecast.py 未加载，无法预测。")
        return 1
    sym = sym.upper()
    if not sym.endswith("USDT"):
        sym += "USDT"
    tickers = fetch_tickers(cfg)
    px = 0.0
    row = None
    for t in tickers:
        if t.get("symbol") == sym:
            row = t
            try:
                px = float(t.get("lastPrice") or 0)
            except (TypeError, ValueError):
                px = 0.0
            break
    if not px:
        print(f"取不到 {sym} 的现价（可能不在 Gate/OKX 永续里）。")
        return 1
    hit = {"symbol": sym, "price": px, "vol_ratio": 1.0, "vol_ratio_5m": 1.0,
           "chg24": float(row.get("change24h") or 0) if row else 0.0}
    try:
        assess_oi(hit, cfg)
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 合约持仓取不到：{err}")
    fc = forecast_mod.build(cfg, hit, fetch_klines, verbose=True)
    if not fc.get("ok"):
        print(f"预测失败：{fc.get('why')}")
        return 1
    print(f"\n{sym} 现价 {fmt_price(px)}")
    print(f"🔮 预测：{forecast_mod.horizon_line(fc)}")
    _l2 = forecast_mod.horizon_line(fc, keys=("3M", "6M", "1Y"))
    if _l2:
        print(f"　　　　{_l2}")
    print(f"📐 关键位：{forecast_mod.level_line(fc, px)}")
    print(f"⏱️ 交易周期：{fc.get('best_tf')} ｜ {fc.get('best_tf_why')}")
    _sup = fc.get("support")
    _tp = abs(px - float(_sup)) if _sup else 0
    print(f"⏳ 到支撑 {fmt_price(_sup)} 预计：{forecast_mod.eta_text(_tp / px * 100 if px else 0, fc)}")
    print(f"反抽概率：{fc.get('bounce_prob')}%")
    print(f"优势位：{forecast_mod.adv_line(fc.get('adv') or {})}")
    return 0


def _audit(event: str, t: dict, px: float = 0.0, pct: float = 0.0, extra: str = "") -> None:
    """审计日志：每个「动钱」的动作落一行 JSONL，只追加不改写。

    主人 2026-12-13 要求的权限第 5 条。真实盘接上之后，这份日志是唯一能对账的东西：
    什么时候、哪个币、什么方向、多少量、什么价、什么杠杆、为什么、当时权益多少。
    写失败只 warn 不抛，绝不能让记账失败拖死整轮监控。
    """
    if _DRY:
        return
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        row = {
            "ts": datetime.now(TZ_CN).isoformat(timespec="seconds"),
            "event": event,
            "mode": "sim",
            "trade_id": t.get("id"),
            "symbol": t.get("symbol"),
            "dir": t.get("dir"),
            "lev": t.get("lev"),
            "margin": t.get("margin"),
            "size": t.get("size"),
            "px": px,
            "pct": pct,
            "stop": t.get("stop"),
            "tp1": t.get("tp1"),
            "remaining": t.get("remaining"),
            "why": extra,
        }
        with open(AUDIT_PATH, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    except OSError as err:  # noqa: BLE001
        print(f"  [warn] 审计日志写入失败：{err}")


def _halted() -> bool:
    """权限第 6 条 Kill switch：data/TRADING_HALT 存在 → 不开新仓，但照样盯盘/复盘/推消息。"""
    return os.path.exists(HALT_PATH)


def _notice_take() -> list[str]:
    """取走待播报的手动操作（读一次就删，保证只播一次），并让本轮强制推一条。"""
    global _NOTICE_ROUND
    try:
        with open(NOTICE_PATH, "r", encoding="utf-8") as fh:
            rows = json.load(fh)
        # 不删文件、清成空数组：删掉的话 Actions 回写的 `git add` 会因为路径不存在
        # 直接跳过，repo 里留着旧内容 → 下一轮又播一遍。
        # 空跑只读不清：否则本地跑一次 --dry-run 就把待播报吞了，群里永远收不到。
        if not _DRY:
            with open(NOTICE_PATH, "w", encoding="utf-8") as fh:
                fh.write("[]")
    except (OSError, ValueError, json.JSONDecodeError):
        return []
    if not isinstance(rows, list):
        return []
    out = [str(r.get("text") or "") for r in rows if isinstance(r, dict) and r.get("text")]
    _NOTICE_ROUND = out
    return out


def _manual_close(cfg: dict, syms: str, dry_run: bool = False) -> int:
    """按市价平掉指定币的未平仓模拟单（主人手动指令，例如「最小亏损时立马砍」）。

    口径：平掉剩余全部仓位，状态记 closed_manual（复盘/统计算它，归因写成主人指令，
    不再让自动归因去猜），然后按和 sim_round 完全一样的方式重算权益/峰值/统计，落盘推群。
    """
    led = sim_load()
    want = [s.strip().upper() for s in (syms or "").split(",") if s.strip()]
    if not want:
        print("没给币种，例：python main.py --close MONUSDT")
        return 2
    try:
        tickers = fetch_tickers(cfg)
    except Exception as err:  # noqa: BLE001
        print(f"[平仓] 拉行情失败，取不到现价：{err}")
        return 2
    px_map: dict[str, float] = {}
    for tk in tickers or []:
        _s = str(tk.get("symbol") or "").upper()
        try:
            px_map[_s] = float(tk.get("lastPrice") or 0.0)
        except (TypeError, ValueError):
            pass
    lines: list[str] = []
    closed_n = 0
    for w in want:
        t = None
        for cand in led.get("trades") or []:
            if cand.get("status") != "open":
                continue
            _s = str(cand.get("symbol") or "").upper()
            _b = str(cand.get("base") or "").upper()
            if _s == w or _s == w + "USDT" or _b == w:
                t = cand
                break
        if not t:
            print(f"[平仓] {w} 没有未平仓的模拟单")
            lines.append(f"⚪ {w}：账本里没有未平仓单")
            continue
        px = px_map.get(str(t.get("symbol") or "").upper()) or float(t.get("last_px") or 0.0)
        if px <= 0:
            print(f"[平仓] {t.get('symbol')} 取不到现价，跳过（不平在瞎价上）")
            lines.append(f"⚠️ {t.get('symbol')}：取不到现价，未平")
            continue
        _rem = float(t.get("remaining", 0.0))
        pnl = _sim_close_leg(t, _rem, px, "手动平仓（主人指令：最小亏损立即砍）")
        t["status"] = "closed_manual"
        t["closed_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
        t["last_px"] = px
        t["exit_px"] = px
        t["attr_line"] = (
            f"归因：主人指令平仓，不等止损（平在 {fmt_price(px)}，浮亏转实亏 {pnl:+.2f}u；"
            f"止损位 {fmt_price(float(t.get('stop') or 0))} 未触发）")
        t["attr_done"] = True
        _audit("close_manual", t, px, _rem, "主人指令：最小亏损立即砍")
        closed_n += 1
        _mg = float(t.get("margin") or 0.0)
        _loss_pct = (pnl / _mg * 100.0) if _mg else 0.0
        print(f"[平仓] {t.get('symbol')} {t.get('dir')} {t.get('lev')}x 平在 {fmt_price(px)} "
              f"→ {pnl:+.2f}u（下单金额的 {_loss_pct:+.1f}%）")
        lines.append(f"{'✅' if pnl >= 0 else '🔴'} **{t.get('base')}** {t.get('dir')} {t.get('lev')}x "
                     f"已手动平仓 ｜ 平仓价 {fmt_price(px)} ｜ **{pnl:+.2f}u**"
                     f"（下单金额的 {_loss_pct:+.1f}%）")
    if not closed_n:
        return 1
    realized = sum(float(x.get("pnl") or 0.0) for x in led.get("trades") or [])
    led["equity"] = round(float(led.get("start_equity", SIM_START)) + realized, 2)
    led["peak"] = round(max(float(led.get("peak") or 0.0), led["equity"]), 2)
    st = {"n": 0, "win": 0, "loss": 0, "be": 0, "pnl": 0.0}
    for x in led.get("trades") or []:
        if not str(x.get("status") or "").startswith("closed"):
            continue
        st["n"] += 1
        _p = float(x.get("pnl") or 0.0)
        st["pnl"] = round(st["pnl"] + _p, 2)
        st["win" if _p > 0 else ("loss" if _p < 0 else "be")] += 1
    led["stats"] = st
    if dry_run:
        print("[dry-run] 不写账本、不推送")
        return 0
    sim_save(led)
    _start = float(led.get("start_equity", SIM_START))
    _ret = (led["equity"] / _start - 1) * 100.0 if _start else 0.0
    txt = ("✂️ **手动平仓**\n━━━━━━━━━━━━━━━━━━\n" + "\n".join(lines) +
           f"\n━━━━━━━━━━━━━━━━━━\n总资金 **{led['equity']:.2f}u**（{_ret:+.1f}%）"
           f"　｜　累计 **{st['n']}** 单：胜 {st['win']} / 负 {st['loss']} / 平 {st['be']}")
    try:
        push_text(txt, cfg)
    except Exception as err:  # noqa: BLE001
        # 本地/无凭证环境推不出去：存成待播报，下一轮 Actions 会强制推一条
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(NOTICE_PATH, "w", encoding="utf-8") as fh:
                json.dump([{"ts": datetime.now(TZ_CN).isoformat(timespec="seconds"),
                            "text": txt}], fh, ensure_ascii=False)
            print(f"[平仓] 群推送失败（{err}），已存 data/manual_notice.json，下一轮 Actions 播报")
        except OSError as err2:  # noqa: BLE001
            print(f"[平仓] 群推送失败（{err}），待播报也写不进去（{err2}）")
    print(txt)
    return 0


def _time_stop_hit(t: dict, px: float, cfg: dict) -> tuple[float, float] | None:
    """时间止损：持有够久还没走出方向，就撤（CHIP 从没摸到 tp1，裸持到期亏 59.41u 的教训）。

    触发条件：持有 >= time_stop_hours（默认 24h）且浮盈 < time_stop_min_r（默认 0.3R）。
    趋势单 6 小时就能走出 1R 以上（STRN 做多 6h +108u），24h 还趴着说明入场时点不对，
    继续拿着只是把仓位和额度白白占住，还会磨到 TTL 变成「到期平仓」的裸亏。
    """
    f = cfg["filters"]
    # 2026-12-15：时间止损跟着交易周期走（4h 单 24h、1d 单 72h、1w 单 168h、1M 单 720h），
    # 否则 4h 单和 1M 单共用同一个 12h 上限，长周期单还没走出来就被时间砍掉。
    hours = float(t.get("max_hold_h") or f.get("time_stop_hours", 24) or 0)
    min_r = float(f.get("time_stop_min_r", 0.3) or 0)
    if hours <= 0:
        return None
    _ts = t.get("filled_at") or t.get("opened_at")
    # 2026-12-16 修 bug：filled_at 存的是毫秒时间戳（如 1797316034818），旧代码 str() 之后
    # 丢给 fromisoformat 直接抛 ValueError，被 except 吞成 return None → 时间止损从来没生效过。
    # 证据：WET 12-15 14:27 开仓，到 12-16 07:21 已 17 小时（上限 12h、浮盈只有 0.1R）仍是 open。
    try:
        if isinstance(_ts, (int, float)) or (isinstance(_ts, str) and _ts.isdigit()):
            _n = float(_ts)
            t0 = _n / 1000.0 if _n > 1e11 else _n
        else:
            t0 = datetime.fromisoformat(str(_ts)).timestamp()
    except (TypeError, ValueError):
        return None
    held = (time.time() - t0) / 3600.0
    if held < hours:
        return None
    entry = float(t.get("entry") or 0.0)
    stop0 = float(t.get("stop0") or t.get("stop") or 0.0)
    if entry <= 0 or stop0 <= 0 or abs(stop0 - entry) <= 0:
        return None
    prog = (px - entry) if t.get("dir") == "做多" else (entry - px)
    r_mult = prog / abs(stop0 - entry)
    if r_mult >= min_r:
        return None
    return held, r_mult


_BLOCK_KEYS = [
    ("妖币筛选", "妖币前置淘汰"), ("股票筛选", "股票前置淘汰"),
    ("不到", "胜率不达标"), ("费率", "费率拥挤"), ("没放量", "消息无放量"),
    ("插针", "插针影线"), ("上影", "插针影线"), ("下影", "插针影线"),
    ("均线", "均线位置"), ("20MA", "均线位置"), ("未平仓", "同币已持仓"),
    ("冷却", "冷却期"), ("挂单", "挂单池排队"), ("排队", "排队"),
    ("共振", "共振拦截"),
    ("BTC", "大盘急跌"), ("冲突", "长短周期冲突"), ("诱多", "诱多风险"),
    ("诱空", "诱空风险"), ("派发", "庄家派发"),
]


def _block_key(block: str) -> str:
    b = str(block or "")
    # 「观望」类要先看决定性的否决理由：这类 block 是「观望：<完整计划文本>」，
    # 计划文本里几乎都有「挂单 …/15m 20MA」，不先判就全被归到「挂单池排队」，
    # 复盘时看不出到底是长短期冲突、庄家派发还是右侧没成立在拦单。
    if b.startswith("观望"):
        for kw, key in (("冲突", "长短周期冲突"), ("派发", "庄家派发"),
                        ("盈亏比", "盈亏比不足"), ("右侧没成立", "右侧没成立"),
                        ("等回踩", "不追高"), ("不追高", "不追高"),
                        ("不追杀", "不追高"), ("均线", "均线位置"),
                        ("20MA", "均线位置")):
            if kw in b:
                return key
    for kw, key in _BLOCK_KEYS:
        if kw in b:
            return key
    return (b.split("：")[0][:12] or "其他")


def _block_log_from_stats(cands: list) -> None:
    """把「被拦下的候选」落盘：以前空跑轮只留 analysed=8/cands=[]，看不到为什么。"""
    if _DRY:
        return
    rows = [c for c in (cands or []) if isinstance(c, dict) and c.get("block")]
    if not rows:
        return
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        seen = set()
        if os.path.exists(BLOCK_LOG_PATH):
            with open(BLOCK_LOG_PATH, encoding="utf-8") as fh:
                for ln in fh:
                    try:
                        seen.add(json.loads(ln).get("k"))
                    except Exception:  # noqa: BLE001
                        continue
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        add = []
        for c in rows:
            k = f"{c.get('sym')}|{ts[:13]}"
            if k in seen:
                continue
            seen.add(k)
            add.append({"k": k, "ts": ts, "sym": c.get("sym"), "dir": c.get("dir"),
                        "dir_raw": c.get("dir_raw"), "fc": c.get("fc"), "wr": c.get("wr"),
                        "block": str(c.get("block") or "")[:80]})
        if add:
            with open(BLOCK_LOG_PATH, "a", encoding="utf-8") as fh:
                for r in add:
                    fh.write(json.dumps(r, ensure_ascii=False) + "\n")
            print(f"  [拦截] 记录 {len(add)} 条被拦候选 → blocks.jsonl")
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 写拦截日志失败：{err}")


def _fc_log(hit: dict, fc: dict) -> None:
    """把一份预测的 10 个周期全部记账（同一 币+周期 只留一条未结算的，避免重复样本）。"""
    sym = hit.get("symbol")
    try:
        px = float(fc.get("price") or hit.get("price") or 0.0)
    except (TypeError, ValueError):
        px = 0.0
    if not sym or px <= 0:
        return
    try:
        with open(FC_PENDING_PATH, encoding="utf-8") as fh:
            pend = json.load(fh)
        if not isinstance(pend, dict):
            pend = {}
    except Exception:  # noqa: BLE001
        pend = {}
    now = datetime.now(timezone.utc)
    now_s = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    for tf in FC_TFS:
        r = (fc.get("horizons") or {}).get(tf) or {}
        if r.get("dir") not in ("看多", "看空", "震荡"):
            continue
        k = f"{sym}|{tf}"
        old = pend.get(k) or {}
        if old and str(old.get("due") or "") > now_s:
            continue
        full = float(FC_HORIZON_D.get(tf, 1.0))
        due_d = min(full, FC_MAX_WAIT_D)
        pend[k] = {
            "sym": sym, "tf": tf, "dir": r.get("dir"), "conf": r.get("conf"),
            "px": px, "ts": now_s,
            "due": (now + timedelta(days=due_d)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "cap": bool(due_d < full - 1e-9),
            "factors": r.get("factors") or {},
        }
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(FC_PENDING_PATH, "w", encoding="utf-8") as fh:
            json.dump(pend, fh, ensure_ascii=False, indent=1)
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 写预测账本失败：{err}")


SHADOW_PATH = os.path.join(DATA_DIR, "shadow_pending.json")
SHADOW_STATS_PATH = os.path.join(DATA_DIR, "shadow_stats.json")
SHADOW_KEEP = 3000              # 影子账本最多留多少条（超了按时间裁最老的）
_SHADOW_BARS: dict = {}         # 本轮 15m K 线缓存（一个进程只跑一轮，不必过期）


def _shadow_on(cfg: dict) -> bool:
    return bool(factor_lib) and bool((cfg.get("filters") or {}).get("shadow_factors_enabled", True))


def _shadow_log(hit: dict, cfg: dict) -> None:
    """影子模式（2026-12-14 主人确认）：因子信号照实记账，但绝不参与胜率/预测/下单。

    为什么单独记一遍：因子回测是「拿历史 K 线重放」，实盘是「当下这根 K 线」——
    两者差着实时性、数据源、滑点。先攒几周实时样本，命中率站得住，再谈给权重。
    """
    if not _shadow_on(cfg):
        return
    sym = hit.get("symbol")
    try:
        px = float(hit.get("price") or 0.0)
    except (TypeError, ValueError):
        px = 0.0
    if not sym or px <= 0:
        return
    bars = _SHADOW_BARS.get(sym)
    if bars is None:
        try:
            bars = fetch_klines(cfg, sym, "15m", 220)
        except Exception:  # noqa: BLE001
            bars = []
        _SHADOW_BARS[sym] = bars
    if len(bars) < 80:
        return
    # 用「最后一根已收线」的 15m，不用还在走的那根：未收线的量只有半截，vol_z 永远不达标，
    # 影子信号会系统性偏少（回测也是按收盘价判的，口径必须一致）。
    i = len(bars) - 2
    try:
        sig_ms = int(float(bars[i][0]))
        px = float(bars[i][4])
    except (TypeError, ValueError, IndexError):
        return
    now = datetime.now(timezone.utc)
    now_s = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        with open(SHADOW_PATH, encoding="utf-8") as fh:
            pend = json.load(fh)
        if not isinstance(pend, dict):
            pend = {}
    except Exception:  # noqa: BLE001
        pend = {}
    added = 0
    for fx in factor_lib.all_factors():
        if str(fx.get("tf") or "15m") != "15m":
            continue
        try:
            sc = factor_lib.score_at(fx, bars, i)
        except Exception:  # noqa: BLE001
            continue
        if sc == 0:
            continue
        name = str(fx.get("name") or "")
        if not name:
            continue
        # 同一 币+因子+小时 只留一条：同一根 15m 被反复扫到不该算成多个样本
        key = f"{sym}|{name}|{sig_ms}"
        if key in pend and (pend.get(key) or {}).get("ret") is None:
            continue
        h = int(fx.get("horizon") or 8)
        pend[key] = {
            "sym": sym, "f": name, "dir": "多" if sc > 0 else "空",
            "score": round(float(sc), 2), "px": px, "ts": now_s, "h": h,
            # 到期 = 信号那根收线 + h 根 15m（回测口径：close[i] → close[i+h]）
            "due": datetime.fromtimestamp((sig_ms + (h + 1) * 900000) / 1000.0,
                                          tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "ret": None,
        }
        added += 1
    if not added:
        return
    if len(pend) > SHADOW_KEEP:
        _old = sorted(pend, key=lambda x: str((pend.get(x) or {}).get("ts") or ""))
        for k in _old[:len(pend) - SHADOW_KEEP]:
            pend.pop(k, None)
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(SHADOW_PATH, "w", encoding="utf-8") as fh:
            json.dump(pend, fh, ensure_ascii=False, indent=1)
        print(f"  [影子因子] {sym} 记 {added} 条（只记录，不参与下单）")
    except Exception as err:  # noqa: BLE001
        print(f"  [warn] 写影子因子账本失败：{err}")


def _shadow_audit(cfg: dict, dry_run: bool = False, maxn: int | None = None) -> dict:
    """结算到期影子样本：用真实 15m K 线判因子方向对错，累计每个因子的命中率与平均收益。"""
    if not _shadow_on(cfg):
        return {}
    try:
        with open(SHADOW_PATH, encoding="utf-8") as fh:
            pend = json.load(fh)
        if not isinstance(pend, dict):
            pend = {}
    except Exception:  # noqa: BLE001
        return {}
    try:
        with open(SHADOW_STATS_PATH, encoding="utf-8") as fh:
            st = json.load(fh)
        if not isinstance(st, dict):
            st = {}
    except Exception:  # noqa: BLE001
        st = {}
    by_f = st.setdefault("by_factor", {})
    st.setdefault("all", {"n": 0, "ret_sum": 0.0})
    now_s = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    limit = int(maxn if maxn is not None else (cfg["filters"].get("fc_audit_max", 8) or 8))
    done = 0
    for key in sorted([k for k, v in pend.items() if (v or {}).get("ret") is None],
                      key=lambda x: str((pend.get(x) or {}).get("due") or "")):
        if done >= limit:
            break
        e = pend.get(key) or {}
        due = str(e.get("due") or "")
        if not due or due > now_s:
            continue
        sym = e.get("sym")
        try:
            px = float(e.get("px") or 0.0)
        except (TypeError, ValueError):
            px = 0.0
        if not sym or px <= 0:
            e["ret"] = 0.0
            continue
        try:
            due_ms = int(datetime.strptime(due, "%Y-%m-%dT%H:%M:%SZ")
                         .replace(tzinfo=timezone.utc).timestamp() * 1000)
        except ValueError:
            e["ret"] = 0.0
            continue
        bars = _SHADOW_BARS.get(sym)
        if bars is None:
            try:
                bars = fetch_klines(cfg, sym, "15m", 220)
            except Exception:  # noqa: BLE001
                bars = []
            _SHADOW_BARS[sym] = bars
        if len(bars) < 20:
            continue
        c1 = 0.0
        for b in bars:
            try:
                if int(float(b[0])) >= due_ms:
                    c1 = float(b[4])
                    break
            except (TypeError, ValueError, IndexError):
                continue
        if c1 <= 0:
            continue                      # 还没走到到期那根，下一轮再算
        ret = (c1 / px - 1.0) * 100.0
        want_long = (e.get("dir") != "空")
        hit = (ret > 0.2) if want_long else (ret < -0.2)
        e["ret"] = round(ret, 3)
        e["hit"] = bool(hit)
        e["px_due"] = c1
        al = st["all"]
        al["n"] = int(al.get("n") or 0) + 1
        al["ret_sum"] = round(float(al.get("ret_sum") or 0.0) + ret, 4)
        d = by_f.setdefault(str(e.get("f") or "?"),
                            {"n": 0, "hits": 0, "ret_sum": 0.0, "long_n": 0, "short_n": 0})
        d["n"] = int(d.get("n") or 0) + 1
        d["hits"] = int(d.get("hits") or 0) + (1 if hit else 0)
        d["ret_sum"] = round(float(d.get("ret_sum") or 0.0) + ret, 4)
        if want_long:
            d["long_n"] = int(d.get("long_n") or 0) + 1
        else:
            d["short_n"] = int(d.get("short_n") or 0) + 1
        done += 1
    if not dry_run:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(SHADOW_PATH, "w", encoding="utf-8") as fh:
                json.dump(pend, fh, ensure_ascii=False, indent=1)
            with open(SHADOW_STATS_PATH, "w", encoding="utf-8") as fh:
                json.dump(st, fh, ensure_ascii=False, indent=1)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 写影子因子统计失败：{err}")
    if done:
        print(f"  [影子因子] 结算 {done} 条")
    return st


def _shadow_lines(min_n: int = 10) -> list[str]:
    """影子因子成绩单：只用来判断「够不够格给权重」，不影响任何下单逻辑。"""
    if not os.path.exists(SHADOW_STATS_PATH):
        return []
    try:
        with open(SHADOW_STATS_PATH, encoding="utf-8") as fh:
            st = json.load(fh)
        by_f = (st or {}).get("by_factor") or {}
        al = (st or {}).get("all") or {}
    except Exception:  # noqa: BLE001
        return []
    rows = [(k, v) for k, v in by_f.items() if int((v or {}).get("n") or 0) > 0]
    if not rows:
        return []
    rows.sort(key=lambda kv: -int(kv[1].get("n") or 0))
    al_n = int(al.get("n") or 0)
    base = (float(al.get("ret_sum") or 0.0) / al_n) if al_n else 0.0
    parts = []
    for name, v in rows[:5]:
        n = int(v.get("n") or 0)
        acc = float(v.get("hits") or 0) / n * 100.0 if n else 0.0
        avg = float(v.get("ret_sum") or 0.0) / n if n else 0.0
        flag = "" if n >= min_n else "·样本少"
        parts.append(f"{name} {acc:.0f}%(n={n}{flag}) 均收{avg:+.2f}% 超额{avg - base:+.2f}%")
    return ["🧪 影子因子（15m，只记录不参与下单）：" + "｜".join(parts)]


def _fc_ms(ts: str) -> int:
    try:
        return int(datetime.strptime(str(ts), "%Y-%m-%dT%H:%M:%SZ")
                   .replace(tzinfo=timezone.utc).timestamp() * 1000)
    except (TypeError, ValueError):
        return 0


def _fc_load_tuned() -> None:
    """把 data/fc_tuned.json 注入 forecast.py（删掉这个文件即回滚到原始权重）。"""
    global _FC_TUNED_LOADED
    _FC_TUNED_LOADED = True
    if forecast_mod is None:
        return
    try:
        with open(FC_TUNED_PATH, encoding="utf-8") as fh:
            t = json.load(fh)
    except Exception:  # noqa: BLE001
        return
    bt = (t or {}).get("by_tf") or {}
    if not bt:
        return
    forecast_mod.set_weight_overrides(bt)
    print("  [预测权重] 已加载 data/fc_tuned.json：" +
          "、".join(f"{k}({len(v)} 因子)" for k, v in bt.items()))


def _fc_tune(aud: dict, cfg: dict, dry_run: bool = False) -> None:
    """按因子边缘迭代权重：因子在事后上涨的样本里平均给正分 = 有效，加权重；反之减权重。"""
    f = cfg.get("filters") or {}
    min_n = int(f.get("fc_tune_min_n", 24) or 24)
    cool_h = float(f.get("fc_tune_cooldown_h", 72) or 0.0)
    if forecast_mod is None:
        return
    try:
        with open(FC_TUNED_PATH, encoding="utf-8") as fh:
            tuned = json.load(fh) or {}
    except Exception:  # noqa: BLE001
        tuned = {}
    last = str(tuned.get("ts") or "")
    if last and cool_h > 0:
        _lm = _fc_ms(last)
        if _lm and (time.time() * 1000 - _lm) < cool_h * 3600_000:
            return
    by_tf = aud.get("by_tf") or {}
    by_f = aud.get("by_factor") or {}
    out = {}
    for tf in FC_TFS:
        st = by_tf.get(tf) or {}
        n_tf = int(st.get("n") or 0)
        if n_tf < min_n:
            continue
        base = dict(forecast_mod.WEIGHTS.get(tf) or {})
        if not base:
            continue
        ft = by_f.get(tf) or {}
        new = {}
        for k, w0 in base.items():
            d = ft.get(k) or {}
            n = int(d.get("n") or 0)
            w1 = float(w0)
            if n >= 12:
                edge = float(d.get("s") or 0.0) / n      # 因子分 × 真实方向 的均值
                if w0 <= 0:
                    # 原本没权重（如短周期的宏观）但边缘确实为正 → 给一档，别让它永远上不了桌
                    if edge >= 3.0 and n >= 20:
                        w1 = min(8.0, edge)
                elif abs(edge) >= 2.0:
                    # edge 10 分 ≈ 权重 ±25%（封顶 ±30%），样本越多越敢动
                    adj = max(-0.30, min(0.30, edge / 40.0 * min(1.0, n / 40.0)))
                    w1 = w0 * (1.0 + adj)
            new[k] = max(0.0, min(60.0, round(w1, 2)))
        # 归一化回 100（权重口径不变，只改相对大小）
        s = sum(new.values())
        if s <= 0:
            continue
        new = {k: round(v * 100.0 / s, 2) for k, v in new.items()}
        if any(abs(new[k] - float(base[k])) > 0.5 for k in base):
            out[tf] = new
    if not out:
        return
    doc = {"ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
           "by_tf": out, "note": "由 fc_audit 的因子边缘自动生成，删掉本文件即回滚"}
    if not dry_run:
        try:
            with open(FC_TUNED_PATH, "w", encoding="utf-8") as fh:
                json.dump(doc, fh, ensure_ascii=False, indent=1)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 写预测权重失败：{err}")
    forecast_mod.set_weight_overrides(out)
    print("  [预测权重] 已迭代：" + "、".join(
        f"{tf}({', '.join(f'{k} {forecast_mod.WEIGHTS[tf][k]}→{v}' for k, v in w.items())})"
        for tf, w in out.items()))


def _fc_audit(cfg: dict, dry_run: bool = False, show: bool = True) -> dict:
    """到期回检：真实走了哪个方向，预测对了没有；累计每周期准确率与因子边缘。"""
    global _FC_TUNED_LOADED
    if not _FC_TUNED_LOADED:
        _fc_load_tuned()
    f = cfg.get("filters") or {}
    maxn = int(f.get("fc_audit_max", 8) or 8)
    try:
        with open(FC_PENDING_PATH, encoding="utf-8") as fh:
            pend = json.load(fh)
        if not isinstance(pend, dict):
            pend = {}
    except Exception:  # noqa: BLE001
        pend = {}
    try:
        with open(FC_AUDIT_PATH, encoding="utf-8") as fh:
            aud = json.load(fh)
        if not isinstance(aud, dict):
            aud = {}
    except Exception:  # noqa: BLE001
        aud = {}
    by_tf = aud.setdefault("by_tf", {})
    by_f = aud.setdefault("by_factor", {})
    now_s = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    done = 0
    for k in sorted(pend.keys(), key=lambda x: str((pend.get(x) or {}).get("due") or "")):
        if done >= maxn:
            break
        e = pend.get(k) or {}
        if str(e.get("due") or "") > now_s:
            continue
        sym, tf = e.get("sym"), e.get("tf")
        if not sym or tf not in FC_HORIZON_D:
            pend.pop(k, None)
            continue
        # 15m 必须用 15m K 线判：用 1h 收盘价等于提前看到未来 40 分钟，准确率会假高
        if tf == "15m":
            iv, lim = "15m", 500
        elif tf in ("1h", "4h", "1d"):
            iv, lim = "1h", 500
        else:
            iv, lim = "4h", 700
        try:
            bars = fetch_klines(cfg, sym, iv, lim)
        except Exception as err:  # noqa: BLE001
            print(f"  [预测回检] {sym} 取 K 线失败：{err}")
            continue
        if not bars:
            continue
        due_ms = _fc_ms(e.get("due"))
        px0 = float(e.get("px") or 0.0)
        px1 = None
        for b in bars:
            try:
                bts = int(b[0])
            except (TypeError, ValueError, IndexError):
                continue
            if bts <= due_ms:
                px1 = float(b[4])
            else:
                break
        if px1 is None or px0 <= 0:
            continue                     # 目标那根 K 线还没出来，下轮再算
        ret = (px1 / px0 - 1.0) * 100.0
        band = float(FC_DEADBAND.get(tf, 2.0))
        real = "涨" if ret > band else ("跌" if ret < -band else "平")
        pred = str(e.get("dir") or "")
        ok = (real == "涨") if pred == "看多" else ((real == "跌") if pred == "看空" else (real == "平"))
        s = by_tf.setdefault(tf, {"n": 0, "hit": 0, "miss": 0, "flat": 0, "ret_sum": 0.0})
        s["n"] = int(s.get("n") or 0) + 1
        s["hit" if ok else "miss"] = int(s.get("hit" if ok else "miss") or 0) + 1
        if real == "平":
            s["flat"] = int(s.get("flat") or 0) + 1
        s["ret_sum"] = round(float(s.get("ret_sum") or 0.0) + ret, 3)
        s["acc"] = round(int(s["hit"]) / max(1, int(s["n"])) * 100, 1)
        s["ts"] = now_s
        sign = 1 if real == "涨" else (-1 if real == "跌" else 0)
        if sign:
            ft = by_f.setdefault(tf, {})
            for fk, fv in (e.get("factors") or {}).items():
                try:
                    fv = float(fv)
                except (TypeError, ValueError):
                    continue
                if abs(fv) < 1e-9:
                    continue
                d = ft.setdefault(fk, {"n": 0, "s": 0.0})
                d["n"] = int(d.get("n") or 0) + 1
                d["s"] = round(float(d.get("s") or 0.0) + fv * sign, 2)
        aud.setdefault("recent", []).append(
            {"k": k, "dir": pred, "real": real, "ret": round(ret, 2), "ok": bool(ok), "ts": now_s})
        aud["recent"] = aud["recent"][-300:]
        pend.pop(k, None)
        done += 1
    aud["updated"] = now_s
    if done:
        print(f"  [预测回检] 结算 {done} 条到期预测")
    if done and not dry_run:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(FC_PENDING_PATH, "w", encoding="utf-8") as fh:
                json.dump(pend, fh, ensure_ascii=False, indent=1)
            with open(FC_AUDIT_PATH, "w", encoding="utf-8") as fh:
                json.dump(aud, fh, ensure_ascii=False, indent=1)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 写预测回检失败：{err}")
    if done:
        _fc_tune(aud, cfg, dry_run)
    if done and show:
        for _ln in _fc_quality_lines():
            print("  " + _ln.replace("━━━━━━━━━━━━━━━━━━", "").replace("**", ""))
    return aud


def _fc_quality_lines() -> list[str]:
    """复盘里那一行：每个周期的方向准确率（括号是样本数）。没有样本就不吹牛。"""
    try:
        with open(FC_AUDIT_PATH, encoding="utf-8") as fh:
            aud = json.load(fh) or {}
    except Exception:  # noqa: BLE001
        return []
    by_tf = aud.get("by_tf") or {}
    rows = []
    for tf in FC_TFS:
        st = by_tf.get(tf) or {}
        n = int(st.get("n") or 0)
        if n < 1:
            continue
        acc = float(st.get("acc") or 0.0)
        mark = "✅" if acc >= 90 else ("🟡" if acc >= 60 else "🔴")
        rows.append(f"{tf} {acc:.0f}%{mark}({n})")
    if not rows:
        return []
    return ["━━━━━━━━━━━━━━━━━━",
            "🎯 **预测方向准确率**（到期回检，括号=样本）　" + "　".join(rows)]


# ---------------------------------------------------------------------------
# 因子库命令（2026-12-14 主人：按马博涵团队的路子试）
#   因子 = 一条可读的公式说明 + 一个能算的打分器；中文描述自动翻公式，回测看有没有信息量。
# ---------------------------------------------------------------------------
FACTOR_REPORT_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reports")


def factor_cmd_list() -> int:
    if factor_lib is None:
        print("因子库没加载成功，看上面的 warn")
        return 1
    rows = factor_lib.all_factors()
    nb = len(factor_lib.BUILTIN)
    print(f"因子库共 {len(rows)} 个（内置 {nb} + 自定义 {len(rows) - nb}）")
    for r in rows:
        print(f"  {str(r.get('name')):<20}{str(r.get('tf')):<5}分 {float(r.get('score') or 0):+5.1f}  "
              f"{r.get('desc') or ''}")
        print(f"      公式：{r.get('formula')}")
    print('')
    print('加因子：python main.py --factor-add "15分钟 收盘站上20均线 且 量比大于1.5" --factor-score 2')
    return 0


def factor_cmd_add(args) -> int:
    if factor_lib is None:
        return 1
    text = (args.factor_add or "").strip()
    is_formula = bool(re.search(r"[<>]=?|\band\b|\bor\b", text))
    try:
        item = factor_lib.add_factor(
            desc=text if not is_formula else (args.factor_name or text),
            formula=text if is_formula else None,
            tf=args.factor_tf, score=args.factor_score,
            horizon=args.factor_horizon, name=args.factor_name)
    except Exception as err:  # noqa: BLE001
        print(f"加因子失败：{err}")
        return 1
    print(f"已加因子 {item['name']}（{item['tf']}，分 {float(item['score']):+}）")
    print(f"  说明：{item['desc']}")
    print(f"  公式：{item['formula']}")
    print(f"下一步：python main.py --factor-backtest {item['name']}")
    return 0


def _factor_symbols(cfg: dict, n: int = 8) -> list[str]:
    """回测标的：榜单两侧各取几个 + 主流币兜底，保证既有妖币也有常态行情。"""
    syms: list[str] = []
    try:
        rank = fetch_binance_rank(cfg)
        half = max(1, n // 2)
        for side in ("涨幅榜", "跌幅榜"):
            for r in (rank.get(side) or [])[:half]:
                sym = str(r.get("symbol") or "")
                if sym and sym not in syms:
                    syms.append(sym)
    except Exception as err:  # noqa: BLE001
        print(f"  [因子回测] 榜单取标的失败：{err}")
    for sym in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT", "XRPUSDT"):
        if sym not in syms:
            syms.append(sym)
    return syms[: n + 5]


def factor_cmd_backtest(cfg: dict, args) -> int:
    if factor_lib is None:
        return 1
    want = args.factor_backtest
    rows = factor_lib.all_factors()
    if want and want != "*":
        rows = [r for r in rows if r.get("name") == want]
        if not rows:
            print(f"没找到因子 {want}，先 --factor-list 看名字")
            return 1
    syms = _factor_symbols(cfg)
    print(f"回测标的 {len(syms)} 个：{', '.join(syms)}")
    cache: dict = {}
    out: list[dict] = []
    for fac in rows:
        tf = str(fac.get("tf") or "15m")
        agg = {"n": 0, "hits": 0, "long_n": 0, "long_hit": 0, "short_n": 0, "short_hit": 0,
               "sig": 0.0, "base": 0.0, "k": 0}
        for sym in syms:
            key = (sym, tf)
            if key not in cache:
                try:
                    cache[key] = fetch_klines(cfg, sym, tf, 500)
                except Exception as err:  # noqa: BLE001
                    print(f"  [因子回测] {sym} {tf} 取 K 线失败：{err}")
                    cache[key] = []
            bars = cache[key] or []
            r = factor_lib.backtest(fac, bars)
            if not r.get("ok"):
                continue
            agg["n"] += int(r["n"])
            agg["hits"] += int(r.get("hits") or 0)
            agg["long_n"] += int(r["long_n"])
            agg["long_hit"] += int(r.get("long_hit") or 0)
            agg["short_n"] += int(r["short_n"])
            agg["short_hit"] += int(r.get("short_hit") or 0)
            agg["sig"] += float(r["sig_ret"]) * int(r["n"])
            agg["base"] += float(r["base_ret"]) * int(r["n"])
            agg["k"] += 1
        if not agg["k"]:
            out.append({"ok": False, "name": fac.get("name"), "tf": tf, "why": "没有可用 K 线"})
            continue
        n = max(1, agg["n"])
        out.append({
            "ok": True, "name": fac.get("name"), "tf": tf, "n": agg["n"],
            "acc": round(agg["hits"] / n * 100, 1),
            "long_acc": round(agg["long_hit"] / max(1, agg["long_n"]) * 100, 1),
            "short_acc": round(agg["short_hit"] / max(1, agg["short_n"]) * 100, 1),
            "sig_ret": round(agg["sig"] / n, 3), "base_ret": round(agg["base"] / n, 3),
            "edge": round((agg["sig"] - agg["base"]) / n, 3),
            "horizon": fac.get("horizon"), "symbols": agg["k"],
        })
    print(factor_lib.fmt_table(out))
    # 落一份 Markdown，下一轮可以直接对比「这次改的因子是不是真的更好」
    try:
        os.makedirs(FACTOR_REPORT_PATH, exist_ok=True)
        lines = ["# 因子回测（%s）" % datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M"),
                 "", "标的：%s" % "、".join(syms), "",
                 "| 因子 | 周期 | 样本 | 命中率 | 多头 | 空头 | 信号均收% | 基线% | 超额% |",
                 "|---|---|---|---|---|---|---|---|---|"]
        for r in out:
            if not r.get("ok"):
                lines.append(f"| {r.get('name')} | {r.get('tf')} | - | - | - | - | - | - | - |")
                continue
            lines.append(f"| {r['name']} | {r['tf']} | {r['n']} | {r['acc']}% | {r['long_acc']}% | "
                         f"{r['short_acc']}% | {r['sig_ret']} | {r['base_ret']} | {r['edge']} |")
        lines += ["", "> 命中率=因子方向与之后 N 根真实涨跌一致的比例（含 0.2% 死区）；"
                      "超额=有信号时的平均前瞻收益 − 全部样本的平均前瞻收益。"]
        with open(os.path.join(FACTOR_REPORT_PATH, "factor_backtest.md"), "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
        print(f"\n报告已写：reports/factor_backtest.md")
    except Exception as err:  # noqa: BLE001
        print(f"  [因子回测] 写报告失败：{err}")
    return 0


def _block_audit(cfg: dict, dry_run: bool = False) -> None:
    """给「没做的单」也做归因：拦下之后 4 小时走了多少，用同一把尺子量拦截质量。

    只看做过的单，永远不知道「观望」这条规则是在保护还是在误杀。
    """
    if not os.path.exists(BLOCK_LOG_PATH):
        return
    try:
        with open(BLOCK_AUDIT_PATH, encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:  # noqa: BLE001
        d = {}
    done = set(d.get("done") or [])
    agg = d.get("by_reason") or {}
    # 失败计数：取不到 K 线的条目（下架币、接口持续报错）不能永远占着队首。
    # 同一个 key 连续失败 3 次就放弃回检——数据源拿不到就是拿不到，
    # 让它无限重试的结果是整个队列永久堵死（2026-12-16 就堵了 54 小时）。
    retry = d.get("retry") or {}
    now = time.time()
    todo = []
    with open(BLOCK_LOG_PATH, encoding="utf-8") as fh:
        for ln in fh:
            try:
                r = json.loads(ln)
            except Exception:  # noqa: BLE001
                continue
            if r.get("k") in done:
                continue
            try:
                t0 = datetime.strptime(r["ts"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
            except (KeyError, TypeError, ValueError):
                continue
            if now - t0 < 4 * 3600:
                continue
            todo.append((t0, r))
    if not todo:
        return
    todo.sort(key=lambda x: x[0])
    _n = 0
    _stale = 0
    for t0, r in todo[:60]:   # 单轮上限：积压 1500+ 条，24 条/轮要跑 16 小时才能追上
        # 积压超过 7 天的条目：1h K 线还取得到，但「拦下后 4 小时走了多少」已经没参考价值了
        # （当时的价位和现在差太远，结论不能用来调参数）。直接记为已回检，别堵在队首。
        if now - t0 > 7 * 86400:
            done.add(r.get("k"))
            _stale += 1
            continue
        sym = str(r.get("sym") or "")
        if not sym:
            continue
        # 2026-12-18 修：limit 必须覆盖 t0 到 t0+4h。
        # 原来固定 24 根（=24 小时），只要积压超过一天，队首那些条目就取不到 t0 那根
        # K 线 → p0=None → continue → 下一轮还是同样 8 条，后面的永远排不上。
        # 实测：done 停在 2026-12-16T04，之后 54 小时一条都没回检，by_reason 全是死数据。
        _need = int((now - t0) / 3600) + 8
        try:
            kl = fetch_klines(cfg, sym, "1h", min(max(_need, 24), 1000))
        except Exception:  # noqa: BLE001
            kl = []
        if not kl:
            _k = r.get("k")
            if _k:
                retry[_k] = int(retry.get(_k) or 0) + 1
                if retry[_k] >= 3:
                    done.add(_k)
                    retry.pop(_k, None)
                    _stale += 1
            continue
        p0 = p4 = None
        for b in kl:
            try:
                bts = float(b[0]) / 1000.0
            except (TypeError, ValueError, IndexError):
                continue
            if p0 is None:
                if bts >= t0:
                    p0 = float(b[4])
            elif bts >= t0 + 4 * 3600:
                p4 = float(b[4])
                break
        if not p0 or not p4:
            _k = r.get("k")
            if _k:
                retry[_k] = int(retry.get(_k) or 0) + 1
                if retry[_k] >= 3:
                    done.add(_k)
                    retry.pop(_k, None)
                    _stale += 1
            continue
        mv = (p4 / p0 - 1) * 100.0
        _d = str(r.get("dir") or "")
        # 被判观望的单子 st_dir 已经变成「观望」，但它原本是有方向的（做多/做空计划都算好了）。
        # 不拿 dir_raw 兜底，观望类拦截就永远 n_dir=0，永远证明不了「这条规则在误杀」。
        if _d not in ("做多", "做空"):
            _d = str(r.get("dir_raw") or "")
        if _d not in ("做多", "做空"):
            _d = {"看多": "做多", "看空": "做空", "多": "做多", "空": "做空"}.get(str(r.get("fc") or ""), "")
        edge = mv if _d == "做多" else (-mv if _d == "做空" else 0.0)
        key = _block_key(r.get("block") or "")
        a = agg.setdefault(key, {"n": 0, "sum_abs": 0.0, "sum_edge": 0.0, "n_dir": 0})
        a["n"] += 1
        a["sum_abs"] += abs(mv)
        if _d in ("做多", "做空"):
            a["n_dir"] += 1
            a["sum_edge"] += edge
        done.add(r.get("k"))
        _n += 1
    if not _n and not _stale:
        return
    d["by_reason"] = agg
    d["retry"] = {k: v for k, v in retry.items() if v} if retry else {}
    # done 只留最近 8000 条：积压清完后每轮新增几十条，4000 条会在几天内滚掉，
    # 滚掉的老 key 会被 blocks.jsonl 重新当成待回检，白白重算。8000 条 ≈ 半个月。
    d["done"] = list(done)[-8000:]
    d["updated_at"] = datetime.now(TZ_CN).isoformat(timespec="seconds")
    if not dry_run:
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(BLOCK_AUDIT_PATH, "w", encoding="utf-8") as fh:
                json.dump(d, fh, ensure_ascii=False, indent=1)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 写拦截质量失败：{err}")
    _msg = f"  [拦截质量] 回检 {_n} 条被拦候选（拦后 4h 走势）"
    if _stale:
        _msg += f"，跳过 {_stale} 条超 7 天的陈旧积压"
    print(_msg)


def _block_quality_lines(limit: int = 3) -> list[str]:
    """复盘里贴一行拦截质量：哪些「观望」理由其实在误杀。"""
    try:
        with open(BLOCK_AUDIT_PATH, encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:  # noqa: BLE001
        return []
    agg = d.get("by_reason") or {}
    rows = [(k, v) for k, v in agg.items() if isinstance(v, dict) and v.get("n")]
    if not rows:
        return []
    rows.sort(key=lambda x: -x[1]["n"])
    bits = []
    for k, v in rows[:limit]:
        n = v.get("n") or 0
        avg = (v.get("sum_abs") or 0.0) / n if n else 0.0
        bits.append(f"{k} {n} 次｜拦后 4h 平均振幅 {avg:.1f}%")
    return ["🧪 拦截质量（" + "；".join(bits) + "）"]


def main() -> int:
    parser = argparse.ArgumentParser(description="山寨币异动监控 → 飞书推送 v2")
    parser.add_argument("--dry-run", action="store_true", help="只打印，不推送、不写状态")
    parser.add_argument("--config", help="配置文件路径")
    parser.add_argument("--no-enrich", action="store_true", help="跳过合约体检/新闻/换手率")
    parser.add_argument("--test-push", action="store_true", help="发一张测试卡片验证通道，不拉行情")
    parser.add_argument("--debug-scores", action="store_true", help="打印每个候选的胜率明细（调权重用）")
    parser.add_argument("--forecast", metavar="SYM",
                        help="只跑预测模型：打印该币 10 个周期的方向/关键位/交易周期/反抽概率/优势位")
    parser.add_argument("--explain", metavar="SYM",
                        help="只跑一个币的全链路，逐道闸门打印判定与拦下原因（复盘定位「为什么观望」用）")
    parser.add_argument("--stats", type=int, nargs="?", const=24, default=None,
                        help="汇总最近 N 小时（默认 24）的运行记录：轮次/触发率/推送数/胜率分布")
    parser.add_argument("--check-news", action="store_true", help="自检消息源连通性（公告/快讯/情绪）")
    parser.add_argument("--probe-sources", action="store_true", help="逐个行情源探活（ticker + K线）")
    parser.add_argument("--add-to-extra", action="store_true", help="尝试把机器人拉进附加群")
    parser.add_argument("--list-chats", action="store_true", help="列出机器人所在的群及 chat_id")
    parser.add_argument("--macro-note", metavar="TEXT",
                        help="手动记一条宏观消息（按鹰鸽词典打分入库，如联储官员讲话）")
    parser.add_argument("--macro-src", default="手动", metavar="SRC",
                        help="配合 --macro-note 用的来源标签，决定权重："
                             "手动/FOMC=1.5、Tree News=1.2、调查=1.0（默认 手动）")
    parser.add_argument("--macro-show", action="store_true", help="打印当前鹰鸽姿态与证据")
    parser.add_argument("--macro-reset", action="store_true", help="清空宏观证据池（回到中性）")
    parser.add_argument("--live-check", action="store_true",
                        help="实盘自检（只读）：余额/能否下单/是否误开提币，未配 Key 时只提示")
    parser.add_argument("--forecast-audit", action="store_true",
                        help="回检到期预测并打印每个周期的方向准确率/因子边缘（预测参数迭代用）")
    parser.add_argument("--shadow-audit", action="store_true",
                        help="结算到期影子因子样本并打印各因子实时命中率（只记录，不影响下单）")
    parser.add_argument("--factor-list", action="store_true", help="列因子库（名称/周期/公式说明/分数）")
    parser.add_argument("--factor-add", metavar="描述或公式",
                        help="新增因子：给中文描述自动翻公式，或直接给公式（如 \"close > ema(20) and vol_z(20) > 1.5\"）")
    parser.add_argument("--factor-tf", default="15m", help="新因子在哪个周期上算（默认 15m）")
    parser.add_argument("--factor-score", type=float, default=1.0, help="条件成立给多少分，负数=看空")
    parser.add_argument("--factor-horizon", type=int, default=8, help="回测前瞻多少根 K 线（默认 8）")
    parser.add_argument("--factor-name", help="因子名（默认按描述自动生成）")
    parser.add_argument("--factor-backtest", nargs="?", const="*", metavar="NAME",
                        help="回测因子（省略名字=全部）：方向命中率/平均前瞻收益 vs 不做筛选的基线")
    parser.add_argument("--cancel", metavar="SYMBOL",
                        help="撤销挂单池里该币的未成交挂单（可逗号分隔多个）")
    parser.add_argument("--close", metavar="SYMBOL",
                        help="按市价手动平掉该币的未平仓模拟单（可逗号分隔多个），写归因并推群")
    args = parser.parse_args()
    global _DRY
    _DRY = bool(args.dry_run)

    if args.stats:
        return show_stats(args.stats)

    cfg = load_config(args.config)
    if args.no_enrich:
        cfg["enrich"]["coingecko_enabled"] = False
        cfg["enrich"]["goplus_enabled"] = False
        cfg["enrich"]["news_enabled"] = False

    if args.live_check:
        return live_check(cfg)

    if args.factor_list:
        return factor_cmd_list()

    if args.shadow_audit:
        _shadow_audit(cfg, dry_run=False, maxn=400)
        for _ln in (_shadow_lines() or ["（还没有到期影子样本：等 15m×horizon 到点再跑一次）"]):
            print(_ln.replace("**", ""))
        return 0

    if args.factor_add:
        return factor_cmd_add(args)

    if args.factor_backtest:
        return factor_cmd_backtest(cfg, args)

    if args.forecast_audit:
        _fc_audit(cfg, dry_run=False, show=False)
        _rows = [x for x in _fc_quality_lines() if not x.lstrip().startswith("━")]
        for _ln in (_rows or ["（还没有到期样本：先等 15m/1h 的预测到期回检）"]):
            print(_ln.replace("**", ""))
        return 0

    if args.cancel:
        return _cancel_orders(cfg, args.cancel, args.dry_run)
    if args.close:
        return _manual_close(cfg, args.close, args.dry_run)

    if args.macro_note:
        _added = _macro_scan([(args.macro_note, args.macro_src)])
        if not _added:
            print("这条消息没命中鹰鸽词典（或已记过），姿态不变")
        for e in _added:
            print(f"已记录：{e['tag']}{e['delta']:+.2f}「{e['text']}」 命中 {e['hits']}")
        _stance, _st = _macro_stance(cfg)
        print(f"鹰鸽姿态 {_stance:+.3f}（{_macro_label(_stance)}）｜证据 {len(_st.get('evidence') or [])} 条")
        if forecast_mod is not None:
            forecast_mod.set_macro_stance(_stance)
            _v, _n = forecast_mod._factor_macro()
            print(f"→ 宏观因子 {_v:+.0f} 分：{_n or '（无事件窗口）'}")
        return 0

    if args.macro_show:
        _stance, _st = _macro_stance(cfg, dry_run=True)
        print(f"鹰鸽姿态 {_stance:+.3f}（{_macro_label(_stance)}）｜证据 {len(_st.get('evidence') or [])} 条"
              f"｜更新于 {_st.get('updated_at') or '—'}")
        for ev in (_st.get("evidence") or [])[-12:]:
            print(f"  {ev.get('ts')} {ev.get('tag')}{ev.get('delta'):+.2f} [{ev.get('src')}] "
                  f"{(ev.get('text') or '')[:70]}")
        if forecast_mod is not None:
            forecast_mod.set_macro_stance(_stance)
            _v, _n = forecast_mod._factor_macro()
            print(f"→ 当前宏观因子 {_v:+.0f} 分：{_n or '（无事件窗口）'}")
        return 0

    if args.macro_reset:
        _macro_save({"updated_at": datetime.now(TZ_CN).isoformat(timespec="seconds"),
                     "stance": 0.0, "evidence": []})
        print("宏观证据池已清空，姿态回到中性 0.00")
        return 0


    if args.probe_sources:
        return probe_sources(cfg)

    if args.list_chats:
        return list_bot_chats(cfg)

    if args.add_to_extra:
        return add_bot_to_extra(cfg)

    if args.check_news:
        diag_sources(cfg)
        ann = fetch_binance_announcements(cfg)
        print(f"[公告] 抓到 {len(ann)} 条")
        for a in ann[:5]:
            print(f"  - [{a['catalog']}] {a['title']}")
        tree = fetch_tree_news(cfg)
        print(f"[快讯] 抓到 {len(tree)} 条")
        for t in tree[:3]:
            print(f"  - {t[:100]}")
        rss = fetch_rss_news(cfg)
        print(f"[RSS] 抓到 {len(rss)} 条（{len(cfg['enrich'].get('rss_feeds') or [])} 个源）")
        for title, src in rss[:5]:
            print(f"  - [{src}] {title[:90]}")
        for probe_sym in ("DOGEUSDT", "SOLUSDT", "ESPUSDT"):
            print(f"[持仓量] {probe_sym}: {fetch_open_interest(cfg, probe_sym)}")
        cp = fetch_cryptopanic(cfg, "CKB")
        if cp is None:
            print("[情绪] CryptoPanic: 未配置 CRYPTOPANIC_TOKEN 或请求失败")
        else:
            print(f"[情绪] CryptoPanic: 看涨 {cp['pos']} / 看跌 {cp['neg']}，新闻 {len(cp['titles'])} 条")
        return 0

    if args.forecast:
        cfg = load_config(args.config)
        return cli_forecast(cfg, args.forecast)

    if args.explain:
        return explain_symbol(args.explain, cfg)

    if args.test_push:
        now_str = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M")
        demo_long = {
            "symbol": "DEMOUSDT", "base": "DEMO", "price": 0.1234,
            "change_15m": 2.8, "change_5m": 1.4, "change_24h": 12.5,
            "quote_volume_24h": 3_200_000, "vol_ratio": 2.1, "vol_ratio_5m": 2.6, "vol_ratio_1h": 1.7,
            "turnover": 18.6, "types": ["底部放量", "右侧突破（1h）"], "traps": [],
            "hi_24h": 0.1350, "lo_24h": 0.1080, "hi_2h": 0.1260, "lo_2h": 0.1180,
            "breakout_1h": True, "breakdown_1h": False, "hi20_1h": 0.1300,
            "risk_level": "安全", "risk_detail": "demo · 未发现高危项", "risk_high": False,
            "news": "这是通道测试消息，不是真实信号", "news_level": "重大利好",
            "news_source": "币安公告·新币上线", "news_ok": True, "resonance": "",
            "oi_change": 4.2, "funding_rate": 0.0001, "top_lsr": 1.62, "top_lsr_size": 1.55,
            "taker_ratio": 1.48, "short_liq": 0, "long_liq": 0,
            "above_ma20_5m": True, "atr5m": 0.0032, "upper_shadow": 0.12, "lower_shadow": 0.08,
            "ma20_5m": 0.1215, "lo20_1h": 0.1080,
            "close_pos": 0.82, "range_pct": 2.6, "position_cap": 16000,
            "btc": {"ok": True, "chg_1h": 0.4, "chg_4h": 1.2, "above_ma20": True, "risk_off": False, "bias": "偏多"},
            "event_time": now_str, "score": 78,
        }
        main_long = dict(demo_long)
        main_long.update({
            "price": 0.3521,
            "winrate": 78,
            "winrate_detail": "量价 33/35（量能 2.10×20日均量 + 多头配合 + 5m量 3.2× + 换手 18%）；合约 24/25（OI +4.2% 增仓、大户多空比 1.62、主动买卖比 1.48、费率 0.010% 正常）；消息 20/20（重大利好共振）；位置 17/20（20 日位置 22%、24h 振幅 8%、24h 额 $18.0M）",
            "winrate_brief": "量价 33/35 · 合约 24/25 · 消息 20/20 · 位置 17/20",
            "plan": "总仓 30.0% 本金（胜率 91%→基准 30%）｜分 3 批：40%（本金 12.0%）@0.35295、35%（本金 10.5%）@0.35172、25%（本金 7.5%）@0.35048｜止损 1.4% → 满仓打止损亏 0.42% 本金｜滑点上限 $90.00K（24h 额×0.5%）｜杠杆 5x 逐仓",
            "st_dir": "做多",
            "st_plan": "挂单 0.1208–0.1231（关键支撑）｜止损 0.1152（-5.5%）｜支撑 0.1180（2h 低点）/ 阻力 0.1350｜等回踩挂单，不追现价｜放量站稳 0.135 才算右侧确认，可直接追；跌破 0.118 结构走坏，撤单｜挂单 60 分钟不成交就撤｜4h 突破 20 根高点（量 1.7×）、OI +4.2% 增仓上行、大户多空比 1.62 净多",
            "lt_dir": "看多", "lt_stage": "吸筹完成、右侧突破｜庄家行为加持",
            "plan_entry_low": 0.3485, "plan_entry_high": 0.3510, "plan_basis": "关键支撑距 0.31%",
            "plan_entry_now": 0.3521, "plan_entry_leg1_pct": 30, "plan_entry_leg2_pct": 70,
            "plan_entry_avg": 0.35133,
            "plan_stop": 0.2814, "plan_stop_pct": -20.0, "plan_stop_price_pct": 20.0,
            "plan_tp1": 0.4236, "plan_tp2": 0.4942,
            "plan_total_pct": 30.0, "plan_lev": 3, "max_lev": 10.0,
            "plan_loss_pct": 20.0, "plan_hold": "3D", "plan_tp_split": (20, 30, 50, "跌破 1h 10EMA 走"),
            "plan_equity_u": 1000.0, "plan_margin_u": 100.0, "plan_loss_u": 60.0, "plan_chase_pct": 0.2,
            "plan_tp1_u": 60.0, "plan_tp2_u": 120.0,
            "plan_tp1_pct": 20.0, "plan_tp2_pct": 40.0, "plan_days_est": 4.2,
            "plan_tp_cap_note": "（受日振幅限制）",
            "sm": {"dis": 25, "up": 68, "mood": "火热", "why": "控盘 93% / Vol-OI 26×、主动买占 62%"},
            "name": "Demo Token", "conflict": "",
            "stage": "起爆期", "stage_emoji": "🔥", "stage_why": "15m 量比 2.1×；Vol/OI 26.4",
            "yao_index": 88, "control_rate": 93.4, "vol_oi": 26.4,
            "control_txt": "大户持仓 38%；Vol/OI 26.4；OI/市值 21%",
            "narrative": ["Meme", "AI"], "narrative_heat": 95,
            "oi_tf": {"m15": {"oi": 1.8}, "h1": {"oi": 3.2}},
            "tf": {"m15": {"verdict": "放量拉升"}, "h1": {"verdict": "放量拉升"}, "d1": {"verdict": "放量拉升"}},
            "smart_short": "5m 放量拉升+2.1%｜15m 放量拉升+4.6%｜4h 放量拉升+7.2%｜1d 放量拉升+18.4%｜大户4h 账户1.62(+0.08)/持仓1.48(+0.11)｜阶段 主升加速（1d/4h 同向放量上行）",
            "logic": "4h 放量突破 20 根高点（量 1.7×），消息面利好（币安公告），OI +4.2%，庄家吸筹明显，短期顺势做多。",
        })

        demo_short = dict(demo_long)
        demo_short.update({
            "symbol": "DEMOUSDT", "base": "DEMO", "price": 0.3521,
            "change_15m": -3.4, "change_5m": -2.2, "change_24h": -6.5,
            "quote_volume_24h": 8_200_000, "vol_ratio_5m": 3.4, "vol_ratio_1h": 1.6,
            "types": ["右侧破位（1h）", "短线砸盘（5m放量）"],
            "breakout_1h": False, "breakdown_1h": True,
            "hi_2h": 0.3720, "lo_2h": 0.3501, "above_ma20_5m": False,
            "atr5m": 0.0038, "close_pos": 0.2, "position_cap": 41000,
            "news_level": "无", "news_source": "", "resonance": "",
            "oi_change": 6.2, "funding_rate": 0.00008, "top_lsr": 0.72, "top_lsr_size": 0.78,
            "taker_ratio": 0.55, "long_liq": 210000, "short_liq": 0,
            "btc": {"ok": True, "chg_1h": -0.4, "chg_4h": 1.2, "above_ma20": True, "risk_off": False, "bias": "震荡"},
            "winrate": 72,
            "winrate_detail": "量价 29/35（量能 1.19×20日均量 + 空头配合 + 5m量 3.4× + 换手 12%）；合约 25/25（OI +6.2% 增仓、大户多空比 0.72、主动买卖比 0.55、费率 0.008% 正常）；消息 6/20（无对应快讯）；位置 17/20（20 日位置 78%、24h 振幅 6%、24h 额 $8.2M）",
            "winrate_brief": "量价 29/35 · 合约 25/25 · 消息 6/20 · 位置 17/20",
            "plan": "总仓 12.0% 本金（胜率 78%→基准 15%×0.70 深夜薄盘×0.7... ）｜分 3 批：40%（本金 4.8%）@0.35405、35%（本金 4.2%）@0.35453、25%（本金 3.0%）@0.35500｜止损 1.2% → 满仓打止损亏 0.14% 本金｜滑点上限 $41.00K（24h 额×0.5%）｜杠杆 10x 逐仓",
            "st_dir": "做空",
            "st_plan": "挂单 0.3541–0.3550（关键阻力）｜止损 0.3588（+1.2%）｜阻力 0.3550（前低转阻力）/ 支撑 0.3501｜等反抽挂单，不追现价｜放量站上 0.355 就撤单（结构转强）；跌破 0.3501 才确认右侧｜挂单 60 分钟不成交就撤｜4h 破 20 根低点（量 1.6×）、5m 放量 3.4× 砸盘 -2.2%、OI +6.2% 增仓下行",
            "lt_dir": "看空", "lt_stage": "派发完成、右侧破位｜庄家行为转弱",
            "plan_entry_low": 0.3541, "plan_entry_high": 0.3550, "plan_basis": "关键阻力距 0.82%",
            "plan_entry_now": 0.3521, "plan_entry_leg1_pct": 30, "plan_entry_leg2_pct": 70,
            "plan_entry_avg": 0.3535,
            "plan_stop": 0.4077325, "plan_stop_pct": 15.0, "plan_stop_price_pct": 15.0,
            "plan_tp1": 0.300985, "plan_tp2": 0.24787,
            "plan_total_pct": 30.0, "plan_lev": 3, "max_lev": 10.0,
            "plan_loss_pct": 15.0, "plan_hold": "3D", "plan_tp_split": (20, 30, 50, "跌破 1h 10EMA 走"),
            "plan_equity_u": 1000.0, "plan_margin_u": 100.0, "plan_loss_u": 45.0, "plan_chase_pct": 0.2,
            "plan_tp1_u": 45.0, "plan_tp2_u": 90.0,
            "plan_tp1_pct": 15.0, "plan_tp2_pct": 30.0, "plan_days_est": 4.2,
            "plan_tp_cap_note": "（受日振幅限制）",
            "sm": {"dis": 78, "up": 22, "mood": "温和", "why": "1h 放量下杀（高位派发形态）、大户多空比 0.72 偏空"},
            "name": "Demo Token", "conflict": "",
            "stage": "派发期", "stage_emoji": "⚠️", "stage_why": "1h-OI -2.6% 下降；清算 $210.00K",
            "yao_index": 74, "control_rate": 91.2, "vol_oi": 22.8,
            "control_txt": "大户持仓 33%；Vol/OI 22.8；OI/市值 19%",
            "narrative": ["Meme"], "narrative_heat": 90,
            "oi_tf": {"m15": {"oi": 2.4}, "h1": {"oi": -2.6}},
            "tf": {"m15": {"verdict": "放量砸盘"}, "h1": {"verdict": "放量砸盘"}, "d1": {"verdict": "缩量反弹"}},
            "smart_short": "5m 放量砸盘-2.2%｜15m 放量砸盘-3.6%｜4h 放量砸盘-8.1%｜1d 缩量反弹+5.2%｜大户4h 账户0.72(-0.06)/持仓0.78(-0.09)｜阶段 高位派发（1d 已大涨，4h 放量下杀）",
            "logic": "5m 放量 3.4× 砸盘 -2.2%，OI +6.2%，庄家派发明显，短期顺势做空。",
        })

        # 演示用预测块（真实流程由 assess_forecast 写入，这里只是把卡片渲染跑通）
        def _demo_fc(bull: bool) -> dict:
            up, dn = ("看多", "看空") if bull else ("看空", "看多")
            rows = [("15m", "15分钟", 72), ("1h", "1小时", 68), ("4h", "4小时", 64),
                    ("1d", "1天", 70), ("3d", "3天", 66), ("1w", "1周", 61), ("1M", "1个月", 58),
                    ("3M", "3个月", 57), ("6M", "半年", 60), ("1Y", "1年", 63)]
            hs = {}
            for k, lbl, c in rows:
                hs[k] = {"dir": up if c >= 58 else "震荡", "conf": c, "label": lbl,
                         "sup": 0.3485 if bull else 0.3550, "res": 0.4236 if bull else 0.3010}
            return {
                "ok": True, "horizons": hs, "bounce_prob": 32 if bull else 46,
                "adv": {"ok": True,
                        "short": {"px": 0.4236, "dist": 20.3, "rr": 11.0},
                        "long": {"px": 0.3485, "dist": -1.0, "rr": 12.0}, "ttl_days": 14},
            }

        main_long["fc"] = _demo_fc(True)
        main_long["fc_tf"], main_long["fc_tf_why"] = "小时级", "日波动 6.2%，拿几小时到一天，过夜风险大"
        main_long["fc_eta_tp1"] = "约 4 小时"
        main_long["fc_key"], main_long["fc_dir"], main_long["fc_conf"] = "1h", "看多", 68
        demo_short["fc"] = _demo_fc(False)
        demo_short["fc_tf"], demo_short["fc_tf_why"] = "日内级", "日波动 4.1%，适合日内到 3 天"
        demo_short["fc_eta_tp1"] = "约 1 天"
        demo_short["fc_key"], demo_short["fc_dir"], demo_short["fc_conf"] = "4h", "看空", 64

        if args.dry_run:
            print(json.dumps(build_card_object([main_long], "通道测试·做多"), ensure_ascii=False, indent=1))
            print(json.dumps(build_card_object([demo_short], "通道测试·做空"), ensure_ascii=False, indent=1))
            print("dry-run：未实际发送。")
            return 0
        push_feishu([main_long], cfg, keyword_override="通道测试·做多")
        push_feishu([demo_short], cfg, keyword_override="通道测试·做空")
        print("测试卡片已发送（做多 + 做空各一张），请检查各目标群。")
        return 0

    # 宏观鹰鸽姿态先算：预测模型按它给宏观因子定方向，晚于拉行情就等于这轮白算
    _macro_round(cfg, args.dry_run)

    print(f"[{datetime.now(TZ_CN).strftime('%Y-%m-%d %H:%M:%S')}] 拉取行情…")
    tickers = fetch_tickers(cfg)
    # 行情接口偶发只回几十个交易对（2026-12-12 04:33–04:38 连续 11 轮 coarse=0、6 分钟自愈）：
    # 少于 50 个当作抓取失败，短重试一次，别把「接口抽风」记成「市场没机会」
    if len(tickers) < 50:
        print(f"  行情只拿到 {len(tickers)} 个交易对，疑似抓取失败，20 秒后重试一次…")
        time.sleep(20)
        tickers = fetch_tickers(cfg)
        print(f"  重试后 {len(tickers)} 个交易对")
    print(f"共 {len(tickers)} 个交易对，开始筛选…")

    # 模拟账本结算必须跑在任何「本轮没信号就 return」之前：
    # 2026-12-12 STRN 90 分空单 tp1（0.07001）在 06:15 触及，之后连续两轮粗筛 0 命中、
    # 直接 return 0，止盈1 一直没记账，该锁的 +5.9u 没落袋——结算放在筛选之后就是漏账的根因。
    global _RUNLOG_ON
    _RUNLOG_ON = True
    _block_audit(cfg, args.dry_run)
    if bool(cfg.get("predict_only")):
        _audit_predictions(cfg)
    # 先回检到期预测 + 迭代权重，再进本轮预测：这样新权重当轮就生效，不用等下一轮
    _fc_audit(cfg, args.dry_run)
    _shadow_audit(cfg, args.dry_run)
    rep, sim_events = sim_round(cfg, args.dry_run)
    # 每轮先按各币自己的亏损样本更新它的参数（连亏降仓/冷却、止损太紧放宽），
    # 再进筛选与下单——同一轮里用旧参数下单、下一轮才生效，等于晚 15 分钟。
    _sym_autotune(cfg, args.dry_run)

    market_map: dict[str, dict] = {}
    if cfg["enrich"]["coingecko_enabled"]:
        market_map = build_market_map(cfg)
        print(f"市值表加载 {len(market_map)} 个币种（用于换手率与合约定位）")

    hits = screen(tickers, cfg, market_map)
    print(f"命中 {len(hits)} 个：")
    for h in hits:
        print(
            f"  {h['symbol']:14s} 15m {h['change_15m']:+6.2f}%  24h {h['change_24h']:+7.2f}%"
            f"  量比 {h['vol_ratio']:.2f}  15m {h.get('vol_ratio_5m', 0):.1f}×  类型 {'/'.join(h['types'])}"
        )

    if not hits:
        print("粗筛无命中，本轮不推送；出场照常兜底。")
        # 空跑轮也要把出场做完：1 分钟盯盘 + 复盘补发，
        # 否则「空跑 → 直接 return」会让已到位的止盈拖到下一轮才记账
        _monitor_tail(cfg, args.dry_run)
        if rep and not args.dry_run:
            _st = load_state()
            if sim_report_due(sim_events, cfg, _st):
                push_text(rep, cfg)
                save_state(_st)
                print("已推送模拟交易复盘。")
        RUN_STATS.update({"skip": True})
        return 0

    btc = fetch_btc_context(cfg)
    if btc.get("ok"):
        print(f"大盘：BTC 1h {btc['chg_1h']:+.2f}% / 4h {btc['chg_4h']:+.2f}% → {btc['bias']}")
    else:
        print("大盘：BTC 数据缺失，不做大盘过滤")

    # 下单金额随权益浮动：predict_only 模式不读账本，跳过
    _eq_po = bool(cfg.get("predict_only"))
    if not _eq_po:
        try:
            _led_eq = float((sim_load() or {}).get("equity") or 0.0)
        except Exception:
            _led_eq = 0.0
        if _led_eq > 0:
            cfg["filters"]["_equity_now"] = _led_eq
            print(f"实时权益 {_led_eq:.2f}u → 单笔下单 {_led_eq * float(cfg['filters'].get('order_margin_pct', 10.0)) / 100.0:.1f}u")
    kept: list[dict] = []
    _rej: list[dict] = []          # 被妖币/股票前置筛选淘汰的，原因也要留痕
    _sr_quota = max(0, int(cfg["filters"].get("sr_max_per_round", 6)))
    _sr_used = 0
    for h in hits:
        h["btc"] = btc
        assess_security(h, cfg, market_map)
        assess_oi(h, cfg)
        # 妖币前置筛选器（最高优先级）：控盘率 / Vol-OI / 阶段，不过就不搜消息、不算胜率
        ok, why = yao_prefilter(h, cfg)
        # 股票代币走的是自己的闸门，日志标签分开，否则看日志会以为股票也在过妖币标准
        _lab = "股票筛选" if h.get("is_stock") else "妖币筛选"
        if not ok:
            print(f"  [{_lab}] 淘汰 {h['symbol']}：{why}")
            _rej.append({"symbol": h["symbol"], "st_dir": h.get("st_dir"),
                         "winrate": h.get("winrate"), "_block": f"{_lab}淘汰：{why}"})
            continue
        # 2026-12-17 限流：左侧通道一轮放行太多会把单轮耗时从 3 分钟拖到 22 分钟。
        # 超额的本轮直接跳过（不打回原通道——它本来过不了 Vol/OI/控盘，回退等于多跑一遍
        # 必然被淘汰的链路）。结构位不会因为跳过一轮就消失，下一轮还在。
        if h.get("_sr_setup"):
            if _sr_used >= _sr_quota:
                print(f"  [{_lab}] 跳过 {h['symbol']}：左侧通道本轮已放行 {_sr_used} 个"
                      f"（上限 {_sr_quota}），结构位留到下一轮")
                _rej.append({"symbol": h["symbol"], "st_dir": h.get("st_dir"),
                             "winrate": h.get("winrate"),
                             "_block": f"左侧通道本轮满额（{_sr_quota}）"})
                continue
            _sr_used += 1
        print(f"  [{_lab}] 通过 {h['symbol']}：{why}")
        # 多周期庄家行为放在前置筛选之后：它要额外拉 1d K 线，
        # 被前置筛掉的标的不该为它多花一次请求（和「不过这一层后面都不跑」一致）
        _smart_money(h, cfg)
        # 2026-12-17：左侧结构单不搜消息面。它赌的是「结构位不被破」，与叙事无关；
        # 而 assess_news 每个币要打多次搜索请求，左侧通道一轮能放行 16 个币，
        # 实测把一轮从 3 分钟拖到 19 分钟（cron 派发间隔 14.5 分钟，直接叠跑）。
        # assess_guru 对缺失维度会自动从分母剔除，不会因此算错。
        if not h.get("_sr_setup"):
            assess_news(h, cfg)
        assess_guru(h, cfg)
        # 拿到消息后再刷新一次叙事（base 名单 + 新闻关键词），妖指同步更新
        # 股票代币的叙事和动能分由 _stock_assess 定，不能被妖币口径覆盖
        if not h.get("is_stock"):
            tags, heat = _narrative(h, cfg)
            h["narrative"] = tags
            h["narrative_heat"] = heat
            h["yao_index"] = _yao_index(h, cfg)
        kept.append(h)
        print(f"  {h['symbol']}: 风控={h['risk_level']} | {h.get('news', '')[:40]}")
    hits = kept
    if _rej:
        RUN_STATS["_all"] = list(hits) + _rej

    # 优势位挂单池（主人第四条）：predict_only 模式彻底关停，不读挂单账本
    _po = bool(cfg.get("predict_only"))
    if not _po:
        _led_adv = sim_load()
        _adv_notes = pending_round(cfg, _led_adv, tickers, hits, args.dry_run)
        if _adv_notes and not args.dry_run:
            push_text("\n".join(["🎯 **优势位挂单池**（挂在极值位等成交，最多 5 单）", ""] + _adv_notes), cfg)
    if not hits:
        print("妖币前置筛选后无标的，本轮不推送。")
        _monitor_tail(cfg, args.dry_run)
        if rep and not args.dry_run:
            _st = load_state()
            if sim_report_due(sim_events, cfg, _st):
                push_text(rep, cfg)
                save_state(_st)
                print("已推送模拟交易复盘。")
        RUN_STATS.update({"skip": True})
        return 0

    # 全量候选留个引用：退出时再统一快照，这样每条都能带上「被哪条规则拦下」
    RUN_STATS["_all"] = list(hits) + _rej
    RUN_STATS["cands"] = [
        {"sym": h["symbol"], "dir": h.get("st_dir"), "dir_raw": h.get("st_dir_raw"),
         "fc": h.get("fc_dir"), "wr": h.get("winrate")} for h in hits
    ]

    # 第三层漏斗：胜率门槛 + 方向门槛（不达标不推送，也不写冷却）
    if bool(cfg.get("predict_only")):
        min_wr = int(cfg.get("predict_min_winrate", 55))
    else:
        min_wr = int(cfg["filters"].get("push_min_winrate", 70))
    night_hours = cfg["filters"].get("low_liquidity_utc_hours") or []
    if datetime.now(timezone.utc).hour in night_hours:
        bump = int(cfg["filters"].get("low_liquidity_winrate_bump", 10))
        min_wr += bump
        print(f"深夜低流动性时段（北京 2-6 点），胜率门槛提高到 {min_wr}%")
    if args.debug_scores:
        print("\n胜率明细（全部候选）：")
        for h in sorted(hits, key=lambda x: x.get("winrate", 0), reverse=True):
            print(f"  {h['symbol']:<12} {h.get('st_dir', '-'):<4} 胜率 {h.get('winrate', 0):>3}% "
                  f"（{h.get('winrate_raw', 0)}/{h.get('winrate_denom', 100)}）")
            for k, v in (h.get("score_parts") or {}).items():
                print(f"      {k}：{v}")

    only_long = bool(cfg["filters"].get("push_only_long", False))
    gated: list[dict] = []
    _po = bool(cfg.get("predict_only"))
    for h in hits:
        if h.get("st_dir") == "观望":
            if h.get("res_block"):
                h["_block"] = (f"共振：1周{h.get('fc_1w')}、1日{h.get('fc_1d')}，"
                               f"都跟本次方向相反 → 不做逆大周期的单")
                print(f"  漏斗拦下 {h['symbol']}：共振（1周{h.get('fc_1w')} / 1日{h.get('fc_1d')}）")
                # predict_only 下共振币也出预测（它本身就是方向预测样本，block_audit 继续统计拦截效果）
                if not _po:
                    continue
                h["_predict_caveat"] = "原共振拦截，预测仅供回检样本"
            else:
                _why = str(h.get("st_plan") or "")
                if _why.startswith("放弃（"):
                    _why = _why[3:-1] if _why.endswith("）") else _why[3:]
                h["_block"] = f"观望：{_why[:40]}"
                if not _po:
                    print(f"  漏斗拦下 {h['symbol']}：短期观望（{h.get('st_plan', '')[:30]}）")
                    continue
                # predict_only 下：观望币也出预测，从因子信号反推方向
                _raw = h.get("st_dir_raw")
                if _raw not in ("做多", "做空"):
                    # st_dir 从一开始就是观望（短期方向不明），从 5 因子信号推方向
                    _mom = float(h.get("momentum") or h.get("ma_score") or 0)
                    _btc = float(h.get("btc_bias") or 0)
                    _mc = float(h.get("macro_score") or 0)
                    _ns = float(h.get("news_score") or 0)
                    _vs = float(h.get("vol_score") or 0)
                    _signal = _mom*0.35 + _btc*0.20 + _mc*0.15 + _ns*0.15 + _vs*0.15
                    # 也用 wr 隐含方向（>50 多方占优，<50 空方占优）
                    _wrbias = (float(h.get("winrate") or 50) - 50) / 50
                    _total = _signal * 0.6 + _wrbias * 0.4
                    _raw = "做多" if _total >= 0 else "做空"
                h["st_dir"] = _raw
                h["_predict_caveat"] = f"原观望（{_why[:20]}），预测仅供回检"
                print(f"  [predict] {h['symbol']} 原观望，按因子信号还原方向 {_raw} 出预测报告")
        # 左侧二次试探单不走胜率门槛：它的赔率由结构位固定，不靠胜率定仓位
        if h.get("winrate", 0) < min_wr and not h.get("_sr_setup"):
            if _po and h.get("winrate", 0) >= 40:
                # predict_only 下 40%+ 放行，仅标 caveat
                h["_predict_caveat"] = h.get("_predict_caveat") or f"低胜率 {h.get('winrate',0)}%，仅供回检样本"
                print(f"  [predict] {h['symbol']} wr={h.get('winrate',0)}% < {min_wr}%，放行做预测样本")
            else:
                h["_block"] = f"胜率 {h.get('winrate', 0)}% < 门槛 {min_wr}%"
                print(f"  漏斗拦下 {h['symbol']}：胜率 {h.get('winrate', 0)}% < {min_wr}%")
                continue
        if only_long and h.get("st_dir") != "做多":
            h["_block"] = f"只推做多（当前 {h.get('st_dir')}）"
            print(f"  漏斗拦下 {h['symbol']}：短期方向 {h.get('st_dir')}（只推做多）")
            continue
        gated.append(h)
    RUN_STATS.update({"min_wr": min_wr, "gated": len(gated),
                      "push": [{"sym": h["symbol"], "dir": h.get("st_dir"), "wr": h.get("winrate")} for h in gated]})
    dir_note = "只推做多" if only_long else "多空都推"
    print(f"第三层漏斗：{len(hits)} 个分析结果 → {len(gated)} 个达标（胜率 ≥{min_wr}% · {dir_note}）")

    # 模拟账本：已在漏斗前结算过，这里直接用
    if not gated:
        # 没有新信号，但有了结事件（或到了每日战报时间）→ 播报复盘，让群里看到结果
        _monitor_tail(cfg, args.dry_run)
        # 排队池必须在这条提前 return 之前清一次（2026-12-15 修：原来只在正常路径清，
        # 0 达标时永远不清，state.json 能留 14 小时前的排队项）
        _st = load_state()
        _queue_prune(_st, hits, cfg)
        _rep_sent = False
        if rep and not args.dry_run and sim_report_due(sim_events, cfg, _st):
            push_text(rep, cfg)
            _rep_sent = True
        if not args.dry_run:
            save_state(_st)
        if _rep_sent:
            print("已推送模拟交易复盘。")
        return 0
    hits = gated

    state = load_state()
    fresh = filter_recent(hits, cfg, state)
    _fresh_syms = {h["symbol"] for h in fresh}
    for h in hits:
        if h["symbol"] not in _fresh_syms and not h.get("_block"):
            h["_block"] = "冷却期内"
    if not fresh:
        print("无新增命中（均在冷却期内），不推送。")
        _queue_prune(state, hits, cfg)
        if rep and not args.dry_run and sim_report_due(sim_events, cfg, state):
            push_text(rep, cfg)
            print("已推送模拟交易复盘。")
        save_state(state)
        return 0

    fresh.sort(key=lambda x: x.get("winrate", 0), reverse=True)

    # ---- 同方向并发上限 + 单轮上限 + 账户回撤三档（predict_only 下跳过，不读账本） ----
    _predict_only = bool(cfg.get("predict_only"))
    if _predict_only:
        _dcap, _dwr = 99, int(cfg.get("predict_min_winrate", 55))
        print("  predict_only：跳过仓位/回撤/单日上限检查，对所有达标币出预测报告")
    else:
        _led0 = sim_load()
        _have = open_by_dir(_led0)
        _dd, _dcap, _dwr, _dlabel = _drawdown_tier(_led0, cfg)
        _day_cap = int(_eff_sim(cfg, "max_trades_per_day", 5))
        _day_used = trades_today(_led0)
        _wait_n = {"做多": 0, "做空": 0}
        for _t1 in _led0.get("trades") or []:
            if (_t1.get("status") == "open" and _t1.get("sr_setup")
                    and not _t1.get("filled")):
                _wait_n[_t1.get("dir") or "做多"] += 1
        print(f"  未平仓：做多 {_have.get('做多', 0)} 个 / 做空 {_have.get('做空', 0)} 个"
              f"（另有左侧挂单等回踩 {_wait_n['做多'] + _wait_n['做空']} 笔"
              f"：多 {_wait_n['做多']} / 空 {_wait_n['做空']}，不占同方向名额）"
              f"（同方向上限 {_dcap}，单轮上限 {_eff_sim(cfg, 'max_new_per_round', 2)}，"
              f"今日已做 {_day_used}/{_day_cap} 单）"
              f"｜账户回撤 {_dd:.1f}%")
        if _day_used >= _day_cap:
            print(f"  ⚠️ 今日 {_day_used} 单已到上限 {_day_cap}，本轮不再开新仓")
        _day_pnl = daily_realized_pnl(_led0)
        if _day_pnl:
            print(f"  今日已了结盈亏 {_day_pnl:+.2f}u")
        if _dlabel:
            print(f"  ⚠️ {_dlabel}（生效上限 {_dcap}，门槛 {_dwr:.0f}%）")
    _predict_only = bool(cfg.get("predict_only"))
    # predict_only 模式：不做仓位/方向/单轮上限控制——预测对所有达标币出报告
    _p_dir_cap = 99 if _predict_only else _dcap
    _p_min_wr = int(cfg.get("predict_min_winrate", 55)) if _predict_only else _dwr
    _p_led = _led0 if not _predict_only else {"trades": []}
    picked, queued = select_push(fresh, cfg, _p_led, state, dir_cap=_p_dir_cap, min_wr=_p_min_wr)

    # 排队池落盘：下一轮若仍达标会重新参与竞争（因为没打冷却戳），
    # 超过 TTL 的价格早就跑掉了，直接作废
    _q = _queue_prune(state, hits, cfg)
    _now = time.time()
    for h in queued:
        _q[h["symbol"]] = {"dir": h.get("st_dir"), "wr": h.get("winrate"), "ts": _now}
    state["queue"] = _q
    if _q:
        print(f"  排队池 {len(_q)} 个：" + "、".join(
            f"{k}({v.get('dir')} {v.get('wr')}%)" for k, v in list(_q.items())[:6]))

    if not picked:
        print("本轮全部进排队（方向或轮次到顶），不推信号。")
        _monitor_tail(cfg, args.dry_run)
        RUN_STATS.update({"queued": len(_q), "pushed": 0})
        if rep and not args.dry_run and sim_report_due(sim_events, cfg, state):
            push_text(rep, cfg)
            print("已推送模拟交易复盘。")
        save_state(state)
        return 0

    if _predict_only:
        # 纯预测模式：不开单、不落账、不结算；只输出预测报告。
        if rep and sim_events and sim_report_due(sim_events, cfg, state) and not args.dry_run:
            push_text(rep, cfg)
            print("已推送交易复盘（旧持仓）。")
        _predict_reports = _build_predict_reports(picked, cfg)
        if args.dry_run:
            RUN_STATS["skip"] = True
            print(f"dry-run：生成 {len(_predict_reports)} 份预测报告（不推送、不写文件）。")
            for r in _predict_reports[:3]:
                print(f"  {r['symbol']} 倾向 {r['dir_pref']} blended={r['blended']:+.2f}")
                for p, pd in r["predictions"].items():
                    arrow = "↗" if pd["change_pct"]>1 else ("↘" if pd["change_pct"]<-1 else "→")
                    print(f"    {p:>3s} {arrow} {pd['change_pct']:+.1f}%  涨{pd['p_up']*100:.0f}%/跌{pd['p_dn']*100:.0f}%")
                fc = r["factors"]
                top = sorted(fc.items(), key=lambda kv:-abs(kv[1]["contrib"]))[:3]
                names={"msg":"消息","vol":"量价","pattern":"盘面","btc":"BTC","macro":"宏观"}
                print("    主导：" + "、".join(f"{names.get(k,k)}{v['sign']:+.2f}" for k,v in top))
        elif _predict_reports:
            push_predict_report(_predict_reports, cfg)
            _save_predictions(_predict_reports)
        mark_pushed(picked, state)
        if not args.dry_run:
            save_state(state)
        RUN_STATS["pushed"] = len(picked)
        RUN_STATS["queued"] = len(_q)
        RUN_STATS["predict_reports"] = len(_predict_reports)
        print(f"[predict] 输出 {len(_predict_reports)} 份预测报告（交易系统已关停）。")
        return 0

    fresh = picked

    if args.dry_run:
        RUN_STATS["skip"] = True
        print("dry-run：不推送、不写状态。")
        card = build_card_object(fresh, "异动")
        for el in card["elements"]:
            text = (el.get("text") or {}).get("content")
            if text:
                print("\n" + "-" * 46 + "\n" + text)
        if not args.dry_run:
            save_state(state)
        return 0

    # 先播复盘（有了结事件或到每日战报时间才发），再发信号卡片
    if rep and sim_report_due(sim_events, cfg, state):
        push_text(rep, cfg)
        print("已推送模拟交易复盘。")
    push_feishu(fresh, cfg)
    # 每个推送都落一笔模拟单，后续按 K 线自动结算（重新读一次，拿结算后的最新账本）
    _led = sim_load()
    for _h in fresh:
        sim_open(_h, cfg, _led)
    sim_save(_led)
    mark_pushed(fresh, state)
    save_state(state)
    RUN_STATS["pushed"] = len(fresh)
    RUN_STATS["queued"] = len(_q)
    print(f"已推送 {len(fresh)} 个币种到飞书（排队 {len(_q)} 个待位）。")
    _monitor_tail(cfg, args.dry_run, _led)
    return 0



# ============================================================
# 纯预测系统（2026-12-18 主人要求）
#
# 目标：对每个达标币输出未来 1h / 4h / 1d / 1w / 1M 五个周期的：
#   1. 方向概率（涨/跌/震荡概率）
#   2. 预测 K 线序列（OHLC，最可能路径 + 上下界）
#   3. 因子贡献拆解（消息面/量价/盘面/宏观各贡献多少）
#   4. 关键位（强支撑/强压力）
#
# 闭环：周期到期后跑 _audit_predictions，比对预测与实际 K 线，算相似度。
#      相似度 < 95% → 自动调整因子权重，记录 predict_tuned.json，下一轮生效。
# ============================================================

PREDICT_LOG = os.path.join(DATA_DIR, "predictions.jsonl")   # 每条预测一行
PREDICT_AUDIT = os.path.join(DATA_DIR, "predict_audit.json")  # 到期回检结果
PREDICT_TUNED = os.path.join(DATA_DIR, "predict_tuned.json")  # 迭代后的因子权重


# ---- 周期映射：几根K线、单根K线周期、总时长秒 ----
_PERIOD_CFG = {
    "1h":  {"tf": "5m",  "n": 12,   "sec": 3600},
    "4h":  {"tf": "15m", "n": 16,   "sec": 14400},
    "1d":  {"tf": "1h",  "n": 24,   "sec": 86400},
    "1w":  {"tf": "4h",  "n": 42,   "sec": 7 * 86400},
    "1M":  {"tf": "1d",  "n": 30,   "sec": 30 * 86400},
}


def _predict_weights(cfg: dict) -> dict:
    """读取调过的因子权重，没调过就用默认。5 类因子：msg/vol/pattern/btc/macro。"""
    try:
        with open(PREDICT_TUNED, encoding="utf-8") as fh:
            tuned = json.load(fh)
        if isinstance(tuned, dict) and tuned.get("weights"):
            return tuned["weights"]
    except Exception:
        pass
    # 默认权重（总和 ≈ 1）：消息 0.20 / 量价 0.30 / 盘面(技术+筹码) 0.30 / BTC大盘 0.10 / 宏观 0.10
    return {"msg": 0.20, "vol": 0.30, "pattern": 0.30, "btc": 0.10, "macro": 0.10}


def _factor_contrib(hit: dict, cfg: dict) -> dict:
    """把已有的 8 因子分数归到 5 个桶，输出每个桶的方向信号（-1~+1）和置信度（0~1）。

    返回: {"msg":(sign, conf), "vol":(sign, conf), "pattern":(sign, conf),
           "btc":(sign, conf), "macro":(sign, conf), "support":px, "resist":px}
    """
    out: dict[str, tuple[float, float]] = {}

    # 消息面：hit 里已经有 news_score（-1 看空到 +1 看多）、news_vol（0~1 强弱）
    ns = float(hit.get("news_score") or 0)
    nv = float(hit.get("news_vol") or 0)
    out["msg"] = (max(-1.0, min(1.0, ns)), max(0.0, min(1.0, nv)))

    # 量价：成交量异动+OI变化+量价背离
    v_sign = 0.0
    v_conf = 0.0
    vs = float(hit.get("vol_score") or 0)
    oi = float(hit.get("oi_chg_pct") or 0)
    v_sign = max(-1.0, min(1.0, vs * 0.6 + (1.0 if oi > 0 else -1.0) * min(abs(oi) / 5.0, 0.4)))
    v_conf = min(1.0, abs(vs) * 0.6 + min(abs(oi), 10) / 10 * 0.4)
    out["vol"] = (v_sign, v_conf)

    # 盘面/技术/筹码：均线+MACD+RSI+支撑压力（pattern 分数、sup/res）
    p_sign = 0.0; p_conf = 0.0
    mom = float(hit.get("momentum") or hit.get("ma_score") or 0)
    wr_norm = (float(hit.get("winrate") or 50) - 50) / 50  # 胜率归一到 -1~+1（以做多方计）
    # 做空时要翻号
    _dir = hit.get("st_dir") or hit.get("st_dir_raw") or hit.get("dir_raw") or "做多"
    dir_sign = 1.0 if _dir == "做多" else -1.0
    p_sign = max(-1.0, min(1.0, mom * 0.5 + wr_norm * dir_sign * 0.5))
    p_conf = min(1.0, (abs(mom) * 0.4 + float(hit.get("winrate") or 50) / 100 * 0.6))
    out["pattern"] = (p_sign, p_conf)

    # BTC 大盘
    btc = float(hit.get("btc_bias") or 0)
    out["btc"] = (max(-1.0, min(1.0, btc)), min(1.0, abs(btc)))

    # 宏观
    mc = float(hit.get("macro_score") or 0)
    out["macro"] = (max(-1.0, min(1.0, mc)), min(1.0, abs(mc)))

    return {
        "factors": out,
        "support": float(hit.get("_sr_support") or hit.get("support") or 0),
        "resist":  float(hit.get("_sr_resist")  or hit.get("resist")  or 0),
        "vol_amp": float(hit.get("amp_pct") or hit.get("daily_amp") or 5.0),
        "entry":   float(hit.get("_entry") or hit.get("entry") or 0),
    }


def _blend_dir(factors: dict[str, tuple[float, float]], weights: dict) -> tuple[float, dict]:
    """加权融合 5 个因子的方向。返回 (加权方向 -1~+1, 各因子贡献说明)。"""
    s = 0.0; w_tot = 0.0; contrib = {}
    for k, (sign, conf) in factors.items():
        w = float(weights.get(k, 0))
        contrib[k] = round(sign * conf * w, 3)
        s += sign * conf * w
        w_tot += w
    if w_tot > 0:
        s /= w_tot
    return max(-1.0, min(1.0, s)), contrib


def _predict_ohlc(entry: float, support: float, resist: float, amp_pct: float,
                  blended: float, period: str) -> dict:
    """生成一条预测路径：n 根K线的 OHLC 数组 + 终值概率分布。

    blended ∈ [-1, +1]：+1 强多，-1 强空，0 震荡。
    路径规则（简单但可解释，后续迭代时改这里就行）：
      - 先朝 blended 方向走一段，斜率按置信度 × amp_pct 缩放
      - 强支撑/阻力位会让价格在到达时反弹或被压住（概率 70% 被挡、30% 破位）
      - K 线内部加入 1.5×随机噪声，幅度按单根振幅
    """
    import random as _rnd
    cfg_p = _PERIOD_CFG[period]
    n = cfg_p["n"]
    tf = cfg_p["tf"]
    bar_amp = amp_pct / 100 / (n ** 0.5)  # 单根期望振幅（按 sqrt(n) 摊分到每根）
    prices = [entry]
    opens = [entry]
    highs = [entry]
    lows  = [entry]
    closes = [entry]

    # 总目标幅度
    target_pct = blended * amp_pct / 100 * 0.6  # 目标走 60% 的预期振幅，留噪声空间

    for i in range(1, n + 1):
        prog = i / n
        trend = entry * target_pct * prog
        # 支撑/压力吸附
        pin = 0.0
        if support > 0 and prices[-1] < entry:
            dist = (prices[-1] - support) / entry
            if abs(dist) < 0.02:
                pin = (support - prices[-1]) * 0.3   # 向支撑回拉
        if resist > 0 and prices[-1] > entry:
            dist = (resist - prices[-1]) / entry
            if abs(dist) < 0.02:
                pin = (resist - prices[-1]) * 0.3
        noise = entry * bar_amp * (_rnd.random() - 0.5) * 2 * 0.6
        p = entry + trend + pin + noise
        # 保护：不允许超过支撑/压力太多（破位最多 2%）
        if support > 0 and p < support * 0.98:
            p = support * (0.98 + _rnd.random() * 0.01)
        if resist > 0 and p > resist * 1.02:
            p = resist * (1.01 + _rnd.random() * 0.01)

        o = closes[-1]
        h = max(o, p) * (1 + abs(bar_amp) * 0.3 * _rnd.random())
        l = min(o, p) * (1 - abs(bar_amp) * 0.3 * _rnd.random())
        c = p
        opens.append(o); highs.append(h); lows.append(l); closes.append(c); prices.append(p)

    end = closes[-1]
    chg = (end / entry - 1) * 100
    # 概率分布：强多>2/3→p_up=80%，+1/3~+2/3→60%，+/-1/3→50%震荡偏多/空，其余对称
    if chg > amp_pct * 0.4:   p_up, p_dn, p_flat = 0.78, 0.12, 0.10
    elif chg > amp_pct * 0.1: p_up, p_dn, p_flat = 0.60, 0.25, 0.15
    elif chg < -amp_pct*0.4:  p_up, p_dn, p_flat = 0.12, 0.78, 0.10
    elif chg < -amp_pct*0.1:  p_up, p_dn, p_flat = 0.25, 0.60, 0.15
    else:                     p_up, p_dn, p_flat = 0.33, 0.33, 0.34

    klines = []
    for i in range(n):
        klines.append({
            "t": i + 1,
            "o": round(opens[i+1], 10),
            "h": round(highs[i+1], 10),
            "l": round(lows[i+1], 10),
            "c": round(closes[i+1], 10),
        })
    return {
        "period": period, "tf": tf, "n": n,
        "entry": round(entry, 10),
        "end_px": round(end, 10),
        "change_pct": round(chg, 2),
        "p_up": round(p_up, 2), "p_dn": round(p_dn, 2), "p_flat": round(p_flat, 2),
        "klines": klines,
        "support": round(support, 10) if support else None,
        "resist":  round(resist, 10) if resist else None,
    }


def _build_predict_reports(picked: list[dict], cfg: dict) -> list[dict]:
    """为每个达标币生成 5 周期预测报告。"""
    weights = _predict_weights(cfg)
    reports = []
    for h in picked:
        sym = h.get("symbol") or ""
        if not sym: continue
        if h.get("st_dir") not in ("做多", "做空"):
            print(f"  [predict] 跳过 {sym}（st_dir={h.get('st_dir')}，无方向）")
            continue
        info = _factor_contrib(h, cfg)
        entry = info["entry"] or float(h.get("last") or h.get("price") or h.get("_px_now") or 0)
        if not entry:
            print(f"  [predict] 跳过 {sym}（无 entry 价格，keys={list(h.keys())[:10]}）")
            continue
        blended, contrib = _blend_dir(info["factors"], weights)
        per = {}
        for period in cfg.get("predict_periods") or ["1h","4h","1d","1w","1M"]:
            # 不同周期的 amp 按周期缩放：1h≈3%、4h≈6%、1d≈amp、1w≈amp×1.8、1M≈amp×3
            amp = info["vol_amp"]
            scale = {"1h":0.4, "4h":0.7, "1d":1.0, "1w":1.8, "1M":3.0}.get(period,1.0)
            sup = info["support"] if info["support"] and info["support"] < entry else entry*(1-amp/100*scale*0.7)
            res = info["resist"]  if info["resist"]  and info["resist"]  > entry else entry*(1+amp/100*scale*0.7)
            per[period] = _predict_ohlc(entry, sup, res, amp*scale, blended, period)
        reports.append({
            "id": f"{sym}-{datetime.now(TZ_CN).strftime('%Y%m%dT%H%M')}",
            "symbol": sym,
            "dir_pref": h.get("st_dir") or "做多" if blended > 0 else "做空",
            "blended": round(blended, 3),
            "winrate": h.get("winrate", 0),
            "factors": {k:{"sign":round(v[0],2),"conf":round(v[1],2),"contrib":contrib.get(k,0)}
                        for k,v in info["factors"].items()},
            "weights": weights,
            "entry": round(entry,10),
            "predictions": per,
            "ts": datetime.now(TZ_CN).isoformat(timespec="seconds"),
            "basis": str(h.get("st_plan") or h.get("_block") or "")[:200],
        })
    return reports


def _save_predictions(reports: list[dict]) -> None:
    """预测结果落盘，供到期回检。"""
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        with open(PREDICT_LOG, "a", encoding="utf-8") as fh:
            for r in reports:
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")
    except Exception as err:
        print(f"  [warn] 写预测日志失败：{err}")


def push_predict_report(reports: list[dict], cfg: dict) -> None:
    """飞书推送：每个币一段，列5周期方向+概率+关键因子。（不推送完整K线，太长）"""
    if not reports:
        return
    lines = ["📊 **纯预测报告**（不开单）\n"]
    for r in reports[:8]:
        lines.append(f"**{r['symbol']}** · 倾向 {r['dir_pref']}（综合信号 {r['blended']:+.2f}）")
        for p, pd in r["predictions"].items():
            arrow = "↗" if pd["change_pct"]>1 else ("↘" if pd["change_pct"]<-1 else "→")
            lines.append(f"  · {p:>3s} {arrow} {pd['change_pct']:+.1f}%  "
                         f"涨{pd['p_up']*100:.0f}%/跌{pd['p_dn']*100:.0f}%/震{pd['p_flat']*100:.0f}%")
        fc = r["factors"]
        top = sorted(fc.items(), key=lambda kv:-abs(kv[1]["contrib"]))[:3]
        names={"msg":"消息","vol":"量价","pattern":"盘面","btc":"BTC","macro":"宏观"}
        tag = "  主导：" + "、".join(f"{names.get(k,k)}{v['sign']:+.2f}" for k,v in top)
        lines.append(tag)
        lines.append("")
    try:
        push_text("\n".join(lines), cfg)
    except Exception as err:
        print(f"  [warn] 推送预测报告失败：{err}")


def _similarity(pred_kl: list[dict], real_kl: list[dict]) -> float:
    """两段K线序列的相似度（0~1）：逐根比较 (H,L,C) 相对起点的偏差。"""
    if not pred_kl or not real_kl:
        return 0.0
    n = min(len(pred_kl), len(real_kl))
    p0 = float(pred_kl[0].get("o") or pred_kl[0].get("c") or 0)
    r0 = float(real_kl[0].get("o") or real_kl[0].get("c") or 0)
    if p0 <= 0 or r0 <= 0:
        return 0.0
    tot = 0.0
    for i in range(n):
        pc = (float(pred_kl[i]["c"]) - p0) / p0
        ph = (float(pred_kl[i]["h"]) - p0) / p0
        pl = (float(pred_kl[i]["l"]) - p0) / p0
        rc = (float(real_kl[i]["c"]) - r0) / r0
        rh = (float(real_kl[i]["h"]) - r0) / r0
        rl = (float(real_kl[i]["l"]) - r0) / r0
        err = abs(pc - rc) * 0.5 + abs(ph - rh) * 0.25 + abs(pl - rl) * 0.25
        tot += max(0.0, 1.0 - err * 5)
    return max(0.0, min(1.0, tot / n))


def _audit_predictions(cfg: dict) -> dict:
    """回检到期预测：拿实际K线 vs 预测K线算相似度，<95% 调权重。"""
    if not os.path.exists(PREDICT_LOG):
        return {"audited": 0, "avg_sim": 0, "tuned": False}
    try:
        with open(PREDICT_AUDIT, encoding="utf-8") as fh:
            audit = json.load(fh)
    except Exception:
        audit = {"done": [], "scores": [], "by_period": {}, "updated_at": None}
    done = set(audit.get("done") or [])
    scores = audit.get("scores") or []
    by_period = audit.get("by_period") or {}
    weights = _predict_weights(cfg)
    weight_grads = {k: 0.0 for k in weights}
    n_audited = 0
    now = time.time()
    with open(PREDICT_LOG, encoding="utf-8") as fh:
        for ln in fh:
            try: r = json.loads(ln)
            except: continue
            rid = r.get("id") or ""
            if rid in done: continue
            ts_str = r.get("ts") or ""
            try: t0 = datetime.fromisoformat(ts_str).timestamp()
            except: continue
            sym = r.get("symbol") or ""
            for p, pd in (r.get("predictions") or {}).items():
                sec = _PERIOD_CFG.get(p, {}).get("sec", 0)
                if now - t0 < sec: continue
                n_bars = pd.get("n") or 0
                tf = pd.get("tf") or "1h"
                try: kl = fetch_klines(cfg, sym, tf, n_bars + 5)
                except: kl = []
                if len(kl) < n_bars: continue
                real_bars = []; started = False
                for b in kl:
                    bts = float(b[0]) / 1000.0
                    if not started:
                        if bts >= t0: started = True
                        else: continue
                    if len(real_bars) >= n_bars: break
                    real_bars.append({"t":len(real_bars)+1,"o":float(b[1]),"h":float(b[2]),"l":float(b[3]),"c":float(b[4])})
                if len(real_bars) < n_bars: continue
                sim = _similarity(pd.get("klines") or [], real_bars)
                p_chg = pd.get("change_pct") or 0
                r_chg = (real_bars[-1]["c"] / real_bars[0]["o"] - 1) * 100
                dir_right = (p_chg > 0 and r_chg > 0) or (p_chg < 0 and r_chg < 0)
                bp = by_period.setdefault(p, {"n":0,"sim_sum":0.0,"dir_right":0})
                bp["n"] += 1; bp["sim_sum"] += sim
                if dir_right: bp["dir_right"] += 1
                scores.append({"id":rid,"sym":sym,"period":p,"sim":round(sim,3),
                               "dir_right":dir_right,"p_chg":p_chg,"r_chg":round(r_chg,2)})
                fc = r.get("factors") or {}
                if not dir_right:
                    worst=None; wv=-9
                    for k,v in fc.items():
                        c=v.get("contrib",0)or 0
                        if (p_chg>0 and v.get("sign",0)>0) or (p_chg<0 and v.get("sign",0)<0):
                            if abs(c)>wv: wv=abs(c); worst=k
                    if worst: weight_grads[worst] -= 0.02*min(abs(p_chg)/5,1)
                else:
                    best=max(fc.items(),key=lambda kv:abs(kv[1].get("contrib",0)or 0))[0]
                    weight_grads[best] += 0.01*sim
                n_audited += 1
                done.add(rid+":"+p)
    if not n_audited:
        return {"audited":0,"avg_sim":0,"tuned":False}
    lr=0.1; new_w={}
    for k,w in weights.items():
        new_w[k]=max(0.05, w + lr*weight_grads.get(k,0))
    s_tot=sum(new_w.values())
    new_w={k:round(v/s_tot,3) for k,v in new_w.items()}
    avg_sim=sum(x["sim"] for x in scores[-n_audited:])/n_audited
    changed=new_w!=weights; tuned=False
    target=float(cfg.get("predict_similarity_target")or 0.95)
    if changed and avg_sim < target:
        try:
            os.makedirs(DATA_DIR,exist_ok=True)
            with open(PREDICT_TUNED,"w",encoding="utf-8") as fh:
                json.dump({"weights":new_w,"updated_at":datetime.now(TZ_CN).isoformat(timespec="seconds"),
                           "last_avg_sim":round(avg_sim,3),"audited_n":n_audited},fh,ensure_ascii=False,indent=1)
            print(f"  [predict-tune] avg_sim={avg_sim:.2f}<{target} 权重 {weights}→{new_w}")
            tuned=True
        except Exception as err:
            print(f"  [warn] 写 predict_tuned 失败：{err}")
    audit["done"]=list(done)[-8000:]; audit["scores"]=scores[-2000:]
    audit["by_period"]=by_period; audit["updated_at"]=datetime.now(TZ_CN).isoformat(timespec="seconds")
    try:
        with open(PREDICT_AUDIT,"w",encoding="utf-8") as fh:
            json.dump(audit,fh,ensure_ascii=False,indent=1)
    except: pass
    line="  [predict-audit] 方向准确率（样本/相似度均值）"
    for p in ("1h","4h","1d","1w","1M"):
        bp=by_period.get(p)
        if bp and bp["n"]>0:
            line += f"　{p} {bp['dir_right']/bp['n']*100:.0f}%（n={bp['n']} sim={bp['sim_sum']/bp['n']:.2f}）"
    print(line)
    return {"audited":n_audited,"avg_sim":round(avg_sim,3),"tuned":tuned}


if __name__ == "__main__":
    raise SystemExit(main())
