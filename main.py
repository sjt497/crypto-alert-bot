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
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
import json
import os
import random
import re
import re
import time
from datetime import datetime, timedelta, timezone
from html import unescape as html_unescape
from pathlib import Path
from typing import Any

import requests
import yaml

# ---------------------------------------------------------------------------
# 默认配置（config.yaml 可覆盖）
# ---------------------------------------------------------------------------
DEFAULTS: dict[str, Any] = {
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
        # --- 5 分钟动态放量（相对阈值，不用固定成交额）---
        "surge_5m_pct": 0.8,              # 5m 价格涨幅门槛 %
        "surge_5m_vol_mult": 1.8,
        "surge_5m_cum_bars": 3,            # 连续 N 根 5m 累计放量也算触发（捕捉慢速爬升/阴跌）
        "surge_5m_cum_vol_mult": 1.6,      # 累计量 / 基准量
        "surge_5m_cum_pct_mult": 1.5,      # 累计涨跌幅 ≥ 单根阈值 × 该倍数
        "trigger_scan_bars": 12,           # 回看最近 N 根 5m：要覆盖 cron 实际间隔（实测 60-100 分钟/次）
        "surge_5m_sigma": 3.0,             # 单根门槛 = 该币近 20 根 5m 平均振幅 × 该系数
        "stale_max_dev_pct": 1.2,          # 回看信号现价偏离超过该值算过期，不追
        "surge_5m_lookback": 5,
        # --- 4 小时趋势确认（右侧突破）---
        "breakout_4h_lookback": 20,       # 突破过去 20 根 4h 最高价
        "breakout_4h_vol_mult": 1.5,      # 4h 量 / 过去 20 根均量 的倍数
        # --- 画门 / 诱多识别 ---
        "fake_volume_ratio": 1.2,         # 涨幅达标但量比低于此值 → 假放量嫌疑
        "oi_spike_pct": 3.0,              # 合约持仓量 5m 增幅门槛 %
        "oi_enabled": True,
        # --- 第一层漏斗（低成本拦截）---
        "funnel_enabled": True,           # 只放行「5m 放量 + 涨幅达标」的真异动
        "funnel_prefilter_limit": 0,      # 0 = 用 candidate_limit；大于 0 时第一层只拉这么多
        # --- 第三层漏斗（推送门槛）---
        "push_min_winrate": 62,           # 综合胜率低于该值不推送（实测候选集中在 57-68，65 会几乎不推）
        "push_only_long": False,          # False = 多空都推（按事实判方向）；True = 只推做多
        # --- 实战风控 ---
        "btc_filter_enabled": True,       # BTC 1h 急跌时，山寨突破一律不推（假突破高发）
        "btc_drop_1h_pct": -1.5,          # BTC 1h 跌幅超过该值 → 风险关闭
        "max_chase_24h_pct": 40.0,        # 24h 已涨超该值不追高
        "max_dump_24h_pct": 20.0,         # 24h 已跌超该值不追空（山寨跌多了赔率差）
        "max_5m_pump_pct": 5.0,           # 单根 5m 涨超该值不追，等回踩
        # --- 多周期庄家行为（K线根数）---
        "tf_bars_5m": 3,
        "tf_bars_15m": 4,
        "tf_bars_4h": 3,
        "tf_bars_1d": 7,
        "min_stop_pct": 0.8,              # 止损幅度下限（结构位太近时按噪音放宽）
        "min_stop_atr_mult": 1.2,         # 止损至少 1.2×ATR5m
        "max_stop_pct": 12.0,             # 止损最远距离（防止止损位太远失去意义）
        "entry_depth_atr": 1.2,           # 挂单区最深回撤（ATR 倍数）
        "order_ttl_min": 60,              # 挂单有效期（分钟），5m 信号过期快
        "pin_range_pct": 8.0,             # 5m 振幅超该值且收在低位 → 插针
        "position_pct_of_volume": 0.005,  # 建议单笔上限 = 24h 成交额 × 0.5%（滑点控制）
        "low_liquidity_utc_hours": [18, 19, 20, 21],  # 北京 2-6 点流动性最差，门槛抬高
        "low_liquidity_winrate_bump": 5,  # 深夜时段胜率门槛 +5
        # ---- 仓位计划 ----
        "position_plan_enabled": True,
        # 胜率 → 总仓位占本金 %（从高到低匹配第一档）
        "position_tiers": [[90, 30], [85, 25], [80, 20], [75, 15], [70, 10], [65, 6]],
        "position_max_risk_pct": 1.5,     # 满仓打止损时，最大亏损占本金 %
        "position_batches": [0.4, 0.35, 0.25],  # 建仓分批占比（越后面越轻）
        "lev_max": 10,                    # 杠杆建议上限（逐仓）
        "lev_safety_mult": 3,             # 爆仓距离 ≥ 该倍数 × 止损距离才算安全
    },
    "dedup": {
        "cooldown_hours": 2,              # 同一币种多久内不重复推送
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

TZ_CN = timezone(timedelta(hours=8))  # 统一按北京时间显示，避免 runner 用 UTC 差 8 小时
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
    "右侧突破（4h）": 50,
    "短线异动（5m放量）": 45,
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
        return deep_merge(DEFAULTS, user_cfg)
    return DEFAULTS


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
    for src_name, rows in (("gate_futures", gate), ("okx_swap", okx)):
        for t in rows:
            sym = t.get("symbol")
            if not sym:
                continue
            prev = merged.get(sym)
            if prev is None or _qv(t) > _qv(prev):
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
    if _market_source(cfg) == "gate_futures":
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
    "okx_swap": {"5m": "5m", "15m": "15m", "4h": "4H", "1d": "1D"},
    "bybit_linear": {"5m": "5", "15m": "15", "4h": "240", "1d": "D"},
    "bitget_usdt": {"5m": "5m", "15m": "15m", "4h": "4H", "1d": "1D"},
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
        out.append({
            "symbol": c[:-5] + "USDT",
            "lastPrice": t.get("last") or "0",
            "priceChangePercent": t.get("change_percentage") or "0",
            "quoteVolume": qv,
            "highPrice": t.get("high_24h") or "0",
            "lowPrice": t.get("low_24h") or "0",
            "volume": t.get("volume_24h_base") or "0",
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


def fetch_15m_klines(cfg: dict, symbol: str, limit: int = 100) -> list:
    return fetch_klines(cfg, symbol, "15m", limit)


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
            out[sym] = {"id": coin.get("id"), "market_cap": coin.get("market_cap") or 0}
        time.sleep(1.2)  # 免费额度约 30 次/分钟，稳一点
    return out


# ---------------------------------------------------------------------------
# 筛选 + 信号判定
# ---------------------------------------------------------------------------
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


def _write_run_log() -> None:
    """进程退出时落一行运行记录（含漏斗各级数量与达标明细）。"""
    st = RUN_STATS
    if st.get("skip"):
        return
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
            "cands": st.get("cands", []),
            "push": st.get("push", []),
        }
        with open(RUN_LOG_PATH, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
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
        print("触发率 <3%：瓶颈在 5m 触发层，可下调 surge_5m_sigma（3.0→2.5）或 surge_5m_vol_mult（1.8→1.6）")
    if per_round_max and _median(per_round_max) < rows[-1].get("min_wr", 62):
        print("每轮最高分中位低于门槛：候选质量不够，降门槛只会放进弱单，优先放宽触发层扩样本")
    if pushed == 0:
        print("窗口内 0 推送：确认门槛、冷却期（cooldown）与深夜 +5 是否叠加过严")
    return 0


def analyse_symbol(t: dict, k15: list, k5: list, k4h: list, cfg: dict, mcap: float | None) -> dict | None:
    """多周期动态阈值判定：15m 异动 + 5m 放量 + 4h 右侧突破，并识别画门假放量。"""
    if not k15 or len(k15) < 30:
        return None

    f = cfg["filters"]
    sym = t["symbol"]
    last_price = float(t["lastPrice"])
    quote_volume = float(t["quoteVolume"])

    # 流动性陷阱：24h 成交额过低直接忽略
    if quote_volume < f["min_quote_volume_24h"]:
        return None

    # ---------- 15m 基准 ----------
    prev_close = float(k15[-2][4])
    if prev_close <= 0:
        return None
    change_15m = (last_price / prev_close - 1) * 100

    vols = [float(k[5]) for k in k15[:-1]]
    if len(vols) < 20:
        return None
    vol_last = vols[-1]
    vol_avg = _avg(vols[-97:-1])
    vol_ratio = (vol_last / vol_avg) if vol_avg > 0 else 0.0

    turnover = (quote_volume / mcap * 100) if mcap else None

    # ---------- 5m 动态放量 + K 线结构（上影 / 收盘位置 / 振幅 / ATR / MA20）----------
    change_5m = 0.0
    vol_ratio_5m = 0.0
    upper_shadow = 0.0      # 上影线占整根振幅比例
    lower_shadow = 0.0      # 下影线占整根振幅比例
    close_pos = 0.5         # 收盘价在当根 K 线区间的位置（0=最低 1=最高）
    range_pct = 0.0         # 当根振幅 %
    atr5m = 0.0             # 14 根 5m 平均振幅（做止损用）
    above_ma20_5m = False   # 价格是否站上 5m 20 均线
    ma20_5m = 0.0           # 5m 20 均线数值（挂单回踩参照）
    lookback5 = int(f["surge_5m_lookback"])
    if k5 and len(k5) >= lookback5 + 3:
        closed5 = k5[:-1]
        cur5 = closed5[-1]
        o5, c5, v5 = float(cur5[1]), float(cur5[4]), float(cur5[5])
        hi5, lo5 = float(cur5[2]), float(cur5[3])
        base5 = _avg([float(k[5]) for k in closed5[-(lookback5 + 1):-1]])
        # cron 被节流时异动可能出现在几根之前，按回看窗口选最强那根
        _off, _sc, _sr, _need = _pick_sig_bar(closed5, f)
        if _off > 1:
            cur5 = closed5[-_off]
            o5, c5, v5 = float(cur5[1]), float(cur5[4]), float(cur5[5])
            hi5, lo5 = float(cur5[2]), float(cur5[3])
            base5 = _avg([float(k[5]) for k in closed5[-(_off + lookback5):-_off]])
        change_5m = ((c5 / o5 - 1) * 100) if o5 > 0 else 0.0
        vol_ratio_5m = (v5 / base5) if base5 > 0 else 0.0
        rng = hi5 - lo5
        if rng > 0:
            close_pos = (c5 - lo5) / rng
            upper_shadow = (hi5 - max(o5, c5)) / rng
            lower_shadow = (min(o5, c5) - lo5) / rng
            range_pct = rng / lo5 * 100 if lo5 > 0 else 0.0
        # 回看补抓的信号可能已经过去半小时以上：现价偏离信号根收盘太多就算过期，不追
        if _off > 3 and c5 > 0:
            dev_pct = abs(last_price / c5 - 1) * 100
            stale_max = float(f.get("stale_max_dev_pct", 1.2))
            if dev_pct > stale_max:
                print(f"  [skip] {sym} 异动在第 {_off} 根之前（{_off * 5} 分钟前），"
                      f"现价已偏离 {dev_pct:.2f}% > {stale_max}%，视为过期不追")
                return None
        sig_age_min = _off * 5
        trs = [float(k[2]) - float(k[3]) for k in closed5[-14:]]
        atr5m = _avg(trs)
        closes5 = [float(k[4]) for k in closed5[-20:]]
        if closes5:
            ma20_5m = _avg(closes5)
            above_ma20_5m = c5 > ma20_5m

    # ---------- 4h 右侧突破：收盘破 20 根高点 + 放量 ----------
    breakout_4h = False
    breakdown_4h = False
    vol_ratio_4h = 0.0
    hi20_4h = 0.0
    lo20_4h = 0.0
    lookback4 = int(f["breakout_4h_lookback"])
    if k4h and len(k4h) >= lookback4 + 2:
        closed4 = k4h[:-1]
        cur4 = closed4[-1]
        prev4 = closed4[-(lookback4 + 1):-1]
        hi20_4h = max(float(k[2]) for k in prev4)
        lo20_4h = min(float(k[3]) for k in prev4)
        base4 = _avg([float(k[5]) for k in prev4])
        vol_ratio_4h = (float(cur4[5]) / base4) if base4 > 0 else 0.0
        breakout_4h = float(cur4[4]) > hi20_4h and vol_ratio_4h >= f["breakout_4h_vol_mult"]
        breakdown_4h = float(cur4[4]) < lo20_4h and vol_ratio_4h >= f["breakout_4h_vol_mult"]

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
    need_5m = _adaptive_pct(closed5, f) if k5 and len(k5) >= 5 else f["surge_5m_pct"]
    if vol_ratio_5m >= f["surge_5m_vol_mult"] and abs(change_5m) >= need_5m:
        types.append("短线异动（5m放量）" if change_5m >= 0 else "短线砸盘（5m放量）")

    # 连续 N 根 5m 累计放量同向推进（慢速行情的主触发）
    vol_ratio_5m_cum = 0.0
    cum_chg = 0.0
    cn = int(f.get("surge_5m_cum_bars", 3))
    if k5 and len(k5) >= cn + 3:
        _cl5 = k5[:-1]
        _seg = _cl5[-cn:]
        _base_cum = _avg([float(k[5]) for k in _cl5[-(int(f["surge_5m_lookback"]) + 1):-1]]) * cn
        try:
            _cum_v = sum(float(x[5]) for x in _seg)
            _so, _sc = float(_seg[0][1]), float(_seg[-1][4])
        except (TypeError, ValueError, IndexError):
            _cum_v, _so, _sc = 0.0, 0.0, 0.0
        if _base_cum > 0 and _so > 0:
            vol_ratio_5m_cum = _cum_v / _base_cum
            cum_chg = (_sc / _so - 1) * 100
            if (
                vol_ratio_5m_cum >= f.get("surge_5m_cum_vol_mult", 1.6)
                and abs(cum_chg) >= need_5m * f.get("surge_5m_cum_pct_mult", 1.5)
            ):
                types.append(f"连续放量{'拉升' if cum_chg > 0 else '下跌'}（5m×{cn}）")
    if change_15m <= -f["min_15m_change_pct"] and vol_ratio >= 1.5:
        types.append("放量下跌")
    if breakout_4h:
        types.append("右侧突破（4h）")
    if breakdown_4h:
        types.append("右侧破位（4h）")

    # ---------- 画门 / 假放量识别（涨了但现货量没跟上）----------
    traps: list[str] = []
    fake = f["fake_volume_ratio"]
    if change_5m >= f["surge_5m_pct"] and vol_ratio_5m < fake:
        traps.append(f"5m 涨 {change_5m:.1f}% 但现货量仅 {vol_ratio_5m:.1f} 倍，疑似画门")
    if change_15m >= f["min_15m_change_pct"] and vol_ratio < fake:
        traps.append(f"15m 涨 {change_15m:.1f}% 但量比 {vol_ratio:.1f}，量价背离")
    # 插针：长上影 + 收盘回落到区间下半部（庄家拉高派发）
    if change_5m >= f["surge_5m_pct"] and upper_shadow >= 0.5 and close_pos <= 0.5:
        traps.append(f"长上影线，上影占 {upper_shadow*100:.0f}%、收盘只在区间 {close_pos*100:.0f}% 位置，疑似插针出货")
    # 巨振插针：单根振幅过大且收在低位
    if range_pct >= f.get("pin_range_pct", 8.0) and close_pos <= 0.4:
        traps.append(f"5m 振幅 {range_pct:.1f}% 却收在区间 {close_pos*100:.0f}% 位置，插针风险")
    # 下跌中继：放量但价格在 5m 20 均线下方 → 反抽诱多，不是右侧
    if vol_ratio_5m >= f["surge_5m_vol_mult"] and change_5m >= f["surge_5m_pct"] and not above_ma20_5m:
        traps.append("放量但价格仍在 5m 20 均线下方，属下跌反抽")
    # 做空侧的对称陷阱：长下影 + 收盘回到区间上半部（空头被砸出后拉回，别追空）
    if change_5m <= -f["surge_5m_pct"] and lower_shadow >= 0.5 and close_pos >= 0.5:
        traps.append(f"长下影线，下影占 {lower_shadow*100:.0f}%、收盘回到区间 {close_pos*100:.0f}% 位置，砸盘被买回")
    # 均线上方放量砸盘 → 多头趋势中的洗盘，不追空
    if vol_ratio_5m >= f["surge_5m_vol_mult"] and change_5m <= -f["surge_5m_pct"] and above_ma20_5m:
        traps.append("放量砸盘但价格仍在 5m 20 均线上方，属多头洗盘")

    if not types:
        return None

    recent = k15[-9:-1]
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
        "vol_ratio": vol_ratio,
        "vol_ratio_5m": vol_ratio_5m,
        "vol_ratio_5m_cum": vol_ratio_5m_cum,
        "cum_chg_5m": cum_chg,
        "vol_ratio_4h": vol_ratio_4h,
        "breakout_4h": breakout_4h,
        "hi20_4h": hi20_4h,
        "turnover": turnover,
        "types": types,
        "traps": traps,
        "candle_time": int(k15[-2][0]),
        "hi_24h": float(t["highPrice"]),
        "lo_24h": float(t["lowPrice"]),
        "hi_2h": hi_2h,
        "lo_2h": lo_2h,
        "upper_shadow": upper_shadow,
        "lower_shadow": lower_shadow,
        "breakdown_4h": breakdown_4h,
        "lo20_4h": lo20_4h,
        "close_pos": close_pos,
        "range_pct": range_pct,
        "atr5m": atr5m,
        "above_ma20_5m": above_ma20_5m,
        "ma20_5m": ma20_5m,
        "_k5": k5,
        "_k15": k15,
        "_k4h": k4h,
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
    lookback = int(f["surge_5m_lookback"])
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
        if ratio >= f["surge_5m_vol_mult"] and abs(chg) >= need:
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


def _oi_multi_tf(rows5m: list, rows1d: list, bars: dict) -> dict:
    """把 5m / 1d 两条合约统计序列切成 5m-3根 / 15m-4根 / 4h-3根 / 1d-7根 四个维度。"""
    out: dict = {}
    spans = (
        ("m5", rows5m, bars["m5"]),
        ("m15", rows5m, bars["m15"] * 3),    # 4 根 15m = 12 根 5m
        ("h4", rows5m, bars["h4"] * 12),     # 3 根 4h = 36 根 5m
        ("d1", rows1d, bars["d1"]),
    )
    for key, rows, back in spans:
        if not rows or len(rows) <= back:
            continue
        out[key] = _oi_delta(rows[-1], rows[-1 - back])
    return out


def _smart_money(hit: dict, cfg: dict) -> None:
    """多周期庄家行为分析：5m/15m/4h/1d 量价 + 大户账户比/持仓比同维度变化。"""
    f = cfg["filters"]
    bars = {
        "m5": int(f.get("tf_bars_5m", 3)),
        "m15": int(f.get("tf_bars_15m", 4)),
        "h4": int(f.get("tf_bars_4h", 3)),
        "d1": int(f.get("tf_bars_1d", 7)),
    }
    tf: dict = {}
    for key, kl in (("m5", hit.get("_k5")), ("m15", hit.get("_k15")), ("h4", hit.get("_k4h"))):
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

    names = {"m5": "5m", "m15": "15m", "h4": "4h", "d1": "1d"}
    k_parts = [
        f"{names[k]} {tf[k]['verdict']} {tf[k]['chg']:+.1f}%（{tf[k]['bars']}根·量{tf[k]['vol']:.1f}×）"
        for k in ("m5", "m15", "h4", "d1") if k in tf
    ]

    oi_tf = hit.get("oi_tf") or {}
    l_parts = []
    for k in ("m5", "m15", "h4", "d1"):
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

    h4 = tf.get("h4") or {}
    d1 = tf.get("d1") or {}
    m5 = tf.get("m5") or {}
    m15 = tf.get("m15") or {}
    up_trend = (h4.get("chg", 0) > 0.5) and (d1.get("chg", 0) > 0.5)
    down_trend = (h4.get("chg", 0) < -0.5) and (d1.get("chg", 0) < -0.5)
    m5_chg = m5.get("chg", 0.0)
    m15_chg = m15.get("chg", 0.0)

    bias = 0
    tag = ""
    if up_trend and m5_chg > 0:
        bias, tag = 2, "多周期共振做多（4h/1d 上行 + 5m 顺势）"
    elif down_trend and m5_chg < 0:
        bias, tag = -2, "多周期共振做空（4h/1d 下行 + 5m 顺势）"
    elif up_trend and m5_chg < 0:
        bias, tag = 1, "上升趋势中的回调（4h/1d 仍上行，偏洗盘低吸）"
    elif down_trend and m5_chg > 0:
        bias, tag = -1, "下跌趋势中的反弹（4h/1d 仍下行，偏诱多）"
    elif m5_chg > 0 and m15_chg > 0 and not down_trend:
        bias, tag = 1, "短周期转强（5m/15m 同向上行）"
    elif m5_chg < 0 and m15_chg < 0 and not up_trend:
        bias, tag = -1, "短周期转弱（5m/15m 同向下行）"
    else:
        tag = "多周期方向不一致，无明显庄家动作"

    # 大户账户数 vs 持仓量背离：人多钱少 = 散户接盘，人少钱多 = 大户集中
    h4oi = oi_tf.get("h4") or {}
    acct_d = h4oi.get("acct_d")
    size_d = h4oi.get("size_d")
    diverge = ""
    if acct_d is not None and size_d is not None:
        if acct_d > 0.02 and size_d < -0.02:
            bias -= 1
            diverge = "4h 大户账户数增、持仓量降 → 散户进场接盘、大户减仓，顶部特征"
        elif acct_d < -0.02 and size_d > 0.02:
            bias += 1
            diverge = "4h 大户账户数降、持仓量增 → 大户集中加仓、散户离场，底部特征"
        elif acct_d > 0.02 and size_d > 0.02:
            diverge = "4h 大户账户与持仓同步增 → 集体加仓"
        elif acct_d < -0.02 and size_d < -0.02:
            diverge = "4h 大户账户与持仓同步减 → 集体撤退"

    # 周期相位：1d 看大方向，4h 看当下动作，两者组合出庄家在哪个阶段
    d1_chg = d1.get("chg", 0.0)
    h4_chg = h4.get("chg", 0.0)
    phase = ""
    if d1_chg > 15 and h4_chg < -4:
        phase = "高位派发（1d 已大涨，4h 放量下杀）"
        bias -= 1
    elif d1_chg < -15 and h4_chg > 4:
        phase = "低位反抽（1d 深跌后 4h 放量拉起）"
        bias += 1
    elif d1_chg > 15 and h4_chg > 4:
        phase = "主升加速（1d/4h 同向放量上行）"
    elif d1_chg < -15 and h4_chg < -4:
        phase = "下跌延续（1d/4h 同向放量下行）"
    elif abs(d1_chg) < 8 and abs(h4_chg) < 2:
        phase = "横盘蓄势"

    # 卡片用的一行摘要（4 维 + 大户 4h + 阶段）
    short_k = [
        f"{names[k]} {tf[k]['verdict']}{tf[k]['chg']:+.1f}%"
        for k in ("m5", "m15", "h4", "d1") if k in tf
    ]
    short = "｜".join(short_k)
    h4seg = oi_tf.get("h4") or {}
    if h4seg.get("acct") is not None or h4seg.get("size") is not None:
        seg = "大户4h "
        seg += f"账户{h4seg['acct']:.2f}" if h4seg.get("acct") is not None else "账户-"
        if h4seg.get("acct_d") is not None:
            seg += f"({h4seg['acct_d']:+.2f})"
        seg += f"/持仓{h4seg['size']:.2f}" if h4seg.get("size") is not None else "/持仓-"
        if h4seg.get("size_d") is not None:
            seg += f"({h4seg['size_d']:+.2f})"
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
                    "short": hit.get("smart_short") or "", "tf": tf, "oi_tf": oi_tf}


def _adaptive_pct(closed: list, f: dict) -> float:
    """按该币自身近期波动率给 5m 异动门槛：静市用低门槛，躁动用高门槛。"""
    base = float(f.get("surge_5m_pct", 0.8))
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
    need = _avg(vals) * float(f.get("surge_5m_sigma", 3.0))
    return max(base * 0.5, min(base * 1.5, need))


def five_min_trigger(cfg: dict, k5: list) -> dict | None:
    """第一层漏斗：只看 5m 量价，不达标直接丢，省掉后续所有请求与算力。"""
    f = cfg["filters"]
    lookback = int(f["surge_5m_lookback"])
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
    if ratio >= f["surge_5m_vol_mult"] and abs(change) >= need:
        return {"change_5m": change, "vol_ratio_5m": ratio, "mode": "single"}

    # 慢速行情：单根不够猛，但连续几根持续放量同向推进，也算异动
    n = int(f.get("surge_5m_cum_bars", 3))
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
            if cum_ratio >= f.get("surge_5m_cum_vol_mult", 1.6) and abs(cum_chg) >= need * f.get("surge_5m_cum_pct_mult", 1.5):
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
            k5 = fetch_klines(c2, "BTCUSDT", "5m", 3)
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
    coarse = [t for t in tickers if passes_coarse_filter(t, cfg)]
    raw_n = len(coarse)

    # 可下单白名单：只留币安/欧易/Bybit 真能交易的币（小所独有币一律不推）
    if f.get("tradable_required", True):
        allowed = fetch_tradable(cfg)
        if allowed:
            dropped = [t["symbol"] for t in coarse if t["symbol"] not in allowed]
            coarse = [t for t in coarse if t["symbol"] in allowed]
            if dropped:
                print(f"  白名单剔除 {len(dropped)} 个（币安/欧易/Bybit 都没有）："
                      + "、".join(dropped[:8]) + ("…" if len(dropped) > 8 else ""))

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
    if limit > 0:
        coarse = coarse[:limit]

    funnel = bool(f.get("funnel_enabled", True))
    stats = {"coarse": len(coarse), "triggered": 0, "analysed": 0, "raw": raw_n}
    hits: list[dict] = []

    # 第一层漏斗并发拉 5m K 线（顺序拉 100+ 个币太慢，会拖垮 5 分钟一轮的 cron）
    def _pull(t: dict):
        try:
            return t, fetch_klines(cfg, t["symbol"], "5m", 40)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 拉取 {t['symbol']} 5m K线失败：{err}")
            return t, None

    workers = max(1, int(f.get("funnel_workers", 8)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        prefetched = list(pool.map(_pull, coarse))

    for t, k5 in prefetched:
        sym = t["symbol"]
        base = sym[: -len(cfg["market"]["quote_asset"])]
        mcap = (market_map.get(base) or {}).get("market_cap") or None
        if not k5:
            continue

        # 第一层：5m 量价不达标 → 直接跳过，不拉 15m/4h、不体检、不搜消息
        if funnel and not five_min_trigger(cfg, k5):
            continue
        stats["triggered"] += 1

        try:
            k15 = fetch_klines(cfg, sym, "15m", 100)
            k4h = fetch_klines(cfg, sym, "4h", 40)
        except Exception as err:  # noqa: BLE001
            print(f"  [warn] 拉取 {sym} K线失败：{err}")
            continue
        hit = analyse_symbol(t, k15, k5, k4h, cfg, mcap)
        if hit:
            hits.append(hit)
            stats["analysed"] += 1

    hits.sort(key=lambda x: abs(x["change_15m"]), reverse=True)
    RUN_STATS.update({"skip": False, "coarse": stats["coarse"], "triggered": stats["triggered"],
                      "analysed": stats["analysed"]})
    print(
        f"漏斗：粗筛 {stats['coarse']}（原始 {stats.get('raw', stats['coarse'])}） → 5m 触发 {stats['triggered']}"
        f" → 成立 {stats['analysed']}（拦截 {stats['coarse'] - stats['triggered']} 个）"
    )
    return hits


# ---------------------------------------------------------------------------
# 合约安全体检（GoPlus）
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
            params={"contract": f"{base}_USDT", "interval": "5m", "limit": 144},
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
                return {
                    "change_pct": (seq[-1] / seq[0] - 1) * 100,
                    "source": "Gate",
                    "rows5m": rows,
                    "rows1d": rows1d,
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
            "m5": int(cfg["filters"].get("tf_bars_5m", 3)),
            "m15": int(cfg["filters"].get("tf_bars_15m", 4)),
            "h4": int(cfg["filters"].get("tf_bars_4h", 3)),
            "d1": int(cfg["filters"].get("tf_bars_1d", 7)),
        }
        hit["oi_tf"] = _oi_multi_tf(oi["rows5m"], oi.get("rows1d") or [], bars)
    hit["liq_long_usd"] = oi.get("long_liq_usd")
    hit["liq_short_usd"] = oi.get("short_liq_usd")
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


def _stop_price(entry: float, direction: str, hit: dict, f: dict) -> tuple[float, float]:
    """止损：结构位（2h 高低点）与 1.2×ATR 取更宽的一侧，再按 max_stop_pct 兜底。"""
    atr = float(hit.get("atr5m") or 0.0)
    cap = float(f.get("max_stop_pct", 12.0))
    if direction == "做多":
        stop = min(entry - 1.2 * atr, hit["lo_2h"]) if atr > 0 else hit["lo_2h"]
        stop = max(stop, entry * (1 - cap / 100))
    else:
        stop = max(entry + 1.2 * atr, hit["hi_2h"]) if atr > 0 else hit["hi_2h"]
        stop = min(stop, entry * (1 + cap / 100))
    if entry <= 0:
        return stop, 0.0
    return stop, (stop / entry - 1) * 100


def _entry_zone(hit: dict, direction: str, f: dict, sup: float = 0.0, res: float = 0.0) -> tuple[float, float, str]:
    """限价挂单区间：永远不追现价，只在关键位（支撑/阻力/均线）上挂。返回 (下沿, 上沿, 依据)。"""
    price = float(hit["price"])
    atr = float(hit.get("atr5m") or 0.0) or price * 0.004
    ma20 = float(hit.get("ma20_5m") or 0.0)
    lo2, hi2 = float(hit["lo_2h"]), float(hit["hi_2h"])
    depth = float(f.get("entry_depth_atr", 1.2))  # 区间最深回撤（ATR 倍数）

    if direction == "做多":
        # 锚点优先级：关键支撑 > 5m 20MA > 2h 低点；锚点必须在现价下方
        cands = [x for x in (sup, ma20, lo2) if 0 < x < price]
        anchor = max(cands) if cands else price - atr
        why = "关键支撑" if sup and abs(anchor - sup) < 1e-9 else ("5m 20MA" if ma20 and abs(anchor - ma20) < 1e-9 else "2h 低点")
        top = min(price - 0.15 * atr, anchor + 0.25 * atr)
        bottom = max(anchor - 0.4 * atr, price - depth * atr)
        if bottom >= top:
            bottom = top - 0.4 * atr
        # 关键位离现价太远（等回踩等不到），把区间拉近到 max_entry_gap_pct 以内
        gap_cap = float(f.get("max_entry_gap_pct", 2.5)) / 100.0
        if price > 0 and (price - top) / price > gap_cap:
            why = f"贴近现价（原{why}距 {(price - top) / price * 100:.1f}%，太远等不到）"
            top = price * (1 - gap_cap * 0.4)
            bottom = price * (1 - gap_cap)
        return bottom, top, why

    # 做空：锚点优先级 关键阻力 > 5m 20MA > 2h 高点；锚点必须在现价上方
    cands = [x for x in (res, ma20, hi2) if x > price]
    anchor = min(cands) if cands else price + atr
    why = "关键阻力" if res and abs(anchor - res) < 1e-9 else ("5m 20MA" if ma20 and abs(anchor - ma20) < 1e-9 else "2h 高点")
    bottom = max(price + 0.15 * atr, anchor - 0.25 * atr)
    top = min(anchor, price + depth * atr)
    if top <= bottom:
        top = bottom + 0.4 * atr
    gap_cap = float(f.get("max_entry_gap_pct", 2.5)) / 100.0
    if price > 0 and (bottom - price) / price > gap_cap:
        why = f"贴近现价（原{why}距 {(bottom - price) / price * 100:.1f}%，太远等不到）"
        bottom = price * (1 + gap_cap * 0.4)
        top = price * (1 + gap_cap)
    return bottom, top, why


def _key_levels(hit: dict, direction: str) -> tuple[float, float, str]:
    """关键位：做多给支撑（破了就走）+ 阻力（站上才算右侧确认）；做空反之。"""
    price = float(hit["price"])
    lo2, hi2 = float(hit["lo_2h"]), float(hit["hi_2h"])
    if direction == "做多":
        sup = float(hit.get("hi20_4h") or 0.0) if hit.get("breakout_4h") else lo2
        if sup <= 0 or sup > price:
            sup = lo2
        res = hi2 if hi2 > price else float(hit.get("hi_24h") or price * 1.02)
        return sup, res, f"支撑 {fmt_price(sup)}（{'前高转支撑' if hit.get('breakout_4h') else '2h 低点'}）/ 阻力 {fmt_price(res)}"
    res = float(hit.get("lo20_4h") or 0.0) if hit.get("breakdown_4h") else hi2
    if res <= 0 or res < price:
        res = hi2
    sup = lo2 if lo2 < price else float(hit.get("lo_24h") or price * 0.98)
    return sup, res, f"阻力 {fmt_price(res)}（{'前低转阻力' if hit.get('breakdown_4h') else '2h 高点'}）/ 支撑 {fmt_price(sup)}"


def _stop_from_zone(z_low: float, z_high: float, direction: str, hit: dict, f: dict) -> tuple[float, float]:
    """止损放在挂单区外侧的结构位之后，再按 max_stop_pct 兜底。"""
    atr = float(hit.get("atr5m") or 0.0) or (z_low * 0.004)
    cap = float(f.get("max_stop_pct", 12.0))
    mid = (z_low + z_high) / 2
    if direction == "做多":
        sup = float(hit.get("hi20_4h") or 0.0) if hit.get("breakout_4h") else float(hit["lo_2h"])
        sup = sup if 0 < sup < z_low else z_low
        raw = min(z_low - 0.5 * atr, sup - 1.0 * atr)
        stop = max(raw, mid * (1 - cap / 100))
    else:
        res = float(hit.get("lo20_4h") or 0.0) if hit.get("breakdown_4h") else float(hit["hi_2h"])
        res = res if res > z_high else z_high
        raw = max(z_high + 0.5 * atr, res + 1.0 * atr)
        stop = min(raw, mid * (1 + cap / 100))
    if mid <= 0:
        return stop, 0.0
    # 结构止损太近时按噪音下限放宽：否则 0.4% 的止损在 5m 噪音里必被打掉
    floor_pct = float(f.get("min_stop_pct", 0.8))
    floor_atr = float(f.get("min_stop_atr_mult", 1.2)) * atr / mid * 100
    min_pct = max(floor_pct, floor_atr)
    if abs((stop / mid - 1) * 100) < min_pct:
        stop = mid * (1 - min_pct / 100) if direction == "做多" else mid * (1 + min_pct / 100)
    # 结构止损太远时改用 ATR 基准：短线扛 10% 的止损没有意义，5m 级别 2-5% 才是合理量级
    soft_cap = float(f.get("max_stop_soft_pct", 5.0))
    atr_pct = atr / mid * 100 if mid > 0 else 1.0
    dist_pct = abs((stop / mid - 1) * 100) if mid > 0 else 0.0
    limit_pct = min(soft_cap, max(2.0, 3.0 * atr_pct))
    if dist_pct > limit_pct:
        stop = mid * (1 - limit_pct / 100) if direction == "做多" else mid * (1 + limit_pct / 100)
    return stop, (stop / mid - 1) * 100


def _short_term(hit: dict, cfg: dict) -> tuple[str, str]:
    """短期（1 日内）：依据事实判做多/做空，给入场价 + ATR 止损 + 能不能现在进。"""
    f = cfg["filters"]
    btc = hit.get("btc") or {}
    if btc.get("risk_off") and hit.get("change_15m", 0) >= 0:
        return "观望", f"放弃（BTC 1h {btc.get('chg_1h', 0):+.1f}% 急跌，山寨做多假突破高发）"

    direction, reason = decide_direction(hit)
    if direction == "观望":
        return "观望", reason

    fr = hit.get("funding_rate")
    if fr is not None and direction == "做多" and fr >= 0.001:
        return "观望", f"放弃（费率 {fr*100:.3f}% 多头极度拥挤，做多易被反杀）"
    if fr is not None and direction == "做空" and fr <= -0.001:
        return "观望", f"放弃（费率 {fr*100:.3f}% 空头极度拥挤，做空易被轧空）"

    if direction == "做多":
        if hit["change_24h"] >= f["max_chase_24h_pct"]:
            return "观望", f"不追高（24h 已涨 {hit['change_24h']:.0f}%），等回踩 {fmt_price(hit['lo_2h'])}"
        if hit["change_5m"] >= f["max_5m_pump_pct"]:
            return "观望", f"等回踩（单根 5m 已涨 {hit['change_5m']:.1f}%，追进去容易被套）"
        if hit["change_24h"] <= -25 and not hit.get("breakout_4h"):
            return "观望", f"不接刀（24h 跌 {abs(hit['change_24h']):.0f}%，缩量反抽不是右侧）"
        if not hit.get("above_ma20_5m") and not hit.get("breakout_4h"):
            return "观望", "价格仍在 5m 20 均线下方，右侧没成立"
    else:  # 做空
        if hit["change_24h"] <= -f["max_dump_24h_pct"]:
            return "观望", f"不追杀（24h 已跌 {abs(hit['change_24h']):.0f}%，低位做空赔率差），等反抽 {fmt_price(hit['hi_2h'])}"
        if hit["change_5m"] <= -f["max_5m_pump_pct"]:
            return "观望", f"等反抽（单根 5m 已跌 {abs(hit['change_5m']):.1f}%，追空容易被打脸）"
        if hit["change_24h"] >= 25 and not hit.get("breakdown_4h"):
            return "观望", f"不摸顶（24h 涨 {hit['change_24h']:.0f}%，没有 4h 破位不做空）"
        if hit.get("above_ma20_5m") and not hit.get("breakdown_4h"):
            return "观望", "价格还在 5m 20 均线上方，做空右侧没成立"

    sup, res, level_txt = _key_levels(hit, direction)
    z_low, z_high, basis = _entry_zone(hit, direction, f, sup, res)
    stop, sl_pct = _stop_from_zone(z_low, z_high, direction, hit, f)
    price = float(hit["price"])
    inside = z_low <= price <= z_high
    hit["plan_entry_low"] = z_low
    hit["plan_entry_high"] = z_high
    hit["plan_stop"] = stop
    hit["plan_stop_pct"] = sl_pct
    hit["plan_basis"] = basis
    # 目标位：1R / 2R（R = 止损距离）
    _risk = abs(z_high - stop) if direction == "做多" else abs(stop - z_low)
    _base_px = z_high if direction == "做多" else z_low
    if direction == "做多":
        hit["plan_tp1"] = _base_px + _risk
        hit["plan_tp2"] = _base_px + 2 * _risk
    else:
        hit["plan_tp1"] = _base_px - _risk
        hit["plan_tp2"] = _base_px - 2 * _risk
    if direction == "做多":
        how = "现价已在区间，挂区间内限价" if inside else "等回踩挂单，不追现价"
        chase = f"放量站稳 {fmt_price(res)} 才算右侧确认，可直接追；跌破 {fmt_price(sup)} 结构走坏，撤单"
    else:
        how = "现价已在区间，挂区间内限价" if inside else "等反抽挂单，不追现价"
        chase = f"放量站上 {fmt_price(res)} 就撤单（结构转强）；跌破 {fmt_price(sup)} 才确认右侧"
    return direction, (
        f"挂单 {fmt_price(z_low)}–{fmt_price(z_high)}（{basis}）"
        f"｜止损 {fmt_price(stop)}（{sl_pct:+.1f}%）"
        f"｜{level_txt}｜{how}｜{chase}｜挂单 {int(f.get('order_ttl_min', 60))} 分钟不成交就撤｜{reason}"
    )


def _position_plan(hit: dict, cfg: dict) -> str:
    """仓位计划：总仓位占本金多少 + 分几批 + 每批多少 + 止损/滑点 + 开几倍杠杆。

    风控优先：先按胜率给基准仓位，再乘风险系数（振幅/流动性/深夜/逆势），
    最后用"满仓打止损亏损不超过本金 X%"反推上限——仓位是风险算出来的，不是感觉出来的。
    """
    f = cfg["filters"]
    if not f.get("position_plan_enabled", True):
        return ""
    direction = hit.get("st_dir")
    if direction not in ("做多", "做空"):
        return ""

    wr = hit.get("winrate") or 0
    tiers = f.get("position_tiers") or [[90, 30], [85, 25], [80, 20], [75, 15], [70, 10], [65, 6]]
    base_pct = 0.0
    for th, pct in tiers:
        if wr >= th:
            base_pct = float(pct)
            break
    if base_pct <= 0:
        base_pct = max(3.0, round(wr / 10.0, 1))   # 未达最低档给个象征性小仓

    # 风险系数
    coefs: list[str] = []
    mult = 1.0
    amp = abs(hit.get("change_24h") or 0)
    if amp > 35:
        mult *= 0.7
        coefs.append("振幅过大×0.7")
    qv = hit["quote_volume_24h"]
    if qv < 5e6:
        mult *= 0.6
        coefs.append("流动性差×0.6")
    night_hours = f.get("low_liquidity_utc_hours") or []
    if datetime.now(timezone.utc).hour in night_hours:
        mult *= 0.7
        coefs.append("深夜薄盘×0.7")
    lt_dir = hit.get("lt_dir")
    if (lt_dir == "看多" and direction == "做空") or (lt_dir == "看空" and direction == "做多"):
        mult *= 0.6
        coefs.append("逆势短打×0.6")

    total_pct = base_pct * mult
    sl_pct = abs(hit.get("plan_stop_pct") or 3.0)
    risk_cap = float(f.get("position_max_risk_pct", 1.5))
    capped = False
    if sl_pct > 0 and total_pct * sl_pct / 100.0 > risk_cap:
        total_pct = risk_cap / sl_pct * 100.0
        capped = True
    total_pct = max(1.0, round(total_pct, 1))

    # 分 3 批：做多从区间上沿往下买，做空从区间下沿往上卖
    z_low = float(hit.get("plan_entry_low") or hit["price"])
    z_high = float(hit.get("plan_entry_high") or hit["price"])
    mid = (z_low + z_high) / 2
    batches = f.get("position_batches") or [0.4, 0.35, 0.25]
    prices = [z_high, mid, z_low] if direction == "做多" else [z_low, mid, z_high]
    parts = []
    for i, w in enumerate(batches):
        px = prices[i] if i < len(prices) else prices[-1]
        parts.append(f"{w*100:.0f}%（本金 {total_pct*w:.1f}%）@{fmt_price(px)}")
    batches_txt = f"分 {len(batches)} 批：" + "、".join(parts)

    loss_pct = total_pct * sl_pct / 100.0
    slip_cap = qv * float(f.get("position_pct_of_volume", 0.005))
    head = (
        f"总仓 {total_pct:.1f}% 本金（胜率 {wr}%→基准 {base_pct:.0f}%"
        + (f"×{mult:.2f}" if coefs else "")
        + "）"
    )
    if coefs:
        head += "｜" + "、".join(coefs)
    if capped:
        head += f"｜受单笔亏损 ≤{risk_cap}% 本金约束已压缩"

    body = (
        f"{head}｜{batches_txt}"
        f"｜止损 {sl_pct:.1f}% → 满仓打止损亏 {loss_pct:.2f}% 本金"
        f"｜滑点上限 ${human_amount(slip_cap)}（24h 额×0.5%）"
    )

    # 杠杆建议：爆仓距离 ≥ 3× 止损距离才安全，实际取安全杠杆的 1/2，且不超过 10x（逐仓）
    lev_safe = int(100 / max(0.1, sl_pct * float(f.get("lev_safety_mult", 3))))
    lev = max(1, min(lev_safe // 2 if lev_safe >= 4 else lev_safe, int(f.get("lev_max", 10))))
    liq_pct = 100.0 / lev
    body += (
        f"｜杠杆 {lev}x 逐仓（止损 {sl_pct:.1f}%，该杠杆爆仓距离约 {liq_pct:.1f}%，"
        f"是止损的 {liq_pct / max(0.1, sl_pct):.1f} 倍；安全上限 {lev_safe}x，不要超过）"
    )
    hit["plan_total_pct"] = total_pct
    hit["plan_lev"] = lev
    hit["plan_lev_safe"] = lev_safe
    return body
    return body


def _long_view(hit: dict, daily: dict | None) -> tuple[str, str]:
    """长期（1-2 周）：先按位置/结构判吸筹 or 派发，再用多周期庄家行为加权修正。"""
    pos = None
    if daily and daily["hi"] > daily["lo"]:
        pos = (hit["price"] - daily["lo"]) / (daily["hi"] - daily["lo"])
        hit["pos_20d"] = pos
    if hit.get("breakout_4h"):
        lt_dir, stage = "看多", "吸筹完成、右侧突破"
    elif hit.get("breakdown_4h"):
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
        lt_dir, stage = "看多", "吸筹 · 4h 结构偏强，日线数据缺失"
    else:
        lt_dir, stage = "看空", "派发 · 4h 结构偏弱，日线数据缺失"

    # ---- 庄家行为加权（1d 放量方向 / 4h 当下动作 / 大户持仓趋势）----
    sm = hit.get("smart") or {}
    tf = sm.get("tf") or {}
    d1 = tf.get("d1") or {}
    h4 = tf.get("h4") or {}
    d1_chg = float(d1.get("chg") or 0.0)
    d1_vol = float(d1.get("vol") or 0.0)
    h4_chg = float(h4.get("chg") or 0.0)
    h4_vol = float(h4.get("vol") or 0.0)
    h4oi = (sm.get("oi_tf") or {}).get("h4") or {}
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


def assess_guru(hit: dict, cfg: dict) -> None:
    """胜率模型（0-100）：量价 35 + 合约 25 + 消息 20 + 位置风险 20。

    数据缺失的维度从分母里剔除（重新归一化），避免"取不到消息就永远不及格"。
    """
    f = cfg["filters"]
    notes: list[str] = []

    # 先定方向，后面的每个维度都要和方向比对（顺势加分、逆势归零）
    hit["st_dir"], hit["st_plan"] = _short_term(hit, cfg)
    direction = hit["st_dir"]

    daily = fetch_daily_stats(cfg, hit["symbol"])
    pos = None
    if daily and daily["hi"] > daily["lo"]:
        pos = (hit["price"] - daily["lo"]) / (daily["hi"] - daily["lo"])
        hit["pos_20d"] = pos

    missing = 0          # 缺失维度的满分之和
    parts: dict[str, str] = {}

    # ---------- A 量价结构 35 = 量能 12 + 结构 13 + 5m 量能 5 + 换手 5 ----------
    if daily and daily["vol_avg"] > 0:
        ratio = hit["quote_volume_24h"] / daily["vol_avg"]
        hit["vol_vs_20d"] = ratio
        if ratio >= 2:
            vol_score = 12
        elif ratio >= 1.5:
            vol_score = 10
        elif ratio >= 1.0:
            vol_score = 7
        elif ratio >= 0.7:
            vol_score = 4
        else:
            vol_score = 2
        vol_txt = f"量能 {ratio:.2f}×20日均量"
        if ratio >= 10:
            vol_txt += "（当心刚上币/已爆量）"
    else:
        hit["vol_vs_20d"] = None
        vol_score = 0
        missing += 12
        vol_txt = "量能 数据缺失"
        notes.append("20 日均量数据缺失")

    align_raw, align_txt = _vp_align(hit, direction)
    struct_score = {20: 13, 12: 8, 8: 5, 0: 0}.get(align_raw, 5)

    vr5 = max(hit.get("vol_ratio_5m") or 0, (hit.get("vol_ratio_5m_cum") or 0) * 0.9)
    v5_score = 5 if vr5 >= 3 else (4 if vr5 >= 2 else (3 if vr5 >= 1.5 else (2 if vr5 >= 1 else 1)))

    turnover = hit.get("turnover")
    if turnover:
        turn_score = 5 if turnover >= 20 else (4 if turnover >= 10 else (3 if turnover >= 5 else 1))
        turn_txt = f"换手 {turnover:.0f}%"
    else:
        turn_score = 0
        missing += 5
        turn_txt = "换手 数据缺失"

    score_vp = vol_score + struct_score + v5_score + turn_score
    parts["量价"] = f"{score_vp}/35（{vol_txt} + {align_txt} + 5m量 {vr5:.1f}× + {turn_txt}）"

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

    # ---------- C 消息 20 ----------
    level = hit.get("news_level") or "无"
    resonance = hit.get("resonance") or ""
    if not hit.get("news_ok"):
        news_score = 0
        missing += 20
        news_txt = "消息 数据缺失"
        notes.append("消息源数据缺失")
    elif resonance in ("强烈做多", "强烈做空"):
        same = (resonance == "强烈做多" and direction == "做多") or (resonance == "强烈做空" and direction == "做空")
        if same:
            news_score, news_txt = 20, f"消息 {level} 与方向共振"
        elif direction == "观望":
            news_score, news_txt = 12, f"消息 {level}"
        else:
            news_score, news_txt = 0, f"消息 {level} 与方向相悖"
    elif resonance in ("诱多风险", "诱空风险"):
        news_score, news_txt = 0, f"消息 {resonance}"
    elif level in ("重大利好", "重大利空"):
        same = (level == "重大利好" and direction == "做多") or (level == "重大利空" and direction == "做空")
        news_score, news_txt = (16, f"消息 {level} 顺向") if same else (0, f"消息 {level} 与方向相悖")
    elif level == "多空交织":
        news_score, news_txt = 8, "消息 多空交织"
    elif level == "一般":
        news_score, news_txt = 12, "消息 有相关报道"
    else:
        news_score, news_txt = 6, "消息 24h 内无对应快讯"
    parts["消息"] = f"{news_score}/20（{news_txt}）"

    # ---------- D 位置与风险 20 = 位置 8 + 幅度 6 + 流动性 6 ----------
    if pos is None:
        pos_score = 0
        missing += 8
        pos_txt = "20 日位置 数据缺失"
    elif direction == "做多":
        pos_score = 8 if pos <= 0.3 else (7 if pos <= 0.5 else (5 if pos <= 0.7 else (3 if pos <= 0.85 else 1)))
        pos_txt = f"20 日位置 {pos*100:.0f}%"
    elif direction == "做空":
        pos_score = 8 if pos >= 0.7 else (7 if pos >= 0.5 else (5 if pos >= 0.3 else (3 if pos >= 0.15 else 1)))
        pos_txt = f"20 日位置 {pos*100:.0f}%"
    else:
        pos_score, pos_txt = 4, f"20 日位置 {pos*100:.0f}%"

    ch24 = abs(hit.get("change_24h") or 0)
    amp_score = 6 if ch24 <= 10 else (5 if ch24 <= 20 else (3 if ch24 <= 35 else (1 if ch24 <= 50 else 0)))
    amp_txt = f"24h 振幅 {ch24:.0f}%"

    qv = hit["quote_volume_24h"]
    liq_score = 6 if qv >= 5e7 else (5 if qv >= 2e7 else (4 if qv >= 1e7 else (3 if qv >= 5e6 else 2)))
    liq_txt = f"24h 额 ${human_amount(qv)}"

    score_pos = pos_score + amp_score + liq_score
    parts["位置"] = f"{score_pos}/20（{pos_txt}、{amp_txt}、{liq_txt}）"

    # ---------- 汇总（缺失维度重新归一化）----------
    raw = score_vp + score_oi + news_score + score_pos
    denom = max(1, 100 - missing)
    hit["winrate"] = int(round(raw / denom * 100))
    hit["winrate_raw"] = raw
    hit["winrate_denom"] = denom
    hit["score_parts"] = parts
    detail = "；".join(parts.values())
    if missing:
        detail += f"（已剔除 {missing} 分缺失维度，按 {denom} 分制折算）"
    hit["winrate_detail"] = detail
    hit["winrate_brief"] = " · ".join(
        f"{name} {v.split('/')[0]}/{v.split('/')[1].split('（')[0]}"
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
    hit["lt_dir"], hit["lt_stage"] = _long_view(hit, daily)

    # 核心逻辑：一句话，只用已拿到的数据
    logic: list[str] = []
    if hit.get("breakout_4h"):
        logic.append(f"4h 放量突破 20 根高点（量 {hit['vol_ratio_4h']:.1f}×）")
    elif hit.get("breakdown_4h"):
        logic.append(f"4h 放量破 20 根低点（量 {hit['vol_ratio_4h']:.1f}×）")
    elif any(str(t).startswith("连续放量") for t in hit["types"]):
        logic.append(
            f"5m 连续 {int(f.get('surge_5m_cum_bars', 3))} 根累计放量 "
            f"{hit.get('vol_ratio_5m_cum', 0):.1f}×、累计 {hit.get('cum_chg_5m', 0):+.1f}%"
        )
    elif hit.get("vol_ratio_5m", 0) >= f["surge_5m_vol_mult"]:
        c5v = hit.get("change_5m", 0)
        word = "拉升" if c5v >= 0.5 else ("砸盘" if c5v <= -0.5 else "异动")
        logic.append(f"5m 放量 {hit['vol_ratio_5m']:.1f}× {word} {c5v:+.1f}%")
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
        logic.append(f"庄家{stage_word}迹象，但短期不满足入场条件，观望")
    elif hit["lt_dir"] == "看多" and hit["st_dir"] == "做空":
        logic.append("低位吸筹阶段的砸盘洗盘，短线偏空但空间有限，轻仓快进快出")
    elif hit["lt_dir"] == "看空" and hit["st_dir"] == "做多":
        logic.append("高位派发阶段的超跌反抽，多头只能短打，不宜恋战")
    elif hit["st_dir"] == "做多":
        logic.append(f"庄家{stage_word}明显，短期顺势做多")
    else:
        logic.append(f"庄家{stage_word}明显，短期顺势做空")
    hit["logic"] = "，".join(logic) + "。"
    hit["plan"] = _position_plan(hit, cfg)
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
    strong_l = any(t in types for t in ("右侧突破（4h）", "短线异动（5m放量）", "底部放量"))
    strong_s = any(t in types for t in ("右侧破位（4h）", "短线砸盘（5m放量）", "放量下跌"))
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

    if "右侧突破（4h）" in types:
        lp += 3
        why_l.append(f"4h 突破 20 根高点（量 {hit.get('vol_ratio_4h', 0):.1f}×）")
    if "右侧破位（4h）" in types:
        sp += 3
        why_s.append(f"4h 破 20 根低点（量 {hit.get('vol_ratio_4h', 0):.1f}×）")
    if "短线异动（5m放量）" in types:
        lp += 2
        why_l.append(f"5m 放量 {hit.get('vol_ratio_5m', 0):.1f}× 拉升 {hit.get('change_5m', 0):+.1f}%")
    if "短线砸盘（5m放量）" in types:
        sp += 2
        why_s.append(f"5m 放量 {hit.get('vol_ratio_5m', 0):.1f}× 砸盘 {hit.get('change_5m', 0):+.1f}%")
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
    if resonance == "诱多风险":
        return "观望", "有消息没放量，警惕诱多"
    if resonance == "诱空风险":
        return "观望", "利空但价格抗跌，警惕诱空"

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


def build_advice(hit: dict) -> str:
    direction, why = decide_direction(hit)
    hit["direction"] = direction
    hi = fmt_price(hit["hi_2h"])
    lo = fmt_price(hit["lo_2h"])

    if hit.get("risk_high"):
        action = "不参与"
    elif direction == "做多" and "缩量假跌" in hit["types"]:
        action = f"等放量收回 {hi} 再轻仓试多，跌破 {lo} 离场"
    elif direction == "做多":
        action = f"突破 {hi} 追多，回踩 {lo} 不破可接，跌破 {lo} 止损"
    elif direction == "做空":
        action = f"跌破 {lo} 追空，反弹 {hi} 承压可空，站上 {hi} 止损"
    else:
        action = f"不进场，站上 {hi} 再偏多、跌破 {lo} 再偏空"
    return f"{direction}｜{why}。{action}。"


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
    cooldown = cfg["dedup"]["cooldown_hours"] * 3600
    now = time.time()
    pushed = state.setdefault("pushed", {})

    for sym in [s for s, ts in pushed.items() if now - ts > cooldown]:
        pushed.pop(sym, None)

    fresh: list[dict] = []
    for h in hits:
        if now - pushed.get(h["symbol"], 0) < cooldown:
            continue
        fresh.append(h)
        pushed[h["symbol"]] = now
    return fresh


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


def render_advice(hit: dict) -> str:
    """方向单独上色：做多红、做空绿、观望灰。"""
    text = build_advice(hit)
    direction = hit.get("direction", "")
    if not direction:
        return text
    rest = text[len(direction):].lstrip("｜")
    if direction == "做多":
        head = "<font color='red'>**做多**</font>"
    elif direction == "做空":
        head = "<font color='green'>**做空**</font>"
    else:
        head = "<font color='grey'>**观望**</font>"
    return f"{head}｜{rest}"


def _dir_html(direction: str) -> str:
    if direction == "做多":
        return "<font color='green'>**做多**</font>"
    if direction == "做空":
        return "<font color='red'>**做空**</font>"
    return "<font color='grey'>**观望**</font>"


def build_card_object(hits: list[dict], keyword: str, compact: bool = False) -> dict:
    """飞书卡片：每个币 6 行以内，先给能直接下单的东西，再给依据。"""
    blocks: list[str] = []
    for h in hits:
        risk_line = ""
        if h.get("risk_high"):
            risk_line = f"\n**【风控】**：<font color='red'>**{h.get('risk_level')}（高危，不参与）**</font>"
        elif h.get("risk_level") == "警惕增发":
            risk_line = f"\n**【风控】**：<font color='orange'>**警惕增发**</font>"

        d = h.get("st_dir") or "观望"
        lt = h.get("lt_dir") or "-"
        lt_stage = h.get("lt_stage") or ""
        brief = "" if compact else f"（{h.get('winrate_brief') or ''}）"
        head2 = (
            f"**【方向】** {_dir_html(d)} · 胜率 {h.get('winrate', '-')}%{brief}"
            f" · 长期 {lt}（{lt_stage}）"
        )

        if d in ("做多", "做空"):
            plan_line = (
                f"**【入场】** 限价 {fmt_price(h.get('plan_entry_low') or h['price'])}"
                f"–{fmt_price(h.get('plan_entry_high') or h['price'])}"
                f"（{h.get('plan_basis') or '关键位'}）"
                f"｜**止损** {fmt_price(h.get('plan_stop') or h['price'])}"
                f"（{h.get('plan_stop_pct', 0):+.1f}%）"
                f"｜**目标** {fmt_price(h.get('plan_tp1') or h['price'])}"
                f" / {fmt_price(h.get('plan_tp2') or h['price'])}（1R/2R）"
            )
            lev = h.get("plan_lev") or 1
            tp = h.get("plan_total_pct") or 0
            sl = abs(h.get("plan_stop_pct") or 0)
            pos_line = (
                f"**【仓位】** 总仓 {tp:.1f}% 本金 × {lev}x 逐仓"
                f"｜单笔最大亏 {tp * sl / 100:.2f}% 本金"
                f"｜挂单 {int(60)} 分钟不成交就撤"
            )
        else:
            plan_line = f"**【入场】** 观望：{h.get('st_plan', '')[:60]}"
            pos_line = ""

        sm = (h.get("smart") or {}).get("short") or h.get("smart_short") or ""
        cseg = []
        if h.get("oi_change") is not None:
            cseg.append(f"OI {h['oi_change']:+.1f}%")
        if h.get("funding_rate") is not None:
            cseg.append(f"费率 {h['funding_rate'] * 100:.3f}%")
        if h.get("top_lsr") is not None:
            cseg.append(f"多空比 {h['top_lsr']:.2f}")
        sm_line = ""
        if sm or cseg:
            sm_line = "\n**【庄家】**：" + sm + (("　" + "·".join(cseg)) if cseg else "")

        logic = h.get("logic") or ""
        if len(logic) > 110:
            logic = logic[:110] + "…"
        btc = h.get("btc") or {}
        if btc.get("risk_off"):
            logic = f"BTC 1h {btc.get('chg_1h', 0):+.1f}% 急跌，山寨做多假突破高发；" + logic

        blocks.append(
            f"**{h['base']} / {h['symbol']}**　现价 `{fmt_price(h['price'])}`　24h {h.get('change_24h', 0):+.1f}%\n"
            + head2
            + "\n" + plan_line
            + sm_line
            + (("\n" + pos_line) if pos_line else "")
            + f"\n**【一句话】**：{logic}"
            + risk_line
        )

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
        "header": {"template": tpl, "title": {"tag": "plain_text", "content": f"{keyword}｜庄家行为分析"}},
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
def main() -> int:
    parser = argparse.ArgumentParser(description="山寨币异动监控 → 飞书推送 v2")
    parser.add_argument("--dry-run", action="store_true", help="只打印，不推送、不写状态")
    parser.add_argument("--config", help="配置文件路径")
    parser.add_argument("--no-enrich", action="store_true", help="跳过合约体检/新闻/换手率")
    parser.add_argument("--test-push", action="store_true", help="发一张测试卡片验证通道，不拉行情")
    parser.add_argument("--debug-scores", action="store_true", help="打印每个候选的胜率明细（调权重用）")
    parser.add_argument("--stats", type=int, nargs="?", const=24, default=None,
                        help="汇总最近 N 小时（默认 24）的运行记录：轮次/触发率/推送数/胜率分布")
    parser.add_argument("--check-news", action="store_true", help="自检消息源连通性（公告/快讯/情绪）")
    parser.add_argument("--probe-sources", action="store_true", help="逐个行情源探活（ticker + K线）")
    parser.add_argument("--add-to-extra", action="store_true", help="尝试把机器人拉进附加群")
    parser.add_argument("--list-chats", action="store_true", help="列出机器人所在的群及 chat_id")
    args = parser.parse_args()

    if args.stats:
        return show_stats(args.stats)

    cfg = load_config(args.config)
    if args.no_enrich:
        cfg["enrich"]["coingecko_enabled"] = False
        cfg["enrich"]["goplus_enabled"] = False
        cfg["enrich"]["news_enabled"] = False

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

    if args.test_push:
        now_str = datetime.now(TZ_CN).strftime("%Y-%m-%d %H:%M")
        demo_long = {
            "symbol": "DEMOUSDT", "base": "DEMO", "price": 0.1234,
            "change_15m": 2.8, "change_5m": 1.4, "change_24h": 12.5,
            "quote_volume_24h": 3_200_000, "vol_ratio": 2.1, "vol_ratio_5m": 2.6, "vol_ratio_4h": 1.7,
            "turnover": 18.6, "types": ["底部放量", "右侧突破（4h）"], "traps": [],
            "hi_24h": 0.1350, "lo_24h": 0.1080, "hi_2h": 0.1260, "lo_2h": 0.1180,
            "breakout_4h": True, "breakdown_4h": False, "hi20_4h": 0.1300,
            "risk_level": "安全", "risk_detail": "demo · 未发现高危项", "risk_high": False,
            "news": "这是通道测试消息，不是真实信号", "news_level": "重大利好",
            "news_source": "币安公告·新币上线", "news_ok": True, "resonance": "",
            "oi_change": 4.2, "funding_rate": 0.0001, "top_lsr": 1.62, "top_lsr_size": 1.55,
            "taker_ratio": 1.48, "short_liq": 0, "long_liq": 0,
            "above_ma20_5m": True, "atr5m": 0.0032, "upper_shadow": 0.12, "lower_shadow": 0.08,
            "ma20_5m": 0.1215, "lo20_4h": 0.1080,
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
            "plan_entry_low": 0.3505, "plan_entry_high": 0.3530, "plan_basis": "关键支撑",
            "plan_stop": 0.3450, "plan_stop_pct": -2.0,
            "plan_tp1": 0.3575, "plan_tp2": 0.3620,
            "plan_total_pct": 12.0, "plan_lev": 5, "plan_lev_safe": 11,
            "smart_short": "5m 放量拉升+2.1%｜15m 放量拉升+4.6%｜4h 放量拉升+7.2%｜1d 放量拉升+18.4%｜大户4h 账户1.62(+0.08)/持仓1.48(+0.11)｜阶段 主升加速（1d/4h 同向放量上行）",
            "logic": "4h 放量突破 20 根高点（量 1.7×），消息面利好（币安公告），OI +4.2%，庄家吸筹明显，短期顺势做多。",
        })

        demo_short = dict(demo_long)
        demo_short.update({
            "symbol": "DEMOUSDT", "base": "DEMO", "price": 0.3521,
            "change_15m": -3.4, "change_5m": -2.2, "change_24h": -6.5,
            "quote_volume_24h": 8_200_000, "vol_ratio_5m": 3.4, "vol_ratio_4h": 1.6,
            "types": ["右侧破位（4h）", "短线砸盘（5m放量）"],
            "breakout_4h": False, "breakdown_4h": True,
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
            "plan_entry_low": 0.3541, "plan_entry_high": 0.3550, "plan_basis": "关键阻力",
            "plan_stop": 0.3588, "plan_stop_pct": 1.2,
            "plan_tp1": 0.3501, "plan_tp2": 0.3462,
            "plan_total_pct": 12.0, "plan_lev": 10, "plan_lev_safe": 27,
            "smart_short": "5m 放量砸盘-2.2%｜15m 放量砸盘-3.6%｜4h 放量砸盘-8.1%｜1d 缩量反弹+5.2%｜大户4h 账户0.72(-0.06)/持仓0.78(-0.09)｜阶段 高位派发（1d 已大涨，4h 放量下杀）",
            "logic": "5m 放量 3.4× 砸盘 -2.2%，OI +6.2%，庄家派发明显，短期顺势做空。",
        })

        if args.dry_run:
            print(json.dumps(build_card_object([main_long], "通道测试·做多"), ensure_ascii=False, indent=1))
            print(json.dumps(build_card_object([demo_short], "通道测试·做空"), ensure_ascii=False, indent=1))
            print("dry-run：未实际发送。")
            return 0
        push_feishu([main_long], cfg, keyword_override="通道测试·做多")
        push_feishu([demo_short], cfg, keyword_override="通道测试·做空")
        print("测试卡片已发送（做多 + 做空各一张），请检查各目标群。")
        return 0

    print(f"[{datetime.now(TZ_CN).strftime('%Y-%m-%d %H:%M:%S')}] 拉取行情…")
    tickers = fetch_tickers(cfg)
    print(f"共 {len(tickers)} 个交易对，开始筛选…")

    market_map: dict[str, dict] = {}
    if cfg["enrich"]["coingecko_enabled"]:
        market_map = build_market_map(cfg)
        print(f"市值表加载 {len(market_map)} 个币种（用于换手率与合约定位）")

    hits = screen(tickers, cfg, market_map)
    print(f"命中 {len(hits)} 个：")
    for h in hits:
        print(
            f"  {h['symbol']:14s} 15m {h['change_15m']:+6.2f}%  24h {h['change_24h']:+7.2f}%"
            f"  量比 {h['vol_ratio']:.2f}  5m {h.get('vol_ratio_5m', 0):.1f}×  类型 {'/'.join(h['types'])}"
        )

    if not hits:
        return 0

    btc = fetch_btc_context(cfg)
    if btc.get("ok"):
        print(f"大盘：BTC 1h {btc['chg_1h']:+.2f}% / 4h {btc['chg_4h']:+.2f}% → {btc['bias']}")
    else:
        print("大盘：BTC 数据缺失，不做大盘过滤")

    for h in hits:
        h["btc"] = btc
        assess_security(h, cfg, market_map)
        assess_oi(h, cfg)
        _smart_money(h, cfg)
        assess_news(h, cfg)
        assess_guru(h, cfg)
        print(f"  {h['symbol']}: 风控={h['risk_level']} | {h.get('news', '')[:40]}")

    RUN_STATS["cands"] = [
        {"sym": h["symbol"], "dir": h.get("st_dir"), "wr": h.get("winrate")} for h in hits
    ]

    # 第三层漏斗：胜率门槛 + 方向门槛（不达标不推送，也不写冷却）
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
    for h in hits:
        if h.get("st_dir") == "观望":
            print(f"  漏斗拦下 {h['symbol']}：短期观望（{h.get('st_plan', '')[:30]}）")
            continue
        if h.get("winrate", 0) < min_wr:
            print(f"  漏斗拦下 {h['symbol']}：胜率 {h.get('winrate', 0)}% < {min_wr}%")
            continue
        if only_long and h.get("st_dir") != "做多":
            print(f"  漏斗拦下 {h['symbol']}：短期方向 {h.get('st_dir')}（只推做多）")
            continue
        gated.append(h)
    RUN_STATS.update({"min_wr": min_wr, "gated": len(gated),
                      "push": [{"sym": h["symbol"], "dir": h.get("st_dir"), "wr": h.get("winrate")} for h in gated]})
    dir_note = "只推做多" if only_long else "多空都推"
    print(f"第三层漏斗：{len(hits)} 个分析结果 → {len(gated)} 个达标（胜率 ≥{min_wr}% · {dir_note}）")
    if not gated:
        return 0
    hits = gated

    if args.dry_run:
        RUN_STATS["skip"] = True
        print("dry-run：不推送、不写状态。")
        card = build_card_object(hits, "异动")
        for el in card["elements"]:
            text = (el.get("text") or {}).get("content")
            if text:
                print("\n" + "-" * 46 + "\n" + text)
        return 0

    state = load_state()
    fresh = filter_recent(hits, cfg, state)
    if not fresh:
        print("无新增命中（均在冷却期内），不推送。")
        return 0

    fresh.sort(key=lambda x: x.get("winrate", 0), reverse=True)
    max_hits = int(cfg["feishu"].get("max_hits", 3))
    if len(fresh) > max_hits:
        print(f"命中 {len(fresh)} 个，卡片只展示前 {max_hits} 个")
        fresh = fresh[:max_hits]

    push_feishu(fresh, cfg)
    save_state(state)
    RUN_STATS["pushed"] = len(fresh)
    print(f"已推送 {len(fresh)} 个币种到飞书。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
