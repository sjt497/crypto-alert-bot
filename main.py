#!/usr/bin/env python3
"""
山寨币异动监控 → 飞书推送机器人

功能：
1. 从 Binance 公共只读行情域名拉取全部 USDT 现货 ticker；
2. 按成交额 / 24h 涨幅粗筛，再对候选拉 15m K线计算短时涨幅；
3. 命中规则的币种经本地状态去重（cooldown 内不重复推送）；
4. 组装飞书卡片，通过自定义机器人 webhook 推送。

仅做公开行情数据监控与提醒，不构成任何投资建议。

用法：
    python main.py                 # 正式运行（读取环境变量 FEISHU_WEBHOOK）
    python main.py --dry-run       # 只打印命中结果，不推送、不写状态
    python main.py --config x.yaml # 指定配置文件
"""

import argparse
import base64
import hashlib
import hmac
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import yaml

# ---------------------------------------------------------------------------
# 默认配置（config.yaml 可覆盖）
# ---------------------------------------------------------------------------
DEFAULTS: dict[str, Any] = {
    "market": {
        "base_url": "https://data-api.binance.vision",
        "quote_asset": "USDT",
        # 直接排除的交易对（稳定币对等）
        "exclude_symbols": [
            "USDCUSDT", "FDUSDUSDT", "TUSDUSDT", "BUSDUSDT",
            "DAIUSDT", "USDPUSDT", "USDUSDT", "EURIUSDT",
            "USD1USDT", "USDSUSDT", "XUSDUSDT", "RWUSDUSDT",
        ],
        # 排除的基准币（大盘币），留空列表则不排除
        "exclude_base": ["BTC", "ETH", "BNB"],
    },
    "filters": {
        "min_quote_volume_24h": 50_000,   # 24h 最低成交额（USDT），过滤无量空气
        "min_15m_change_pct": 5.0,        # 15m 最小涨幅 %
        "min_24h_change_pct": 0.0,        # 24h 最小涨幅 %
        "max_24h_change_pct": 200.0,      # 24h 最大涨幅 %（排除已经爆拉的）
        "min_price": 0.0,
        "max_price": 1_000_000,
        "candidate_limit": 50,             # 粗筛后最多拉多少个 15m K线
    },
    "dedup": {
        "cooldown_hours": 12,              # 同一币种多久内不重复推送
    },
    "feishu": {
        # 推送方式：app = 自建应用机器人（tenant_access_token 发消息）；webhook = 群自定义机器人
        "mode": "app",
        # webhook 模式相关
        "webhook_env": "FEISHU_WEBHOOK",
        "sign_secret_env": "FEISHU_SECRET",  # 可选：机器人启用签名校验时填写
        # app 模式相关
        "app_id_env": "LARK_APP_ID",
        "app_secret_env": "LARK_APP_SECRET",
        "chat_id_env": "LARK_CHAT_ID",
        "open_base_url": "https://open.feishu.cn",
        "keyword": "异动",                   # 若机器人启用关键词校验，卡片需包含
    },
}

STATE_FILE = Path(__file__).with_name("state.json")
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "crypto-alert-bot/1.0"})


def deep_merge(base: dict, override: dict) -> dict:
    """递归合并配置，override 优先。"""
    out = dict(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


def load_config(path: str | None) -> dict:
    cfg = DEFAULTS
    # 未显式指定时，自动加载同目录下的 config.yaml（若存在）
    config_path = path or str(Path(__file__).with_name("config.yaml"))
    if Path(config_path).exists():
        with open(config_path, "r", encoding="utf-8") as f:
            user_cfg = yaml.safe_load(f) or {}
        cfg = deep_merge(DEFAULTS, user_cfg)
    return cfg


# ---------------------------------------------------------------------------
# 行情抓取
# ---------------------------------------------------------------------------
def _get(url: str, params: dict | None = None, retries: int = 3) -> Any:
    last_err: Exception | None = None
    for attempt in range(retries):
        try:
            resp = SESSION.get(url, params=params, timeout=15)
            resp.raise_for_status()
            return resp.json()
        except Exception as err:  # noqa: BLE001
            last_err = err
            time.sleep(2 ** attempt)
    raise RuntimeError(f"请求失败 {url}: {last_err}")


def fetch_tickers(cfg: dict) -> list[dict]:
    url = f"{cfg['market']['base_url']}/api/v3/ticker/24hr"
    return _get(url)


def fetch_15m_change(cfg: dict, symbol: str, last_price: float) -> float | None:
    """返回 15m 涨幅（%）；数据不足时返回 None。"""
    url = f"{cfg['market']['base_url']}/api/v3/klines"
    klines = _get(url, {"symbol": symbol, "interval": "15m", "limit": 2})
    if not klines or len(klines) < 2:
        return None
    prev_close = float(klines[-2][4])
    if prev_close <= 0:
        return None
    return (last_price / prev_close - 1) * 100


# ---------------------------------------------------------------------------
# 筛选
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


def human_amount(value: float) -> str:
    if value >= 1_000_000_000:
        return f"{value / 1_000_000_000:.2f}B"
    if value >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if value >= 1_000:
        return f"{value / 1_000:.2f}K"
    return f"{value:.0f}"


def screen(tickers: list[dict], cfg: dict) -> list[dict]:
    coarse = [t for t in tickers if passes_coarse_filter(t, cfg)]
    # 按 24h 成交额降序，优先看有流动性的候选
    coarse.sort(key=lambda x: float(x["quoteVolume"]), reverse=True)
    coarse = coarse[: cfg["filters"]["candidate_limit"]]

    hits: list[dict] = []
    for t in coarse:
        sym = t["symbol"]
        last_price = float(t["lastPrice"])
        change_15m = fetch_15m_change(cfg, sym, last_price)
        if change_15m is None:
            continue
        if change_15m < cfg["filters"]["min_15m_change_pct"]:
            continue
        hits.append(
            {
                "symbol": sym,
                "price": last_price,
                "change_15m": change_15m,
                "change_24h": float(t["priceChangePercent"]),
                "quote_volume_24h": float(t["quoteVolume"]),
            }
        )
    # 命中后按 15m 涨幅降序
    hits.sort(key=lambda x: x["change_15m"], reverse=True)
    return hits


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

    # 顺手清理过期记录
    for sym in [s for s, ts in pushed.items() if now - ts > cooldown]:
        pushed.pop(sym, None)

    fresh: list[dict] = []
    for h in hits:
        last = pushed.get(h["symbol"], 0)
        if now - last < cooldown:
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


def build_card_object(hits: list[dict], keyword: str) -> dict:
    lines: list[str] = []
    for h in hits:
        base = h["symbol"][: -len("USDT")]
        change_15 = f"+{h['change_15m']:.2f}%" if h["change_15m"] >= 0 else f"{h['change_15m']:.2f}%"
        change_24 = f"+{h['change_24h']:.2f}%" if h["change_24h"] >= 0 else f"{h['change_24h']:.2f}%"
        lines.append(
            f"**{h['symbol']}**　{keyword}\n"
            f"现价：`{h['price']:.8g}`　｜　15m：**{change_15}**　｜　24h：{change_24}\n"
            f"24h 成交额：${human_amount(h['quote_volume_24h'])}　｜　"
            f"[Binance 行情](https://www.binance.com/en/trade/{base}_USDT)"
        )
    body = "\n\n".join(lines)
    now = datetime.now(timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M")
    return {
        "header": {
            "title": {"tag": "plain_text", "content": f"🚨 山寨币异动提醒（{now}）"},
            "template": "red",
        },
        "elements": [
            {"tag": "div", "text": {"tag": "lark_md", "content": body}},
            {
                "tag": "note",
                "elements": [
                    {"tag": "plain_text", "content": "仅公开行情数据监控，不构成投资建议，风险自担"}
                ],
            },
        ],
    }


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
    resp.raise_for_status()
    data = resp.json()
    if data.get("code") != 0:
        raise RuntimeError(f"获取 tenant_access_token 失败: {data}")
    return data["tenant_access_token"]


def push_via_app(card: dict, cfg: dict) -> None:
    chat_id = os.environ.get(cfg["feishu"]["chat_id_env"], "").strip()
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
    resp.raise_for_status()
    data = resp.json()
    if data.get("code") != 0:
        raise RuntimeError(f"飞书应用机器人返回错误: {data}")


def push_via_webhook(card: dict, cfg: dict) -> None:
    webhook = os.environ.get(cfg["feishu"]["webhook_env"], "").strip()
    if not webhook:
        raise RuntimeError(f"未设置环境变量 {cfg['feishu']['webhook_env']}")
    payload = build_webhook_payload(card)

    secret = os.environ.get(cfg["feishu"]["sign_secret_env"], "").strip()
    if secret:
        timestamp = int(time.time())
        payload["timestamp"] = str(timestamp)
        payload["sign"] = _sign(secret, timestamp)

    resp = SESSION.post(webhook, json=payload, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    if data.get("code", 0) not in (0, None):
        raise RuntimeError(f"飞书返回错误: {data}")


def push_feishu(hits: list[dict], cfg: dict) -> None:
    card = build_card_object(hits, cfg["feishu"]["keyword"])
    mode = cfg["feishu"].get("mode", "app")
    if mode == "webhook":
        push_via_webhook(card, cfg)
    else:
        push_via_app(card, cfg)


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="山寨币异动监控 → 飞书推送")
    parser.add_argument("--dry-run", action="store_true", help="只打印，不推送、不写状态")
    parser.add_argument("--config", help="配置文件路径")
    args = parser.parse_args()

    cfg = load_config(args.config)

    print(f"[{datetime.now().isoformat(timespec='seconds')}] 拉取行情…")
    tickers = fetch_tickers(cfg)
    print(f"共 {len(tickers)} 个交易对，开始筛选…")

    hits = screen(tickers, cfg)
    print(f"粗筛+15m 命中 {len(hits)} 个：")
    for h in hits:
        print(f"  {h['symbol']:14s} 15m {h['change_15m']:+6.2f}%  24h {h['change_24h']:+7.2f}%  成交额 ${human_amount(h['quote_volume_24h'])}")

    if args.dry_run:
        print("dry-run：不推送、不写状态。")
        return 0

    state = load_state()
    fresh = filter_recent(hits, cfg, state)
    if not fresh:
        print("无新增命中（均在冷却期内），不推送。")
        return 0

    push_feishu(fresh, cfg)
    save_state(state)
    print(f"已推送 {len(fresh)} 个币种到飞书。")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
