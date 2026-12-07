# 山寨币异动监控 → 飞书推送机器人

定时扫描 Binance 现货 USDT 交易对，捕捉**急涨放量 / 缩量假跌 / 换手率激增 / 5m 短线异动 / 4h 右侧突破**五类异动，推送前做**合约安全体检**和**消息面检索**，去重后通过飞书推送到群。跑在 **GitHub Actions 免费云端**，无需自己买服务器。

> 仅做公开行情数据的监控与提醒，**不构成任何投资建议**，虚拟货币波动剧烈，风险自担。

## 它是怎么工作的

1. 每 5 分钟（可改）从 Binance 公共只读行情接口拉取全部 USDT 现货 24h ticker；
2. 按 24h 成交额、24h 涨幅、价格做粗筛，排除稳定币和大盘币；
3. 对候选币种拉 15m K线，判定三类信号：
   - **底部放量**：15m 涨幅 ≥ `2.5%` 且成交量 ≥ 24h 均量的 1.5 倍
   - **急涨（未放量）**：15m 涨幅 ≥ `2.5%` 但量能没跟上
   - **缩量假跌**：15m 跌幅在 `-3% ~ -1%` 之间，且成交量 < 24h 均量的 `50%`
   - **换手率激增**：24h 换手率（成交额 / 流通市值）≥ `15%`，且 15m 波动 ≥ `1%`（避免单纯换手刷屏）
   - **短线异动（5m 放量）**：当前 5m 成交量 ≥ 前 5 根 5m 均量的 `2 倍`，且 5m 涨幅 ≥ `1%`（相对阈值，不看固定金额）
   - **右侧突破（4h）**：4h 收盘价突破过去 `20 根` 4h 最高价，且成交量 ≥ 过去 20 根均量的 `1.5 倍`
   - **流动性过滤**：24h 成交额 < `100 万 U` 直接丢弃，避免流动性陷阱
4. 命中的币种做三项增强：
   - **合约体检**（GoPlus）：貔貅盘、可增发、未开源、买卖税
   - **消息面（4 路信息源 + 量能共振）**：
     - 币安公告中心（新币上架 / 最新动态）——最权威，免费无需 Key
     - Tree News 快讯频道——最快，突发利好利空，免费无需 Key
     - CryptoPanic——社区看涨/看跌投票情绪（需 `CRYPTOPANIC_TOKEN`，可选）
     - 全网搜索兜底（Serper / Tavily / 博查，有 Key 才跑）
   - **换手率**（CoinGecko 市值）：成交额 ÷ 流通市值
5. `state.json` 冷却去重（默认同一币种 2 小时内不重复推送）；
6. 组装飞书卡片推送，支持主目标 + 附加目标**双发**；两个群可以各用一套口径——主群发全量，监控群只发有明确方向的信号（观望不发），且用精简卡片。

## 推送卡片长这样

```
【币种】：XXX / XXXUSDT
【异动类型】：缩量假跌 / 换手率激增｜评分 81
【风控评级】：警惕增发（ethereum · 可增发）
【消息面】：社区看涨 12/3｜币安公告·新币上线：Binance Will List XXX　强烈做多
【操作建议】：做多｜消息面重大利好 + 量能配合，共振做多。突破 0.1350 追多，回踩 0.1180 不破可接，跌破 0.1180 止损。
现价 0.1180　15m -2.10%　24h +8.40%　量比 0.31　换手 18.2%
24h 成交额 $12.3M　[Binance 行情](...)
```

风控为貔貅或高危项时，该行会**红色加粗**，操作建议直接给「观望 · 不参与」。

**画门 / 假放量识别**：涨幅达标但现货量比 < `1.2`，或合约持仓量 5m 激增 ≥ `3%` 而现货没放量时，卡片【异动类型】会打上橙色 `⚠ 画门嫌疑`，操作建议强制降级为「观望 · 不追高」，消息面的「强烈做多」也会同步降级为「诱多风险」。

操作建议统一给三档明确结论：**做多**（红）、**做空**（绿）、**观望**（灰），后面跟一句理由和关键点位。

## 文件结构

```
crypto-alert-bot/
├── main.py                      # 主程序：抓取 → 信号判定 → 增强 → 去重 → 推送
├── config.example.yaml          # 配置示例（复制为 config.yaml 后修改）
├── requirements.txt             # Python 依赖
├── state.json                   # 去重状态（需保留在仓库里，不要删除）
├── .github/workflows/alert.yml  # GitHub Actions 定时任务
└── README.md
```

## 本地测试

```bash
pip install -r requirements.txt

# dry-run：只打印命中结果，不推送、不写状态
python main.py --dry-run

# 关掉外部增强（不查市值/合约/新闻），纯看筛选结果
python main.py --dry-run --no-enrich

# 用自定义配置跑
python main.py --config config.yaml --dry-run
```

## 部署到 GitHub Actions（免费）

### 1. 准备飞书推送机器人（二选一）

**方式 A：自建应用机器人（默认，app 模式）**

1. 打开 [open.feishu.cn/app](https://open.feishu.cn/app) → 创建**企业自建应用**；
2. **应用能力 → 添加应用能力 → 机器人**；
3. **权限管理**开通应用身份权限 `im:message:send_as_bot`（以应用身份发消息）；
4. **版本管理与发布**创建版本并发布，可见范围包含你自己；
5. 把该机器人拉进目标群；
6. 在 **凭证与基础信息** 记下 **App ID** 和 **App Secret**。

**方式 B：群自定义机器人（webhook 模式，仅电脑端可加）**

1. 电脑端打开目标群 → **设置 → 群机器人 → 添加机器人 → 自定义机器人**；
2. 安全设置选**关键词**、填 `异动`（或用签名校验）；
3. 复制 webhook 地址；并把 `config.yaml` 里 `feishu.mode` 改为 `webhook`。

> 找不到「自定义机器人」通常是企业管理员关闭了该功能，需要管理员在飞书管理后台放开。

### 2. 配置 Secrets

仓库 **Settings → Secrets and variables → Actions → New repository secret**：

**app 模式（默认）：**

| Secret 名 | 值 |
|---|---|
| `LARK_APP_ID` | 应用 App ID（`cli_xxx`） |
| `LARK_APP_SECRET` | 应用 App Secret |
| `LARK_CHAT_ID` | 主目标群 chat_id（群链接 `openChatId=` 后的 `oc_xxx`） |
| `LARK_CHAT_ID_EXTRA` | 可选，附加目标群 chat_id（双发，比如监控群；该群默认只收做多/做空 + 精简卡片） |

**webhook 模式：**

| Secret 名 | 值 |
|---|---|
| `FEISHU_WEBHOOK` | webhook 地址 |
| `FEISHU_WEBHOOK_EXTRA` | 可选，第二个群的 webhook（双发） |
| `FEISHU_SECRET` | 可选，启用签名校验时填签名密钥 |

**消息面检索（可选，配一个即可）：**

| Secret 名 | 说明 |
|---|---|
| `SERPER_API_KEY` | [serper.dev](https://serper.dev) Google 搜索结果 API，免费 2500 次 |
| `TAVILY_API_KEY` | [tavily.com](https://tavily.com) 搜索 API，免费额度 |
| `BOCHA_API_KEY` | [博查](https://bochaai.com) 中文搜索 API |

**情绪聚合（可选）：**

| Secret 名 | 说明 |
|---|---|
| `CRYPTOPANIC_TOKEN` | [cryptopanic.com/developers](https://cryptopanic.com/developers/api/) 免费档即可，用于社区看涨/看跌投票 |

> 币安公告和 Tree News 是免费公开源，不配任何 Key 也会自动抓；三个搜索 Key 全不配时，仅在公告/快讯都没命中时才缺少兜底。

### 3. 启用并测试

1. 仓库 **Actions** 标签页，确认 `crypto-alert` 工作流已启用；
2. 点 **Run workflow** 手动跑一次，无命中则不发消息；
3. 之后按 cron 每 5 分钟自动运行。

## 调整筛选规则

复制 `config.example.yaml` 为 `config.yaml`（不要提交到公开仓库），按需修改：

```yaml
filters:
  min_quote_volume_24h: 50000    # 24h 最低成交额，调大可过滤无量空气
  min_15m_change_pct: 2.5        # 急涨门槛，想更灵敏调低，想清净调高
  shrink_drop_min_pct: -3.0      # 缩量假跌的跌幅下限
  shrink_drop_max_pct: -1.0      # 缩量假跌的跌幅上限
  shrink_volume_ratio: 0.5       # 缩量判定：当前量 / 24h 均量
  turnover_pct: 15.0             # 换手率门槛
  turnover_min_abs_change_pct: 1.0   # 换手率信号附加的 15m 波动门槛
  candidate_limit: 60            # 粗筛后最多拉多少 K线（控制请求量）

dedup:
  cooldown_hours: 2              # 同一币种多久内不重复推送

enrich:
  coingecko_enabled: true        # 换手率 + 合约地址来源
  goplus_enabled: true           # 合约安全体检
  news_enabled: true             # 消息面
```

> 改完 `config.yaml` 要随代码一起 push，Actions 才会生效。

## 调整运行频率

编辑 `.github/workflows/alert.yml` 里的 cron（UTC 时间）：

```yaml
cron: "*/5 * * * *"   # 每 5 分钟；*/10 为每 10 分钟
```

注意：GitHub Actions 的 cron 最小粒度是 5 分钟，且高峰期可能有 5–15 分钟延迟。想要秒级，必须换常驻环境（云主机 + 长连接/事件订阅），Actions 做不到。

## 已知限制

- **换手率依赖 CoinGecko 市值**：只覆盖市值前 500 的币，小市值币算不出换手率，该信号会跳过。
- **合约体检依赖合约地址**：CEX 现货币需要先查到链上合约地址，找不到（或不是 EVM 链）时显示「未检测」。
- **消息面是标题 + 关键词判断**：不是语义分析，利好/利空只是关键词命中，别当结论用；而且只做「消息 × 量能」的二选一互证，不判断消息真假。
- **持仓量数据源**：优先 Binance 合约接口，美国 IP 会被 451 拦截，自动回落 Gate 永续（含多空清算量）。两个源都没有该币的合约数据时，该项跳过。
- **币安公告 / Tree News 是网页接口**：官方不承诺稳定，接口改版会抓不到（只 warn 不中断），届时需要更新选择器。
- **共振规则**：重大利好 + 量比 ≥1.5 → 强烈做多；重大利好但无量 → 诱多风险（观望）；重大利空 + 价格下跌 → 强烈做空；重大利空但价格抗跌 → 诱空风险（观望）。
- **Binance 限流**：代码带指数退避重试；如遇 429，降低 `candidate_limit` 或拉长 cron 间隔。

## 常见问题

- **收不到消息**：先手动 Run workflow 看日志；app 模式检查三个 Secret 是否填对、机器人是否已在群内、应用是否已发布生效；webhook 模式检查地址和关键词/签名。
- **同一币反复推**：确认 `state.json` 已提交且 Actions 有 `contents: write` 权限。
- **命中太多/太少**：调 `min_15m_change_pct` 和 `min_quote_volume_24h`。
- **数据源访问**：代码默认走 `data-api.binance.vision`，无需 API Key；GitHub Actions 服务器在境外可正常访问。
