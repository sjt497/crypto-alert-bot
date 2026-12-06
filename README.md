# 山寨币异动监控 → 飞书推送机器人

定时扫描 Binance 现货 USDT 交易对，按成交额、15m / 24h 涨幅筛选出异动币种，去重后通过**飞书自定义机器人**推送到群里。跑在 **GitHub Actions 免费云端**，无需自己买服务器。

> 仅做公开行情数据的监控与提醒，**不构成任何投资建议**，虚拟货币波动剧烈，风险自担。

## 它是怎么工作的

1. 每 10 分钟（可改）从 Binance 公共只读行情接口拉取全部 USDT 现货 24h ticker；
2. 先按 24h 成交额、24h 涨幅、价格做粗筛，排除稳定币和大盘币；
3. 对候选币种拉 15m K线，计算短时涨幅，命中阈值即记录；
4. `state.json` 做冷却去重（同一币种冷却期内不重复推送）；
5. 组装飞书卡片 POST 到群机器人 webhook。

## 文件结构

```
crypto-alert-bot/
├── main.py                      # 主程序：抓取 → 筛选 → 去重 → 推送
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

# 用自定义配置跑
python main.py --config config.yaml --dry-run
```

## 部署到 GitHub Actions（免费）

### 1. 准备飞书推送机器人（二选一）

**方式 A：自建应用机器人（默认，app 模式）**

1. 打开 [open.feishu.cn/app](https://open.feishu.cn/app) → 创建**企业自建应用**；
2. **应用能力 → 添加应用能力 → 机器人**；
3. **权限管理**开通应用身份权限 `im:message:send_as_bot`（以应用身份发消息）；
4. **版本管理与发布**创建版本并发布（自建小组织通常免审），可见范围包含你自己；
5. 把该机器人拉进目标群；
6. 在 **凭证与基础信息** 记下 **App ID** 和 **App Secret**。

**方式 B：群自定义机器人（webhook 模式，仅电脑端可加）**

1. 电脑端打开目标群 → **设置 → 群机器人 → 添加机器人 → 自定义机器人**；
2. 安全设置选**关键词**、填 `异动`（或用签名校验）；
3. 复制 webhook 地址；并把 `config.yaml` 里 `feishu.mode` 改为 `webhook`。

### 2. 把代码推到 GitHub

1. 新建一个 GitHub 仓库（公开仓库用 Actions 分钟数更宽松；私有仓库免费额度约 2000 分钟/月）；
2. 把本目录所有文件提交并推送上去，**`state.json` 必须一起提交**（去重依赖它）。

### 3. 配置 Secrets

仓库 **Settings → Secrets and variables → Actions → New repository secret**：

**app 模式（方式 A，默认）：**

| Secret 名 | 值 |
|---|---|
| `LARK_APP_ID` | 应用 App ID（`cli_xxx`） |
| `LARK_APP_SECRET` | 应用 App Secret |
| `LARK_CHAT_ID` | 目标群 chat_id（群链接 `openChatId=` 后的 `oc_xxx`） |

**webhook 模式（方式 B）：**

| Secret 名 | 值 |
|---|---|
| `FEISHU_WEBHOOK` | 第 1 步复制的 webhook 地址 |
| `FEISHU_SECRET` | 可选，启用签名校验时填签名密钥 |

### 4. 启用并测试

1. 仓库 **Actions** 标签页，确认 `crypto-alert` 工作流已启用；
2. 点 **Run workflow** 手动跑一次，正常情况下飞书群会收到卡片（无命中则不发消息）；
3. 之后按 cron 每 10 分钟自动运行。

## 调整筛选规则

复制 `config.example.yaml` 为 `config.yaml`（不要提交到公开仓库），按需修改：

```yaml
filters:
  min_quote_volume_24h: 50000    # 24h 最低成交额（USDT），调大可过滤无量空气
  min_15m_change_pct: 5.0        # 15m 最小涨幅 %，想更灵敏就调低（如 3.0）
  min_24h_change_pct: 0.0
  max_24h_change_pct: 200.0
  candidate_limit: 50            # 粗筛后最多拉多少个 15m K线（控制请求量）

dedup:
  cooldown_hours: 12             # 同一币种多久内不重复推送

market:
  exclude_base: ["BTC", "ETH", "BNB"]   # 不想看的大盘币，按需增删
```

> 改完 `config.yaml` 要随代码一起 push，Actions 才会生效。

## 调整运行频率

编辑 `.github/workflows/alert.yml` 里的 cron（UTC 时间）：

```yaml
cron: "*/10 * * * *"   # 每 10 分钟；*/15 为每 15 分钟
```

注意：GitHub 定时任务在高峰期可能有几分钟延迟；免费计划下过于频繁会消耗分钟数。

## 免费额度与备选

- **GitHub Actions**：公开仓库基本无限制；私有仓库免费约 2000 分钟/月。本任务每次运行仅几秒到十几秒。
- 若 Actions 额度不够，可把同样的 `main.py` 搬到 **Cloudflare Workers**（定时触发器 Cron Triggers，免费 10 万次/天）或其他支持定时任务的免费平台，只需保留推送逻辑。

## 常见问题

- **收不到消息**：先手动 Run workflow 看日志；app 模式检查 `LARK_APP_ID / LARK_APP_SECRET / LARK_CHAT_ID` 是否填对、机器人是否已在群内、应用是否已发布生效；webhook 模式检查 webhook 地址和关键词/签名是否匹配。
- **同一币反复推**：确认 `state.json` 已提交且 Actions 有 `contents: write` 权限（工作流已配置）。
- **命中太多/太少**：调高 `min_quote_volume_24h` 和 `min_15m_change_pct` 减少噪音，反之调灵敏。
- **数据源访问**：代码默认走 Binance 公共只读域名 `data-api.binance.vision`，无需 API Key；GitHub Actions 服务器在境外可正常访问。
