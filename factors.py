"""因子库 + 公式说明 + 语义解析（2026-12-14 主人：按马博涵团队的路子试）

和原来写死在代码里的 if 判断不一样，这里一个因子 = 一条**可读的公式说明** + 一个**能算的打分器**：

    {
      "name": "ema_stack_up",              # 因子名
      "tf": "15m",                          # 在哪个周期上算
      "desc": "15m 多头排列 + 放量",         # 给人看的一句话
      "formula": "close > ema(20) and ema(20) > ema(60) and vol_z(20) > 1.0",   # 公式说明
      "score": 2.0,                         # 条件成立时给多少分（负数=看空）
      "horizon": 8                          # 回测前瞻多少根 K 线
    }

三条能力：
1. `parse_formula(text)`：把公式文本解析成表达式树（不 eval 字符串，安全）。
2. `nl_to_formula(text)`：把一句中文描述翻成公式（「收盘站上20均线且量比大于1.5」）。
3. `backtest(...)`：在真实 K 线上算每个因子的方向命中率 / 平均前瞻收益，
   和「不做任何筛选」的基线比，才知道这个因子到底有没有信息量。

新增因子不用改代码：CLI 里 `--factor-add "中文描述"` 落盘到 data/factors_user.json，
下一次 `--factor-backtest` 就能和内置因子同台比较。
"""

from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any

DATA_DIR = Path(__file__).with_name("data")
USER_FACTORS_PATH = DATA_DIR / "factors_user.json"
FACTOR_STATS_PATH = DATA_DIR / "factor_stats.json"


# ---------------------------------------------------------------------------
# 表达式解析：支持数字、字段、函数、+ - * /、比较、and/or/not、括号
# 只认白名单里的字段和函数，不做 eval，避免把配置当代码执行。
# ---------------------------------------------------------------------------
_FIELDS = {"open", "high", "low", "close", "vol", "hl2", "ret", "i"}
_FUNCS = {"ema", "sma", "rsi", "atr", "vol_z", "pct", "hh", "ll", "range_pos", "slope", "bb_pos", "streak"}

_TOKEN_RE = re.compile(r"\s*(?:(\d+\.\d+|\d+)|([A-Za-z_][A-Za-z_0-9]*)|(>=|<=|==|!=|>|<|\+|\-|\*|/|\(|\)|,))")


class FormulaError(ValueError):
    pass


def _tokenize(text: str) -> list[tuple[str, str]]:
    pos, out = 0, []
    text = text.strip()
    while pos < len(text):
        m = _TOKEN_RE.match(text, pos)
        if not m:
            raise FormulaError(f"看不懂的字符：{text[pos:pos + 12]!r}")
        num, name, op = m.groups()
        if num:
            out.append(("num", num))
        elif name:
            low = name.lower()
            if low in ("and", "or", "not"):
                out.append(("op", low))
            else:
                out.append(("name", name))
        else:
            out.append(("op", op))
        pos = m.end()
        while pos < len(text) and text[pos].isspace():
            pos += 1
    return out


class _Parser:
    def __init__(self, tokens: list[tuple[str, str]]):
        self.t = tokens
        self.i = 0

    def peek(self) -> tuple[str, str] | None:
        return self.t[self.i] if self.i < len(self.t) else None

    def eat(self) -> tuple[str, str]:
        tok = self.peek()
        if tok is None:
            raise FormulaError("公式意外结束")
        self.i += 1
        return tok

    def parse(self):
        node = self.parse_or()
        if self.peek() is not None:
            raise FormulaError(f"多余的内容：{self.peek()}")
        return node

    def parse_or(self):
        node = self.parse_and()
        while self.peek() == ("op", "or"):
            self.eat()
            node = ("or", node, self.parse_and())
        return node

    def parse_and(self):
        node = self.parse_cmp()
        while self.peek() == ("op", "and"):
            self.eat()
            node = ("and", node, self.parse_cmp())
        return node

    def parse_cmp(self):
        node = self.parse_add()
        while self.peek() and self.peek()[0] == "op" and self.peek()[1] in (">", "<", ">=", "<=", "==", "!="):
            op = self.eat()[1]
            node = ("cmp", op, node, self.parse_add())
        return node

    def parse_add(self):
        node = self.parse_mul()
        while self.peek() in (("op", "+"), ("op", "-")):
            op = self.eat()[1]
            node = ("bin", op, node, self.parse_mul())
        return node

    def parse_mul(self):
        node = self.parse_unary()
        while self.peek() in (("op", "*"), ("op", "/")):
            op = self.eat()[1]
            node = ("bin", op, node, self.parse_unary())
        return node

    def parse_unary(self):
        if self.peek() == ("op", "-"):
            self.eat()
            return ("neg", self.parse_unary())
        if self.peek() == ("op", "not"):
            self.eat()
            return ("not", self.parse_unary())
        return self.parse_atom()

    def parse_atom(self):
        tok = self.eat()
        if tok[0] == "num":
            return ("num", float(tok[1]))
        if tok == ("op", "("):
            node = self.parse_or()
            if self.eat() != ("op", ")"):
                raise FormulaError("括号没闭合")
            return node
        if tok[0] == "name":
            name = tok[1]
            if self.peek() == ("op", "("):
                self.eat()
                args = []
                if self.peek() != ("op", ")"):
                    args.append(self.parse_or())
                    while self.peek() == ("op", ","):
                        self.eat()
                        args.append(self.parse_or())
                if self.eat() != ("op", ")"):
                    raise FormulaError(f"{name}() 括号没闭合")
                if name.lower() not in _FUNCS:
                    raise FormulaError(f"不认识的函数 {name}()，可用：{sorted(_FUNCS)}")
                return ("call", name.lower(), args)
            if name.lower() in _FIELDS:
                return ("field", name.lower())
            raise FormulaError(f"不认识的字段 {name}，可用：{sorted(_FIELDS)}")
        raise FormulaError(f"这里不该出现 {tok}")


def parse_formula(text: str):
    """公式文本 → 表达式树。看不懂会抛 FormulaError，并说清哪里看不懂。"""
    return _Parser(_tokenize(text)).parse()


# ---------------------------------------------------------------------------
# 求值：series 是升序 K 线（[ts,o,h,l,c,v,...]），i 是当前下标
# ---------------------------------------------------------------------------
def _num(x) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


class Ctx:
    def __init__(self, bars: list, i: int):
        self.bars = bars
        self.i = i

    # --- 基础字段 ---
    def field(self, name: str) -> float:
        b = self.bars[self.i]
        if name == "i":
            return float(self.i)
        if name == "open":
            return _num(b[1])
        if name == "high":
            return _num(b[2])
        if name == "low":
            return _num(b[3])
        if name == "close":
            return _num(b[4])
        if name == "vol":
            return _num(b[5])
        if name == "hl2":
            return (_num(b[2]) + _num(b[3])) / 2.0
        if name == "ret":
            if self.i < 1:
                return 0.0
            prev = _num(self.bars[self.i - 1][4])
            return (_num(b[4]) / prev - 1.0) * 100.0 if prev > 0 else 0.0
        return 0.0

    def _closes(self, n: int) -> list[float]:
        lo = max(0, self.i - n + 1)
        return [_num(k[4]) for k in self.bars[lo:self.i + 1]]

    def _vols(self, n: int) -> list[float]:
        lo = max(0, self.i - n + 1)
        return [_num(k[5]) for k in self.bars[lo:self.i + 1]]

    # --- 函数 ---
    def call(self, name: str, args: list) -> float:
        n = int(args[0]) if args else 20
        n = max(2, min(n, 500))
        if name == "sma":
            xs = self._closes(n)
            return sum(xs) / len(xs) if xs else 0.0
        if name == "ema":
            xs = self._closes(min(n * 3, 400))
            if not xs:
                return 0.0
            k = 2.0 / (n + 1)
            e = xs[0]
            for x in xs[1:]:
                e = x * k + e * (1 - k)
            return e
        if name == "rsi":
            xs = self._closes(n + 1)
            if len(xs) < 3:
                return 50.0
            gain = loss = 0.0
            for a, b in zip(xs, xs[1:]):
                d = b - a
                gain += max(d, 0.0)
                loss += max(-d, 0.0)
            if loss <= 0:
                return 100.0
            rs = gain / loss
            return 100.0 - 100.0 / (1.0 + rs)
        if name == "atr":
            bars = self.bars[max(0, self.i - n + 1):self.i + 1]
            if not bars:
                return 0.0
            trs = []
            for k in bars:
                h, l = _num(k[2]), _num(k[3])
                trs.append(h - l)
            return sum(trs) / len(trs)
        if name == "vol_z":
            xs = self._vols(n)
            if len(xs) < 3:
                return 0.0
            mu = sum(xs) / len(xs)
            var = sum((x - mu) ** 2 for x in xs) / len(xs)
            sd = math.sqrt(var) or 1e-9
            return (xs[-1] - mu) / sd
        if name == "pct":
            if self.i < n:
                return 0.0
            prev = _num(self.bars[self.i - n][4])
            return (_num(self.bars[self.i][4]) / prev - 1.0) * 100.0 if prev > 0 else 0.0
        if name == "hh":
            # 前 n 根的最高价（不含当前这根，否则 close>=hh 几乎永远不成立）
            bars = self.bars[max(0, self.i - n):self.i]
            return max((_num(k[2]) for k in bars), default=0.0)
        if name == "ll":
            bars = self.bars[max(0, self.i - n):self.i]
            return min((_num(k[3]) for k in bars), default=0.0)
        if name == "range_pos":
            bars = self.bars[max(0, self.i - n + 1):self.i + 1]
            hi = max((_num(k[2]) for k in bars), default=0.0)
            lo = min((_num(k[3]) for k in bars), default=0.0)
            if hi <= lo:
                return 0.5
            return (_num(self.bars[self.i][4]) - lo) / (hi - lo)
        if name == "slope":
            xs = self._closes(n)
            if len(xs) < 3 or xs[0] <= 0:
                return 0.0
            return (xs[-1] / xs[0] - 1.0) * 100.0
        if name == "bb_pos":
            xs = self._closes(n)
            if len(xs) < 3:
                return 0.5
            mu = sum(xs) / len(xs)
            sd = math.sqrt(sum((x - mu) ** 2 for x in xs) / len(xs)) or 1e-9
            return (_num(self.bars[self.i][4]) - (mu - 2 * sd)) / (4 * sd)
        if name == "streak":
            # 连续同向根数（正=连阳，负=连阴）
            cnt = 0
            j = self.i
            while j > 0:
                cur, prev = _num(self.bars[j][4]), _num(self.bars[j - 1][4])
                if cur > prev and cnt >= 0:
                    cnt += 1
                elif cur < prev and cnt <= 0:
                    cnt -= 1
                else:
                    break
                j -= 1
            return float(cnt)
        raise FormulaError(f"未实现的函数 {name}")


def eval_node(node, ctx: Ctx) -> float | bool:
    kind = node[0]
    if kind == "num":
        return node[1]
    if kind == "field":
        return ctx.field(node[1])
    if kind == "call":
        return ctx.call(node[1], [eval_node(a, ctx) for a in node[2]])
    if kind == "neg":
        return -float(eval_node(node[1], ctx))
    if kind == "not":
        return not bool(eval_node(node[1], ctx))
    if kind == "and":
        return bool(eval_node(node[1], ctx)) and bool(eval_node(node[2], ctx))
    if kind == "or":
        return bool(eval_node(node[1], ctx)) or bool(eval_node(node[2], ctx))
    if kind == "cmp":
        op, a, b = node[1], float(eval_node(node[2], ctx)), float(eval_node(node[3], ctx))
        return {">": a > b, "<": a < b, ">=": a >= b, "<=": a <= b,
                "==": abs(a - b) < 1e-9, "!=": abs(a - b) >= 1e-9}[op]
    if kind == "bin":
        a, b = float(eval_node(node[2], ctx)), float(eval_node(node[3], ctx))
        if node[1] == "+":
            return a + b
        if node[1] == "-":
            return a - b
        if node[1] == "*":
            return a * b
        return a / b if b else 0.0
    raise FormulaError(f"未知节点 {kind}")


# ---------------------------------------------------------------------------
# 中文 → 公式（语义解析的最小可用版：够把「人话」变成能回测的公式）
# ---------------------------------------------------------------------------
_CN_NUM = {"一": 1, "二": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10,
           "二十": 20, "三十": 30, "六十": 60}


def nl_to_formula(text: str) -> str:
    """把一句中文翻成公式。翻不动就抛 FormulaError，让调用方直接写公式。"""
    t = text.strip().lower()
    t = t.replace("，", ",").replace("；", ";").replace("、", ",")
    for cn, num in sorted(_CN_NUM.items(), key=lambda x: -len(x[0])):
        t = t.replace(f"{cn}十", str(num * 10)).replace(cn, str(num))
    t = t.replace("十五", "15").replace("五分钟", "5m").replace("十五分钟", "15m")
    # 周期词只描述「在哪个周期上算」，不参与公式：先摘掉，别让它混进表达式
    t = re.sub(r"\b(15m|5m|1h|4h|1d|15分钟|5分钟|1小时|4小时|日线|周线)\b", " ", t)
    t = re.sub(r"(15|5|1|4)\s*(分钟|小时|日|周)", " ", t)

    # 「N 根内最高价突破」这类说法先处理，否则会被后面的 最高价→high 抢走
    t = re.sub(r"(\d+)\s*根(?:内)?\s*最高价?\s*(?:突破|站上|上方)", lambda m: "close > hh(%s)" % m.group(1), t)
    t = re.sub(r"(\d+)\s*根(?:内)?\s*最低价?\s*(?:跌破|下方)", lambda m: "close < ll(%s)" % m.group(1), t)
    t = re.sub(r"(?:跌破|下方)\s*(\d+)\s*根(?:内)?\s*最低价?", lambda m: " < ll(%s)" % m.group(1), t)
    t = re.sub(r"(?:突破|站上|上方)\s*(\d+)\s*根(?:内)?\s*最高价?", lambda m: " > hh(%s)" % m.group(1), t)

    # 统一术语
    t = t.replace("收盘价", "close").replace("收盘", "close").replace("现价", "close")
    t = t.replace("成交量", "vol").replace("量能", "vol").replace("量比", "vol_z(20)")
    t = t.replace("最高价", "high").replace("最低价", "low")
    t = t.replace("站上", ">").replace("突破", ">").replace("高于", ">").replace("大于", ">")
    t = t.replace("跌破", "<").replace("低于", "<").replace("小于", "<")
    t = t.replace("并且", " and ").replace("同时", " and ").replace("而且", " and ").replace("且", " and ")
    t = t.replace("或者", " or ").replace("或", " or ")

    # 「20均线」「60均线」→ sma(20)
    t = re.sub(r"(\d+)\s*(?:日|根)?\s*均线", lambda m: "sma(%s)" % m.group(1), t)
    t = re.sub(r"(?:ema|sma)\s*(\d+)", lambda m: "ema(%s)" % m.group(1), t)
    t = re.sub(r"rsi\s*(\d+)?", lambda m: "rsi(%s)" % (m.group(1) or 14), t)
    t = re.sub(r"atr\s*(\d+)?", lambda m: "atr(%s)" % (m.group(1) or 14), t)
    t = re.sub(r"(\d+)\s*根(?:内)?最高", lambda m: "hh(%s)" % m.group(1), t)
    t = re.sub(r"(\d+)\s*根(?:内)?最低", lambda m: "ll(%s)" % m.group(1), t)
    t = re.sub(r"连阳", "streak(10) > 2", t)
    t = re.sub(r"连阴", "streak(10) < -2", t)
    t = t.replace("布林上轨", "bb_pos(20) > 1").replace("布林下轨", "bb_pos(20) < 0")

    # 「涨幅超过3%」→ pct(1) > 3
    t = re.sub(r"涨(?:幅)?(?:超过|大于)\s*([\d.]+)\s*%", lambda m: "pct(1) > %s" % m.group(1), t)
    t = re.sub(r"跌(?:幅)?(?:超过|大于)\s*([\d.]+)\s*%", lambda m: "pct(1) < -%s" % m.group(1), t)
    t = t.replace("%", "")
    # 兜底：比较符后面直接跟「N 根内最高/最低价」
    t = re.sub(r"([<>]=?)\s*(\d+)\s*根(?:内)?\s*(?:最低价?|low)", r"\1 ll(\2)", t)
    t = re.sub(r"([<>]=?)\s*(\d+)\s*根(?:内)?\s*(?:最高价?|high)", r"\1 hh(\2)", t)
    # 「X 在 Y 上方 / 下方」→ 比较（放在 sma/ema 转换之后才认得出 Y）
    t = re.sub(r"在\s*([a-z_]+\(\d+\)|[a-z_]+)\s*上方", r"> \1", t)
    t = re.sub(r"在\s*([a-z_]+\(\d+\)|[a-z_]+)\s*下方", r"< \1", t)
    t = t.replace(";", " and ")
    t = re.sub(r"\s+", " ", t).strip()

    if not t or not re.search(r"[<>=]", t):
        raise FormulaError("这句描述里没找到可比的条件（大于/小于/站上/跌破），补一句「…大于…」再试")
    parse_formula(t)  # 立刻校验，翻错了当场报
    return t


# ---------------------------------------------------------------------------
# 内置因子（把原来 8 个预测因子之外、这几轮复盘反复提到的结构性证据做成可回测因子）
# ---------------------------------------------------------------------------
BUILTIN: list[dict] = [
    {"name": "ema_stack_up", "tf": "15m", "score": 2.0, "horizon": 8,
     "desc": "15m 多头排列且放量（趋势启动的最朴素证据）",
     "formula": "close > ema(20) and ema(20) > ema(60) and vol_z(20) > 1.0"},
    {"name": "ema_stack_dn", "tf": "15m", "score": -2.0, "horizon": 8,
     "desc": "15m 空头排列且放量（砸盘延续）",
     "formula": "close < ema(20) and ema(20) < ema(60) and vol_z(20) > 1.0"},
    {"name": "break_20h", "tf": "15m", "score": 1.5, "horizon": 12,
     "desc": "突破近 20 根 15m 最高价且量能 z>1.5（右侧突破）",
     "formula": "close >= hh(20) and vol_z(20) > 1.5"},
    {"name": "oversold_bounce", "tf": "15m", "score": 1.0, "horizon": 8,
     "desc": "超卖反抽：RSI<30 且收回 20 均线上方",
     "formula": "rsi(14) < 30 and close > open"},
    {"name": "range_high_vol", "tf": "15m", "score": -1.0, "horizon": 8,
     "desc": "区间顶部放量滞涨（派发迹象，偏空）",
     "formula": "range_pos(20) > 0.85 and vol_z(20) > 2.0 and pct(1) < 0.3"},
    {"name": "ema20_slope_up", "tf": "1h", "score": 1.5, "horizon": 6,
     "desc": "1h 20 均线向上且价在均线上（顺势多头）",
     "formula": "close > ema(20) and slope(20) > 0.5"},
]


def load_user_factors() -> list[dict]:
    try:
        with open(USER_FACTORS_PATH, encoding="utf-8") as fh:
            raw = json.load(fh)
        return [x for x in raw if isinstance(x, dict) and x.get("formula")]
    except Exception:  # noqa: BLE001
        return []


def all_factors() -> list[dict]:
    return BUILTIN + load_user_factors()


def add_factor(desc: str, formula: str | None = None, tf: str = "15m",
               score: float = 1.0, horizon: int = 8, name: str | None = None) -> dict:
    """加一个因子：给中文描述（自动翻公式）或直接给公式。落盘后立刻可回测。"""
    if not formula:
        formula = nl_to_formula(desc)
    parse_formula(formula)
    nm = name or ("f_" + re.sub(r"[^a-z0-9]+", "_", desc.lower())[:24].strip("_") or "user")
    nm = re.sub(r"[^A-Za-z0-9_]", "_", nm)
    items = load_user_factors()
    for old in items:
        if old.get("name") == nm:
            old.update({"desc": desc, "formula": formula, "tf": tf, "score": score, "horizon": horizon})
            break
    else:
        items.append({"name": nm, "desc": desc, "formula": formula, "tf": tf,
                      "score": score, "horizon": horizon})
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with open(USER_FACTORS_PATH, "w", encoding="utf-8") as fh:
        json.dump(items, fh, ensure_ascii=False, indent=1)
    return {"name": nm, "desc": desc, "formula": formula, "tf": tf, "score": score, "horizon": horizon}


def score_at(factor: dict, bars: list, i: int) -> float:
    """某一根 K 线上的因子分（条件成立给 score，否则 0）。"""
    try:
        ast_ = parse_formula(str(factor.get("formula") or ""))
        ok = eval_node(ast_, Ctx(bars, i))
    except Exception:  # noqa: BLE001
        return 0.0
    if isinstance(ok, bool):
        return float(factor.get("score") or 0.0) if ok else 0.0
    return float(ok) * float(factor.get("score") or 0.0)


def backtest(factor: dict, bars: list, horizon: int | None = None) -> dict:
    """单个因子在给定 K 线上的回测：信号方向命中率、平均前瞻收益、对比基线。

    命中 = 因子分方向与之后 horizon 根的真实涨跌一致（含 0.2% 死区，避免把噪声当对错）。
    """
    h = int(horizon or factor.get("horizon") or 8)
    if len(bars) < 60 + h:
        return {"ok": False, "why": "K 线不够"}
    warm = 60
    long_n = long_hit = 0
    short_n = short_hit = 0
    long_ret: list[float] = []
    short_ret: list[float] = []
    base_ret: list[float] = []
    for i in range(warm, len(bars) - h):
        c0 = _num(bars[i][4])
        c1 = _num(bars[i + h][4])
        if c0 <= 0:
            continue
        ret = (c1 / c0 - 1.0) * 100.0
        base_ret.append(ret)
        s = score_at(factor, bars, i)
        if s == 0:
            continue
        if s > 0:
            long_n += 1
            long_ret.append(ret)
            if ret > 0.2:
                long_hit += 1
        else:
            short_n += 1
            short_ret.append(ret)
            if ret < -0.2:
                short_hit += 1
    n = long_n + short_n
    hits = long_hit + short_hit
    avg = lambda xs: (sum(xs) / len(xs)) if xs else 0.0  # noqa: E731
    base_avg = avg(base_ret)
    sig_avg = (avg(long_ret) * long_n + avg(short_ret) * short_n) / n if n else 0.0
    # 多空方向一致性：多头信号里的平均收益 - 空头信号里的平均收益（越大越有区分度）
    spread = avg(long_ret) - avg(short_ret)
    return {
        "ok": True, "n": n, "hits": hits, "long_n": long_n, "short_n": short_n,
        "long_hit": long_hit, "short_hit": short_hit,
        "acc": round(hits / n * 100, 1) if n else 0.0,
        "long_acc": round(long_hit / long_n * 100, 1) if long_n else 0.0,
        "short_acc": round(short_hit / short_n * 100, 1) if short_n else 0.0,
        "sig_ret": round(sig_avg, 3), "base_ret": round(base_avg, 3),
        "edge": round(sig_avg - base_avg, 3), "spread": round(spread, 3),
        "horizon": h, "bars": len(bars),
    }


def fmt_table(rows: list[dict]) -> str:
    """回测结果 → 对齐的文本表（Actions 日志里也能看）。"""
    if not rows:
        return "（没有结果）"
    head = f"{'因子':<18}{'周期':<6}{'样本':>6}{'命中':>8}{'多头':>8}{'空头':>8}{'信号均收':>10}{'基线':>8}{'超额':>8}"
    lines = [head, "-" * len(head)]
    for r in rows:
        if not r.get("ok"):
            lines.append(f"{r.get('name', '?'):<18}{'':<6}{'--':>6}  {r.get('why', '')}")
            continue
        lines.append(
            f"{r.get('name', '?'):<18}{str(r.get('tf', '')):<6}{r['n']:>6}{str(r['acc']) + '%':>8}"
            f"{str(r['long_acc']) + '%':>8}{str(r['short_acc']) + '%':>8}"
            f"{r['sig_ret']:>10}{r['base_ret']:>8}{r['edge']:>8}")
    return "\n".join(lines)
