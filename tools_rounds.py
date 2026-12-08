#!/usr/bin/env python3
"""串行跑 N 轮线上扫描（workflow_dispatch + 等待 + 拉关键日志）。

用法：python3 tools_rounds.py 3
日志追加到 data/rounds10.log
"""
import json
import os
import subprocess
import sys
import time

PAT = os.environ.get("GH_PAT", "")   # 不要硬编码，避免被 GitHub secret scanning 拦下
REPO = "sjt497/crypto-alert-bot"
API = f"https://api.github.com/repos/{REPO}"
LOG = "data/rounds10.log"


def api(path: str, method: str = "GET", data: dict | None = None) -> dict | None:
    cmd = ["curl", "-s", "-X", method, "-H", f"Authorization: token {PAT}",
           "-H", "Accept: application/vnd.github+json", f"{API}{path}"]
    if data is not None:
        cmd += ["-d", json.dumps(data)]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=90).stdout
    try:
        return json.loads(out)
    except json.JSONDecodeError:
        return None


def latest_run_id() -> int | None:
    d = api("/actions/runs?per_page=1")
    runs = (d or {}).get("workflow_runs") or []
    return runs[0]["id"] if runs else None


def wait_run(rid: int, max_s: int = 600) -> str:
    t0 = time.time()
    while time.time() - t0 < max_s:
        d = api(f"/actions/runs/{rid}") or {}
        if d.get("status") == "completed":
            return d.get("conclusion") or "unknown"
        time.sleep(15)
    return "timeout"


def job_log(rid: int) -> str:
    d = api(f"/actions/runs/{rid}/jobs") or {}
    jobs = d.get("jobs") or []
    if not jobs:
        return ""
    jid = jobs[0]["id"]
    cmd = ["curl", "-s", "-L", "-H", f"Authorization: token {PAT}",
           f"{API}/actions/jobs/{jid}/logs"]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=120).stdout


KEYS = ("漏斗", "股票通道", "妖币通道", "妖币筛选", "第三层", "模拟", "推送", "白名单", "命中")


def main() -> int:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    for i in range(n):
        print(f"===== 第 {i + 1}/{n} 轮 dispatch =====", flush=True)
        api("/actions/workflows/alert.yml/dispatches", "POST", {"ref": "main"})
        time.sleep(8)
        rid = latest_run_id()
        if not rid:
            print("拿不到 run_id", flush=True)
            continue
        print(f"run_id={rid} 等待…", flush=True)
        concl = wait_run(rid)
        print(f"run {rid} → {concl}", flush=True)
        log = job_log(rid)
        keep = [ln.split("Z ", 1)[-1] for ln in log.splitlines() if any(k in ln for k in KEYS)]
        with open(LOG, "a", encoding="utf-8") as fh:
            fh.write(f"\n===== run {rid} {concl} =====\n")
            fh.write("\n".join(keep[-40:]) + "\n")
        print("\n".join(keep[-18:]), flush=True)
        time.sleep(10)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
