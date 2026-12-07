#!/usr/bin/env python3
"""git 合并驱动：JSONL 日志按 ts 去重合并（本地与 Actions 都会追加，避免冲突）。"""
import json
import sys

base, ours, theirs = sys.argv[1], sys.argv[2], sys.argv[3]
recs = {}
for path in (base, ours, theirs):
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                recs[rec.get("ts", line)] = rec
    except FileNotFoundError:
        pass
with open(ours, "w", encoding="utf-8") as fh:
    for key in sorted(recs):
        fh.write(json.dumps(recs[key], ensure_ascii=False) + "\n")
