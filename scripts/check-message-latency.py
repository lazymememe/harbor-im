#!/usr/bin/env python3
"""Check a completed 5000-user run, including the end-to-end P99 budget."""

import argparse
import json
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument("summary", type=Path)
parser.add_argument("--p99-ms", type=float, default=50)
args = parser.parse_args()
summary = json.loads(args.summary.read_text())
messages = summary["messages"]
latency = messages["recipient_body_ms"]
complete = bool(
    summary["accepted"]
    and summary["delivery_complete"]
    and summary["outbox_fully_drained"]
    and latency["samples"] == messages["submitted"]
)
passed = complete and latency["p99"] <= args.p99_ms
print(
    json.dumps(
        {
            "passed": passed,
            "complete": complete,
            "online": summary["final"]["active_client"],
            "messages": messages["submitted"],
            "body_p99_ms": latency["p99"],
            "budget_ms": args.p99_ms,
        },
        ensure_ascii=False,
    )
)
raise SystemExit(0 if passed else 1)
