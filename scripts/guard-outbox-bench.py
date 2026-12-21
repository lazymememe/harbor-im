#!/usr/bin/env python3
"""Run a bounded command; abort its process group on low host memory or RSS."""

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

if len(sys.argv) < 4 or sys.argv[2] != "--":
    raise SystemExit("usage: guard-outbox-bench.py resources.json -- command [args...]")


def available_kib():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1])
    raise RuntimeError("MemAvailable unavailable")


if available_kib() < 1536 * 1024:
    raise SystemExit("Refusing benchmark: less than 1.5 GiB available memory")
rss_limit_mib = int(os.environ.get("BENCH_MAX_RSS_MIB", "768"))
if not 128 <= rss_limit_mib <= 1536:
    raise SystemExit("BENCH_MAX_RSS_MIB must be in 128..1536")
scratch = Path(__file__).resolve().parent.parent / "output" / ".outbox-bench-scratch"
scratch.mkdir(parents=True, exist_ok=True)
env = dict(os.environ, GOMAXPROCS="2")
env.setdefault("GOCACHE", str(scratch / "go-cache"))
env.setdefault("GOTMPDIR", str(scratch / "go-tmp"))
Path(env["GOCACHE"]).mkdir(parents=True, exist_ok=True)
Path(env["GOTMPDIR"]).mkdir(parents=True, exist_ok=True)
env.setdefault("GOMEMLIMIT", "384MiB")
proc = subprocess.Popen(sys.argv[3:], env=env, start_new_session=True)
minimum = available_kib()
peak = 0
peak_processes = []
started = time.monotonic()
reason = None
try:
    while proc.poll() is None:
        available = available_kib()
        minimum = min(minimum, available)
        rss = 0
        processes = []
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                stat = (entry / "stat").read_text().rsplit(")", 1)[1].split()
                if int(stat[2]) != proc.pid:  # process group ID
                    continue
                for line in (entry / "status").read_text().splitlines():
                    if line.startswith("VmRSS:"):
                        process_rss = int(line.split()[1])
                        rss += process_rss
                        name = (entry / "comm").read_text().strip()
                        process = {"name": name, "rss_mib": process_rss / 1024}
                        if name == "compile":
                            args = (
                                (entry / "cmdline")
                                .read_bytes()
                                .decode(errors="replace")
                                .split("\0")
                            )
                            if "-p" in args:
                                process["package"] = args[args.index("-p") + 1]
                        processes.append(process)
            except (OSError, ValueError, IndexError):
                pass
        if rss > peak:
            peak, peak_processes = rss, processes
        if (
            available < 1536 * 1024
            or rss > rss_limit_mib * 1024
            or time.monotonic() - started > 180
        ):
            reason = (
                "memory_floor"
                if available < 1536 * 1024
                else "rss_limit"
                if rss > rss_limit_mib * 1024
                else "timeout"
            )
            break
        time.sleep(0.2)
finally:
    if proc.poll() is None:
        os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
    Path(sys.argv[1]).write_text(
        json.dumps(
            {
                "exit_code": proc.returncode,
                "abort_reason": reason,
                "rss_limit_mib": rss_limit_mib,
                "minimum_available_mib": minimum / 1024,
                "peak_process_group_rss_mib": peak / 1024,
                "peak_processes": peak_processes,
                "elapsed_seconds": time.monotonic() - started,
            },
            indent=2,
        )
        + "\n"
    )
raise SystemExit(1 if reason else proc.returncode)
