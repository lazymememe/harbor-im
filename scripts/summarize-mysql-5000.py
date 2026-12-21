#!/usr/bin/env python3
import json
import os
from pathlib import Path

root = Path(os.environ.get("MYSQL_BENCH_EVIDENCE_DIR", "docs/evidence-mysql-retest"))
rows = [json.loads(line) for line in (root / "load.jsonl").read_text().splitlines()]
result = next(r for r in rows if "stage_result" in r)
final = next(r for r in rows if "final" in r)
records = json.loads((root / "messages.json").read_text())
verified = sum(
    r["Done"]
    and not r["Error"]
    and r["Receiver"] == r["Sender"] ^ 1
    and r["MessageID"] == r["AckMessageID"]
    and r["Seq"] == r["AckSeq"]
    and r["MessageID"] > 0
    for r in records.values()
)
s = {k: v for k, v in result.items() if k not in ["end_of_load", "after_drain"]}
s["messages_at_first_drain"] = s["messages"]
s["messages"] = next(r["messages"] for r in rows if "final_stage" in r)
s["final"] = final["final"]
s["errors"] = final["errors"]
s["verified_receiver_and_identity_records"] = verified
s["actual_submitted_per_second"] = s["messages"]["submitted"] / s["seconds"]
m = s["messages"]
f = s["final"]
expected = int(os.environ.get("MYSQL_BENCH_EXPECTED_MESSAGES", "12000"))
s["accepted"] = (
    len(records)
    == verified
    == m["submitted"]
    == m["ack_success"]
    == m["recipient_bodies"]
    == expected
    and m["explicit_errors"] == m["ack_unknown"] == s["generator_dropped"] == 0
    and f["active_client"] == 5000
    and all(
        f[k] == 0
        for k in [
            "failed_dials",
            "duplicates",
            "unexpected_closes",
            "fetch_errors",
            "fetch_dropped",
            "sync_errors_gateway1",
            "sync_errors_gateway2",
        ]
    )
)
s["outbox_fully_drained"] = f["outbox_backlog"] == 0
s["delivery_complete"] = (
    verified == m["submitted"] == m["ack_success"] == m["recipient_bodies"] == expected
)
s["synchronization_rpc_errors"] = f["sync_errors_gateway1"] + f["sync_errors_gateway2"]
s["acceptance_failure_reasons"] = (
    [
        str(s["synchronization_rpc_errors"])
        + " event synchronization RPC errors recovered by retries"
    ]
    if s["synchronization_rpc_errors"]
    else []
)
(root / "summary.json").write_text(json.dumps(s, ensure_ascii=False, indent=2) + "\n")
lines = [
    "# 无 Raft 版本：5000 在线实测",
    "",
    f"5000 用户、2500 组跨网关私聊、每秒 200 条短文本、发压 {s['seconds']:.6f} 秒，实际 {s['actual_submitted_per_second']:.4f} 条/秒。",
    "",
    f"发送 {m['submitted']}；ACK {m['ack_success']}；对方正文 {m['recipient_bodies']}；身份验证通过 {verified}；正确性验收 {s['accepted']}。",
    "",
    "| 延迟 ms | p50 | p95 | p99 | 最大值 |",
    "|---|---:|---:|---:|---:|",
]
for title, key in [
    ("持久化 ACK", "ack_ms"),
    ("对方收到事件", "recipient_event_ms"),
    ("对方 HTTP 获取正文", "recipient_body_ms"),
]:
    v = m[key]
    lines.append(f"| {title} | {v.get('p50')} | {v.get('p95')} | {v.get('p99')} | {v.get('max')} |")
lines += [
    "",
    f"发压结束 Outbox 积压 {result['end_of_load']['outbox_backlog']}；最终积压 {f['outbox_backlog']}。最终在线 {f['active_client']}；异常断连 {f['unexpected_closes']}；重复 {f['duplicates']}；正文获取错误 {f['fetch_errors']}。",
    "",
    f"MySQL Questions/秒 {s['mysql_rates']['Questions_per_second']:.3f}，SELECT/秒 {s['mysql_rates']['Com_select_per_second']:.3f}。",
    "",
    "原始业务源码未改动；单业务服务、双网关、默认 4 Outbox/8 Push Worker、Kafka。事件只有消息定位信息，所以两端收到事件后各经 HTTP 取正文；收件人延迟从发送前开始，包含 HTTP 排队和获取。256 个正文获取 worker，队列有界，发生器丢弃/HTTP 错误独立统计。无 Raft、无已读/送达回执、无附件。",
    "",
    "与新版运行相同的 Go 进程限制：GOMAXPROCS=2、GOMEMLIMIT=192MiB（软限制）、GOGC=50。两轮是同机不同时段的测量，不能排除宿主机资源争用差异，也未测最大吞吐。",
]
lines += [
    "",
    f"同步 RPC 错误 {s['synchronization_rpc_errors']} 次。严格验收要求同步错误为0；消息全部补齐也不等于零错误通过。",
    "",
    f"发压结束正文获取队列积压 {result['end_of_load']['fetch_queue']} 个任务（含发送者和接收者）；正文延迟包括 HTTP 客户端排队，不能当作服务端纯处理时间。",
]
(root / "RESULTS.md").write_text("\n".join(lines) + "\n")
print(
    json.dumps(
        {
            "accepted": s["accepted"],
            "messages": m,
            "mysql_rates": s["mysql_rates"],
            "outbox_final": f["outbox_backlog"],
        },
        ensure_ascii=False,
        indent=2,
    )
)
if not s["accepted"]:
    raise SystemExit("load correctness checks failed; see summary.json")
