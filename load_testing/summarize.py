#!/usr/bin/env python3
"""Turn the raw CSV/JSON files written by load_generator.py into one summary dict.

Works on one run directory or on several (e.g. one per client host) which are merged.
"""
import csv
import json
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path


def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    k = (len(sorted_vals) - 1) * p / 100.0
    f, c = math.floor(k), math.ceil(k)
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def lat_stats(vals):
    v = sorted(vals)
    if not v:
        return {"n": 0}
    return {"n": len(v), "mean": sum(v) / len(v), "p50": pct(v, 50),
            "p95": pct(v, 95), "p99": pct(v, 99), "max": v[-1]}


def jain(xs):
    """Jain's fairness index: (sum x)^2 / (n * sum x^2); 1.0 = perfectly fair."""
    xs = [x for x in xs if x is not None]
    if not xs:
        return None
    s, q = sum(xs), sum(x * x for x in xs)
    return (s * s) / (len(xs) * q) if q > 0 else None


def _rows(dirs, name):
    for d in dirs:
        p = Path(d) / name
        if p.exists():
            with open(p, newline="") as f:
                yield from csv.DictReader(f)


def summarize(dirs):
    dirs = [dirs] if isinstance(dirs, (str, Path)) else list(dirs)
    reqs = list(_rows(dirs, "requests.csv"))
    conns = list(_rows(dirs, "connections.csv"))
    clients = list(_rows(dirs, "clients.csv"))
    slow = list(_rows(dirs, "slow.csv"))
    counters = Counter()
    for d in dirs:
        p = Path(d) / "counters.json"
        if p.exists():
            counters.update(json.load(open(p)))

    out = {"n_clients": len(clients)}

    # ---- per-operation request stats -------------------------------------------------
    ops = defaultdict(lambda: {"o": Counter(), "lat": []})
    for r in reqs:
        o = ops[r["op"]]
        o["o"][r["outcome"]] += 1
        if r["outcome"] == "ok":
            o["lat"].append(float(r["latency_ms"]))
    out["ops"] = {}
    for op, v in ops.items():
        total = sum(v["o"].values())
        out["ops"][op] = {
            "count": total,
            **{k: v["o"].get(k, 0) for k in ("ok", "busy", "error", "timeout", "conn_error")},
            "error_rate": 1 - v["o"].get("ok", 0) / total if total else None,
            "latency_ms": lat_stats(v["lat"]),
        }

    # ---- login (connect + retries + LOGIN) --------------------------------------------
    login_ok = [c for c in clients if c["login_ok"] == "1"]
    out["login"] = {"ok": len(login_ok), "failed": len(clients) - len(login_ok),
                    "total_s": lat_stats([float(c["login_total_s"]) for c in login_ok])}

    # ---- connection setup (look for ~1 s / 3 s / 7 s SYN-retransmission steps) ----------
    okc = [c for c in conns if c["ok"] == "1"]
    setups = [float(c["setup_s"]) for c in okc]
    b = Counter()
    for s in setups:
        b["lt_0.5s" if s < 0.5 else "0.5-2s(~1s SYN rtx)" if s < 2 else
          "2-5s(~3s SYN rtx)" if s < 5 else "5-10s(~7s SYN rtx)" if s < 10 else "ge_10s"] += 1
    errs = Counter(c["error"] for c in conns if c["ok"] == "0")
    out["connections"] = {
        "total_connects_ok": len(okc),
        "failed_attempts": sum(errs.values()),
        "errors": dict(errs),
        "setup_s": lat_stats(setups),
        "setup_buckets": dict(b),
        "failure_rate": (len(clients) - len(login_ok)) / len(clients) if clients else None,
    }

    # ---- per group + fairness ----------------------------------------------------------
    per_client, per_group = defaultdict(list), defaultdict(list)
    for r in reqs:
        if r["op"] == "SAVE" and r["outcome"] == "ok":
            per_client[r["client"]].append(float(r["latency_ms"]))
            per_group[r["group"]].append(float(r["latency_ms"]))
    mean = lambda v: sum(v) / len(v)
    out["groups"] = {g: {"save_ms": lat_stats(v)} for g, v in per_group.items()}
    out["fairness"] = {
        "jain_clients_save_latency": jain([mean(v) for v in per_client.values()]),
        "jain_groups_save_latency": jain([mean(v) for v in per_group.values()]),
    }

    # ---- deadline spike ----------------------------------------------------------------
    sub = [r for r in reqs if r["op"] == "SUBMIT"]
    sub_ok = [r for r in sub if r["outcome"] == "ok"]
    spike = {"clients_submit_ok": sum(1 for c in clients if c["submit_ok"] == "1"),
             "clients_total": len(clients)}
    if sub:
        first_start = min(float(r["t"]) - float(r["latency_ms"]) / 1000 for r in sub)
        spike["first_submit_s"] = first_start
        if sub_ok:
            spike["last_ack_s"] = max(float(r["t"]) for r in sub_ok)
            spike["ack_span_s"] = spike["last_ack_s"] - first_start
        spike["latency_ms"] = lat_stats([float(r["latency_ms"]) for r in sub_ok])
    out["spike"] = spike

    # ---- correctness + counters --------------------------------------------------------
    out["correctness"] = {k: counters.get(k, 0) for k in (
        "lost_acked", "timer_inconsistent", "dup_sent", "dup_failed", "midsave_abort",
        "resume", "resume_unparsed", "disconnects", "busy")}
    out["counters"] = dict(counters)

    # ---- dead-peer detection / slow clients ---------------------------------------------
    det = [float(c["vanish_detect_s"]) for c in clients if c["vanish_detect_s"] not in ("", None)]
    out["deadpeer"] = {"vanished": counters.get("vanished", 0), "detect_s": lat_stats(det)}
    if slow:
        out["slowloris"] = {"n": len(slow),
                            "closed_by_server": sum(1 for s in slow if s["closed_by_server"] == "1"),
                            "hold_s": lat_stats([float(s["hold_s"]) for s in slow])}
    return out


if __name__ == "__main__":
    print(json.dumps(summarize(sys.argv[1:]), indent=2))
