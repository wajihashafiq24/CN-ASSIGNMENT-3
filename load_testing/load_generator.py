#!/usr/bin/env python3
"""Exam load generator (Member 3).

Simulates thousands of students against the exam server using the shared protocol:
  * TCP, one JSON object per line, terminated by "\\n"
  * request : {"request_id": "...", "operation": "LOGIN|GET_PAPER|SAVE|HEARTBEAT|SUBMIT|RESUME", ...}
  * response: {"request_id": "...", "status": "OK|ERROR|BUSY...", "data": {...}}

Student behaviour model (per client, seeded -> reproducible):
  arrival  : uniform over --arrival-window seconds (start-of-exam burst)
  steady   : SAVE every --save-interval (+-10%), HEARTBEAT every --heartbeat-interval
  failures : --disconnect-prob (per SAVE: connection killed right after sending, before the ACK,
             then reconnect + RESUME + retry same seq), --dup-prob (resend same SAVE),
             --vanish-prob (client goes silent but keeps socket open = half-open peer),
             --storm-at/--storm-fraction (many clients drop & reconnect at the same instant)
  deadline : SUBMIT at (--duration - U(0, --spike-window))
  retries  : exponential backoff with jitter (--backoff exp|none|fixed)
  attackers: --slow-clients N slowloris-style connections (isolated lab only!)

Run:  python3 load_testing/load_generator.py --port 9000 --clients 2000 --out data/adhoc/run1
"""
import argparse
import asyncio
import csv
import json
import random
import socket
import struct
import sys
import time
import traceback
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from summarize import summarize  # noqa: E402

try:
    import resource
except ImportError:  # Windows
    resource = None

# ---- protocol constants: change here if Member 1/2 use different names ---------------------
OK_STATUSES = {"ok", "success"}
BUSY_STATUSES = {"busy", "overload", "overloaded", "rejected", "retry_later",
                 "too_many_requests", "unavailable"}
RESUME_SEQ_KEYS = ("saved_seqs", "seqs", "saves", "saved")  # keys in RESUME reply data


class ConnLost(Exception):
    pass


class Recorder:
    def __init__(self):
        self.t0 = time.perf_counter()
        self.reqs, self.conns, self.slow = [], [], []
        self.c = Counter()

    def rel(self):
        return time.perf_counter() - self.t0


def parse_groups(s):
    out = []
    for part in s.split(","):
        name, share = part.split(":")
        out.append((name, float(share)))
    tot = sum(x for _, x in out)
    return [(n, x / tot) for n, x in out]


def parse_group_ips(s):
    """'lab=10.0.0.11,10.0.0.12;hostel=10.0.0.21;*=10.0.0.5' -> {group: [ips]}"""
    out = {}
    if s:
        for part in s.split(";"):
            g, ips = part.split("=")
            out[g.strip()] = [x.strip() for x in ips.split(",") if x.strip()]
    return out


def group_of(i, n, groups):
    pos, acc = (i + 0.5) / n, 0.0
    for name, share in groups:
        acc += share
        if pos <= acc:
            return name
    return groups[-1][0]


class Student:
    def __init__(self, cfg, idx, rec, group, src):
        self.cfg, self.rec, self.group, self.src = cfg, rec, group, src
        self.gidx = cfg.id_offset + idx
        self.id = f"S{self.gidx:05d}"
        self.rng = random.Random(cfg.seed * 1_000_003 + self.gidx)
        self.token = None
        self.n = 0
        self.seq = 0
        self.acked = set()
        self.reader = self.writer = None
        self.last_rem = None
        self.login_ok = 0
        self.login_total = ""
        self.submit_ok = 0
        self.vanish_detect = ""

    # ------------------------------------------------------------------ helpers
    def backoff(self, attempt):
        c = self.cfg
        if c.backoff == "none":
            return 0.0
        if c.backoff == "fixed":
            return c.backoff_base
        d = min(c.backoff_cap, c.backoff_base * (2 ** attempt))
        return d / 2 + self.rng.uniform(0, d / 2)  # "equal jitter"

    async def sleep_until(self, rel):
        d = rel - self.rec.rel()
        if d > 0:
            await asyncio.sleep(d)

    def frame(self, op, fields):
        self.n += 1
        rid = f"{self.id}-{self.n}"
        msg = {"request_id": rid, "operation": op}
        if self.token and op != "LOGIN":
            msg["session_token"] = self.token
        msg.update(fields)
        return rid, (json.dumps(msg, separators=(",", ":")) + "\n").encode()

    # ------------------------------------------------------------------ connections
    async def _open(self):
        cfg = self.cfg
        loop = asyncio.get_running_loop()
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setblocking(False)
        try:
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if cfg.nodelay else 0)
            if cfg.rcvbuf:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, cfg.rcvbuf)
            if cfg.sndbuf:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, cfg.sndbuf)
            if self.src:
                s.bind((self.src, 0))
            await asyncio.wait_for(loop.sock_connect(s, (cfg.host, cfg.port)), cfg.connect_timeout)
            self.reader, self.writer = await asyncio.open_connection(sock=s, limit=1 << 24)
        except BaseException:
            s.close()
            raise

    async def connect(self, reason):
        cfg, rec = self.cfg, self.rec
        t_first = time.perf_counter()
        for attempt in range(cfg.connect_retries + 1):
            t = time.perf_counter()
            try:
                await self._open()
                now = time.perf_counter()
                rec.conns.append((round(rec.rel(), 4), self.id, self.group, attempt,
                                  round(now - t, 4), round(now - t_first, 4), 1, "", reason))
                return True
            except (OSError, asyncio.TimeoutError) as e:
                err = type(e).__name__ + (f":{e.errno}" if getattr(e, "errno", None) else "")
                rec.conns.append((round(rec.rel(), 4), self.id, self.group, attempt,
                                  round(time.perf_counter() - t, 4), 0, 0, err, reason))
                if attempt < cfg.connect_retries:
                    await asyncio.sleep(self.backoff(attempt))
        rec.c["conn_failed_final"] += 1
        return False

    def drop(self, rst=False):
        if self.writer is None:
            return
        try:
            if rst:  # SO_LINGER(1,0) -> RST instead of FIN: simulates a crashed client
                self.writer.get_extra_info("socket").setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                self.writer.transport.abort()
            else:
                self.writer.close()
        except Exception:
            pass
        self.reader = self.writer = None

    async def establish(self):
        if not await self.connect("reconnect" if self.token else "initial"):
            return False
        if self.token and self.cfg.mode == "persistent":
            try:
                outcome, resp = await self.rpc("RESUME")
            except ConnLost:
                self.drop()
                return False
            self.rec.c["resume"] += 1
            if outcome == "ok":
                self.check_resume(resp)
        return True

    def check_resume(self, resp):
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        for k in RESUME_SEQ_KEYS:
            if k in data and data[k] is not None:
                held = {x["seq"] if isinstance(x, dict) and "seq" in x else x for x in data[k]}
                lost = self.acked - held
                self.rec.c["lost_acked"] += len(lost)  # acknowledged earlier but server forgot it!
                return
        self.rec.c["resume_unparsed"] += 1

    # ------------------------------------------------------------------ request/response
    async def rpc(self, op, attempt=0, **fields):
        rid, data = self.frame(op, fields)
        t = time.perf_counter()
        lost, resp, nbytes = None, None, 0
        try:
            self.writer.write(data)
            await self.writer.drain()
            while True:
                line = await asyncio.wait_for(self.reader.readline(), self.cfg.request_timeout)
                if not line:
                    raise ConnLost("conn_error")
                nbytes = len(line)
                try:
                    r = json.loads(line)
                except ValueError:
                    raise ConnLost("bad_json")
                if r.get("request_id") == rid:  # ignore stale replies from earlier retries
                    resp = r
                    break
        except asyncio.TimeoutError:
            lost = "timeout"
        except (OSError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            lost = "conn_error"
        except ConnLost as e:
            lost = str(e)
        lat = time.perf_counter() - t
        if lost:
            self.rec.reqs.append((round(self.rec.rel(), 4), self.id, self.group, op,
                                  round(lat * 1000, 3), lost, "", attempt, nbytes))
            raise ConnLost(lost)
        status = str(resp.get("status", "")).lower()
        outcome = "ok" if status in OK_STATUSES else "busy" if status in BUSY_STATUSES else "error"
        self.rec.reqs.append((round(self.rec.rel(), 4), self.id, self.group, op,
                              round(lat * 1000, 3), outcome, status, attempt, nbytes))
        if outcome == "ok":
            self.note_timer(resp)
        return outcome, resp

    def note_timer(self, resp):
        d = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        rem = d.get("remaining_time", resp.get("remaining_time"))
        if isinstance(rem, (int, float)):
            if self.last_rem is not None and rem > self.last_rem + 1.0:
                self.rec.c["timer_inconsistent"] += 1
            self.last_rem = rem

    async def call(self, op, **fields):
        """One logical request with reconnect + retry. Returns (outcome, resp)."""
        cfg = self.cfg
        for attempt in range(cfg.max_attempts):
            try:
                if self.writer is None and not await self.establish():
                    await asyncio.sleep(self.backoff(attempt))
                    continue
                outcome, resp = await self.rpc(op, attempt, **fields)
            except ConnLost:
                self.drop()
                await asyncio.sleep(self.backoff(attempt))
                continue
            if cfg.mode == "per_request":
                self.drop()  # client closes first -> TIME_WAIT lands on the client
            if outcome == "busy":
                self.rec.c["busy"] += 1
                await asyncio.sleep(self.backoff(attempt + 1))
                continue
            return outcome, resp
        return "fail", None

    # ------------------------------------------------------------------ behaviours
    async def do_save(self):
        cfg, rng = self.cfg, self.rng
        self.seq += 1
        seq = self.seq
        fields = {"seq": seq, "question_id": rng.randint(1, cfg.questions),
                  "answer": "".join(rng.choices("ABCDabcd0123456789 ", k=cfg.answer_bytes))}
        if cfg.mode == "persistent" and self.writer is not None and rng.random() < cfg.disconnect_prob:
            # lost-ACK scenario: send, then die before reading the ACK. Retry must be idempotent.
            _, data = self.frame("SAVE", fields)
            try:
                self.writer.write(data)
                await self.writer.drain()
            except OSError:
                pass
            self.rec.c["midsave_abort"] += 1
            self.rec.c["disconnects"] += 1
            self.drop(rst=True)
            await asyncio.sleep(rng.uniform(0.1, 1.0))
        outcome, _ = await self.call("SAVE", **fields)
        if outcome == "ok":
            self.acked.add(seq)
            if rng.random() < cfg.dup_prob:  # client retry after "lost" ACK
                self.rec.c["dup_sent"] += 1
                o2, _ = await self.call("SAVE", **fields)
                if o2 != "ok":
                    self.rec.c["dup_failed"] += 1

    async def disconnect(self, delay=None):
        self.rec.c["disconnects"] += 1
        self.drop(rst=True)
        await asyncio.sleep(self.rng.uniform(0.2, 2.0) if delay is None else delay)
        if self.cfg.mode == "persistent":
            await self.establish()

    async def vanish(self):
        """Go silent but keep the socket open; measure when the server closes it."""
        cfg, rec = self.cfg, self.rec
        t = rec.rel()
        rec.c["vanished"] += 1
        end = cfg.duration + cfg.grace
        try:
            while rec.rel() < end:
                b = await asyncio.wait_for(self.reader.read(1024), max(0.1, end - rec.rel()))
                if not b:
                    self.vanish_detect = round(rec.rel() - t, 3)
                    break
        except (asyncio.TimeoutError, OSError):
            pass
        self.drop()

    async def run(self):
        cfg, rec, rng = self.cfg, self.rec, self.rng
        start = rng.uniform(0, cfg.arrival_window) if cfg.arrival_window > 0 else 0.0
        await self.sleep_until(start)
        t_arr = rec.rel()
        outcome, resp = await self.call("LOGIN", student_id=self.id, password=cfg.password)
        if outcome != "ok":
            rec.c["login_failed"] += 1
            return
        data = resp.get("data") if isinstance(resp.get("data"), dict) else {}
        self.token = data.get("session_token") or resp.get("session_token")
        if not self.token:
            rec.c["login_no_token"] += 1
            return
        self.login_ok, self.login_total = 1, round(rec.rel() - t_arr, 4)
        self.note_timer(resp)
        await self.call("GET_PAPER")

        now = rec.rel()
        submit_at = max(now + 0.5, cfg.duration - rng.uniform(0, cfg.spike_window))
        next_save = now + rng.uniform(0, cfg.save_interval)
        next_hb = now + rng.uniform(0, cfg.heartbeat_interval)
        vanish_at = rng.uniform(now, submit_at) if rng.random() < cfg.vanish_prob else None
        in_storm = cfg.storm_at is not None and rng.random() < cfg.storm_fraction
        while True:
            events = [(submit_at, "submit"), (next_save, "save"), (next_hb, "hb")]
            if vanish_at is not None:
                events.append((vanish_at, "vanish"))
            if in_storm:
                events.append((cfg.storm_at, "storm"))
            t, kind = min(events)
            await self.sleep_until(t)
            if kind == "submit":
                break
            if kind == "save":
                await self.do_save()
                next_save = rec.rel() + cfg.save_interval * rng.uniform(0.9, 1.1)
            elif kind == "hb":
                await self.call("HEARTBEAT")
                next_hb = rec.rel() + cfg.heartbeat_interval * rng.uniform(0.9, 1.1)
            elif kind == "vanish":
                if self.writer is not None and cfg.mode == "persistent":
                    await self.vanish()
                    return
                vanish_at = None
            elif kind == "storm":
                in_storm = False
                await self.disconnect(delay=0)

        if cfg.verify_resume and cfg.mode == "persistent":
            self.drop(rst=True)
            await self.establish()  # RESUME -> check_resume() counts any lost acknowledged save
        outcome, _ = await self.call("SUBMIT")
        self.submit_ok = int(outcome == "ok")
        if outcome == "ok" and rng.random() < cfg.dup_prob:
            rec.c["dup_sent"] += 1
            o2, _ = await self.call("SUBMIT")
            if o2 != "ok":
                rec.c["dup_failed"] += 1
        self.drop()

    async def safe_run(self):
        try:
            await self.run()
        except asyncio.CancelledError:
            self.drop()
            raise
        except Exception:
            self.rec.c["client_crash"] += 1
            if self.rec.c["client_crash"] == 1:
                traceback.print_exc()
            self.drop()


async def slow_client(cfg, i, rec):
    """Slowloris-like: opens a connection, sends a never-finished message one byte at a time."""
    await asyncio.sleep(cfg.slow_start)
    t = time.perf_counter()
    closed = 0
    try:
        r, w = await asyncio.wait_for(asyncio.open_connection(cfg.host, cfg.port), cfg.connect_timeout)
    except (OSError, asyncio.TimeoutError):
        rec.c["slow_connect_failed"] += 1
        return
    try:
        w.write(b'{"request_id":"slow-%d","operation":"LOGIN","student_id":"' % i)
        await w.drain()
        end = t + cfg.duration + cfg.grace
        while time.perf_counter() < end:
            try:
                data = await asyncio.wait_for(r.read(1024), cfg.slow_interval)
                if not data:
                    closed = 1
                    break
            except asyncio.TimeoutError:
                w.write(b"x")
                await w.drain()
    except (OSError, asyncio.CancelledError):
        closed = 1
    finally:
        rec.slow.append((i, round(time.perf_counter() - t, 3), closed))
        try:
            w.close()
        except Exception:
            pass


async def progress(cfg, rec, students):
    while True:
        await asyncio.sleep(5)
        li = sum(s.login_ok for s in students)
        err = sum(1 for r in rec.reqs if r[5] != "ok")
        print(f"[{rec.rel():6.1f}s] logged_in={li}/{len(students)} requests={len(rec.reqs)} "
              f"non_ok={err} disconnects={rec.c['disconnects']}", flush=True)


def raise_nofile(need):
    if resource is None:
        return
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = 1_048_576 if hard == resource.RLIM_INFINITY else hard
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (target, hard))
    except (ValueError, OSError):
        pass
    soft, _ = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < need:
        print(f"WARNING: open-file limit {soft} < ~{need}; run 'ulimit -n 65535' first", file=sys.stderr)


def write_csv(path, header, rows):
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


async def amain(cfg):
    raise_nofile(int(cfg.clients * 1.3) + cfg.slow_clients + 100)
    if cfg.arrival_window >= cfg.duration - cfg.spike_window:
        print("WARNING: arrival-window should be well below duration-spike-window", file=sys.stderr)
    groups, gips = parse_groups(cfg.groups), parse_group_ips(cfg.group_ips)
    rec = Recorder()
    students = []
    for i in range(cfg.clients):
        g = group_of(i, cfg.clients, groups)
        ips = gips.get(g) or gips.get("*") or []
        students.append(Student(cfg, i, rec, g, ips[i % len(ips)] if ips else None))
    tasks = [asyncio.create_task(s.safe_run()) for s in students]
    tasks += [asyncio.create_task(slow_client(cfg, i, rec)) for i in range(cfg.slow_clients)]
    prog = asyncio.create_task(progress(cfg, rec, students))
    try:
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True),
                               cfg.duration + cfg.grace + cfg.arrival_window + 120)
    except asyncio.TimeoutError:
        print("global timeout reached, cancelling clients", file=sys.stderr)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    prog.cancel()

    out = Path(cfg.out)
    out.mkdir(parents=True, exist_ok=True)
    write_csv(out / "requests.csv", ["t", "client", "group", "op", "latency_ms", "outcome",
                                     "status", "attempt", "resp_bytes"], rec.reqs)
    write_csv(out / "connections.csv", ["t", "client", "group", "attempt", "setup_s", "total_s",
                                        "ok", "error", "reason"], rec.conns)
    write_csv(out / "clients.csv", ["client", "group", "login_ok", "login_total_s", "submit_ok",
                                    "vanish_detect_s"],
              [(s.id, s.group, s.login_ok, s.login_total, s.submit_ok, s.vanish_detect) for s in students])
    write_csv(out / "slow.csv", ["id", "hold_s", "closed_by_server"], rec.slow)
    json.dump(dict(rec.c), open(out / "counters.json", "w"))
    json.dump(vars(cfg), open(out / "config.json", "w"), indent=2)
    summ = summarize(out)
    summ["wall_s"] = round(rec.rel(), 2)
    json.dump(summ, open(out / "summary.json", "w"), indent=2)
    s_ = summ
    print(f"\nDONE in {summ['wall_s']}s -> {out}\n"
          f"  login ok/failed : {s_['login']['ok']}/{s_['login']['failed']}  "
          f"p95={s_['login']['total_s'].get('p95')}\n"
          f"  submit ok       : {s_['spike']['clients_submit_ok']}/{s_['spike']['clients_total']}\n"
          f"  lost acked      : {s_['correctness']['lost_acked']}  "
          f"jain={s_['fairness']['jain_clients_save_latency']}")


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a = p.add_argument
    a("--host", default="127.0.0.1"); a("--port", type=int, default=9000)
    a("--clients", type=int, default=2000); a("--id-offset", type=int, default=0,
      help="use different offsets when running from several client hosts")
    a("--seed", type=int, default=1); a("--out", default="data/adhoc/run")
    a("--password", default="exam123")
    # timeline (seconds; real exam = 30 s autosave, we compress time for experiments)
    a("--arrival-window", type=float, default=60); a("--duration", type=float, default=120)
    a("--spike-window", type=float, default=5); a("--grace", type=float, default=15)
    a("--save-interval", type=float, default=30); a("--heartbeat-interval", type=float, default=10)
    a("--answer-bytes", type=int, default=200); a("--questions", type=int, default=40)
    # failure model
    a("--disconnect-prob", type=float, default=0.0); a("--dup-prob", type=float, default=0.0)
    a("--vanish-prob", type=float, default=0.0)
    a("--storm-at", type=float, default=None); a("--storm-fraction", type=float, default=0.5)
    a("--verify-resume", action="store_true")
    # connection style / TCP options
    a("--mode", choices=["persistent", "per_request"], default="persistent")
    a("--nodelay", action=argparse.BooleanOptionalAction, default=True)
    a("--rcvbuf", type=int, default=0); a("--sndbuf", type=int, default=0)
    # path groups / multiple source IPs
    a("--groups", default="lab:0.5,hostel:0.3,mobile:0.2")
    a("--group-ips", default="", help="'lab=10.0.0.11,10.0.0.12;hostel=10.0.0.21;mobile=10.0.0.31'")
    # retry policy
    a("--connect-timeout", type=float, default=10); a("--request-timeout", type=float, default=10)
    a("--connect-retries", type=int, default=5); a("--max-attempts", type=int, default=6)
    a("--backoff", choices=["exp", "none", "fixed"], default="exp")
    a("--backoff-base", type=float, default=0.5); a("--backoff-cap", type=float, default=8)
    # slow-client (slowloris) attackers - isolated lab only
    a("--slow-clients", type=int, default=0); a("--slow-interval", type=float, default=5)
    a("--slow-start", type=float, default=0)
    return p.parse_args(argv)


if __name__ == "__main__":
    asyncio.run(amain(parse_args()))
