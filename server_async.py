"""V3: event-driven (asyncio) exam server.

Operations : LOGIN, RESUME, GET_PAPER, SAVE, SUBMIT, HEARTBEAT
Requests   : {"request_id": "...", "operation": "...", ...fields}
Responses  : {"request_id": "...", "status": "success"|"error", "data": {...}}
Every success reply to SAVE/SUBMIT/HEARTBEAT carries "remaining_time"
(server clock is authoritative) and SAVE/SUBMIT replies carry "seq"/"ack".

Run:  python server_async.py --port 5001 --db exam.db --flush-mode group
"""
import argparse
import asyncio
import json
import logging
import os
import random
import secrets
import signal
import socket
import time
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from async_protocol import read_message, write_message
from store import ExamStore

log = logging.getLogger("exam")

PAPER = {
    "title": "Sample mid-term",
    "questions": [{"id": str(i), "text": f"Question {i}"} for i in range(1, 21)],
}
MAX_ANSWER_CHARS = 8192


@dataclass
class Config:
    host: str = "0.0.0.0"
    port: int = 5001
    db_path: str = "exam.db"
    duration: float = 3600.0        # exam length in seconds (stored once in the DB)
    grace: float = 5.0              # network-delay allowance after the deadline
    backlog: int = 4096             # listen() backlog (capped by net.core.somaxconn)
    # timeouts
    login_timeout: float = 10.0     # must LOGIN/RESUME within this time of connecting
    idle_timeout: float = 90.0      # 3 missed 30 s heartbeats
    read_timeout: float = 10.0      # rest of a message must arrive within this
    write_timeout: float = 10.0     # slow reader cannot block us forever
    # TCP options
    nodelay: bool = True
    keepalive_idle: int = 60
    keepalive_interval: int = 10
    keepalive_count: int = 3
    # overload protection
    max_connections: int = 2500
    max_unauth_per_ip: int = 500    # loose limit BEFORE login (NAT labs share one IP)
    max_inflight: int = 256         # requests being processed at once
    max_pending: int = 1024         # in-flight + queued; beyond this -> BUSY
    rate_limit: float = 20.0        # requests/second per session (after login)
    rate_burst: int = 40
    # durability
    flush_mode: str = "per_save"    # per_save | group
    group_wait_ms: float = 5.0
    group_max_batch: int = 500
    # observability
    stats_interval: float = 0.0
    stats_file: str = ""


def ok(rid, **data):
    return {"request_id": rid, "status": "success", "data": data}


def err(rid, code, message, **extra):
    return {"request_id": rid, "status": "error", "data": {"code": code, "message": message, **extra}}


class ConnState:
    """Per-connection state + token bucket rate limiter."""

    def __init__(self, writer, ip, rate, burst):
        self.writer, self.ip = writer, ip
        self.token = None
        self.unauth_counted = True
        self.rate, self.burst = rate, burst
        self.tokens, self.last = float(burst), time.monotonic()

    def allow(self):
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


class GroupCommitter:
    """Single writer task. Collects write ops and applies them in ONE transaction.

    per_save: one commit (= one fsync) per operation -> simplest, slowest.
    group   : wait group_wait_ms, then commit everything queued in one fsync.
    The caller's future is resolved only AFTER the commit, so ACK => durable.
    """

    def __init__(self, server):
        self.server = server
        self.queue = asyncio.Queue()
        self.task = None

    def start(self):
        self.task = asyncio.create_task(self._run())

    async def submit(self, op):
        fut = asyncio.get_running_loop().create_future()
        await self.queue.put((op, fut))
        return await fut

    async def _run(self):
        cfg, loop = self.server.cfg, asyncio.get_running_loop()
        while True:
            batch = [await self.queue.get()]
            if cfg.flush_mode == "group":
                await asyncio.sleep(cfg.group_wait_ms / 1000)
                while len(batch) < cfg.group_max_batch and not self.queue.empty():
                    batch.append(self.queue.get_nowait())
            try:
                t0 = time.monotonic()
                results = await loop.run_in_executor(
                    self.server.db_pool, self.server.store.apply_batch, [op for op, _ in batch])
                self.server.counters["commits"] += 1
                self.server.counters["committed_ops"] += len(batch)
                self.server.commit_ms.append((time.monotonic() - t0) * 1000)
                for (_, fut), res in zip(batch, results):
                    if not fut.done():
                        fut.set_result(res)
            except Exception as exc:  # DB failure: NOT acked, client will retry
                log.exception("commit failed")
                for _, fut in batch:
                    if not fut.done():
                        fut.set_exception(exc)


class ExamServer:
    def __init__(self, cfg, store):
        self.cfg, self.store = cfg, store
        self.counters = Counter()
        self.latency_ms = deque(maxlen=20000)
        self.commit_ms = deque(maxlen=5000)
        self.exam_end = store.get_or_create_exam_end(cfg.duration)
        self.db_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="db")
        self.open_conns = 0
        self.pending = 0
        self.unauth_by_ip = defaultdict(int)
        self.sessions = {}      # token -> ConnState (at most one live connection per session)
        self.writers = set()
        self.srv = None

    # ------------------------------------------------------------ lifecycle
    async def start(self):
        self.sem = asyncio.Semaphore(self.cfg.max_inflight)
        self.committer = GroupCommitter(self)
        self.committer.start()
        self.srv = await asyncio.start_server(
            self.handle_client, self.cfg.host, self.cfg.port, backlog=self.cfg.backlog)
        self.stats_task = asyncio.create_task(self._stats_loop()) if self.cfg.stats_interval > 0 else None
        log.info("async server on %s:%s flush=%s backlog=%s exam_end_in=%.0fs",
                 self.cfg.host, self.cfg.port, self.cfg.flush_mode, self.cfg.backlog, self.remaining())

    async def stop(self):
        self.srv.close()
        for w in list(self.writers):
            w.close()
        try:
            await asyncio.wait_for(self.srv.wait_closed(), 2)
        except Exception:
            pass
        self.committer.task.cancel()
        if self.stats_task:
            self.stats_task.cancel()
        self.db_pool.shutdown(wait=True)
        self.store.close()

    def remaining(self):
        return round(max(0.0, self.exam_end - time.time()), 3)

    # ------------------------------------------------------------ helpers
    def _tune_socket(self, writer):
        sock = writer.get_extra_info("socket")
        if sock is None:
            return
        c = self.cfg
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if c.nodelay else 0)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            if hasattr(socket, "TCP_KEEPIDLE"):  # Linux only
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, c.keepalive_idle)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, c.keepalive_interval)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, c.keepalive_count)
        except OSError:
            pass

    @staticmethod
    def _retry_hint():
        return random.randint(500, 2000)  # ms; client should still add its own backoff+jitter

    async def _reject(self, writer, code, message):
        try:
            await write_message(writer, err(None, code, message, retry_after_ms=self._retry_hint()), 1.0)
        except Exception:
            pass
        finally:
            writer.close()

    def _bind(self, st, token):
        """One live connection per session: a new one replaces a stale/half-open old one."""
        old = self.sessions.get(token)
        if old is not None and old is not st:
            self.counters["session_takeovers"] += 1
            old.writer.close()
        self.sessions[token] = st
        st.token = token
        if st.unauth_counted:  # NAT-friendly: per-IP limit applies only until login
            st.unauth_counted = False
            self.unauth_by_ip[st.ip] -= 1

    # ------------------------------------------------------------ connection loop
    async def handle_client(self, reader, writer):
        peer = writer.get_extra_info("peername") or ("?", 0)
        ip, c, cfg = peer[0], self.counters, self.cfg
        c["accepted"] += 1

        if self.open_conns >= cfg.max_connections:
            c["rejected_max_conn"] += 1
            return await self._reject(writer, "BUSY", "Server connection limit reached")
        if self.unauth_by_ip[ip] >= cfg.max_unauth_per_ip:
            c["rejected_ip_limit"] += 1
            return await self._reject(writer, "BUSY", "Too many unauthenticated connections from this address")

        self._tune_socket(writer)
        self.open_conns += 1
        self.unauth_by_ip[ip] += 1
        self.writers.add(writer)
        st = ConnState(writer, ip, cfg.rate_limit, cfg.rate_burst)
        log.debug("connect %s", peer)

        try:
            while True:
                idle = cfg.idle_timeout if st.token else cfg.login_timeout
                try:
                    msg = await read_message(reader, idle, cfg.read_timeout)
                except asyncio.TimeoutError:
                    c["timeouts"] += 1
                    break
                except (ConnectionError, OSError):
                    c["conn_errors"] += 1
                    break
                except ValueError as exc:  # bad length / bad JSON / bad UTF-8
                    c["bad_frames"] += 1
                    await self._send(writer, err(None, "INVALID_MESSAGE", str(exc)))
                    break
                if msg is None:
                    break

                t0 = time.monotonic()
                rid = msg.get("request_id") if isinstance(msg, dict) else None
                c["requests"] += 1

                if not isinstance(msg, dict):
                    resp = err(rid, "INVALID_MESSAGE", "Message must be a JSON object")
                elif st.token and not st.allow():
                    c["rate_limited"] += 1
                    resp = err(rid, "RATE_LIMITED", "Too many requests", retry_after_ms=self._retry_hint())
                elif self.pending >= cfg.max_pending:
                    c["shed_busy"] += 1  # load shedding: fast "BUSY", client backs off
                    resp = err(rid, "BUSY", "Server overloaded, retry later", retry_after_ms=self._retry_hint())
                else:
                    self.pending += 1
                    try:
                        async with self.sem:
                            resp = await self.process(st, msg)
                    except Exception:
                        c["internal_errors"] += 1
                        log.exception("error handling %s", msg.get("operation"))
                        resp = err(rid, "INTERNAL_ERROR", "Request failed, safe to retry")
                    finally:
                        self.pending -= 1

                if resp["status"] == "error":
                    c["errors"] += 1
                if not await self._send(writer, resp):
                    break
                self.latency_ms.append((time.monotonic() - t0) * 1000)
        finally:
            self.open_conns -= 1
            self.writers.discard(writer)
            if st.unauth_counted:
                self.unauth_by_ip[ip] -= 1
                if self.unauth_by_ip[ip] <= 0:
                    self.unauth_by_ip.pop(ip, None)
            if st.token and self.sessions.get(st.token) is st:
                del self.sessions[st.token]
            writer.close()
            log.debug("disconnect %s", peer)

    async def _send(self, writer, resp):
        try:
            await write_message(writer, resp, self.cfg.write_timeout)
            return True
        except (asyncio.TimeoutError, ConnectionError, OSError):
            self.counters["write_failures"] += 1
            return False

    # ------------------------------------------------------------ request handling
    async def process(self, st, msg):
        rid, op = msg.get("request_id"), msg.get("operation")
        loop = asyncio.get_running_loop()
        now = time.time()

        if op == "LOGIN":
            sid = msg.get("student_id")
            if not isinstance(sid, str) or not (0 < len(sid) <= 64):
                return err(rid, "BAD_REQUEST", "student_id (1-64 chars) required")
            token, created, submitted = await self.committer.submit(
                ("login", sid, secrets.token_hex(16), now))
            self._bind(st, token)
            return ok(rid, ack="LOGIN", token=token, resumed=not created,
                      submitted=submitted, remaining_time=self.remaining())

        if op == "RESUME":
            token = msg.get("token")
            info = (await loop.run_in_executor(self.db_pool, self.store.resume_info, token)
                    if isinstance(token, str) else None)
            if info is None:
                return err(rid, "INVALID_TOKEN", "Unknown session token")
            self._bind(st, token)
            self.counters["resumes"] += 1
            return ok(rid, ack="RESUME", remaining_time=self.remaining(), **info)

        if op not in ("GET_PAPER", "SAVE", "SUBMIT", "HEARTBEAT"):
            return err(rid, "UNKNOWN_OPERATION", f"Unknown operation: {op}")
        if not st.token:
            return err(rid, "NOT_AUTHENTICATED", "LOGIN or RESUME first")

        if op == "HEARTBEAT":
            return ok(rid, ack="HEARTBEAT", remaining_time=self.remaining())

        if op == "GET_PAPER":
            return ok(rid, ack="GET_PAPER", paper=PAPER, remaining_time=self.remaining())

        if op == "SAVE":
            seq, qid, answer = msg.get("seq"), msg.get("question_id"), msg.get("answer")
            if (not isinstance(seq, int) or isinstance(seq, bool) or seq < 1
                    or not isinstance(qid, (str, int)) or isinstance(qid, bool)
                    or not isinstance(answer, str) or len(answer) > MAX_ANSWER_CHARS):
                return err(rid, "BAD_REQUEST", "SAVE needs int seq>=1, question_id, answer (str)")
            res = await self.committer.submit(
                ("save", st.token, seq, str(qid), answer, now, self.exam_end + self.cfg.grace))
            if res in ("stored", "duplicate"):
                if res == "duplicate":
                    self.counters["duplicate_saves"] += 1
                return ok(rid, ack="SAVE", seq=seq, duplicate=(res == "duplicate"),
                          remaining_time=self.remaining())
            if res == "already_submitted":
                return err(rid, "ALREADY_SUBMITTED", "Exam already submitted", seq=seq)
            if res == "late":
                return err(rid, "EXAM_CLOSED", "Deadline passed", seq=seq, remaining_time=0)
            return err(rid, "INVALID_TOKEN", "Session no longer exists")

        if op == "SUBMIT":
            res = await self.committer.submit(("submit", st.token, now))
            if res in ("submitted", "already_submitted"):
                if res == "already_submitted":
                    self.counters["duplicate_submits"] += 1
                return ok(rid, ack="SUBMIT", already_submitted=(res == "already_submitted"),
                          late=now > self.exam_end, remaining_time=self.remaining())
            return err(rid, "INVALID_TOKEN", "Session no longer exists")

    # ------------------------------------------------------------ observability (F9)
    def snapshot(self):
        lat = sorted(self.latency_ms)
        pick = lambda q: round(lat[min(len(lat) - 1, int(q * len(lat)))], 2) if lat else 0
        snap = {"t": round(time.time(), 2), "open_conns": self.open_conns, "pending": self.pending,
                "sessions": len(self.sessions), "commit_queue": self.committer.queue.qsize(),
                "lat_p50_ms": pick(0.50), "lat_p95_ms": pick(0.95), "lat_p99_ms": pick(0.99),
                **self.counters}
        try:
            snap["open_fds"] = len(os.listdir("/proc/self/fd"))
            import resource
            snap["max_rss_mb"] = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)
        except Exception:
            pass
        return snap

    async def _stats_loop(self):
        while True:
            await asyncio.sleep(self.cfg.stats_interval)
            line = json.dumps(self.snapshot())
            log.info("stats %s", line)
            if self.cfg.stats_file:
                with open(self.cfg.stats_file, "a") as f:
                    f.write(line + "\n")


def parse_args():
    p = argparse.ArgumentParser(description="Asyncio exam server (V3)")
    d = Config()
    p.add_argument("--host", default=d.host)
    p.add_argument("--port", type=int, default=d.port)
    p.add_argument("--db", dest="db_path", default=d.db_path)
    p.add_argument("--duration", type=float, default=d.duration)
    p.add_argument("--grace", type=float, default=d.grace)
    p.add_argument("--backlog", type=int, default=d.backlog)
    p.add_argument("--login-timeout", type=float, default=d.login_timeout)
    p.add_argument("--idle-timeout", type=float, default=d.idle_timeout)
    p.add_argument("--read-timeout", type=float, default=d.read_timeout)
    p.add_argument("--write-timeout", type=float, default=d.write_timeout)
    p.add_argument("--no-nodelay", dest="nodelay", action="store_false")
    p.add_argument("--keepalive-idle", type=int, default=d.keepalive_idle)
    p.add_argument("--keepalive-interval", type=int, default=d.keepalive_interval)
    p.add_argument("--keepalive-count", type=int, default=d.keepalive_count)
    p.add_argument("--max-connections", type=int, default=d.max_connections)
    p.add_argument("--max-unauth-per-ip", type=int, default=d.max_unauth_per_ip)
    p.add_argument("--max-inflight", type=int, default=d.max_inflight)
    p.add_argument("--max-pending", type=int, default=d.max_pending)
    p.add_argument("--rate-limit", type=float, default=d.rate_limit)
    p.add_argument("--rate-burst", type=int, default=d.rate_burst)
    p.add_argument("--flush-mode", choices=["per_save", "group"], default=d.flush_mode)
    p.add_argument("--group-wait-ms", type=float, default=d.group_wait_ms)
    p.add_argument("--group-max-batch", type=int, default=d.group_max_batch)
    p.add_argument("--stats-interval", type=float, default=d.stats_interval)
    p.add_argument("--stats-file", default=d.stats_file)
    p.add_argument("--log-level", default="INFO")
    ns = vars(p.parse_args())
    level = ns.pop("log_level")
    return Config(**ns), level


async def main_async(cfg):
    server = ExamServer(cfg, ExamStore(cfg.db_path))
    await server.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows: Ctrl+C raises KeyboardInterrupt instead
            pass
    await stop.wait()
    await server.stop()


if __name__ == "__main__":
    config, level = parse_args()
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")
    try:
        asyncio.run(main_async(config))
    except KeyboardInterrupt:
        log.info("server stopped")
