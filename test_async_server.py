"""Tests for the asyncio exam server (Member 2).

Run:  python test_async_server.py
Each test starts its OWN server process on a free port with a fresh temp DB,
so tests do not affect each other. Crash tests use kill -9 on the server.
"""
import asyncio
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time

from async_protocol import read_message, write_message

HERE = os.path.dirname(os.path.abspath(__file__))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Env:
    """A temp dir + helper to start/kill server processes."""

    def __init__(self, name):
        self.tmp = tempfile.mkdtemp(prefix=f"exam_{name}_")
        self.db = os.path.join(self.tmp, "exam.db")
        self.procs = []

    def start(self, **opts):
        port = free_port()
        cmd = [sys.executable, os.path.join(HERE, "server_async.py"),
               "--host", "127.0.0.1", "--port", str(port), "--db", self.db,
               "--log-level", "WARNING"]
        for key, value in opts.items():
            cmd += [f"--{key.replace('_', '-')}", str(value)]
        log = open(os.path.join(self.tmp, "server.log"), "ab")
        proc = subprocess.Popen(cmd, stdout=log, stderr=log, cwd=HERE)
        self.procs.append(proc)
        for _ in range(100):  # wait until the port accepts connections
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                return proc, port
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("server did not start; see " + self.tmp)

    def cleanup(self):
        for p in self.procs:
            if p.poll() is None:
                p.kill()
            p.wait()
        shutil.rmtree(self.tmp, ignore_errors=True)


class Client:
    def __init__(self, reader, writer):
        self.reader, self.writer, self.n = reader, writer, 0

    @classmethod
    async def connect(cls, port):
        r, w = await asyncio.open_connection("127.0.0.1", port)
        return cls(r, w)

    async def call(self, operation, **fields):
        self.n += 1
        await write_message(self.writer, {"request_id": str(self.n), "operation": operation, **fields}, 5)
        return await read_message(self.reader, 10, 10)

    async def login(self, student="s1"):
        resp = await self.call("LOGIN", student_id=student)
        assert resp["status"] == "success", resp
        return resp["data"]["token"]

    def abort(self):  # abrupt disconnect (RST), like a phone losing signal
        self.writer.transport.abort()

    async def close(self):
        self.writer.close()


# ---------------------------------------------------------------- tests
async def test_basic_flow(env):
    _, port = env.start()
    c = await Client.connect(port)
    r = await c.call("SAVE", seq=1, question_id="1", answer="x")
    assert r["data"]["code"] == "NOT_AUTHENTICATED", r
    await c.login()
    r = await c.call("GET_PAPER")
    assert len(r["data"]["paper"]["questions"]) == 20
    r = await c.call("SAVE", seq=1, question_id="1", answer="A")
    assert r["status"] == "success" and r["data"]["seq"] == 1 and r["data"]["remaining_time"] > 0, r
    r = await c.call("HEARTBEAT")
    assert r["data"]["remaining_time"] > 0
    r = await c.call("BOGUS")
    assert r["data"]["code"] == "UNKNOWN_OPERATION"
    r = await c.call("SAVE", seq="one", question_id="1", answer="A")
    assert r["data"]["code"] == "BAD_REQUEST"
    await c.close()


async def test_idempotent_save_and_login(env):
    _, port = env.start()
    c = await Client.connect(port)
    t1 = await c.login("alice")
    t2 = await c.login("alice")           # repeated LOGIN -> same session
    assert t1 == t2
    a = await c.call("SAVE", seq=1, question_id="1", answer="A")
    b = await c.call("SAVE", seq=1, question_id="1", answer="A")  # retry after "lost ACK"
    assert a["data"]["duplicate"] is False and b["data"]["duplicate"] is True
    await c.call("SAVE", seq=2, question_id="1", answer="A-final")  # newer answer, same question
    r = await c.call("RESUME", token=t1)
    assert r["data"]["saved_seqs"] == [1, 2], r
    assert r["data"]["answers"] == {"1": "A-final"}, r
    await c.close()


async def test_resume_after_abrupt_disconnect(env):
    _, port = env.start()
    c = await Client.connect(port)
    token = await c.login()
    for i in (1, 2):
        await c.call("SAVE", seq=i, question_id=str(i), answer="ans")
    # send SAVE 3 and drop the connection before reading the ACK (lost-ACK case)
    await write_message(c.writer, {"request_id": "x", "operation": "SAVE", "seq": 3,
                                   "question_id": "3", "answer": "ans"}, 5)
    c.abort()
    await asyncio.sleep(0.3)
    c2 = await Client.connect(port)
    r = await c2.call("RESUME", token=token)
    assert r["status"] == "success" and r["data"]["saved_seqs"][:2] == [1, 2], r
    retry = await c2.call("SAVE", seq=3, question_id="3", answer="ans")  # client retries
    assert retry["status"] == "success"
    r = await c2.call("RESUME", token=token)
    assert r["data"]["saved_seqs"] == [1, 2, 3], r        # seq 3 stored exactly once
    bad = await c2.call("RESUME", token="nope")
    assert bad["data"]["code"] == "INVALID_TOKEN"
    await c2.close()


async def test_submit_idempotent_and_final(env):
    _, port = env.start()
    c = await Client.connect(port)
    await c.login()
    await c.call("SAVE", seq=1, question_id="1", answer="A")
    a = await c.call("SUBMIT")
    b = await c.call("SUBMIT")
    assert a["data"]["already_submitted"] is False and b["data"]["already_submitted"] is True
    r = await c.call("SAVE", seq=2, question_id="2", answer="late")
    assert r["data"]["code"] == "ALREADY_SUBMITTED", r
    r = await c.call("SAVE", seq=1, question_id="1", answer="A")  # old retry still acked
    assert r["status"] == "success" and r["data"]["duplicate"] is True
    await c.close()


async def test_deadline_closes_saves(env):
    _, port = env.start(duration=1, grace=0.5)
    c = await Client.connect(port)
    await c.login()
    await asyncio.sleep(2)
    r = await c.call("SAVE", seq=1, question_id="1", answer="too late")
    assert r["data"]["code"] == "EXAM_CLOSED", r
    r = await c.call("HEARTBEAT")
    assert r["data"]["remaining_time"] == 0
    await c.close()


async def test_crash_recovery_no_lost_acks(env):
    proc, port = env.start()
    c = await Client.connect(port)
    token = await c.login()
    acked = []
    for i in range(1, 21):
        r = await c.call("SAVE", seq=i, question_id=str(i % 5), answer=f"ans{i}")
        assert r["status"] == "success"
        acked.append(i)
    before = (await c.call("HEARTBEAT"))["data"]["remaining_time"]
    proc.kill()                                  # kill -9: no chance to flush anything
    proc.wait()
    _, port2 = env.start()                       # restart on the SAME database
    c2 = await Client.connect(port2)
    r = await c2.call("RESUME", token=token)
    assert r["data"]["saved_seqs"] == acked, r   # every acknowledged save survived
    after = r["data"]["remaining_time"]
    assert 0 < after <= before, (before, after)  # timer was NOT reset by the restart
    await c2.close()


async def test_framing(env):
    _, port = env.start()
    c = await Client.connect(port)
    # 1) message delivered one byte at a time (partial reads)
    import json
    payload = json.dumps({"request_id": "p", "operation": "LOGIN", "student_id": "slowbyte"}).encode()
    frame = struct.pack("!I", len(payload)) + payload
    for b in frame:
        c.writer.write(bytes([b]))
        await c.writer.drain()
        await asyncio.sleep(0.002)
    r = await read_message(c.reader, 5, 5)
    assert r["status"] == "success", r
    # 2) two messages in one TCP write (coalesced) -> two replies, in order
    msgs = b""
    for i in (1, 2):
        p = json.dumps({"request_id": f"h{i}", "operation": "HEARTBEAT"}).encode()
        msgs += struct.pack("!I", len(p)) + p
    c.writer.write(msgs)
    r1, r2 = await read_message(c.reader, 5, 5), await read_message(c.reader, 5, 5)
    assert (r1["request_id"], r2["request_id"]) == ("h1", "h2")
    # 3) invalid JSON -> error + close
    c.writer.write(struct.pack("!I", 8) + b"not json")
    r = await read_message(c.reader, 5, 5)
    assert r["data"]["code"] == "INVALID_MESSAGE"
    assert await read_message(c.reader, 5, 5) is None
    # 4) absurd length header -> error + close (no 4 GB allocation)
    c2 = await Client.connect(port)
    c2.writer.write(struct.pack("!I", 0xFFFFFFFF))
    r = await read_message(c2.reader, 5, 5)
    assert r["data"]["code"] == "INVALID_MESSAGE"
    await c.close()
    await c2.close()


async def test_slow_and_silent_clients_are_dropped(env):
    _, port = env.start(login_timeout=1, read_timeout=1)
    # slowloris: sends 2 header bytes then stalls
    r, w = await asyncio.open_connection("127.0.0.1", port)
    w.write(b"\x00\x00")
    t0 = time.monotonic()
    data = await asyncio.wait_for(r.read(1), 5)
    assert data == b"" and time.monotonic() - t0 < 4
    # silent client: connects, never logs in
    r, w = await asyncio.open_connection("127.0.0.1", port)
    data = await asyncio.wait_for(r.read(1), 5)
    assert data == b""


async def test_connection_limit_rejects_gracefully(env):
    _, port = env.start(max_connections=3)
    held = [await Client.connect(port) for _ in range(3)]
    await asyncio.sleep(0.2)
    extra = await Client.connect(port)
    r = await read_message(extra.reader, 5, 5)
    assert r["data"]["code"] == "BUSY" and r["data"]["retry_after_ms"] > 0, r
    await held[0].close()
    await asyncio.sleep(0.3)
    again = await Client.connect(port)       # a slot is free again
    assert (await again.login("z"))
    for c in held[1:] + [again]:
        await c.close()


async def test_load_shedding_when_overloaded(env):
    _, port = env.start(max_pending=0)       # every request is "over capacity"
    c = await Client.connect(port)
    r = await c.call("LOGIN", student_id="a")
    assert r["data"]["code"] == "BUSY" and "retry_after_ms" in r["data"], r
    await c.close()


async def test_rate_limit_per_session(env):
    _, port = env.start(rate_limit=1, rate_burst=3)
    c = await Client.connect(port)
    await c.login()
    codes = [(await c.call("HEARTBEAT"))["status"] for _ in range(8)]
    assert "error" in codes, codes
    await c.close()


async def test_nat_many_clients_one_ip(env):
    """200 'students' from the SAME IP (127.0.0.1) all log in: per-IP limit is loose
    before login and does not apply afterwards."""
    _, port = env.start(max_unauth_per_ip=300)
    clients = await asyncio.gather(*[Client.connect(port) for _ in range(200)])
    tokens = await asyncio.gather(*[c.login(f"nat{i}") for i, c in enumerate(clients)])
    assert len(set(tokens)) == 200
    for c in clients:
        await c.close()


async def test_session_takeover(env):
    _, port = env.start()
    a = await Client.connect(port)
    token = await a.login()
    b = await Client.connect(port)
    await b.call("RESUME", token=token)       # reconnect while old socket is still half-open
    assert await read_message(a.reader, 5, 5) is None   # old connection was closed by server
    r = await b.call("HEARTBEAT")
    assert r["status"] == "success"
    await b.close()


async def run_flush_mode(env, mode, clients=100, saves=5):
    _, port = env.start(flush_mode=mode)
    cs = await asyncio.gather(*[Client.connect(port) for _ in range(clients)])

    async def student(i, c):
        token = await c.login(f"{mode}{i}")
        for s in range(1, saves + 1):
            r = await c.call("SAVE", seq=s, question_id=str(s), answer="a")
            assert r["status"] == "success", r
        return token

    t0 = time.monotonic()
    tokens = await asyncio.gather(*[student(i, c) for i, c in enumerate(cs)])
    elapsed = time.monotonic() - t0
    for c in cs:
        await c.close()
    c = await Client.connect(port)
    for tok in tokens[:10]:
        r = await c.call("RESUME", token=tok)
        assert r["data"]["saved_seqs"] == list(range(1, saves + 1))
    await c.close()
    return elapsed


async def test_flush_modes_both_correct(env):
    t_per = await run_flush_mode(env, "per_save")
    env2 = Env("group")
    try:
        t_grp = await run_flush_mode(env2, "group")
    finally:
        env2.cleanup()
    print(f"      (100 clients x 6 writes: per_save={t_per:.2f}s  group={t_grp:.2f}s)")


# ---------------------------------------------------------------- runner
async def main():
    tests = [v for k, v in globals().items() if k.startswith("test_")]
    only = sys.argv[1:]
    failed = 0
    for t in tests:
        if only and not any(o in t.__name__ for o in only):
            continue
        env = Env(t.__name__)
        t0 = time.monotonic()
        try:
            await asyncio.wait_for(t(env), 60)
            print(f"PASS  {t.__name__}  ({time.monotonic() - t0:.1f}s)")
        except Exception as exc:
            failed += 1
            print(f"FAIL  {t.__name__}: {type(exc).__name__}: {exc}")
        finally:
            env.cleanup()
    print("\nALL TESTS PASSED" if not failed else f"\n{failed} TEST(S) FAILED")
    return failed


if __name__ == "__main__":
    sys.exit(1 if asyncio.run(main()) else 0)
