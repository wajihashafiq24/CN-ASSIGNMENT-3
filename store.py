"""Durable storage (SQLite, WAL mode, synchronous=FULL).

Rule: the server ACKs a request only AFTER apply_batch() returned, i.e. after
COMMIT. With synchronous=FULL SQLite fsyncs the WAL on every commit, so an
acknowledged answer survives even `kill -9` or a power cut.

Flush policy lives in the server (GroupCommitter): one commit per request
("per_save") or one commit for many requests ("group"). This file only knows
how to apply a list of operations in ONE transaction.

Idempotency: saves has PRIMARY KEY (token, seq). A retried SAVE (same seq)
is detected and reported as "duplicate" instead of creating a second row.
"""
import sqlite3
import threading
import time


class ExamStore:
    def __init__(self, path):
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        self.lock = threading.Lock()  # one connection, used from executor threads
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                student_id TEXT UNIQUE NOT NULL,
                created_at REAL NOT NULL,
                submitted INTEGER NOT NULL DEFAULT 0,
                submitted_at REAL);
            CREATE TABLE IF NOT EXISTS saves (
                token TEXT NOT NULL,
                seq INTEGER NOT NULL,
                question_id TEXT NOT NULL,
                answer TEXT NOT NULL,
                saved_at REAL NOT NULL,
                PRIMARY KEY (token, seq));
            """
        )

    def close(self):
        with self.lock:
            self.conn.close()

    # ---- exam clock (persisted so a restart does not reset the timer) ----
    def get_or_create_exam_end(self, duration_seconds):
        with self.lock:
            row = self.conn.execute("SELECT value FROM meta WHERE key='exam_end'").fetchone()
            if row:
                return float(row[0])
            end = time.time() + duration_seconds
            self.conn.execute("INSERT INTO meta VALUES ('exam_end', ?)", (str(end),))
            return end

    # ---- reads ----
    def resume_info(self, token):
        """What the server already holds for this session (None if token unknown)."""
        with self.lock:
            s = self.conn.execute(
                "SELECT student_id, submitted FROM sessions WHERE token=?", (token,)
            ).fetchone()
            if s is None:
                return None
            seqs = [r[0] for r in self.conn.execute(
                "SELECT seq FROM saves WHERE token=? ORDER BY seq", (token,))]
            answers = {r[0]: r[1] for r in self.conn.execute(
                """SELECT question_id, answer FROM saves s
                   WHERE token=? AND seq=(SELECT MAX(seq) FROM saves
                                          WHERE token=s.token AND question_id=s.question_id)""",
                (token,))}
            return {"student_id": s[0], "submitted": bool(s[1]),
                    "saved_seqs": seqs, "highest_seq": seqs[-1] if seqs else 0,
                    "answers": answers}

    # ---- writes: everything goes through apply_batch (ONE commit per call) ----
    def apply_batch(self, ops):
        with self.lock:
            cur = self.conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                results = [self._apply(cur, op) for op in ops]
                cur.execute("COMMIT")  # durable from here on
            except Exception:
                try:
                    cur.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise
            return results

    def _apply(self, cur, op):
        kind = op[0]

        if kind == "login":
            _, student_id, candidate_token, now = op
            row = cur.execute("SELECT token, submitted FROM sessions WHERE student_id=?",
                              (student_id,)).fetchone()
            if row:  # repeated LOGIN (client retry / re-login) -> same session
                return (row[0], False, bool(row[1]))
            cur.execute("INSERT INTO sessions(token, student_id, created_at) VALUES (?,?,?)",
                        (candidate_token, student_id, now))
            return (candidate_token, True, False)

        if kind == "save":
            _, token, seq, qid, answer, now, cutoff = op
            s = cur.execute("SELECT submitted FROM sessions WHERE token=?", (token,)).fetchone()
            if s is None:
                return "no_session"
            dup = cur.execute("SELECT 1 FROM saves WHERE token=? AND seq=?", (token, seq)).fetchone()
            if dup:
                return "duplicate"          # retry after a lost ACK: first copy wins
            if s[0]:
                return "already_submitted"
            if now > cutoff:
                return "late"
            cur.execute("INSERT INTO saves VALUES (?,?,?,?,?)", (token, seq, qid, answer, now))
            return "stored"

        if kind == "submit":
            _, token, now = op
            s = cur.execute("SELECT submitted FROM sessions WHERE token=?", (token,)).fetchone()
            if s is None:
                return "no_session"
            if s[0]:
                return "already_submitted"  # idempotent SUBMIT
            cur.execute("UPDATE sessions SET submitted=1, submitted_at=? WHERE token=?", (now, token))
            return "submitted"

        raise ValueError(f"unknown op {kind}")
