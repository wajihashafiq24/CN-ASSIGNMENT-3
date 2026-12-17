## Member 2: Asyncio Server (V3), Durability and Overload Protection

### Files
| File | Purpose |
|------|---------|
| `server_async.py` | Event-driven asyncio server: LOGIN, RESUME, GET_PAPER, SAVE, SUBMIT, HEARTBEAT |
| `async_protocol.py` | Async framing (same 4-byte length + JSON format as `protocol.py`) with idle/read/write timeouts |
| `store.py` | SQLite (WAL, `synchronous=FULL`) durable store, idempotent operations |
| `test_async_server.py` | 14 tests (framing, idempotency, resume, crash recovery, overload, slow clients, NAT) |

### Run
```
python server_async.py --port 5001 --db exam.db --flush-mode group
python test_async_server.py            # all tests
python test_async_server.py crash      # only tests whose name contains "crash"
```

### Design decisions
- **Durability (F5):** an answer is ACKed only after SQLite COMMIT (fsync of the WAL). `--flush-mode per_save` = one fsync per request; `--flush-mode group` = one fsync for all requests queued in `--group-wait-ms` (default 5 ms).
- **Idempotency (F4):** `saves` has `PRIMARY KEY (token, seq)`. A retried SAVE returns `duplicate: true`; a repeated SUBMIT returns `already_submitted: true`; repeated LOGIN returns the same token.
- **Resume (F3):** RESUME returns `saved_seqs`, `highest_seq`, latest `answers`, `submitted` and `remaining_time`. A new connection for the same token replaces the old (possibly half-open) one.
- **Timer:** exam end time is stored in the DB, so a server restart does not reset it. Every ACK carries `remaining_time`. SAVE after `deadline + grace` gets `EXAM_CLOSED`.
- **Overload (F8):** max connections, loose per-IP limit only BEFORE login (NAT-friendly), max pending requests (extra get `BUSY` + `retry_after_ms`), per-session token-bucket rate limit, login timeout, read timeout (slowloris), write timeout.
- **Failure recovery:** crash (kill -9) and restart on the same DB loses no acknowledged save (test `test_crash_recovery_no_lost_acks`).

### Known limitations
- Single SQLite writer: throughput is limited by fsync rate (group commit reduces this).
- LOGIN takes only `student_id` (no password); a real system needs authentication.
- Rate limit is per connection, so it resets on reconnect.
- If a SAVE is stored but the ACK is lost, the client must retry with the same `seq`.
