# Event Delivery Lab

Assistant-authored Python/SQLite reliability demo using fake campus-event
topics. No real recipients, personal data, external calls, or notifications.

Python 3.11+; no dependencies. Run twice with the same local demo database:

```sh
python3 event_lab.py ./synthetic-demo.sqlite
python3 event_lab.py ./synthetic-demo.sqlite
python3 -m unittest -v
```

Use a fresh database filename to replay from empty state. The first run
accepts three IDs and detects two duplicates. One synthetic event succeeds
on its second attempt; one exhausts three attempts and is marked dead.
Two committed effect rows remain. The second run reports five duplicates,
zero attempts and the same effect rows.

### What the guarantee covers

The caller supplies a stable event ID. Reusing that ID and topic is a no-op;
reusing it with a different topic is rejected. SQLite serializes each write
transaction. A primary key prevents duplicate effect rows. The effect insert
and completion status commit together. The injected failure happens *after*
inserting the effect; a savepoint rolls it back before recording the retry.
Retry count and terminal status survive closing and reopening the database.

This demonstrates an **exactly-once database effect for completed events**
inside one SQLite database, not exactly-once network delivery or guaranteed
success for dead events. An interrupted, incomplete transaction does not
consume a committed attempt. Retry limits apply to recorded failures, not
repeated process crashes. This local simulator has no wall-clock daemon, external side effect, or distributed coordination. It does not
demonstrate crash behavior under power loss or filesystem failure.


### Deterministic retry schedule

`Lab.step(now=...)` accepts a nonnegative integer simulated clock tick and
runs at most one pending event whose persisted `due_at <= now`. The caller
supplies monotonic ticks; no wall clock is read. Ready work is ordered by
due time and then ID. Newly ingested work (and pending work migrated from
the original demo schema) starts due immediately.

After each nonterminal injected failure, the attempt and next due tick
commit in the same SQLite transaction: 5 ticks after the first attempt and
8 after the second (exponential delay capped at 8). The third failure is
terminal. Clock ticks are logical units, not elapsed or measured time. The
CLI advances directly to the next due tick rather than sleeping or polling;
`next_due()` returns `None` when no work remains. Reopening the database
preserves the schedule. A real worker would wait for the earliest due time
or be woken by new work; no such worker is simulated here.

The supported tick range is 0 through SQLite's signed integer maximum
(`2**63 - 1`). A retry whose due tick would exceed that range raises
`ClockRangeError` and rolls back the step, retaining its previous attempt
count, due time and effect rows. The simulator does not clamp retry delays
or mark an event dead merely because the clock is exhausted. A due event
can still succeed or record its last allowed failure at the maximum tick.
Regression tests reopen a retry due exactly at the maximum and check
that an out-of-range reschedule leaves a previous checkpoint unchanged.

### Synthetic load/replay correctness run

```sh
python3 event_lab.py ./new-load.sqlite --load-replay 40
```

Use a new or empty demo database and choose 1–1,000 IDs. Each ID is submitted
twice with the same topic; every fifth ID also has a conflicting topic.
Four repeating scenarios succeed on attempt 1, 2, or 3, or die at attempt 3.
The tool checks each final status, attempt count and effect against that
fixture, closes and reopens SQLite, and replays the same arrivals. It checks
that no work is scheduled and the persisted state does not change.

With 40 IDs: initial ingestion yields 40 inserts, 40 duplicates, 8
conflicts; the run commits 90 attempts, 30 successful effects and 10 dead
events. Replay yields 80 duplicates and 8 conflicts, with no new attempts
or effects. This assistant-authored deterministic workload tests accounting
and correctness, not speed, throughput or production behavior.

### Recover an interrupted schedule

```sh
python3 event_lab.py ./new-recovery.sqlite --recovery-replay
```

Use a fresh or empty database. This separate synthetic scenario commits the
three first attempts at tick 0 and closes SQLite before retries can run.
It reopens the file, checks the persisted pending schedule and tests that
tick 4 cannot start either retry. At tick 5 one event succeeds and the
other is rescheduled; the latter exhausts retries at tick 13. The command
compares both the full attempt trace and final database snapshot with an
uninterrupted in-memory run of the same fixture. It reports two effects
and one dead event, with no duplicate effect.

This checks recovery across a clean close at a committed boundary, not an
abrupt process crash, interrupted SQLite write, or power loss. It requires
no real clock, network access or external notification.

### Abort a separate process before commit

```sh
python3 event_lab.py ./new-abort.sqlite --process-abort-replay
```

Use a fresh or empty SQLite demo file. The parent commits a synthetic pending
event, then starts a dedicated Python subprocess. Inside that subprocess, the
failpoint invokes `os._exit(77)` after the effect INSERT but before transaction
commit. This deliberately bypasses Python cleanup; it affects only that demo
subprocess. The parent checks its exit code, reopens the file, and verifies
that there is no effect or committed attempt. The next run of the event is
attempt 1, commits one effect, and duplicate replay does not change it.

This tests an abrupt **process exit** before commit, not storage-failure or
power-loss durability, and not any guarantee about network delivery.

### Drain with two local workers

```sh
python3 event_lab.py ./new-concurrent.sqlite --concurrent-replay
```

Two threads open independent SQLite connections to the same fresh demo file,
synchronize at a barrier, and drain the ready events at each frozen logical
tick. The harness waits for both workers to finish before advancing time.
The fixed 20-event fixture expects 20, 0, 15, 0 and 10 committed attempts at
ticks 0, 4, 5, 12 and 13. The full attempt trace is checked against an
independently enumerated oracle (ignoring worker assignment), including
terminal states, one effect for each of the 15 completed events and none for
the five dead events. Duplicate replay leaves this database unchanged.

This exercises multiple local connections; the observed worker distribution
is intentionally not a pass condition. It does not measure lock contention,
throughput, fairness, multi-host behavior, storage failure or network delivery.

### Observe a consistent database snapshot

`snapshot()` reads event metadata and effect rows within one SQLite read
transaction (or reuses the caller's existing transaction without committing
it). A regression test enables WAL on a temporary demo file, commits an
event using a separate connection precisely between the two SELECTs, and
checks that the first observation still shows a pending event and no effect.
The subsequent snapshot shows the completed event and one effect. Without
the read transaction the observer could see a pending event and its already
committed effect together, even though the worker's commit was atomic.
This verifies a consistent local observation, not a new external delivery,
isolation across multiple databases, or WAL durability benchmark.
