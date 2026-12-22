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
repeated process crashes. This local simulator has no queue scheduling,
backoff, external side effect, or distributed coordination. It does not
demonstrate crash behavior under power loss or filesystem failure.
