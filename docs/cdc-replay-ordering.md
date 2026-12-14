# CDC Replay: Consumer Groups, Ordering and Offsets

Companion to `cdc-replay-design.md`. It describes how the backend consumes the Debezium topics
`shadowbase.public.customers` and `shadowbase.public.orders` for one sandbox, once real CDC replay
is added behind `sandbox.replay.mode=cdc`. The default stays `simulator`.

## 1. Consumer group per sandbox

- Every new sandbox gets its own group id: `sandbox-<sandboxId>-<8 random hex characters>`.
  The group id is created with the sandbox and stored in its record.
- The random part is needed because sandbox ids restart at `sbx-001` after every backend restart.
  Without it a new sandbox could resume the committed offsets of an old one.
- Because every sandbox has its own group, every sandbox receives the full event stream.
- A new sandbox has no committed offsets, so it starts at the earliest offset (`auto.offset.reset=earliest`).
- Stopping and starting the replay of the same sandbox reuses its group and continues at its committed offsets.
- When the sandbox is deleted, its replay stops and its group is deleted (best effort).

## 2. Offsets

- `enable.auto.commit=false`. Offsets are committed by the replay itself.
- An event is applied in its own database transaction. The Kafka offset is committed only after that
  transaction has committed. `ReplayCycle` enforces this order and is covered by tests: nothing is
  committed to Kafka when applying fails, and a parked event holds the offset back.
- The committed position of a partition is the offset after the last event that was applied or skipped.
  Events that are waiting for a retry (section 4) are never committed past.
- If the backend stops between the database commit and the offset commit, the event is delivered again.
  This is safe because upserts and deletes are idempotent.
- Tombstones (null values) are ignored, but their offsets still advance.

## 3. Ordering

Kafka orders events only inside one partition. Each table topic normally has one partition (the broker
default; check with `kafka-topics.sh --describe`), so the events of one table arrive in commit order.

- **Per-partition order is always kept.** Replay never applies an event before an earlier event of the
  same topic partition has been applied or skipped.
- **Across the two topics the order is best effort.** Each poll can return events from both topics.
  Within one poll batch the events are merged by `source.lsn` (the database commit order), as a stable
  sort that keeps the order of each partition.
- Events with the same `lsn` (for example the snapshot reads) are ordered parents first for `r`, `c` and `u`
  (customers before orders) and children first for `d` (orders before customers).
- This is only best effort. An event with a smaller `lsn` can arrive in a later poll, because the two
  partitions are fetched independently. Therefore the foreign key can still fail, and section 4 covers it.
- Events are applied one by one, not grouped by the source transaction (`source.txId`).

## 4. Foreign key failures: parking and retries

An `orders` event can arrive before its customer, and a `customers` delete can arrive before the delete of
its orders. PostgreSQL reports both as SQL state `23503`.

1. The failed event is **parked** and retried. The partition it belongs to waits behind it, so the order
   of that partition is kept. Other partitions keep running.
2. A parked event is tried again only after `sandbox.replay.fk-retry-delay-ms` (default 1000) have passed
   since its last try. The delay is measured with a clock, not by counting polls. `poll(1 second)` is only a
   maximum wait, and under steady Kafka traffic it returns at once, so counting polls would use up the retries
   too fast. The limit `sandbox.replay.fk-max-attempts` (default 10) is the **total number of tries**, the first
   try included: 10 means the first try plus 9 retries. With the defaults an event is given up after at least
   9 seconds. A retry happens at the first poll after its delay, so it can be up to one poll later than due.
3. If the retry succeeds, the partition continues and the offsets are committed as normal.
4. If the retries are exhausted, the default is **skip and record**:
   - The event is recorded as a replay error with SQL state `23503`, the table, the event key and its
     topic, partition and offset. It appears in `GET /sandboxes/{id}/errors` and in the live events, and it
     counts in `errorCount`.
   - The partition is unblocked and its later events continue in order.
   - The skipped event counts as processed. The next offset commit moves past it, **after** the database
     commit of the event that follows it. The event stays in Kafka, so nothing is deleted.
   - If the backend restarts before that commit, the event is read again and gets a fresh set of retries.
5. Alternative: `sandbox.replay.on-retry-exhausted=stop`. The replay stops, the sandbox status becomes
   `FAILED`, and the offsets are not committed past the failed event, so starting the replay again retries
   it. The default is `skip`, because a sandbox is disposable and its job is to show errors, while a stalled
   replay would hide everything behind the failed event.

The bounded number of retries guarantees progress: two partitions that wait for each other can never
block forever.

## 5. Not guaranteed

- A global order across the two topics.
- That events of one source transaction are applied together.
- That a skipped event is ever applied. It stays visible in `errors`.

## 6. Settings

| Setting | Default | Meaning |
|---|---|---|
| `sandbox.replay.mode` | `simulator` | `simulator` or `cdc` |
| `sandbox.replay.fk-max-attempts` | `10` | Total tries of one event (first try plus 9 retries) |
| `sandbox.replay.fk-retry-delay-ms` | `1000` | Minimum pause between two tries of the same event |
| `sandbox.replay.on-retry-exhausted` | `skip` | `skip` or `stop` |
