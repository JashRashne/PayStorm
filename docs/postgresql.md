# PostgreSQL saving, lookup, and recovery

Status: the table and database writer below run locally ([first slice](first-payment.md)). Lookup, reports, backup, and rebuild work too. Standby copies and speed are still to come.

## Role

```text
API -> Kafka transactions -> screening -> Kafka decisions -> database writer -> PostgreSQL
```

Kafka protects a transaction from the moment it is confirmed. PostgreSQL is the lasting, searchable record. It may lag behind Kafka, but every confirmed transaction must reach it.

## How far it may lag

| Situation | Limit |
|---|---|
| Normal load, with no earlier backlog | A few seconds; start with 5 seconds at p99 as a working target |
| After the 100k run | Fully caught up within 15 minutes of traffic stopping |

The backlog starts during the ramp and grows through the 100k hold. It also drains slowly during the ten minutes at 20k, when new transactions still arrive. Estimated catch-up after traffic stops, using the run in the [system design](system-design.md):

| Save rate | Catch-up time (estimate) |
|---|---|
| 30k/sec | About 35 minutes |
| 43k/sec | About 15 minutes |
| 50k/sec | About 8 minutes |

These assume the save rate holds during the server kill, which it may not. Also report the time from the end of the 100k hold, which is longer. If the limit is missed, report the real time.

Growing lag during the 100k hold is expected and does not fail the run. Missing transactions, or never catching up, does.

## Table and lookup

- Use a unique key on (run_id, transaction_id). Use compact, mostly increasing IDs to keep the index fast.
- Store the payload hash, account, merchant, amount_minor, currency, decision, reasons, rule version, and timestamps.
- Keep only the unique index during the run. Add report indexes after catch-up.
- `GET /transactions/{id}?run_id=...` returns the saved decision. If it is not saved yet, use the receipt from the 202 reply to show "accepted, processing". The [system design](system-design.md) lists every case.
- Provide simple reports with bounded queries: counts by decision, and totals by merchant and time window.
- Leave lookups and reports out of the 100k load, and say so in the results.

## Database writer

1. Read a batch of decisions from Kafka.
2. Bulk load it with `COPY` into a staging table.
3. Insert into the main table, skipping identical transactions that are already there.
4. Compare content for skipped rows, and record any conflict in the `conflicts` table. The first version stays in the main table.
5. Commit in PostgreSQL, then commit the Kafka position.

If the writer crashes between the last two steps, it repeats the batch safely. This is at-least-once delivery with duplicate-safe saves, not one transaction across Kafka and PostgreSQL.

- Keep the number of writers and connections fixed and tested. Do not autoscale them.
- If PostgreSQL is down, screening continues and Kafka holds the backlog, within its disk budget.
- Conflicts and bad records are kept and reported. Any of them fails the benchmark check.

## If PostgreSQL is too slow

Tuning it to about 43k saves per second (estimate) on a 4 vCPU / 8 GB data server is a main job in phase 2. Test with the unique index and a synchronous standby, alongside Kafka.

Before tuning, one writer on the laptop saved about 17,000 to 19,000 per second, with the unique index but no standby ([tuning log](tuning-log.md)).

In [one published test](https://www.tigerdata.com/learn/testing-postgres-ingest-insert-vs-batch-insert-vs-copy), batched inserts reached about 31k to 38k rows per second and `COPY` passed 230k. That used 8 CPUs and a table definition without indexes, so expect less here.

Keep database code behind one small interface. If tuned PostgreSQL stays well below 43k, test ScyllaDB next, and update these documents before switching.

## Copies and failover

- CloudNativePG runs one primary and two standbys, one on each data server, each on its own 100 GB volume, separate from Kafka.
- A save counts only when at least one standby also has it. Do not relax this automatically.
- Pin versions, and check how the chosen release promotes a standby safely. If it cannot do so safely, saves pause and Kafka holds the backlog.
- PostgreSQL failover is separate from Kafka's Raft election. Label them separately on screen.

## Checks

- Phase 1: writer crash and replay, rebuild from Kafka decisions, and a small backup and restore. Copies are not backups.
- Phase 2: save rate, commit time, disk use, and log growth under sustained load.
- Phase 3 rehearsal: stop the primary, then a standby, and check that nothing committed is lost.

## Final proof

- S: unique transactions the two load generators started, from both records.
- H: unique IDs they saw confirmed with a 202.
- K: unique IDs in Kafka transactions.
- D: unique IDs in Kafka decisions.
- P: unique IDs in PostgreSQL.

After traffic stops and the backlog reaches zero, require every ID in H to be in K, and K = D = P, with matching content and correct decisions, and an empty quarantine. K can be larger than H when a reply was lost. If H is empty, the check is Inconclusive, because there is nothing to prove. To claim every started transaction completed, also require S = K.

## References

- [CloudNativePG replication](https://cloudnative-pg.io/documentation/current/replication/), [failover](https://cloudnative-pg.io/docs/1.31/failover/), and [monitoring](https://cloudnative-pg.io/documentation/current/monitoring/)
