# PostgreSQL persistence, queries, and recovery

Status: required core capability, not implemented or benchmarked yet.

## Role and flow

```text
HTTP API -> Kafka transactions -> screening workers -> Kafka decisions
                                                          |
                                                          v
                                                   SQL projectors -> PostgreSQL
```

Kafka retains durable input and decision streams. PostgreSQL provides an idempotent, queryable projection of final decisions and reports. A separate projector avoids a fragile direct dual-write from the HTTP API or screening worker to Kafka and SQL.

HTTP 202 still means Kafka acknowledged input acceptance. A transaction is screened when its decision is acknowledged in Kafka, and fully persisted when the SQL row commits under the configured durability policy. Dashboard and report show all three stages independently.

PostgreSQL is required for project completion. A run that reaches 100k accepted/sec but accumulates a SQL projection backlog does not meet the full end-to-end persistence benchmark.

## Data and API

- Use a unique key on (run_id, transaction_id) in the decisions table.
- Store canonical input hash, account/merchant IDs, integer amount_minor, currency, decision, reasons, rule_version, event time, and relevant processing timestamps.
- Replayed identical decisions are no-ops; compare hash/rule/outcome rather than silently ignoring an inconsistent duplicate.
- Record conflicting IDs/payloads/outcomes as durable conflicts and fail the valid-input audit.
- Use only necessary indexes and inspect query plans with realistic row counts.
- Provide GET /transactions/{id} scoped by run_id for persisted decisions. An absent row means not materialized or unknown; it does not prove the request was never accepted.
- Provide bounded, indexed reports for decision counts and merchant/time-window summaries.
- Keep reporting/lookup requests out of the ingestion benchmark unless explicitly included in a separate mixed-workload test. Use the primary for lookup and final audit consistency; any future replica-read mode must expose its lag and weaker freshness.
- If aggregate tables are maintained, update them only for newly inserted decisions in the same SQL transaction. Replays must not double-count results.

## Projector and replay

1. Consume bounded batches from the Kafka decision topic using a separate projector consumer group.
2. Stage and batch-insert/upsert with a bounded connection pool and controlled batch size/time.
3. Commit the SQL transaction using the required synchronous durability policy.
4. Commit only the highest contiguous completed Kafka offset for each decision partition.
5. After a crash between SQL commit and Kafka commit, replay is safe because SQL uniqueness and content checks identify existing records.

Do not claim an atomic Kafka-and-SQL transaction. The guarantee is at-least-once delivery with idempotent SQL effects. Bounded retry/quarantine handling must account for poison/conflict records without silently dropping accepted valid transactions. Any terminal error in the valid-input benchmark fails full completion.

Database outages cause projector lag; screening can continue while Kafka has safe retention/headroom. Admission control eventually rejects overload before memory or retained-record budgets are exhausted. Restore/catch-up behavior is measured.

Keep screening lag and projection lag separate. Calibrate separate projector concurrency/replica limits and, if useful, a separate KEDA scaler. Adding database clients is not automatically more throughput.

## Placement and HA

Use three PostgreSQL instances, one per server VM, managed by CloudNativePG on K3s: one primary and two standbys, persistent volumes, and required cross-host placement. No fifth VM or managed database is added.

Pin a compatible CloudNativePG/PostgreSQL/K3s version set and verify its supported synchronous replication, failover eligibility, fencing, and storage behavior. The desired policy acknowledges commits only after at least one synchronous standby has received the required WAL, and does not silently relax durability when that standby requirement cannot be met.

Synchronous replication alone is not permission to promote an arbitrary stale standby. Verify the operator's safe promotion/failover-quorum behavior for the pinned release, including any feature maturity limits. If it cannot establish a safe candidate, writes pause instead of forcing unsafe promotion.

PostgreSQL streaming replication/failover is distinct from Kafka KRaft and the K3s etcd quorum. The dashboard must not call a PostgreSQL promotion a Kafka Raft election.

Replicas co-located with Kafka and K3s contend for CPU, RAM, disk, and network. Reserve resources, bound pools/batches, observe WAL growth and replication lag, and benchmark this complete stack. Four 4-vCPU/8-GiB VMs are only the initial experiment configuration.

## Failure and rebuild checks

- Stop the SQL primary in an isolated rehearsal. Verify the chosen standby, fencing, reconnection, and acknowledged-row reconciliation.
- Stop a synchronous standby and verify the configured durability requirement remains enforced.
- During the whole-server sabotage, observe any database promotion separately from Kafka controller/partition elections.
- Confirm no duplicate SQL rows or double-counted aggregates after projector restarts and replays.
- Rebuild an empty projection from retained Kafka decisions and compare IDs, hashes, rule outcomes, and summaries.
- Exercise backup/restore on a small deterministic local fixture; replication is not a backup.
- Keep retention long enough for replay, audit, and export; the four-VM/24-hour budget still applies.

## Observability and final proof

Collect projector throughput/lag, batches, commit latency, retries, connection-pool pressure, SQL conflicts, WAL/disk growth, replication lag, primary role, failover, and query latency. CloudNativePG exposes Prometheus metrics; use those before adding a redundant exporter.

Extend run accounting:

- S: unique inputs actually started by the generator.
- H: unique IDs with observed HTTP acceptance.
- K: unique IDs in the committed Kafka input.
- D: unique IDs in the committed Kafka decision topic.
- P: IDs in unique PostgreSQL decision rows.

After all processing and auditors drain, require H subset K and K = D = P for accepted-input completion, checking content and rules in addition to IDs. To claim every started valid transaction completed, require S = K = D = P with zero terminal failures. Explain ambiguous HTTP responses and repeated Kafka records separately.

Live completion counters are provisional. A final result requires SQL-versus-Kafka set/content reconciliation. Report accepted/sec, uniquely screened/sec, uniquely persisted SQL rows/sec, end-to-end latency, both backlogs, and audit status separately.

## References

- [CloudNativePG replication and durability](https://cloudnative-pg.io/documentation/current/replication/)
- [CloudNativePG safe failover](https://cloudnative-pg.io/docs/1.31/failover/)
- [CloudNativePG Prometheus monitoring](https://cloudnative-pg.io/documentation/current/monitoring/)
