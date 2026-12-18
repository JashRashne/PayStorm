# Logging and transaction audit

Status: required for implementation; not yet deployed.

## Coverage

Collect operational logs from all four VMs, including the generator/observer itself:

- VM boot, service startup/shutdown, systemd and kernel journal events, resource failures, and process/container restarts.
- API validation failures, publish failures, overload rejections, timeouts, and retry-related events.
- Kafka controller elections, broker state, partition leader changes, replication problems, and consumer-group rebalances.
- Screening worker start/stop, assignment changes, processing failures, and decision-publication failures.
- Autoscaling observations, decisions, worker readiness, and scale-down/drain events.
- Generator start/stop/ramp stages, missed starts, terminal failures, and retry summaries.
- Experiment-controller commands, current-leader discovery, provider fault-action responses, recovery observations, and audit results.
- Collector health, forwarding failures, spool pressure, rejected log writes, missing sources, and dropped-entry counters.
- PostgreSQL database/replication/failover events, projector batches/retries/conflicts, connection-pool pressure, and query errors.

This is explicit operational coverage, not a claim to record every OS syscall or every packet. Performance measurements such as CPU/RAM and latency distributions are also retained as metrics.

## Separate operational logs from the complete transaction audit

Retain every accepted transaction and published decision in replicated Kafka topics. PostgreSQL stores unique queryable results through a projector whose SQL commit precedes its Kafka offset commit. Decisions include the original transaction ID and rule version. Commit input offsets only after corresponding output records are acknowledged, without skipping unfinished inputs; crashes can replay work, so audit unique IDs and expected decisions rather than assuming raw output record count equals unique completions.

The generator persists a deterministic run manifest and accounting needed to reconcile started transactions, confirmed responses, ambiguous timeouts, retries, rejections, and terminal outcomes. Retries reuse the same transaction ID. Operational logs provide context; retained Kafka records, unique SQL rows, and deterministic ID/content reconciliation provide the end-to-end transaction audit.

Avoid duplicating the entire successful transaction stream into several verbose access-log streams. A single 500-byte log per request at 100k/sec is 50 MB/sec, or 45 GB in 15 minutes, before indexing and any extra copies. This would compete with the benchmark for disk, network, and CPU.

Lifecycle and error logs are retained without intentional sampling within the configured operating envelope. Successful per-request audit records are retained in Kafka rather than mirrored as mandatory verbose Loki access logs. Optional debug/access-log sampling must be explicit in the run configuration. No benchmark report may silently omit known logging gaps.

## Proposed collection path

Each VM: structured application stdout/container logs and persistent systemd journal -> Grafana Alloy collector -> local bounded persistent forwarding buffer -> Loki on the generator/observer VM -> Grafana/cockpit log view.

Enable and verify the collector's persistent buffering/WAL configuration; do not assume default in-memory queues survive a restart. Verify journald access, persistent journal storage, service/container source coverage, and forwarding credentials. Local data and central Loki data each have explicit retention and disk budgets.

The collector ships incrementally so most logs from the sabotaged server remain visible after its power-off. A hard crash can still lose the last unsent or unwritten operational messages; centralized logging alone does not guarantee lossless log capture. The experiment controller and surviving nodes independently record the observed failure. Kafka replication, not operational-log forwarding, protects acknowledged transaction records.

Loki on the fourth VM is outside the sabotaged three-server cluster but is not itself an HA logging cluster. A bounded local spool bridges a temporary collector/backend interruption only until its configured capacity is exhausted. Show any overflow, journal rate limiting, rejected entry, or unrecoverable gap as incomplete evidence.

## Structured event fields

Application/control events use JSON with:

- timestamp_utc, event_id, event_type, severity, message
- run_id, service, host_id, instance_id, code_revision
- transaction_id and attempt_id when relevant
- partition, offset, controller_id, leader_epoch, worker_id, and rule_version where applicable
- outcome, error_code, duration_ms, and cause_event_id where known

Native Kafka and OS logs may keep their original format; the collector adds source metadata without inventing missing fields. Keep source time and observer receipt time separate, and synchronize clocks.

Example schema, not a real event:

```json
{
  "timestamp_utc": "<UTC timestamp>",
  "event_type": "screening.worker.ready",
  "severity": "INFO",
  "run_id": "<run ID>",
  "host_id": "<VM ID>",
  "worker_id": "<worker ID>",
  "cause_event_id": "<scale decision ID>",
  "message": "Worker ready to consume assigned partitions"
}
```

Use low-cardinality Loki labels such as service, host, and environment. Transaction IDs, attempt IDs, offsets, and event IDs remain structured fields or metadata, not indexed labels. Use only synthetic payment data and keep credentials and authorization headers out of logs.

## Cockpit and artifacts

- Embed a bounded live event/log panel with filters for service, VM, severity, run, and transaction ID.
- Correlate fault, election, scaling, and recovery events with the shared chart timeline.
- Display source freshness and logging gaps; distinguish a missing log stream from a confirmed VM failure.
- Never stream all transaction records into the browser; provide sampled examples and an audit lookup path.
- Reserve observer resources and benchmark with logging enabled. Record logging configuration and overhead.
- Before destroying any VM, export compressed operational logs, run manifests, audit findings, and time-series evidence to a durable project archive. Verify archive readability and retention coverage.
- Keep retention long enough for the entire experiment window and reconciliation; delete only after the required artifacts are exported.

## Exit checks

- Every VM/service produces a known test event that appears centrally with correct host and timestamp.
- Logs remain queryable after the targeted server is powered off.
- A collector restart and temporary Loki outage exercise persistent buffering and expose any loss.
- Logging overload and disk-pressure behavior is measured; dropped or rejected logs never remain invisible.
- Transaction reconciliation works independently of operational-log sampling.
- Exported logs and report artifacts are readable after teardown.

## SQL proof and logs

[The PostgreSQL requirements](postgresql.md) extend proof through SQL persistence. Capture projector conflicts/retries, primary promotion, replication, restore/rebuild commands, and final Kafka-versus-SQL reconciliation. IDs remain structured fields rather than Loki index labels.

## References

- [Alloy systemd journal collection](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.source.journal/)
- [Alloy Loki forwarding and WAL configuration](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.write/)
- [Loki label cardinality](https://grafana.com/docs/loki/latest/get-started/labels/)
