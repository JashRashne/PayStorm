# Logging and transaction proof

Status: the Go services and the load generator write structured JSON logs locally. Central logs are planned.

## When each part arrives

- **Phases 1 and 2:** structured JSON logs from the Go services, read locally with Docker.
- **Phase 3:** central logs with Loki and Grafana Alloy, set up before the first rehearsal.

## Logs are not the proof

Kafka and PostgreSQL hold the complete transaction record, and the checker compares them. Logs explain what happened; they do not prove that nothing was lost.

Do not log every successful request. One 500-byte line per request at 100k per second is 50 MB per second, or 30 GB in ten minutes, and would compete with the system being measured. Log errors, retries, and lifecycle events in full. If debug logs are sampled, record the setting.

## What to collect

- API: validation errors, failed Kafka writes, overload, and timeouts.
- Screening and database writer: starts, stops, assignment changes, failures, retries, conflicts, and quarantined messages.
- Kafka: controller elections, partition leader changes, and copies falling out of sync.
- PostgreSQL: failover, replication, and connection problems.
- Kubernetes and KEDA: scaling decisions, copies ready, servers joining or leaving, and restarts.
- Load generators: traffic steps, missed starts, retries, and final failures.
- Run control: every command, the server kill, recovery, check results, and shutdown.
- Alloy and Loki: dropped or rejected logs and missing sources.

DigitalOcean manages the Kubernetes control plane, so its internal logs may not be available.

## Path

```text
app and system logs -> Alloy on each server -> local buffer on disk -> Loki on the monitoring server -> Grafana
```

The monitoring server is separate from the data and app servers, so most logs from a killed server remain visible. The last few unsent lines can still be lost, which is different from losing a transaction. Set and check the buffer, retention, and disk limits, and show any gap.

The load generators sit outside the Kubernetes cluster, so each needs its own Alloy setup.

## Fields

Use JSON with timestamp_utc, event_type, severity, message, run_id, service, host_id, and code_revision. Add transaction_id, attempt_id, partition, offset, duration_ms, and error_code where useful.

```json
{
  "timestamp_utc": "<UTC timestamp>",
  "event_type": "screening.worker.ready",
  "severity": "INFO",
  "run_id": "<run ID>",
  "host_id": "<server ID>",
  "message": "Worker ready to read its partitions"
}
```

Use only low-variety Loki labels, such as service, host, and environment. Keep transaction IDs and offsets as fields, not labels. Never log credentials. Use synthetic payment data only.

## Live screen and export

- Important events feed the Grafana event list described in [live benchmark](live-benchmark.md).
- Export compressed logs, metrics, and check results before deleting any server, and open them once to confirm they are readable.

## Done when

- Every service and server produces a test event that appears in Grafana with the right source and time.
- Logs from a killed server can still be searched.
- Restarting Alloy or Loki shows any gap instead of hiding it.
- Performance is measured with logging switched on.

## References

- [Alloy Loki forwarding](https://grafana.com/docs/alloy/latest/reference/components/loki/loki.write/)
- [Loki labels](https://grafana.com/docs/loki/latest/get-started/labels/)
