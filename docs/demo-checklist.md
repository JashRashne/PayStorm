# Progress and evidence checklist

All items are currently incomplete. Mark an item complete only after recording its verification evidence. The [four-phase plan](project-plan.md) defines implementation order; these are the checks required to substantiate results.

## Local flow and correctness

- [ ] One transaction flows through HTTP -> Kafka input -> worker -> Kafka decision -> projector -> PostgreSQL.
- [ ] Transaction lookup/reports return expected persisted results.
- [ ] Projector offsets follow SQL commits; replay does not duplicate SQL rows or aggregates.
- [ ] HTTP 202 waits for the input acknowledgement.
- [ ] Independent fraud rules produce expected versioned decisions.
- [ ] Offsets commit only after corresponding output acknowledgements, without skipping unfinished inputs.
- [ ] Crash checks around publication and offset commits explain replay behavior.
- [ ] Repeated physical outputs do not inflate unique decision counts.
- [ ] Conflicting IDs/payloads and wrong outcomes appear as audit errors.
- [ ] Validation, timeout, retry, and bounded-overload paths are exercised.
- [ ] Rebuild the projection from retained decisions and exercise small-fixture backup/restore.

Evidence: reproducible commands and a deterministic Kafka-versus-SQL audit.

## Metrics, logs, and Grafana

- [ ] k6 accounts for target rate, started attempts, accepted responses, retries, terminal errors, and missed starts.
- [ ] Prometheus receives application/observer metrics and Node/Kafka JMX exporter metrics.
- [ ] Leadership probes supply controller ID/epoch and partition-leader information.
- [ ] Grafana shows accepted/screened/SQL-persisted rates, stage/end-to-end latency, both backlogs, audit progress, workers/projectors, server/database roles, and timeline.
- [ ] CloudNativePG and projector pool/batch/commit metrics reach Prometheus.
- [ ] Raw decision-record counts and audit-derived unique counts are distinguished.
- [ ] Metric/log freshness, observer lag, and missing sources remain visible.
- [ ] Alloy/Loki collect system, service, application, scaling, election, and experiment events from all four VMs.
- [ ] Persistent buffers and logging-gap indicators are exercised.
- [ ] Performance is measured with monitoring and logging enabled.

Evidence: exported dashboard, source checks, small-run metrics/logs, and audit results.

## Four-VM cloud readiness

- [ ] All setup is prepared locally before any rental.
- [ ] Exactly three fixed server VMs and one generator/observer VM share the private network.
- [ ] Kafka broker/controllers, K3s servers, and PostgreSQL instances are distributed across all three server VMs.
- [ ] CloudNativePG synchronous durability, safe promotion/fencing, and persistent volumes are verified.
- [ ] Input, decision, and internal topic replication/durability settings are verified.
- [ ] Persistent storage, clocks, API endpoint failover, and observer capacity pass smoke checks.
- [ ] cloud-init and shell scripts support setup, deployment, export, and complete teardown.
- [ ] Creation times, hardware, costs, and a teardown deadline within 24 hours are recorded.

Evidence: inventory, configuration, and repeatable readiness output.

## Autoscaling and failure recovery

- [ ] Manual worker scale-up demonstrates useful capacity before automatic scaling is enabled.
- [ ] All three infrastructure VMs remain online while screening starts at one replica.
- [ ] Measured lag triggers KEDA to expand screening to two then three hosts.
- [ ] Desired/ready worker counts, lag, readiness delay, and rebalances are visible.
- [ ] Safe scale-down is demonstrated.
- [ ] Worker/projector/broker/SQL-primary failures are rehearsed separately; check idempotency and replication after recovery.
- [ ] With healthy replicas, discover/revalidate the current KRaft leader and power off its VM.
- [ ] Record metadata election separately from input/output partition leader changes, PostgreSQL promotion, and K3s/etcd behavior.
- [ ] Display transient client failures, retries, and continuing/delayed decisions honestly.
- [ ] Restore the VM and verify catch-up before another fault.
- [ ] The observer, logs, and recording dashboard remain available throughout the server fault.

Evidence: a continuous time-aligned scenario, fault command/observations, and post-run audit.

## Sustained throughput and proof

- [ ] Calibrate k6 and observer limits before blaming the servers.
- [ ] Ramp from 1k toward 100k/sec and identify limiting resources.
- [ ] Separate the 10-15 minute ramp/failure scenario from the ten-minute sustained-throughput test.
- [ ] Attempt sustained 100k newly accepted unique transactions/sec with matching unique screened and SQL-persisted results and stable screening/projection backlog/age.
- [ ] Label transport, payload, rule version, batching, resources, and retention.
- [ ] Drain both processing and audit consumers before issuing final results.
- [ ] Compare Kafka input/decision sets and SQL rows, hashes/outcomes, duplicate-safe reports, retries, physical duplicates, terminal failures, and ambiguous responses. Require K = D = P and H subset K; include S in the equality for an all-started-valid-transactions claim.
- [ ] Raw HTTP attempts/202 responses, unique accepted IDs, and missed scheduled arrivals are separately reported; retries cannot inflate the target.
- [ ] Report Pass, Fail, or Inconclusive; do not infer losslessness from matching counters.
- [ ] State N-1 throughput and HA public ingress only if separately implemented and verified.
- [ ] Export readable metrics, logs, manifests, audit findings, configuration, timeline, and cost off the VMs.
- [ ] Destroy paid resources within 24 hours.

Evidence: reproducible reports and retained artifacts. If 100k is missed, publish actual capacity and the measured bottleneck.

## Future extensions

Future extensions: stateful account rules, a redundant public ingress endpoint, genuine VM provisioning autoscaling, and a separately verified 100k/sec-under-failure claim.
