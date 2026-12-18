# PayStorm system design

Status: planned. PostgreSQL persistence, transaction lookup/reporting, and database recovery are core requirements alongside Kafka screening.

## Workload and goal

Screen synthetic payment events using deterministic, versioned rules such as amount thresholds and blocked merchants. Each HTTP request contains one transaction. The worker emits ALLOW, REVIEW, or BLOCK without moving money or maintaining account balances.

The target is 100,000 newly accepted unique transactions/sec with matching unique screened and SQL-persisted decisions, stable screening/projection backlogs, and reported stage/end-to-end latency. It is not yet demonstrated. Sustaining that rate during a server failure is a separate capacity experiment.

## Architecture

```mermaid
flowchart LR
    G["VM 4: k6 generator"] --> A["Go APIs across 3 fixed servers"]
    A --> I["Kafka transaction topic"]
    I --> W["Go screening workers: 1 to 3"]
    W --> D["Kafka decision topic"]
    D --> J["Go SQL projector"]
    J --> Q["PostgreSQL: primary and two standbys"]
    Q --> R["Transaction lookup and reporting API"]
    Q -. "SQL reconciliation" .-> U
    I -. "consumer lag" .-> E["KEDA on K3s"]
    E -. "adjust replicas" .-> W
    I --> U["Go observer and ID auditor on VM 4"]
    D --> U
    A -. "metrics" .-> P["Prometheus on VM 4"]
    W -. "metrics" .-> P
    U -. "audit progress" .-> P
    Q -. "database metrics" .-> P
    J -. "projection metrics" .-> P
    P --> F["Grafana on VM 4"]
    L["Alloy on all 4 VMs"] --> O["Loki on VM 4"]
    O --> F
```

Three fixed server VMs each run a Kafka broker/controller, K3s server, and one CloudNativePG PostgreSQL instance. APIs remain distributed across the hosts. Worker placement starts on one host and expands to two and three as KEDA increases screening replicas. Kafka, K3s, and PostgreSQL primary/standby replicas stay online across all three hosts. These co-located components need explicit CPU, memory, and storage budgets.

VM 4 runs the cloud generator, bounded observer/auditor, scoped control service, and monitoring/logging backend. Reserve resources and measure these costs with monitoring enabled. The observer remains available when a server VM is sabotaged; it is not itself an HA deployment.

The M1 laptop uses screen 1 for Grafana and recording, screen 2 for SSH/control commands and ChatGPT. The hotspot carries visualization/control traffic rather than the benchmark requests.

For the initial private benchmark, the generator distributes traffic among healthy API endpoints on the three servers and records every failover attempt. This demonstrates client-side failover, not a highly available public address. Redundant public ingress is a later extension.

## Transaction contract

Input fields include run_id, transaction_id, account_id, merchant_id, currency, integer amount_minor, event time, and rule version. Canonical payload generation/hashing must be reproducible.

- Validate size/schema before publishing and return explicit validation or overload errors.
- Return HTTP 202 only after Kafka acknowledges the input using the configured durability policy. It means accepted, not screened.
- Bound in-flight work, timeouts, and retries so overload cannot grow unbounded application memory.
- A publish timeout can be ambiguous: Kafka may have accepted a record whose HTTP response was lost.
- Retry with the same transaction ID; separate attempt IDs and counts from unique transaction counts. Report raw HTTP RPS/202 responses alongside unique accepted IDs so retries cannot inflate throughput.
- In the valid-input benchmark, transaction IDs identify immutable payloads. Conflicting payload reuse is a visible audit error, not a silent overwrite.
- Required result inspection includes Kafka decisions, the SQL projection, indexed transaction lookup, and bounded reports. An absent SQL row means not materialized or unknown, not proof that no input was accepted.

## Kafka topology and durability

- Begin with 16 input partitions and 16 decision partitions. Key inputs and outputs by account_id; freeze partition counts within an ordering experiment.
- Use replication factor 3, min.insync.replicas=2, producer acks=all, and safe leader-election settings for input and decision topics.
- Configure and verify replicated consumer-offset/internal topics and the durable quarantine/dead-letter topic as well as the input/decision topics. Terminal quarantine outcomes are explicit failures for a valid-input completion claim.
- Use supported idempotent-producer settings, while retaining application transaction IDs across retries and restarts.
- Use bounded asynchronous publication and batching. An HTTP response still waits for its own input record's acknowledgement.
- Broker/controller identities and persistent storage belong to their fixed hosts; rescheduling a container is not recovery of a missing local disk.
- Keep retention and disk headroom sufficient for processing, replays, the entire audit, and artifact export. Reject further ingress before exhausting the experiment's safety budget.

KRaft elects a controller for the metadata quorum. Transaction data uses Kafka partition leaders and in-sync replication. These are separate mechanisms and must be explained separately in the dashboard and report.

The single-server failure target starts from a healthy three-controller, three-broker cluster. It permits measurable election/retry delays; it is not a zero-downtime or unlimited-outage guarantee.

## Worker processing and replay

1. Read a bounded input batch using one screening consumer group.
2. Apply a deterministic ruleset frozen for the benchmark run.
3. Publish a decision containing the original transaction ID, canonical payload hash, rule version, and outcome.
4. Wait for the corresponding output acknowledgements.
5. Commit only contiguous completed offsets per input partition; never advance past unfinished input records.
6. If the worker crashes after output publication but before input-offset commit, replay can emit repeated physical decision records.

This first version uses at-least-once processing. Producer idempotence alone does not provide end-to-end request deduplication or one physical decision record per transaction. Repeated identical logical decisions are identified by ID and deterministic payload/outcome; conflicting records fail the audit.

Partition ordering also does not automatically serialize concurrent code within a worker. Stateful account checks, event-time windows, recoverable account state, and exactly-once processing are separate future design milestones.

## PostgreSQL persistence and recovery

A Go projector consumes Kafka decisions, batch-writes PostgreSQL, and commits contiguous decision offsets only after SQL commit. Unique IDs, content checks, and transactional aggregates make SQL replay safe without claiming an atomic Kafka/SQL transaction.

CloudNativePG manages a primary and two standbys on separate VMs with persistent storage. Pin and verify required synchronous durability, eligible promotion/fencing, and failover-quorum support. Pause writes if safe commit/promotion cannot be established. PostgreSQL replication/promotion is independent of Kafka KRaft.

Require SQL lookup/reporting, projector restart, primary failover, retained-decision projection rebuild, and small-fixture backup/restore checks. See [PostgreSQL design](postgresql.md).

## Autoscaling

- Keep all three server VMs powered on. Autoscaling adds screening worker replicas, not VMs.
- Start at 1 worker replica and cap at 3, using required host anti-affinity so each runs on a different server.
- Record worker concurrency and resource limits; Kafka/control-plane/OS resources need reserved capacity.
- KEDA reacts to measured Kafka lag. Calibrate thresholds, polling, and stabilization rather than scheduling fake replica changes at fixed timestamps.
- Show infrastructure-online count, desired workers, ready workers, and active screening hosts separately.
- Rebalances and readiness delay can briefly reduce throughput. Drain safely during scale-down.
- More replicas help only while CPU, disk, network, and partition distribution allow. A hot partition can limit useful scaling.
- SQL projectors have separate lag, consumer-group offsets, bounded pools, and independently calibrated replica/concurrency limits. Avoid overwhelming the database while screening appears healthy.
- After losing a host, two workers may remain ready while a third stays Pending. Maintaining the peak rate then requires N-1 resource headroom.

## Observability and logging

The primary observation surface is one Grafana dashboard, not a separate custom frontend.

Prometheus collects application and observer metrics, Node Exporter collects host metrics, and Kafka JMX Exporter collects broker metrics. Use Kafka admin/quorum probes for required leadership fields not exposed by the selected exporter.

Show accepted, uniquely screened, and SQL-persisted results; raw output rate; stage/end-to-end latency; retries; screening/projection lag; audit lag; replication; scaling; and host saturation. Use CloudNativePG metrics for SQL roles, WAL, connections, commits, and replication. Observer lag and collection timestamps remain visible.

Alloy ships system/service/application logs from every VM to Loki on VM 4 with persistent local forwarding buffers and explicit retention. Logs cover elections, scaling, failures, retries, and control commands. A hard crash can lose last unwritten/unshipped operational messages; transaction durability is established through Kafka and audit, not log forwarding.

High-cardinality transaction IDs remain in records/structured log fields, not Prometheus or Loki index labels. Every run preserves the exact logging and sampling policy. Complete successful per-transaction audit records live in Kafka rather than several verbose access-log streams.

See [logging requirements](logging.md) and [live benchmark specification](live-benchmark.md).

## Failure experiment and proof

Discover the current KRaft controller leader, confirm all replicas/quorum members are healthy, and revalidate the target before hard-powering off its tagged VM. Preserve its disk. Run the fault control outside the failed cluster and allow only one outstanding server fault.

Observe controller election, affected input/output partition leaders, any SQL promotion, errors/retries, screening/projector reassignment, and both backlogs. Restore the VM and wait for full catch-up before another experiment.

Maintain deterministic IDs/manifests, independent Kafka input/output auditors, and SQL reconciliation. After generation, screening, and projection drain, compare all three stores by ID, hash, rule/outcome, and duplicate-safe report results. Reconcile Kafka inputs = unique decisions = SQL rows; observed HTTP-accepted IDs must be a subset. To claim all started valid inputs completed, include the generator's started-ID set in that equality. Repeated physical Kafka records are counted separately. Account for retries, duplicate physical records, terminal failures, ambiguous HTTP responses, and missed starts.

Full completion includes SQL persistence. Growing projection lag means ingestion/screening throughput alone is not the end-to-end result. Live output-record counters are not unique transaction counts. Audit-derived unique measurements may trail worker processing. A complete no-missing-accepted-transactions claim requires the final audit, not a dashboard screenshot or matching totals. Report Pass, Fail, or Inconclusive.

## Deployment and budget

Introduce Docker Compose locally first; add metrics/logging, manual replica experiments, then K3s/KEDA deployment. Use Compose profiles so the 8GB laptop does not need the complete four-VM stack at once.

Use DigitalOcean Droplets, cloud-init, and shell scripts. Prepare and rehearse setup/export/teardown before renting. The four VMs exist for at most 24 hours, with artifact export and deletion included in that window. Cloud generation stays inside the same VPC.

Initially measure 4 vCPU / 8 GiB per VM. Resource size is not a proven capacity floor. Record generator/observer contention, CPU steal, disk latency, network/packet limits, and every resize.

At 100k/sec for ten minutes, input alone contains 60 million events and 15.36 GB of 256-byte payloads. Three replicas imply 46.08 GB of aggregate raw input copies; decision records, replay duplicates, PostgreSQL tables/indexes/WAL/replicas, record overhead, logs, and headroom add storage. Size retention for both topics and the audit.

Export and verify compressed operational logs, dashboard/metrics data, run manifests, audit results, fault timelines, and cost evidence before destroying resources. Retention and archived artifacts must be explicit rather than implied indefinite storage.

## References

- [Kafka concepts, partitions, and retention](https://kafka.apache.org/intro/)
- [Kafka controller quorum and combined roles](https://kafka.apache.org/44/operations/kraft/)
- [Kafka topic durability configuration](https://kafka.apache.org/44/configuration/topic-configs/)
- [KEDA Kafka scaling](https://keda.sh/docs/latest/scalers/apache-kafka/)
- [K3s HA control plane](https://docs.k3s.io/datastore/ha-embedded)
- [k6 large-test guidance](https://grafana.com/docs/k6/latest/testing-guides/running-large-tests/)
- [PostgreSQL persistence and HA requirements](postgresql.md)
