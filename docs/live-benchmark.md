# Live benchmark and failure experiment

Status: planned; no implementation or benchmark results yet. The Kafka-and-PostgreSQL project uses four VMs for a maximum 24-hour cloud window, including export and teardown.

## Confirmed topology and scaling boundary

The agreed budget topology is three fixed server VMs plus one generator VM. All three server VMs remain powered on throughout the experiment.

Each server runs one Kafka broker/controller, one K3s server, and one CloudNativePG PostgreSQL instance, with APIs/projectors spread across the hosts. Kafka and the control plane remain online even at 1,000 requests/sec. Screening capacity starts on one host and expands to the other two. Inputs and decisions are retained in replicated Kafka topics; a Go projector maintains unique SQL rows, transaction lookup, and reports.

- API ingress: keep replicas across the server VMs; the private benchmark generator discovers healthy endpoints and records all failover attempts.
- Screening deployment: one consumer process per replica, initially 1 replica and at most 3, with required host anti-affinity.
- KEDA: adjust desired screening replicas using measured consumer lag, with thresholds and cooldowns calibrated before the run.
- A replica can use multiple threads/goroutines; document its concurrency and resource limits.
- K3s schedules additional worker replicas on the other already-online VMs.
- Kafka, K3s, and PostgreSQL replicas do not scale down when screening traffic drops.
- Projectors have their own group, backlog, and bounded concurrency/scaling policy; show them separately.
- Worker activation is application autoscaling. This topology does not provision or power on extra VMs, and the dashboard must not call it VM autoscaling.
- Genuine VM provisioning would require a separate stable core and an elastic VM pool, changing the agreed machine count and budget.

The definition of an active screening server is a VM hosting a ready screening worker. Infrastructure-online count, desired worker count, ready worker count, and active screening-server count are distinct values.

## What the leader-failure experiment demonstrates

Kafka has several kinds of leadership, not one global transaction leader.

1. The KRaft controller leader manages the metadata quorum. Its leader ID and epoch show the Raft election.
2. Each transaction partition has its own broker leader and in-sync replicas. Partition failover and replication protect transaction records.
3. PostgreSQL has a primary, streaming replicas, and safe promotion behavior.
4. K3s embedded etcd has an independent Raft quorum and leader.

The cockpit shows these independently. Do not describe the Kafka transaction log as if every payment is committed through the KRaft metadata log.

Keep three Kafka controllers running, input/decision-topic replication factor 3, producer acks=all, min.insync.replicas=2, replicated offsets, and safe leader-election settings. An HTTP 202 follows a successful input acknowledgement. Workers publish acknowledged decisions before committing input offsets. Projectors commit decision offsets after SQL commit; unique IDs and content checks make SQL replay safe. The audit distinguishes repeated Kafka records from unique results.

## Failure action

Target a hard power-off of the VM hosting the observed active KRaft controller, preserving its disk. Discover and revalidate the current leader immediately before issuing the action. Do not hardcode server A as the leader.

Preconditions:

- All three VMs and controller voters are healthy.
- Application and internal topics have the expected in-sync replicas.
- The database has verified synchronous durability and a safe eligible-standby promotion policy.
- The run has activated screening on all three servers.
- Current traffic is sustainable on the surviving capacity, or the test is explicitly labelled as an overload-during-failure experiment.
- No other failure experiment is in progress; observer health and freshness are adequate.

Record the requested fault time, provider-confirmed action, last successful heartbeat, leader election, client errors, partition changes, any SQL promotion, first successful post-fault Kafka/SQL writes, worker/projector reassignment, and both backlogs.

The provider action and health observations are separate facts. A successful power-off API call is not sufficient evidence that the failure was observed by the service.

After one VM fails, required host anti-affinity can leave a third worker Pending while two remain ready. Show this honestly. Additional replicas cannot create a third physical host; keeping full throughput depends on surviving resources and worker concurrency.

Restore the VM and wait for quorum members, input/output Kafka replicas, SQL replication, and worker/projector placement to recover before any subsequent sabotage. Never trigger a second VM fault while the first remains unavailable.

## One-screen cockpit

Provide one Grafana dashboard, designed for a 1920x1080 screen recording without scrolling or switching terminals. Use restrained typography, clear labels, a shared time axis, and consistent state colors. No decorative animations or simulated health indicators.

The fourth VM hosts k6, Prometheus, Grafana, Loki, and bounded Go observer/auditor/control services outside the sabotaged cluster. Reserve resources and calibrate generation with monitoring/logging enabled. If they contend, record the limit and adjust within the four-VM budget. MacBook screen 1 displays/records Grafana; screen 2 holds the terminal, SSH controls, and ChatGPT. High-volume traffic stays on the cloud private network.

### Header

Project name, run ID, code revision, exact hardware profile, elapsed time, current stage, and last observation age. Show separate badges for infrastructure online (3/3), screening active (1/3 initially), quorum healthy, and audit status.

### Row 1: throughput and latency

Target new-transaction arrival RPS, actual started HTTP attempt RPS, successful HTTP 202 RPS, distinct accepted transaction IDs, raw decision-record rate, audit-derived unique screening rate/count, unique committed SQL rows/sec, p99 HTTP latency, p99 screening and SQL-persistence latency, transient errors, terminal failures, retries, and missed starts. Distinguish physical output records from unique transactions and show audit lag; the independent auditor may trail processing.

### Row 2: three server cards

For each VM show:

- Provider power state and agent heartbeat state separately.
- CPU, memory, disk headroom, and worker resource allocation.
- API readiness and screening worker readiness.
- KRaft controller role, leader ID/epoch, and metadata catch-up status.
- Kafka broker state, count of partition leaders, and replication health.
- PostgreSQL primary/standby role, WAL/replication health, and projector readiness.
- K3s membership and readiness; etcd leadership as a separate signal if collected.

Highlight the actual targeted leader VM before a fault. After the fault, preserve its visible card as Down and show the newly elected controller. A missing scrape is Unknown or Stale until corroborated, not automatically a VM failure.

### Row 3: aligned charts

- Configured new arrivals, actual HTTP attempts/202 responses, output-record rates, and audit-derived unique accepted/screened/SQL-persisted results.
- Separate screening/projection lag and oldest pending-event age.
- Desired/ready worker replicas and active screening-server count.
- Latency and error rates.

Annotate the actual scaling decisions, worker readiness, fault injection, election, and recovery on the same timeline. Show why a scaling decision occurred, including the measured lag and configured threshold.

### Row 4: event timeline and correctness

Timestamped authoritative events on one side; transaction accounting and audit progress on the other. Show only low-volume sampled transaction examples, not every request or a 100k-lines/sec log.

Live state may show pending work. Display "Audit pending" until final reconciliation completes. Never show "zero lost" merely because counters currently match.

### Controls and implementation boundaries

Use terminal commands on laptop screen 2 to call the small authenticated Go control service: start the ramp, pause further increases, stop and drain, or inject the single scoped failure. Grafana on screen 1 remains the observation surface. Cloud credentials stay server-side. Failure actions are restricted to the run's three tagged VMs, enforce preconditions, and permit only one outstanding fault.

The experiment controller runs outside the failed cluster and logs commands and observations. Grafana visualizes actual metrics/logs; it is not an independent implementation of Kafka consensus or the autoscaler.

Telemetry is aggregated and refreshed approximately every 1-2 seconds, subject to calibration. Every panel exposes its timestamp; leader probes, provider queries, Prometheus metrics, and audits may have different collection delays.

## Proof of transaction accounting

Use deterministic IDs such as run_id + generator_id + sequence, deterministic payload generation from a recorded seed, and a versioned ruleset. Persist the generator manifest and bounded accounting data on the observer VM. Keep high-cardinality IDs out of Prometheus.

For a valid-input run define:

- S: unique transactions actually started by the generator.
- H: unique IDs with a successful HTTP acceptance observed by the generator.
- K: unique IDs observed in the committed Kafka input by an independent audit consumer.
- D: unique IDs with acknowledged decision records independently observed in the retained Kafka decision topic.
- P: unique decision IDs persisted in PostgreSQL.

Attempt count, retry count, scheduled-but-not-started requests, explicit rejections, and ambiguous timeouts are separate accounting categories.

After generation stops and all work drains:

- Require H to be a subset of K and require K = D = P after drain. Compare IDs and content so neither missing nor unexpected decisions/rows pass; verify duplicate-safe reports too.
- Compare IDs, canonical payload hashes, and expected fraud outcomes, not just totals. Detect duplicate physical records separately from conflicting decisions. Unexpected IDs also fail reconciliation.
- To claim that every started valid transaction completed, verify S = K = D = P after retries, with zero terminal failures. Retain H and ambiguous-response accounting because a lost HTTP reply can coexist with successful persistence.
- Report any missing or unexpected ID, conflicting payload, wrong decision, expired record, or inconclusive audit.
- The loss claim is limited to this run, the tested failure, and the configured durability/retention window.
- Include a full-record audit pass and account for any influence it has on performance; heavy reconciliation can run after the measured traffic window. Keep input retention long enough for that pass.

An expected count or a checksum alone does not prove absence of missing and duplicate events. Final PASS requires set reconciliation and rule checks; insufficient evidence is INCONCLUSIVE.

## Recorded scenario

Target a continuous 10-15 minute scenario; actual duration depends on calibrated scaling and recovery delays. The recording itself is deferred to Phase 4.

1. Begin around 1k requests/sec with one active screening server and all three infrastructure VMs healthy.
2. Increase offered traffic gradually. Let measured pressure trigger 1 -> 2 -> 3 screening replicas; record the trigger and the readiness delay.
3. Hold a calibrated rate with stable backlog, three active screening servers, and healthy replication.
4. Hard-stop the current KRaft leader's VM while generation continues.
5. Observe metadata election, affected partition leader changes, input/output replication, any PostgreSQL promotion, transient errors/retries, worker/projector readiness, and continuing Kafka decisions/SQL commits.
6. Hold traffic long enough to establish recovery, then reduce load if necessary to respect explicit backlog limits.
7. Restore the failed VM, observe catch-up, and recover full health.
8. Stop generation, drain screening and SQL projection, and run Kafka-versus-SQL reconciliation. Keep the result Pending until the audit actually finishes.

Use readiness gates rather than faking events at fixed timestamps. Record the real rate at the moment of failure. A 15-minute ramp-and-failure scenario is not automatically a ten-minute sustained 100k/sec test; retain a separate steady-state benchmark if that claim is required.

## Centralized logs

[The logging specification](logging.md) defines system/service coverage across all four VMs, structured events, local persistent forwarding buffers, Loki storage on the observer, cockpit filters, gap detection, and archive export. Per-transaction evidence is retained in Kafka; operational-log forwarding is not a substitute for replicated transaction durability. Hard power-off can lose final unwritten or unshipped log messages, which must be distinguished from lost transactions.

## PostgreSQL requirements

[The PostgreSQL design](postgresql.md) specifies idempotent batched projection, queries/reports, three-instance HA, outage/rebuild checks, and separate SQL throughput/backlog measurements.

## References

- [Kafka controller quorum and metadata-quorum tooling](https://kafka.apache.org/44/operations/kraft/)
- [Kafka topic durability configuration](https://kafka.apache.org/44/configuration/topic-configs/)
- [K3s embedded etcd quorum](https://docs.k3s.io/datastore/ha-embedded)
- [KEDA Kafka scaling](https://keda.sh/docs/latest/scalers/apache-kafka/)
