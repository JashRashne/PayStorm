# PayStorm: four-phase plan

Status: design and preparation only. No implementation, capacity, or recovery result is verified yet.

This file is the requirements and progress roadmap. The [system design](system-design.md) and linked PostgreSQL, dashboard, logging, and evidence specifications provide the supporting details. Keep them synchronized with the latest user decisions as implementation proceeds.

Current priority: implement, test, and benchmark the agreed system. [Future research](future_research.md) is parked and adds no tasks or completion gates to these phases.

## Agreed scope and constraints

- Build a synthetic payment-event screening pipeline: HTTP APIs -> Kafka transactions -> Go screening workers -> Kafka decisions -> Go projector -> PostgreSQL.
- Use simple, deterministic, versioned rules producing ALLOW, REVIEW, or BLOCK.
- Kafka retains inputs and decisions. PostgreSQL persistence, transaction lookup, and reports are core requirements. A separate projector batches and deduplicates SQL writes; stateful account rules remain a future extension.
- Use exactly four cloud VMs: three fixed servers and one generator/observer. Keep the cloud experiment within a maximum 24-hour rental window; prepare locally before renting.
- Keep all three server VMs online for Kafka/KRaft replication and quorum. Autoscale screening workers from 1 to 3 across the existing servers; do not describe this as VM provisioning or power-on.
- Begin with a 4-vCPU/8-GiB-per-VM configuration to measure. This is not a proven minimum or a guarantee of 100k/sec.
- Keep benchmark traffic within the cloud private network. Laptop screen 1 displays/records Grafana; screen 2 holds the terminal, controls, and ChatGPT.
- Target 100,000 newly accepted unique transactions/sec with matching unique screened and SQL-persisted results and stable screening/projection backlogs. Report measured limits if the target is not reached.
- Keep the ramp/failure scenario separate from the ten-minute sustained-throughput claim and from an optional 100k/sec-under-failure capacity claim.

## Agreed technologies

| Technology | Role |
|---|---|
| Go | HTTP APIs, screening workers, SQL projectors, observer/auditor, and scoped experiment-control service |
| Apache Kafka with KRaft | Replicated transaction/decision topics, partitioning, replay, and metadata-controller election |
| PostgreSQL + CloudNativePG | Unique queryable decisions, reports, replicated database instances, and safe failover on K3s |
| k6 | Configurable HTTP arrival-rate tests, staged ramps, client outcomes, and missed-start reporting |
| Docker and Docker Compose | Packaging and lightweight local development |
| K3s | Application scheduling and a three-server HA Kubernetes control plane |
| KEDA | Kafka-lag-based worker autoscaling |
| Prometheus | Application, Kafka, infrastructure, and experiment metrics |
| Grafana | Single-screen live dashboard and log exploration |
| Loki and Grafana Alloy | Centralized operational-log storage, collection, and forwarding |
| Node Exporter and Kafka JMX Exporter | VM and Kafka metric collection |
| DigitalOcean Droplets | The four cloud VMs |
| cloud-init and shell scripts | Reproducible setup, deployment, experiments, evidence export, and teardown |

Introduce these in the phases below rather than trying to learn or run the full stack at once. Pin compatible versions before implementation.

## Phase 1 — Core payment screening locally

Goal: understand and verify one complete transaction before adding orchestration or high load.

- Define the input/decision schemas, deterministic IDs, integer monetary amounts, canonical payload hashes, and rule versions.
- Build the Go ingestion API. Validate input, use bounded pending work, and return 202 only after Kafka acknowledges the input.
- Start one local Kafka broker and one PostgreSQL instance in Docker Compose, with separate Kafka input/decision topics. This is a development setup, not the fault-tolerance topology.
- Build one Go worker that consumes inputs, evaluates independent fraud rules, and publishes decisions back to Kafka.
- Commit only contiguous completed input offsets after corresponding decision records are acknowledged.
- Build a separate Go projector: consume Kafka decisions, batch-write PostgreSQL, and commit contiguous decision offsets only after SQL commit. Use a unique (run_id, transaction_id) key and validate duplicate content.
- Add migrations, indexed transaction lookup, bounded merchant/time-window reports, and aggregates updated only for new rows in the same SQL transaction. Avoid uncoordinated Kafka/SQL dual-writes.
- Treat processing as at-least-once: worker crashes can create repeated physical decision records. Preserve transaction IDs and deterministic decisions; never count retries/replays as additional unique completions.
- Define conflicting payload reuse as an audit error. Do not silently claim global request deduplication from producer idempotence alone.
- Add structured Go application logs and useful health/readiness endpoints.
- Add bounded retry and durable quarantine for poison/conflict records; never silently skip accepted events. Terminal failures remain explicit and fail the valid-input completion claim.
- Add CI checks for Go formatting/static checks, deterministic rule tests, and the focused Kafka/SQL replay integration checks.
- Add an observer/auditor that reconciles Kafka inputs, decisions, and unique SQL rows by ID, hash, rule version, and outcome. Exercise projection rebuild from retained decisions and a small-fixture backup/restore.
- Add focused checks for validation, screening replay around Kafka publication/offset commit, projector replay around SQL/offset commit, ambiguous timeouts, conflicting IDs, and duplicate-safe reports.
- Provide a lightweight Compose profile suitable for the M1 laptop; leave the full observability/orchestration stack out of the default profile.

Exit checks:

- One submitted transaction has an acknowledged Kafka input, an expected Kafka decision, and a queryable PostgreSQL row.
- Worker restart/replay leaves no unexplained missing logical decisions in a small deterministic run.
- Repeated outputs are identified and do not inflate unique SQL rows, aggregates, or completion counts.
- A documented command starts the local flow, and an audit report explains its result.

## Phase 2 — Measurement, autoscaling preparation, and automation

Goal: make behavior visible and prepare every cloud operation before the 24-hour rental window.

- Write k6 scripts with one new transaction per arrival-rate iteration and one transaction per HTTP request, configurable rates, reproducible IDs/payloads, connection reuse, and response checks. Keep retry attempts separately paced/accounted for; configured new-transaction arrival rate, actual HTTP attempts, 202 responses, and unique accepted IDs are distinct.
- Implement bounded retry behavior with the same transaction ID. Preserve generator accounting so ambiguous responses can be reconciled.
- Add Prometheus instrumentation, Node Exporter, and Kafka JMX Exporter. Expose controller role/epoch and partition leadership through supported Kafka tooling/admin probes where exporter coverage is insufficient.
- Build one Grafana dashboard for recording: accepted, uniquely screened, and uniquely SQL-persisted rates; raw output records; audit progress; stage/end-to-end latency; screening/projection lag; worker counts; server/database roles; and timestamped events/logs.
- Expose observer/audit lag separately. Live unique-result accounting may trail worker completion; show Pending or Stale rather than an invented real-time guarantee.
- Collect operational logs from all four VMs through Alloy into Loki. Configure persistent local buffers, source labels, retention, logging-gap indicators, and compressed export. Keep complete transaction audit records in Kafka.
- Build a small authenticated Go experiment-control service invoked from the terminal on screen 2. Restrict it to the experiment's tagged VMs and record commands, results, and observed effects.
- Prepare cloud-init and shell scripts to provision/configure the four machines, deploy, check readiness, export artifacts, and destroy resources. Do not create paid resources in this phase.
- Prepare three fixed Kafka broker/controller processes with persistent storage and replicated application/internal topics. Keep broker storage tied to the correct host; pod movement is not disk recovery.
- Prepare CloudNativePG with a primary and two standbys across the three server VMs, persistent volumes, required synchronous durability, safe eligible promotion/fencing, migrations, and metrics. Pin and verify supported failover/quorum behavior; writes pause if safe commit/promotion requirements cannot be met. See [PostgreSQL design](postgresql.md).
- Prepare K3s application scheduling and KEDA worker scaling from 1 to 3, with required host anti-affinity, explicit worker concurrency/resource limits, and calibrated stabilization settings.
- Tune projector batches and bounded connection pools; expose separate projection lag and add an independent 1-to-3 projector scaler only where measurements justify it. More SQL clients do not automatically increase database capacity.
- Demonstrate manual worker scale-up on small local fixtures before enabling automatic scaling. Rehearse manifests and controls without trying to run the full three-server HA stack on the 8GB MacBook.
- Prepare leader discovery, guarded single-VM power-off, restore/catch-up checks, full ID reconciliation, and budget/time-bound teardown commands.
- Add repeatable commands, pinned versions, a short operational runbook, SQL query-plan checks, and Go CPU/allocation profiles for bottleneck investigation. Keep benchmark transport/auth configuration and credential handling explicit; private-only service ports and scoped control credentials belong in deployment configuration.

Exit checks:

- A small run reconciles inputs and unique decisions and reports duplicate/conflicting records accurately.
- Grafana and Loki make throughput, lag, errors, source freshness, and logging gaps visible.
- Monitoring overhead and the observer's own lag are measurable.
- Deployment, experiment, export, and teardown commands are ready; no cloud rental has started.
- A readiness checklist defines when scaling, fault injection, and benchmark claims may proceed.

## Phase 3 — Four-VM cloud validation and benchmark

Goal: measure capacity, demonstrate pressure-driven scaling, and verify single-server recovery within the rental window.

- Provision exactly three fixed server VMs and one generator/observer VM in the same private network; record creation times, sizes, storage, configuration, and the 24-hour teardown deadline.
- On each server run one Kafka broker/controller, K3s server, and CloudNativePG PostgreSQL instance; spread API/projector replicas across the hosts. Configure 16 partitions initially, replication factor 3, min.insync.replicas=2, acks=all, replicated offsets, and safe leader election for both input/output durability.
- Run k6, Prometheus, Grafana, Loki, and the bounded observer/control services on VM 4. Reserve resources and calibrate generator capacity with observability enabled.
- Smoke-test ingestion, Kafka decisions, SQL persistence/queries, Kafka/database replication, safe failover settings, storage, clocks, logging, endpoint failover, and monitoring before increasing load.
- Start near 1k requests/sec and ramp through measured stages toward 100k/sec. Let genuine pressure trigger 1 -> 2 -> 3 screening workers on separate servers.
- Record scaling triggers, desired/ready workers, readiness/rebalance delays, lag, resource limits, actual client outcomes, and audit lag. Do not force scripted replicas and call that automatic scaling.
- Rehearse screening worker, projector, broker, and SQL-primary failures separately, restoring health and checking replay/idempotency between experiments.
- Run the continuous 10-15 minute ramp/failure scenario: reach three active screening hosts, hold a calibrated rate, identify the current KRaft controller leader, hard-stop its VM with healthy-quorum preconditions, continue traffic, observe controller/partition elections, any SQL promotion, retries and both backlogs, restore the VM, and wait for catch-up.
- Distinguish Kafka metadata consensus, partition replication, PostgreSQL streaming replication/promotion, and K3s/etcd leadership; do not label every failover as Kafka Raft.
- Attempt the separate ten-minute healthy-cluster benchmark at 100k newly accepted unique transactions/sec with matching unique screened and SQL-persisted throughput, stable screening/projection backlogs, and measured stage/end-to-end latency. Calibrate transport, payload size, rules, batching, and retention explicitly.
- Investigate the limiting resource before any resize, remain within four VMs and the agreed rental budget, and record every configuration change.
- Stop generation, drain screening and SQL projection, let auditors catch up, and compare Kafka input/decision IDs, SQL rows, hashes, outcomes, duplicate-safe reports, and client accounting. Pending evidence is not a passing audit.
- Export dashboard definitions, metrics, compressed logs, run manifests, audit findings, failure timelines, hardware/configuration, and cost evidence before teardown.
- Destroy paid resources within the maximum 24-hour window. Reserve time for investigation, audit/export, and cleanup rather than spending the entire window generating load.

Exit checks:

- Real telemetry demonstrates worker scale-up and safe scale-down.
- Loss/recovery results are supported by Kafka-to-SQL ID/content audit after the server failure; verify database failover and projection rebuild.
- Report accepted, uniquely screened, and uniquely SQL-persisted rates; p99 stage/end-to-end latency; errors/retries; both backlogs; recovery; generator/observer limits; hardware; and cost. A growing SQL backlog means the full-persistence benchmark has not passed.
- If 100k/sec is not reached, report measured capacity and the bottleneck rather than a configured target or brief spike.
- The private benchmark uses client-side endpoint distribution/failover, not an unimplemented HA public address.
- Full 100k/sec during a server outage remains a separate N-1 capacity claim.
- All required artifacts are readable off the rented VMs before destruction.

## Phase 4 — Demo
