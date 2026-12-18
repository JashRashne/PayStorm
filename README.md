# PayStorm

A planned fault-tolerant payment-event screening project: generate synthetic HTTP transactions, accept them into replicated Kafka, screen them with Go workers, publish auditable decisions back to Kafka, and persist queryable results in PostgreSQL.

**Status: design only. No throughput, correctness, or recovery result has been verified yet.**

Target: 100,000 newly accepted unique transactions/sec with matching unique screened decisions and PostgreSQL-persisted results, stable screening/projection backlogs, and reported stage/end-to-end latency. Autoscaling, recovery from one server failure, and full throughput during failure are separate claims to verify.

## Four-phase plan

1. Core payment screening locally.
2. Measurement, autoscaling preparation, and automation.
3. Four-VM cloud validation and benchmark.
4. Demo.

The [detailed plan](docs/project-plan.md) has completion checks for each implementation phase. Phase 4 remains a title only.

## Core flow

```text
k6 -> Go APIs -> Kafka transactions -> screening workers -> Kafka decisions
                                                               |
                                                               v
                                                        SQL projectors -> PostgreSQL
```

An HTTP 202 means Kafka acknowledged acceptance; it does not mean screening is complete. Show raw HTTP attempts/responses separately from newly accepted unique transactions: retries must not inflate the target rate. Worker replay can produce repeated physical outputs, so audits count unique transaction IDs and verify payloads and decisions.

Versioned ALLOW/REVIEW/BLOCK rules, PostgreSQL persistence, transaction lookup, and reporting are core requirements. A Go projector batches decision-stream writes and makes replay safe through unique keys and content checks. Stateful account rules remain a later extension.

## Confirmed environment

| Location | Role |
|---|---|
| Server VMs 1-3 | API replicas, Kafka broker/controller and PostgreSQL instance per host, K3s, screening workers, and SQL projectors |
| VM 4 | k6 generator, bounded observer/auditor/control service, Prometheus, Grafana, and Loki |
| Laptop screen 1 | Grafana dashboard and screen recording |
| Laptop screen 2 | Terminal/SSH, experiment controls, and ChatGPT |

All three server VMs remain powered on for quorum/replication. KEDA scales screening from 1 to 3 workers on separate existing hosts; it does not add or power on VMs.

Prepare locally before renting. Cloud resources exist for a maximum 24-hour window including artifact export and teardown. Start with four 4-vCPU/8-GiB VMs as a configuration to measure, not a capacity guarantee.

## Technologies

Go; Apache Kafka with KRaft; PostgreSQL with CloudNativePG; k6; Docker/Compose; K3s; KEDA; Prometheus; Grafana; Loki/Alloy; Node Exporter; Kafka JMX Exporter; DigitalOcean Droplets; cloud-init and shell scripts.

## Project documents

- [Four-phase project plan](docs/project-plan.md)
- [System design and guarantees](docs/system-design.md)
- [PostgreSQL persistence, queries, and recovery](docs/postgresql.md)
- [Live Grafana dashboard, leader failure, and proof](docs/live-benchmark.md)
- [Centralized logging and transaction audit](docs/logging.md)
- [Progress and evidence checklist](docs/demo-checklist.md)

## Deferred work

[Future research](docs/future_research.md) is parked. The active priority is building, testing, and benchmarking the agreed system.

## Intended result statement

> On [exact hardware], achieve [measured accepted requests/sec], [unique screened decisions/sec], and [unique PostgreSQL rows/sec] for [duration], with [HTTP p99], [screening p99], and [end-to-end SQL-persistence p99] latency. During [specified failure], recover within [measured time]. Final ID/payload/outcome reconciliation found [missing, duplicate, conflicting, or incorrect results].

Fill these fields only after the relevant experiments pass. Save the actual configuration, generator/observer limits, errors/retries, logging policy, and cost with the report.
