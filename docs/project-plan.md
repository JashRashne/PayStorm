# PayStorm: three-phase plan

Status: [phase 1](first-payment.md) is complete on the laptop. Phase 2 has started: step 1 is built, and the [tuning log](tuning-log.md) has a laptop baseline. Nothing has been measured on rented servers, and no scaling or recovery from a lost server has been verified yet.

This file is the requirements and progress roadmap. The [system design](system-design.md) and the [PostgreSQL](postgresql.md), [live benchmark](live-benchmark.md), [logging](logging.md), and [evidence](demo-checklist.md) documents hold the details. Sizes, times, and costs marked "estimate" stay estimates until they are measured.

[Future research](future_research.md) is parked and adds no tasks to these phases.

## Goal

Build a distributed system in Go that accepts synthetic payment transactions, stores them safely in Kafka, screens them, and saves every one to PostgreSQL. It should:

- Accept 100,000 new unique transactions per second for ten minutes, on small servers.
- Add app servers automatically as traffic climbs from 1k to 100k.
- Survive a data server being killed live at 20k per second.
- Prove afterwards that every confirmed transaction was saved once, with the right decision.
- Teach Kubernetes, Kafka, Prometheus, Grafana, and how systems at scale work.

The final run is screen-recorded for a YouTube video that explains the project.

## Agreed decisions

| Topic | Decision |
|---|---|
| What counts as a request | One transaction per HTTP request, about 256 bytes, confirmed with 202 only after Kafka has replicated it |
| 100k target | A firm target: 100k newly accepted unique transactions/sec for ten minutes, with screening keeping up live |
| PostgreSQL | May lag, but must catch up: within 15 minutes of traffic stopping after the 100k run, and within a few seconds at normal load |
| Lookup before saving | A confirmed payment that is not saved yet shows as "accepted, processing" |
| Zero loss | Every confirmed ID is in PostgreSQL exactly once with the right decision, and quarantine is empty |
| Servers | 3 data servers and 1 to 3 app servers, each 4 vCPU / 8 GB; 24 vCPU at most, fewer if phase 2 shows it is possible |
| Test servers | 2 load generators (4 vCPU / 8 GB each, about 50k/sec each) and 1 small monitoring server, reported separately |
| Total servers | 7 at the start and up to 9 at the peak; the account limit is 10 |
| Kubernetes | DigitalOcean managed Kubernetes (DOKS) |
| Autoscaling | KEDA adds app copies; the DOKS node autoscaler adds app servers, never above 3 |
| Server kill | One data server, at 20k/sec, with at least 2 app servers running |
| Database choice | PostgreSQL with bulk loading behind a small storage interface; test ScyllaDB only if tuned PostgreSQL stays well below the required rate |
| Budget | About $23 expected (estimate), less if possible, and $35 as the hard stop |

## Agreed technologies

| Technology | Role | First used |
|---|---|---|
| Go | API, screening workers, database writer, checker, and the load generator for every load test (built in phase 2) | Phase 1 |
| Apache Kafka (KRaft mode) | Replicated transactions, decisions, and quarantine topics | Phase 1 |
| PostgreSQL | Unique saved decisions, lookup, and reports | Phase 1 |
| Docker and Docker Compose | Packaging and local development | Phase 1 |
| GitHub Actions | Formatting, static checks, and tests | Phase 1 |
| Prometheus and Grafana | Metrics and the live screen | Phase 2 |
| kind or k3d | Small local Kubernetes cluster for practice | Phase 2 |
| KEDA | Scales API and screening copies | Phase 2 locally, phase 3 in the cloud |
| DigitalOcean Droplets and Volumes | Rented servers and data disks | Phase 2 cloud session |
| DigitalOcean managed Kubernetes | Runs the system and adds app servers | Phase 3 |
| Strimzi | Runs Kafka on Kubernetes | Phase 3 |
| CloudNativePG | Runs PostgreSQL with two standbys and failover | Phase 3 |
| Loki and Grafana Alloy | Central logs | Phase 3 |
| Node Exporter and Kafka JMX Exporter | Server and Kafka metrics | Phase 3 |
| Shell scripts and doctl | Setup, export, shutdown, and cost limits | Phase 2 |

Pin compatible versions before using each one. Pinned so far: Go 1.26, Kafka 4.3.2, PostgreSQL 18.7, franz-go 1.22.5 (Kafka client), pgx 5.13.0 (PostgreSQL client), client_golang 1.25.0 (Prometheus client), Prometheus 3.17.0, and Grafana 13.4.1.

## Spending rules

- Nothing that costs money is created without the project owner's yes, each time. State the expected cost and hours first.
- No rentals until everything works on the laptop. No phase 3 until phase 2 shows the target is within reach.
- Autoscaling can never go above 3 app servers.
- Every session has a time limit, after which a script deletes servers, clusters, disks, and anything else that bills. Powered-off servers still cost money.
- After each session, check that nothing is left running, including volumes and load balancers.
- Set a DigitalOcean billing alert at $10. It only sends an email; the shutdown script is the real protection.
- $35 is the hard stop. If money gets tight, drop the second rehearsal before the final run.

Cost estimate:

| Session | Servers | Estimate |
|---|---|---|
| Phase 1 and local phase 2 | MacBook | $0 |
| Phase 2 cloud measurement, about 4 hours | Up to 5: 2 data, 1 app, 2 load generators | About $2.50 |
| Phase 3: two rehearsals and the final run | 7 to 9 | About $14 to $20 |

Using cheaper shared servers for the first rehearsal and keeping both rehearsals to 4 hours could bring the total to about $17 (estimate). Two 4 vCPU load generators cost the same per hour as the one 8 vCPU server planned before.

## Step 0: Settle the plan ($0)

- [x] Agree the plan and update these documents.
- [x] Check account limits: 10 servers (9 needed), 2 TB of volumes (600 GB needed), and load balancers all fit.
- [x] Check that the server sizes can be selected. On 2026-12-25 the 4 vCPU CPU-Optimized size could be selected in Bangalore (BLR1), for Droplets and for Kubernetes nodes. DigitalOcean refused access to 8 vCPU, and the project owner will not prepay for it, so two 4 vCPU load generators replace the single 8 vCPU one. Nothing needs more than 4 vCPU now.
- [x] The project owner gives a separate go-ahead to start building (2026-12-24).

## Phase 1: Make it correct (MacBook, $0)

Goal: one complete, crash-safe path before any high load or Kubernetes.

1. Run one Kafka broker and one PostgreSQL instance in Docker Compose. This is for development, not fault tolerance.
2. Define the transaction and decision formats: IDs, whole-number amounts, payload hashes, and rule versions.
3. Build the Go API. It validates input, limits pending work, and returns 202 only after Kafka stores the transaction.
4. Build the screening worker. It reads transactions, applies simple ALLOW/REVIEW/BLOCK rules, and publishes decisions to Kafka.
5. Build the separate database writer. It bulk loads decisions into PostgreSQL behind a small storage interface.
6. Commit Kafka progress only after the next step is safely stored, and never skip unfinished records.
7. Add bounded retries for temporary failures, quarantine for bad messages, and duplicate protection. The retry and dead letter design in FlowForge is a good starting point.
8. Add transaction lookup, including "accepted, processing", and simple reports.
9. Add a small backup and restore test, and a rebuild of the database from Kafka decisions.
10. Build the checker, which compares confirmed IDs, Kafka, and PostgreSQL by ID, content, and decision.
11. Add structured app logs, health checks, and GitHub Actions checks.
12. Crash the API, worker, and writer midway and run the checker each time.

Build for speed from the start: small messages, batched Kafka writes, and bulk database loads. Keep the local setup within about 4 to 5 GB of Docker memory (estimate) on the 8 GB laptop.

Done when:

- One transaction goes from the API to PostgreSQL and can be looked up.
- Crashing any one component midway loses nothing and saves nothing twice.
- One documented command starts everything, and the checker explains its result.

## Phase 2: Make it fast (MacBook, then about $2.50)

Goal: know, with measurements, how many small servers 100k needs.

1. **Done on 2026-12-25.** Add Prometheus and Grafana. Build the small Go load generator, the only load tool, for tests of every size. It supports steady rates and stepped ramps, reports latency percentiles, and records every confirmed ID. Compare its counts and latency with the API's own metrics, so that a mistake in the generator shows up.
2. Measure, fix the slowest part, repeat, and log every gain with before and after numbers in the [tuning log](tuning-log.md). The baseline says to start with saving, which step 4 covers.
3. Prepare for two load generators, before the cloud session:
   - Both start together, and each keeps its own record of the same run.
   - The checker combines both records. It must handle the full run on an 8 GB server, so it cannot hold every payment in memory.
   - Cut the generator's CPU cost to about 50 microseconds per payment or less. At the measured 72, 50k per second needs 3.6 of its 4 vCPU.
   - Make the generators find new API copies.
4. Tune PostgreSQL bulk loading as a main job of this phase. First test whether the single writer loop is waiting for PostgreSQL. Then change one thing at a time.
5. Practise Kubernetes and KEDA on a small local cluster, with fixtures small enough for the laptop.
6. Write and test the setup, export, shutdown, and cost-limit scripts.
7. With the project owner's yes, rent up to 5 small servers (2 data, 1 app, and 2 load generators) for about 4 hours. Measure one app server, the PostgreSQL save rate with a synchronous standby, Kafka, and the load generators on their own. There is no monitoring server in this session, so Prometheus shares one of the five.

Go on to phase 3 only if:

- Each app vCPU handles about 10k requests per second, API and screening together. The minimum for 3 app servers is just over 8k (100k / 12 vCPU), before any system overhead.
- PostgreSQL saves about 43k transactions per second on the planned data server.
- The two load generators exceed 100k together, about 50k each, and record confirmed IDs correctly.
- Setup and shutdown scripts work, and nothing is left running afterwards.

These thresholds are estimates. If one is missed, tune again before renting more. If tuned PostgreSQL stays well below 43k, test ScyllaDB next. If 24 vCPU is not enough, report the measured limit and decide with the project owner; do not add bigger servers silently.

Done when: the number of small servers needed for 100k is known, with measurements behind it.

## Phase 3: Make it scale and survive (about $14 to $20)

Goal: the recorded run, on Kubernetes, with proof.

1. Set up managed Kubernetes with three server groups: data (fixed at 3), app (1 to 3), and monitoring (1). Create the two load generators separately in the same private network.
2. Run Kafka with Strimzi and PostgreSQL with CloudNativePG, with a copy on each data server. Give each data server two 100 GB volumes: one for Kafka and one for PostgreSQL.
3. Set up KEDA, the app server autoscaler with its limit of 3, central logs, and the Grafana live screen.
4. **First rehearsal, on cheaper servers:** scaling, new servers receiving traffic, and killing an app server.
5. **Second rehearsal:** the full run, including killing a data server. Check how DigitalOcean treats a powered-off node.
6. **Final recorded run:** ramp from 1k to 100k, hold for ten minutes, drop to 20k, kill a data server, recover, stop traffic, and check every payment. See the [run sheet](live-benchmark.md).
7. Export the metrics, logs, checker results, configuration, and cost. Then delete everything and confirm nothing is left.
8. Write up the results, including the tuning story, and make the video.

Done when:

- The recording shows real scaling, ten minutes at 100k, and recovery from the kill.
- The checker passes: zero confirmed transactions lost, duplicated, or wrong.
- PostgreSQL caught up in time, or the real time is reported.
- The cost per hour and total cost are recorded, and nothing is still billing.

If a target is missed, report the measured result and its cause.
