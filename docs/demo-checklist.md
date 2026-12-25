# Progress and evidence checklist

Phase 1 is complete, and phase 2 is in progress. Mark an item complete only after recording its evidence. The [three-phase plan](project-plan.md) gives the order.

## Before building

- [x] Plan agreed and documents updated.
- [x] Account limits checked: 10 servers, 2 TB of volumes, and load balancers fit the plan.
- [x] Every server size in the plan can be selected. Checked on 2026-12-25: 4 vCPU / 8 GB Regular can be selected in Bangalore (BLR1), for Droplets and for Kubernetes nodes. DigitalOcean refused 8 vCPU, so the plan uses two 4 vCPU load generators instead.
- [x] The project owner has given the go-ahead to build (2026-12-24).

## Phase 1: correct

- [x] One transaction goes from the API through Kafka and screening to PostgreSQL. ([`make demo`](first-payment.md))
- [x] The API returns 202 only after Kafka stores the transaction. ([test](../internal/httpapi/httpapi_test.go), [frozen Kafka check](first-payment.md#what-was-checked-along-the-way))
- [x] Screening gives the expected, versioned decisions. ([test](../internal/screening/screening_test.go))
- [x] Kafka positions are committed only after the next step is stored. ([test](../internal/pipeline/pipeline_test.go))
- [x] Retries and repeated messages never create a second saved row. ([test](../internal/storage/postgres_test.go), [replay check](first-payment.md#what-was-checked-along-the-way))
- [x] The same ID with different content is reported as an error. ([test](../internal/storage/postgres_test.go))
- [x] Bad messages go to quarantine and are never dropped. ([screener test](../cmd/screener/main_test.go), [writer test](../internal/writer/writer_test.go), [live check](first-payment.md#what-was-checked-along-the-way))
- [x] Lookup shows saved, "accepted, processing", quarantined, and not found correctly. ([test](../internal/httpapi/lookup_test.go), [live check](first-payment.md#what-was-checked-along-the-way))
- [x] Reports return the expected results. ([test](../internal/storage/postgres_test.go), [how to run](first-payment.md#reports))
- [x] Backup and restore, and a rebuild from Kafka, work on a small data set. ([`make recovery-test`](../scripts/recovery-test.sh), [results](first-payment.md#what-was-checked-along-the-way))
- [x] Crashing the API, worker, and writer midway loses nothing and duplicates nothing. ([`make crash-test`](../scripts/crash-test.sh), [result](first-payment.md#the-crash-test))
- [x] The API, screener, and writer report whether they are alive and ready. ([test](../internal/health/health_test.go), [live check](first-payment.md#what-was-checked-along-the-way))
- [x] The checker never passes a run where nothing was confirmed. ([test](../internal/checker/checker_test.go))
- [x] GitHub Actions runs formatting, static checks, and tests. ([workflow](../.github/workflows/checks.yml), [runs](https://github.com/JashRashne/PayStorm/actions))

Evidence: the start command, crash steps, and checker results.

## Phase 2: fast

- [x] Prometheus and Grafana show sent, confirmed, screened, and saved rates, plus both backlogs. ([dashboard](../monitoring/grafana/dashboards/paystorm.json), [baseline runs](tuning-log.md#baseline-2026-12-25))
- [x] The load generator sends at a fixed rate, reports what it missed, and agrees with the API's own count. ([test](../internal/loadgen/loadgen_test.go), [baseline runs](tuning-log.md#baseline-2026-12-25))
- [x] A baseline is recorded before any tuning. ([tuning log](tuning-log.md#baseline-2026-12-25))
- [ ] Each tuning change is logged with before and after numbers.
- [ ] Two load generators start together, each with its own record of the same run.
- [ ] The checker combines both records and fits on an 8 GB server.
- [ ] The load generator uses about 50 microseconds of CPU per payment or less.
- [ ] The two load generators exceed 100k per second together and record confirmed IDs.
- [ ] Kubernetes and KEDA scaling work on a small local cluster.
- [ ] Setup, export, shutdown, and cost-limit scripts work.
- [ ] The project owner approved the cost of the cloud session.
- [ ] Each app vCPU handles about 10k requests per second, API and screening together.
- [ ] PostgreSQL saves about 43k per second with the unique index and a synchronous standby.
- [ ] The number of servers needed for 100k is written down with its measurements.
- [ ] Nothing was left running after the session.

Evidence: the tuning log, raw results, server sizes, and actual cost.

## Phase 3: rehearsals

- [ ] The project owner approved the cost of each session.
- [ ] Kafka and PostgreSQL have one copy on each data server, with safe durability settings.
- [ ] Central logs arrive from every server, including both load generators.
- [ ] API copies scale on requests per second, and screening copies on Kafka backlog.
- [ ] App servers grow from 1 and never go above 3.
- [ ] The time for a new server to join is measured.
- [ ] New app servers receive traffic.
- [ ] Killing an app server loses nothing.
- [ ] Killing a data server loses nothing, and DigitalOcean's handling of the powered-off node is understood.
- [ ] The live screen works from the laptop throughout.
- [ ] Shutdown removed servers, cluster, volumes, and load balancers.

Evidence: recordings, checker results, timings, and cost.

## Phase 3: final run

- [ ] The ramp from 1k to 100k is recorded, with app servers joining because of real load.
- [ ] 100k newly accepted unique transactions per second held for ten minutes, with retries excluded.
- [ ] Screening kept up during the hold.
- [ ] At least 2 app servers were running for the kill at 20k.
- [ ] A data server was killed at 20k, and traffic recovered.
- [ ] Kafka election, partition leaders, and PostgreSQL failover are shown separately.
- [ ] PostgreSQL caught up within 15 minutes of traffic stopping.
- [ ] The checker passed: every confirmed ID saved once, with the right content and decision.
- [ ] Quarantine was empty.
- [ ] Results, server sizes, latency, errors, recovery time, and cost were exported.
- [ ] Everything was deleted, and nothing is still billing.

If a target is missed, record the measured result and its cause. Report the check as Pass, Fail, or Inconclusive.

## After the run

- [ ] Write up the results and the tuning story.
- [ ] Make the YouTube video.

## Possible later work

Account-based rules that need history, a public entry point, and 100k per second during a failure.
