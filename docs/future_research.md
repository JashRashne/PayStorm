# Future research

Status: parked. Focus now on implementing, testing, and benchmarking PayStorm under the current [three-phase plan](project-plan.md). None of the research controllers, comparisons, paper writing, or publication work below is required for the current build. Revisit only when the user chooses to resume research.

The "SQL projector" below is the component now called the database writer. In the current plan its count is fixed, and KEDA does not scale it, so any scaling comparison here would be a separate experiment.

The literature review, candidate mechanism, experiment ideas, and sources are preserved below for later. This is an initial review, not an established novelty claim, a measured result, or a publication guarantee. Recheck related work and venue information when resuming.

## Problem in simple words

A growing Kafka queue can make an autoscaler add workers. If PostgreSQL is already the bottleneck, more simultaneous writers might crowd the same database rather than finish more transactions. The future research idea is to test whether feedback from actual durable database progress can choose a better write-concurrency limit, especially after failure. Whether that beats existing techniques is an open question.

## Candidate direction

Database feedback during SQL sink recovery.

## Recommendation

Investigate one small subsystem: a controller that adjusts the SQL projector's total number of in-flight PostgreSQL write batches using feedback about durably committed unique rows, commit latency, and replay/offset progress.

Working title: Database-Feedback Concurrency Control for Kafka–PostgreSQL Pipelines During Failover.

Research question: on fixed hardware with unchanged durability, does database-progress feedback improve end-to-end tail latency, useful completed throughput, and backlog recovery compared with tuned fixed limits, lag-only scaling, and generic latency-based adaptive concurrency?

Payments are the synthetic workload. The study concerns pipeline performance/recovery, not the accuracy of a new fraud-detection model.

## Why a paper is not established yet

Kafka replication, Raft elections, SQL idempotency, adaptive batching, and autoscaling are existing techniques. A successful 100k/sec demonstration is useful engineering evidence but does not by itself establish a research contribution.

The candidate contribution is a carefully evaluated control policy or empirical finding about the interaction between replay, durable SQL progress, and recovery on a co-located replicated cluster. It must survive comparison with close prior art and strong baselines. An initial web search cannot establish that no equivalent method exists.

A small code change can support a paper, but rigorous related-work analysis, implementation, repeated experiments, and a defensible explanation are substantial additional work.

## Relevant prior work

| Work | What it already covers | Implication |
|---|---|---|
| DS2, OSDI 2018 | Performance-model-based scaling of streaming operators using instrumented processing/output rates | Generic bottleneck-aware scaling is not new |
| Evaluating Stream Processing Autoscalers, DEBS 2024 | Comparative evaluation under dynamic loads, including effects of scaling/reconfiguration on lag | A ramp chart alone is not an adequate evaluation |
| Latency and cost-aware consumer group autoscaling in message broker systems, JPDC 2025 | Consumer/partition assignment with variable traffic and rebalancing costs | Kafka autoscaling and skew/rebalancing are established research topics |
| Phoebe, 2022 author paper | QoS tuning that includes recovery-time targets | Recovery-aware tuning alone is not a novelty claim |
| Vector ARC / Envoy adaptive concurrency | Downstream latency/error feedback for in-flight concurrency limits | Compare against ordinary adaptive concurrency, not only a weak lag threshold |

The reviewed works overlap with the proposal. They do not establish the proposed narrow experiment as novel; a closer comparison of mechanisms and assumptions is a go/no-go requirement.

## Small proposed change

Keep the HTTP contract, Kafka replication, fraud rules, PostgreSQL schema semantics, and server layout. Add a replaceable policy module at the existing SQL projector's concurrency gate.

- Hold batch-size/flush policy constant for the first experiment; do not tune batching and concurrency simultaneously.
- Measure unique rows inserted and acknowledged commit latency, not just records fetched or successful no-op replays.
- Distinguish an idle input, duplicate-heavy replay, and genuine database saturation. Low unique-row progress alone does not identify a bottleneck.
- Retain observed Kafka offset/replay progress so duplicate processing is not mistaken for zero useful recovery.
- Limit in-flight SQL batches globally across projectors; adding pods must not silently multiply an intended global connection limit.
- Back off on observed write failure/stall and probe cautiously after actual recovery. Do not give the controller advance knowledge from the scripted fault schedule.
- Keep polls/heartbeats and offset ownership safe while applying backpressure.
- Preserve required SQL commit/replication semantics and Kafka acknowledgement settings under every policy.

The first implementation belongs in Go projector code plus SQL accounting, not a PostgreSQL engine fork. A database-core change is justified only if profiling identifies an engine limitation central to the eventual hypothesis.

For durable progress accounting, consider per-partition counters updated in the same SQL transaction as newly inserted rows. This handles crashes between SQL commit and application metric emission, and avoids one global hot counter. The accounting overhead must be identical across baseline/proposed runs and measured. Any offset watermark used for correctness must be contiguous and safely owned; a metrics high-watermark must never become permission to skip unfinished inputs.

## Hypothesis, not a claimed result

When the replicated database is the bottleneck, increasing consumers solely because lag rises may increase contention, retries, or rebalance overhead without improving durable progress.

A database-feedback controller might improve recovery by choosing less concurrency until the database can make useful progress. It may also add overhead, misclassify replay/idle periods, or recover more slowly than a well-tuned generic controller. Those are valid failure outcomes to test, not hide.

## Evaluation

Baselines:

1. A fixed concurrency configuration selected from a disclosed tuning sweep.
2. KEDA lag-based scaling with a fixed per-projector connection budget; disclose how the global total changes with replica count.
3. A documented latency/error-based AIMD or gradient controller adapted to the same SQL write interface. This is an adaptation, not a claim that Vector/Envoy natively provides this exact PostgreSQL connector.
4. The proposed database-progress policy.

Also compare policies at the same fixed replica count/concurrency ceiling to isolate controller effects from pod placement/rebalances. Freeze screening-worker scaling in the focused sink experiment; evaluate integration with KEDA separately.

Workloads: a steady near-capacity stream, step/bursty traffic, and controlled replay/duplicate pressure. Use measured sink capacity to select rates below, near, and above saturation. A research finding need not occur at exactly 100k/sec.

Faults: first a targeted PostgreSQL primary/process failure; separately, a whole data server failure. That affects Kafka and SQL together, so it cannot by itself isolate a database-controller mechanism.

Hold constant: VM type, resource limits, versions, payloads/seeds, rules, topic partitions, SQL tables/indexes, storage layout, batching, durability, monitoring, and retention. Keep fsync and required synchronous durability enabled equally; changing them is a different consistency experiment.

Report:

- Unique durable SQL rows/sec and end-to-end p95/p99 latency, with raw HTTP and Kafka rates separately.
- Unique transactions committed within a predeclared latency target per second; unfinished transactions count as misses rather than disappearing from latency statistics.
- Maximum backlog age, backlog-over-time, time to resume successful writes, and time to catch up after a fault.
- Connection/concurrency limits, worker counts/rebalances, retries/replays, database waits/WAL, CPU, disk, and observer overhead.
- Final ID/hash/outcome reconciliation and any conflicts, missing rows, or inconclusive evidence.

Repeat entire runs, randomize or counterbalance policy order, and separate tuning workloads from evaluation workloads. Reset state consistently and restore healthy replication between faults. Report run-level variation/uncertainty, not millions of individual requests as independent experimental replications.

Use ablations: progress signal removed, replay classification removed, and recovery gating removed, with remaining settings held constant. If the proposed policy cannot beat a sensible baseline reproducibly, reconsider the mechanism or frame the work as a carefully scoped empirical study only if its findings are informative.

## Server and budget limits

The proposal adds no server or datastore. It would reuse the data and app servers, load generators, monitoring server, SQL projector, and existing telemetry. The current budget does not cover research sessions, so any rental would need separate approval.

A fully rehearsed pilot with selected conditions may fit one short rental. The final matrix must be timed after local rehearsal, including warm-up, repeated trials, replica catch-up, audits, export, and teardown. Do not promise a complete publication-quality evaluation within that session.

Fixed VMs do not become cheaper because fewer pods run. Measure CPU/resource efficiency; claim billing savings only if an experiment actually reduces billed resources or runtime.

The project remains worthwhile if its absolute throughput is below 100k/sec. Paper claims must be limited to the tested cluster, workloads, durability settings, and failure cases.

## Go/no-go sequence

1. Complete a correct instrumented base pipeline.
2. Reproduce whether lag-only scaling really harms SQL latency/recovery in a controlled experiment.
3. Sweep/tune fixed limits and compare an ordinary latency-based controller.
4. Add the progress signal only if the baseline experiment identifies a problem it could address.
5. Repeat comparisons, inspect the mechanism, and check the closest papers again.
6. Choose a venue and paper claim with an academic mentor based on evidence.

Do not rewrite the main project around an unverified novelty claim.

## Publication fit

ACM/SPEC ICPE is a relevant venue family to examine. Its 2027 Research Track explicitly supports Empirical / Experience / Reproduction / Case Study papers. Its separate Emerging Research track supports preliminary work-in-progress papers of up to six pages, published in companion proceedings. These are different paper types, not interchangeable acceptance guarantees.

The eventual venue choice depends on the contribution and results. Submission rules, deadlines, anonymization, registration/publication expenses, and presentation requirements must be checked when choosing a target; the project budget covers neither research sessions nor conference participation. The existing public project may require an anonymized artifact snapshot for a double-anonymous submission, not deletion of the public repository.

## Sources consulted

- [Kalavri et al., DS2, OSDI 2018](https://www.usenix.org/conference/osdi18/presentation/kalavri).
- Siachamis et al., Evaluating Stream Processing Autoscalers, DEBS 2024: [DOI](https://doi.org/10.1145/3629104.3666036), [author paper](https://gsiachamis.dev/docs/gsiachamis_autoscalers_debs_2024.pdf).
- [Landau et al., Latency and cost-aware consumer group autoscaling in message broker systems, JPDC 2025](https://doi.org/10.1016/j.jpdc.2025.105071).
- [Geldenhuys et al., Phoebe: QoS-Aware Distributed Stream Processing through Anticipating Dynamic Workloads, 2022](https://arxiv.org/abs/2206.09679).
- [Vector adaptive request concurrency](https://vector.dev/blog/adaptive-request-concurrency/).
- [Envoy adaptive concurrency](https://www.envoyproxy.io/docs/envoy/latest/configuration/http/http_filters/adaptive_concurrency_filter).
- [PostgreSQL WAL/durability semantics](https://www.postgresql.org/docs/current/runtime-config-wal.html).
- [ICPE research/EERCS track](https://icpe2027.spec.org/tracks-and-submissions/research-paper-track/).
- [ICPE emerging research/WIP track](https://icpe2027.spec.org/tracks-and-submissions/emerging-research-track/).
