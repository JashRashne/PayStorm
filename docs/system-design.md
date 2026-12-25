# PayStorm system design

Status: the API, screening worker, and database writer run locally ([first slice](first-payment.md)). Metrics, a dashboard, and the load generator run locally too, with a first [laptop baseline](tuning-log.md). Everything else here is planned. Numbers marked "estimate" need checking in phase 2.

## Architecture

```mermaid
flowchart LR
    G["Two load generators"] --> A["Go API copies (app servers)"]
    A --> I["Kafka: transactions"]
    I --> W["Screening workers (app servers)"]
    W --> D["Kafka: decisions"]
    D --> J["Database writer (fixed count)"]
    J --> Q["PostgreSQL: primary and two standbys"]
    Q --> R["Lookup and reports"]
    I -. "lookup of unsaved payments" .-> R
    W -. "bad messages" .-> X["Kafka: quarantine"]
    P["Prometheus"] -. "requests per second" .-> E["KEDA"]
    I -. "screening backlog" .-> E
    E -. "adds copies" .-> A
    E -. "adds copies" .-> W
    N["Node autoscaler"] -. "adds app servers, max 3" .-> A
    P --> F["Grafana live screen"]
```

## Servers

| Group | At the start | At 100k | Size | Runs |
|---|---|---|---|---|
| Data | 3 | 3 | 4 vCPU / 8 GB, plus two 100 GB volumes each | Kafka broker and controller, one PostgreSQL instance |
| App | 1 | Up to 3 | 4 vCPU / 8 GB | API and screening copies |
| Load generators | 2 | 2 | 4 vCPU / 8 GB | Go load generator, about 50k per second each; one of them runs the checker after traffic stops |
| Monitoring | 1 | 1 | Small | Prometheus, Grafana, Loki |
| **Total** | **7** | **Up to 9** | | |

- The account allows 10 servers, so the peak leaves room for one more.
- PayStorm itself uses the data and app servers: at most 24 vCPU and 48 GB. The load generators and monitoring server only test and watch it, so report them separately.
- Data, app, and monitoring servers are separate DOKS node pools. Labels and taints keep each kind of work on its own servers. The load generators are separate Droplets in the same private network.
- The three data servers stay on throughout. With only one copy of the data, killing its server could lose everything. The video should say that app servers scale beside a fixed data layer.
- The database writer runs on the app or data servers, whichever phase 2 shows is less contended.
- Kubernetes and system services reserve part of each server. DigitalOcean lists about 6 GB usable by applications on an 8 GB node, so Kafka and PostgreSQL need explicit memory limits.
- On 2026-12-25 this account could select the 4 vCPU CPU-Optimized size in Bangalore (BLR1), for Droplets and for Kubernetes nodes, at $0.125 an hour. DigitalOcean refused access to the 8 vCPU size, so two 4 vCPU load generators do the work planned for one of 8 vCPU, at the same hourly price. DigitalOcean lists a limit of about 100 GB per volume for this account tier (Tier 2), which is why each data server has two. Use BLR1 for everything, and check availability again before renting, because it can change.

DigitalOcean manages the Kubernetes control plane, so its internal elections are not visible or part of the demo.

## Transaction contract

Each HTTP request carries one transaction of about 256 bytes, over reused HTTP/1.1 connections in the private network. Fields are run_id, transaction_id, account_id, merchant_id, currency, amount_minor (whole number), event time, and rule version. Record the transport and security settings with every result.

- transaction_id is a UUID chosen by the client, so a retry can reuse it. Use UUIDv7, which starts with the time and keeps the database index fast.
- Messages are JSON for now, which is easy to read while learning. Phase 2 measures whether a smaller format is worth it.
- Validate size and format before publishing, and return clear validation or overload errors.
- Return 202 only after Kafka has the transaction on at least two servers. It means accepted, not saved.
- Limit pending work, timeouts, and retries so overload cannot use up memory.
- A timeout can be ambiguous: Kafka may have the transaction even though the reply was lost. Retry with the same transaction ID.
- Reusing an ID with different content is an error that the checker reports. It is never a silent overwrite.
- Count attempts, retries, 202 replies, and unique accepted transactions separately. Retries must not inflate the 100k figure.

The 202 reply includes a receipt with the transaction's Kafka partition and offset. Lookup uses it to tell an unsaved payment from an unknown one:

| Situation | Lookup shows |
|---|---|
| Saved in PostgreSQL | The decision and details |
| Not saved, and the receipt points to a matching transaction in Kafka | "accepted, processing" |
| In quarantine | "accepted, needs attention" |
| Not saved and no valid receipt | "not found or not saved yet" |
| PostgreSQL or Kafka cannot be reached | An error, never "not found" |

The database writer copies the quarantine topic into a small PostgreSQL table, so that lookup can search it by ID.

## Kafka

- Start with 48 partitions each for transactions and decisions (estimate; test in phase 2), keyed by account_id. Generate enough evenly spread accounts to avoid a hot partition.
- Keep 3 copies, require 2 to confirm (`min.insync.replicas=2`, `acks=all`), and use safe leader election. Apply matching durability to the quarantine and internal topics.
- Use idempotent producers and batching. Each HTTP reply still waits for its own transaction to be stored.
- Strimzi runs the brokers on Kubernetes. Each broker's disk stays with its data server group.
- Keep retention well beyond the run, catch-up, and check. Stop accepting traffic before disks fill.

Kafka uses Raft (KRaft) to elect the controller that manages cluster metadata. Transactions themselves use partition leaders and in-sync copies. Explain these separately.

## Screening and saving

1. A screening worker reads a batch, applies the fixed rules, and publishes decisions.
2. It commits its input position only after those decisions are stored, and never past unfinished records.
3. The database writer reads decisions and bulk loads them into PostgreSQL.
4. It commits its position only after the PostgreSQL commit.

A crash can repeat work, so processing is at-least-once. Transaction IDs and content checks make repeats harmless, and they are never counted as new transactions.

Keeping the decisions topic and writer separate means slow saves never block screening. See [PostgreSQL design](postgresql.md).

Temporary failures get bounded retries, and then the program restarts and reads the same batch again. Messages that can never succeed go straight to quarantine, because retrying cannot fix them. Neither is dropped silently, and an outage never sends good payments to quarantine. The benchmark sends only valid transactions, so anything in quarantine fails the run.

## Autoscaling

KEDA adds copies; the DOKS node autoscaler adds an app server when copies no longer fit.

- **API copies** scale on requests per second, from Prometheus. Kafka backlog cannot show that the API itself is overloaded.
- **Screening copies** scale on the Kafka transactions backlog. Copies above the partition count do nothing.
- **Database writers** stay at a fixed, tested number. More writers could slow PostgreSQL.
- **App servers** go from 1 to 3. Set the maximum on both the node pool and the KEDA copy limits.
- Set CPU and memory requests so the copies fill servers as planned, and scale before servers are saturated.
- Allow about 2 to 5 minutes for a new server to be ready (estimate; measure in the first rehearsal). Hold each traffic step until it is.
- The load generators must keep discovering API copies and open new connections to them. Existing connections stay on the old servers, so new servers would otherwise sit idle.
- Before dropping from 100k, raise the minimum to 2 app servers for the server kill. Drain connections and work safely when scaling down.

The scaling must come from real load. Scripted copies at fixed times are not autoscaling.

## Server failure

Kill one data server at 20k per second. Two data servers remain, and they still hold every confirmed transaction.

- Choose the server running the active Kafka controller. Find it just before the kill; do not hardcode it.
- Start only when all Kafka copies are in sync, PostgreSQL has a safe standby, and at least 2 app servers are ready.
- Expect a short pause while Kafka leaders move, and while PostgreSQL promotes a standby if the primary was on that server. This is not zero downtime.
- Allow only one copy of Kafka and PostgreSQL per data server, so nothing piles onto the survivors.
- Keep DigitalOcean's automatic node replacement off. Its documentation does not say how a manually powered-off node behaves, so the rehearsal must show it.
- Power the server back on and wait for every copy to catch up. Never cause a second failure before that.

## Health checks

Every Go program answers `/healthz` (is it alive?) and `/readyz` (can it reach what it needs?). They run locally today; [How one payment travels](first-payment.md#health-checks) has the details.

- In Kubernetes, use `/healthz` for liveness and `/readyz` for readiness. Never use `/readyz` for liveness: one Kafka problem would restart every healthy copy at once.
- The API is ready without PostgreSQL, so a database failover does not stop payments from being accepted.
- A program is ready if any Kafka broker answers, so losing one data server does not take every copy out of service.

## Capacity check

All figures here are estimates.

| Item | Estimate |
|---|---|
| Whole run | About 125 million transactions: ramp with 2-minute steps, 60 million in the ten-minute hold, and ten minutes at 20k |
| Kafka data per data server | About 57 GB, since each holds a copy of everything |
| PostgreSQL per data server | About 35 GB of rows and index, plus a capped 15 GB or so of write-ahead log |
| Disk per data server | About 57 GB for Kafka and 50 GB for PostgreSQL. Each gets its own 100 GB volume, which leaves room; the 50 GB built-in disk does not |
| CPU at 100k | About 240 microseconds per transaction across all 24 vCPU |
| App capacity needed | Just over 8k requests/sec per app vCPU with 3 app servers, before system overhead |

If steps last longer than two minutes, recalculate the totals before the run.

## Monitoring, logs, and proof

- Every Go program answers `/metrics` on its internal port, 8081. Prometheus reads it every 2 seconds.
- A separate small program, [backlog](../cmd/backlog/main.go), reports how many messages the screener and writer still have to handle. A stopped worker could not report its own backlog.
- Grafana is the live screen, with an event feed. There is no custom frontend. The [dashboard](../monitoring/grafana/dashboards/paystorm.json) is a file in this repository; the event feed and server cards come in phase 3.
- Monitoring runs on its own small server, so it survives the kill and does not slow the load generators. The project owner views and records it from the laptop.
- Transaction IDs stay out of Prometheus and Loki labels.
- The checker compares IDs, content, and decisions across both load generators' records, Kafka, and PostgreSQL. Matching totals on a dashboard are not proof.

See [live benchmark](live-benchmark.md) and [logging](logging.md).

## References

- [Kafka KRaft](https://kafka.apache.org/44/operations/kraft/) and [topic durability](https://kafka.apache.org/44/configuration/topic-configs/)
- [Strimzi](https://github.com/strimzi/strimzi-kafka-operator/releases)
- [KEDA Kafka scaling](https://keda.sh/docs/latest/scalers/apache-kafka/)
- [DOKS autoscaling](https://docs.digitalocean.com/products/kubernetes/how-to/autoscale/), [limits](https://docs.digitalocean.com/products/kubernetes/details/limits), and [node remediation](https://docs.digitalocean.com/products/kubernetes/how-to/configure-automatic-node-remediation/)
- [Droplet sizes and prices](https://www.digitalocean.com/pricing/droplets) and [volume limits](https://docs.digitalocean.com/products/volumes/details/limits)
