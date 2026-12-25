# PayStorm

A distributed payment-screening system in Go. It accepts synthetic transactions, stores them safely in Kafka, screens them, and saves every one to PostgreSQL.

**Status: phase 1 is complete. On a laptop, every part was crashed during traffic, and every confirmed payment was saved once with the right decision. Phase 2 has started: load can be generated, watched, and measured, and there is a first [laptop baseline](docs/tuning-log.md). No result on rented servers, no scaling, and no recovery from a lost server has been verified.**

## Try it

With Docker running:

```bash
make up          # start everything
make demo        # follow one payment
make crash-test  # crash every part, then check every payment
STEPS="1000:30s" make load   # send 1,000 a second, then check every payment
```

Watch it live at [localhost:3000](http://localhost:3000).

[How one payment travels](docs/first-payment.md) explains what happens and why.

## What it aims to show

- 100,000 requests per second for ten minutes, on small servers.
- App servers added automatically as traffic climbs from 1k to 100k.
- A data server killed live at 20k per second, with the system recovering.
- Proof that every confirmed transaction was saved once, with the right decision.

## How it works

```text
load generators -> Go API -> Kafka transactions -> screening workers -> Kafka decisions
                                                                             |
                                                                             v
                                                              database writer -> PostgreSQL
```

A 202 reply means Kafka has stored the transaction on more than one server. Screening keeps up live. PostgreSQL may lag, but must catch up within a few seconds at normal load, and within 15 minutes of traffic stopping after the 100k run. Until a payment is saved, lookup shows "accepted, processing".

## Three phases

| Phase | Goal | Where | Cost (estimate) |
|---|---|---|---|
| 1. Make it correct | Crash any part and lose nothing | MacBook | $0 |
| 2. Make it fast | Know how many small servers 100k needs | MacBook, then a short rental | About $2.50 |
| 3. Make it scale and survive | The recorded 1k to 100k run, with a server kill | Managed Kubernetes | About $14 to $20 |

The expected total is about $23, with a hard stop at $35. Nothing that costs money is created without a yes each time.

## Servers in the final run

| Server | Count | Size |
|---|---|---|
| Data (Kafka and PostgreSQL) | 3 | 4 vCPU / 8 GB, plus two 100 GB volumes each |
| App (API and screening) | 1, growing to at most 3 | 4 vCPU / 8 GB |
| Load generators | 2 | 4 vCPU / 8 GB |
| Monitoring | 1 | Small |

PayStorm itself uses at most 24 vCPU. The load generators and monitoring server are reported separately. That makes 7 servers at the start and up to 9 at the peak.

## Technologies

Go, Kafka, PostgreSQL, Docker Compose, Kubernetes (DigitalOcean managed), KEDA, Strimzi, CloudNativePG, Prometheus, Grafana, Loki, Alloy, and GitHub Actions. The [plan](docs/project-plan.md) says what each is for and when it is introduced.

## Documents

- [Three-phase plan](docs/project-plan.md)
- [System design](docs/system-design.md)
- [How one payment travels](docs/first-payment.md) (what is built so far)
- [PostgreSQL saving, lookup, and recovery](docs/postgresql.md)
- [Final run and live screen](docs/live-benchmark.md)
- [Logging](docs/logging.md)
- [Tuning log](docs/tuning-log.md) (measurements)
- [Progress and evidence checklist](docs/demo-checklist.md)
- [Future research](docs/future_research.md) (parked)
