# How one payment travels

This covers what runs on one laptop, with one Kafka broker and one PostgreSQL. It shows correctness, not fault tolerance. Speed is in the [tuning log](tuning-log.md).

## Run it

You need Docker running. Go is only needed for the tests.

```bash
make up        # build and start everything
make demo      # send one payment and show it at every stop
make quarantine # list messages that could not be processed
make backup     # save PostgreSQL to data/backups
make recovery-test # prove that restore and rebuild work
make crash-test # crash every part during traffic, then check every payment
STEPS="500:30s,1000:30s" make load # send at fixed rates, then check every payment
make test       # fast tests, no Docker needed
make test-db   # storage tests against the running PostgreSQL
make ps        # list the containers and their health
make logs      # follow the API, screener, and writer
make db        # open a SQL prompt
make down      # stop everything and keep the data
```

`make reset` also stops everything, but deletes the local data.

While it runs, the dashboard is at [localhost:3000](http://localhost:3000) and Prometheus is at [localhost:9090](http://localhost:9090).

## The path

| Step | Program | What it does | Code |
|---|---|---|---|
| 1 | API | Checks the payment, writes it to Kafka, waits, then replies 202 | [httpapi.go](../internal/httpapi/httpapi.go) |
| 2 | Kafka `paystorm.transactions` | Keeps the accepted payment on disk, in order | [kafka.go](../internal/kafka/kafka.go) |
| 3 | Screener | Reads payments, applies the rules, writes decisions to Kafka | [screener](../cmd/screener/main.go), [rules](../internal/screening/screening.go) |
| 4 | Kafka `paystorm.decisions` | Keeps decisions until the writer is ready | |
| 5 | Writer | Bulk loads decisions into PostgreSQL, and copies quarantined messages there so they can be looked up | [writer](../cmd/writer/main.go), [postgres.go](../internal/storage/postgres.go) |
| 6 | API lookup | Answers "what happened to my payment?" | [lookup.go](../internal/httpapi/lookup.go) |

`setup` runs first each time. It creates the topics and tables if they are missing, then exits.

## Look up a payment

Use the ID, the run, and the receipt from the 202 reply:

```bash
curl "localhost:8080/transactions/<transaction_id>?run_id=<run_id>&partition=<partition>&offset=<offset>"
```

| Answer | Meaning | How the API knows |
|---|---|---|
| `saved` | Finished, with the decision | The row is in PostgreSQL |
| `needs_attention` | Accepted, but quarantined | The ID is in the `quarantine` table |
| `processing` | Accepted, not saved yet | The receipt points to this payment in Kafka |
| `not_found` (404) | Unknown, or not saved yet and no matching receipt | None of the above |
| `lookup_unavailable` (503) | The API could not check | PostgreSQL or Kafka did not answer |

## Reports

```bash
curl "localhost:8080/reports/decisions?run_id=demo"
curl "localhost:8080/reports/merchants?run_id=demo&from=2026-12-24T00:00:00Z&to=2026-12-25T00:00:00Z&limit=10"
```

The first counts payments by decision. The second totals them by merchant within a time window, busiest first. Both keep currencies apart, because adding rupees to dollars means nothing. Each report covers one run, at most 31 days and 100 merchants, and stops after 5 seconds, so a report can never read without limit ([reports.go](../internal/storage/reports.go)).

## Health checks

Each program answers two questions, because they need different reactions ([health.go](../internal/health/health.go)):

| Address | Question | If the answer is no |
|---|---|---|
| `/healthz` | Is it alive? | Restarting it may help |
| `/readyz` | Can it do its job right now? | Something it needs is down, so wait |

| Program | Port | Ready when it can reach |
|---|---|---|
| API | 8080, and 8081 inside its container | Kafka |
| Screener | 8081, inside its container | Kafka |
| Writer | 8081, inside its container | Kafka and PostgreSQL |
| Backlog | 8081, inside its container | Kafka |

Port 8081 also answers `/metrics`, for Prometheus.

The API stays ready without PostgreSQL, because it must keep accepting payments. Lookup and reports reply 503 until the database is back.

`make ps` shows the `/readyz` result. Docker Compose only displays it. In phase 3, Kubernetes can use `/healthz` to restart a program and `/readyz` to decide where to send traffic.

One limit: "ready" means that the program can reach what it needs, not that it is keeping up. A slow worker shows as a growing backlog on the dashboard.

## Ideas worth understanding

**1. 202 means Kafka has it.** The API replies only from the callback that Kafka triggers once the write is confirmed. If it replied first, a crash in between would lose a payment that the client believes is safe. If Kafka is too slow, the reply is 504 "unknown", because the payment may still be stored. The client retries with the same ID.

**2. Store first, then commit.** Kafka remembers how far each worker has read. The screener and writer move that position only after their result is stored. A crash in between repeats work but never skips it. This is called at-least-once processing, and one short loop does it for both: [pipeline.go](../internal/pipeline/pipeline.go).

**3. Repeats must be harmless.** At-least-once means duplicates will happen. The primary key (run_id, transaction_id) lets PostgreSQL skip a payment it already has. The payload hash then tells a harmless repeat from an ID reused for a different payment, which goes to the `conflicts` table.

**4. Rules must be repeatable.** A payment screened twice must get the same answer. So the rules use no clock and no randomness, and each payment names its rule version.

**5. Kafka between every step.** The screener never waits for PostgreSQL. If the database stops, decisions queue in Kafka and the API keeps accepting.

**6. The key picks the partition.** Payments are keyed by account, so one account's payments stay in order while different accounts are handled in parallel.

**7. Tell a bad message from a bad moment.** The two need opposite treatment:

| Problem | Example | What happens |
|---|---|---|
| Temporary | PostgreSQL is restarting | Try up to 5 times, waiting 0.25, 0.5, 1, then 2 seconds. If it still fails, the program restarts and reads the same batch again |
| Permanent | Unreadable JSON, or a row PostgreSQL refuses | Move the message to the `paystorm.quarantine` topic and carry on |

Retrying a permanent problem would block every payment behind it. Quarantining a temporary one would push good payments aside during an outage. The quarantine message keeps the original bytes, where it came from, and the reason ([quarantine.go](../internal/kafka/quarantine.go)). It is stored before the position moves, so a bad message is never lost either.

**8. One bad row must not sink its batch.** PostgreSQL saves a batch completely or not at all, so one refused row fails all of them. The writer then splits the batch in half and tries each half, until the bad row is alone. That takes about 25 tries for one bad row among 5,000 (`saveGood` in [writer.go](../internal/writer/writer.go)).

**9. A receipt is an address, not a promise.** Kafka cannot search by ID, but it can jump straight to a partition and offset. The receipt makes "accepted, processing" possible without scanning millions of messages. The API still checks that the message there is the same payment, because anyone could send any numbers.

**10. "I don't know" is not "no".** If PostgreSQL is down, lookup says it could not check. Answering "not found" could make a client send the payment again under a new ID.

**11. A restored backup is old, and Kafka fills the gap.** A backup knows nothing about payments saved after it was made. The writer's Kafka position does not go back in time with the database, so restoring alone would silently lose them. The [rebuild tool](../cmd/rebuild/main.go) reads every decision from Kafka again, skips what is there, and adds what is missing. It can also fill an empty database. This works only for as long as Kafka keeps the messages, which is 7 days here, so both are needed.

**12. Matching totals prove nothing.** If one payment is lost and another is saved twice, the totals still match. So the checker compares every ID, its content, and its decision in four places: the sender's own record, both Kafka topics, and PostgreSQL. It works each decision out again instead of trusting the saved one. If it cannot look properly, or if no payment was confirmed at all, it says INCONCLUSIVE, which is never a pass ([checker.go](../internal/checker/checker.go)).

**13. A load test must not wait politely.** If the generator waited for each reply, it would slow down together with the system and hide the problem. So every payment has a planned start time, and its latency counts from then. If it cannot start on time, it counts as missed ([loadgen.go](../internal/loadgen/loadgen.go)).

One limit to know about: a Kafka confirmation means the broker has the record in the operating system's memory, not always on the disk itself. A crashed Kafka process loses nothing, but a power cut on a single machine could. That is why phase 3 uses three copies and requires two to confirm.

## The crash test

`make crash-test` plans 9,000 payments at 150 per second and crashes every part while they flow: the screener, writer, API, PostgreSQL, and Kafka are each killed without warning. It then asks the checker for a verdict. It takes about 75 seconds ([script](../scripts/crash-test.sh)).

Random kills can miss the riskiest moment, which is after a batch is stored but before the position is committed. So the test also makes the screener and the writer crash exactly there.

Latest result on 2026-12-25, on an 8 GB M1 MacBook, with the new load generator on top of revision `b09d01e`:

| Place | Unique payments | Messages or rows |
|---|---|---|
| Sent and confirmed with 202 | 8,244 | 19,006 attempts |
| Kafka transactions | 8,244 | 8,657 |
| Kafka decisions | 8,244 | 8,907 |
| PostgreSQL | 8,244 | 8,244 |

**PASS**, with nothing in quarantine. The other 756 of the 9,000 were never sent, because too many payments were already waiting while parts were down. The generator reports them as missed. The extra messages show the design working. The generator repeats every 20th payment on purpose, and crashes made the screener decide 250 again. PostgreSQL still has each payment once.

The checker was tested too. In a throwaway copy of the database, one row was deleted, one amount changed, and one decision changed. It reported all three as FAIL. With the writer stopped, it answered INCONCLUSIVE. It gave the same answer for a run where nothing was confirmed.

This covers one crash at a time on one laptop, where each program restarts with its disk intact. Losing a whole server is a phase 3 test.

## What was checked along the way

On 2026-12-24, on an 8 GB M1 MacBook, with a few hundred payments sent one at a time by temporary scripts, before the crash test above existed. The three health check rows were added later the same day, without traffic.

| Check | Result |
|---|---|
| One payment, end to end | Saved as REVIEW, 353 ms after the API received it (first payment after startup) |
| Screener killed during traffic | All 150 confirmed payments saved, about 8 s after it restarted |
| Writer killed during traffic | All 150 saved, about 8 s after it restarted |
| PostgreSQL killed during traffic | The API kept confirming, and all 150 were saved after it restarted |
| API killed during traffic | 26 of 400 requests failed; retrying them with the same IDs saved all 400 once |
| Kafka frozen | The API replied 504, never 202; a retry with the same ID left one row |
| Writer made to read every decision again | 455 rows before and after |
| Same ID with a different amount | The first amount stayed, and one conflict was recorded |
| Unreadable message sent straight to Kafka during traffic | Quarantined by the screener; all 200 payments around it were saved |
| Decision that PostgreSQL refuses, sent during traffic | Quarantined by the writer; the same 200 payments were saved |
| PostgreSQL killed and restarted at once | Retries covered it without a writer restart; all 200 saved |
| PostgreSQL down for about 9 seconds | The writer restarted 6 times, then saved all 200; nothing went to quarantine |
| Lookup with the writer stopped | "accepted, processing" with the right receipt; "not found" without one, or with another payment's receipt |
| Lookup after the writer returned | "saved", with the decision |
| Lookup of a quarantined payment | "accepted, needs attention", with the reason |
| PostgreSQL down and the API restarted | Payments were still accepted; lookup replied 503 |
| Kafka frozen, health checks asked | All three programs were alive but not ready, then ready again after Kafka returned; none restarted |
| PostgreSQL stopped, health checks asked | Only the writer was not ready; the API and screener stayed ready |
| API given a silent broker as well as the working one | Ready: all brokers are asked at once, so a dead one does not hide the others |
| Backup restored into a separate database | Identical to the live one: 1,759 payments, 1 conflict, 2 quarantined |
| One more payment, then backup plus Kafka replay | Identical again, with 1,760 payments |
| Empty database rebuilt from Kafka alone | Identical, with 1,760 payments |

The first screener kill had not recovered after 30 seconds. Kafka waits for a silent worker before giving its partitions to another, 45 seconds by default. The timeout is now 10 seconds, and the screener, writer, and API results above were measured with it.

Memory in use while idle was about 375 MB across all containers, most of it Kafka. With Prometheus and Grafana added, it was about 1.2 GB after the load runs, a third of it Grafana.

## Not built yet

- Sending a fixed message from quarantine back through the system. For now, `make quarantine` only lists them.
- Any speed improvement. Phase 2 has a [baseline](tuning-log.md) and tuning comes next.
