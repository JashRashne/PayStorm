# How one payment travels

This is the first slice of phase 1. It runs on one laptop with one Kafka broker and one PostgreSQL, so it shows correctness, not speed or fault tolerance.

## Run it

You need Docker running. Go is only needed for the tests.

```bash
make up        # build and start everything
make demo      # send one payment and show it at every stop
make test      # fast tests, no Docker needed
make test-db   # storage tests against the running PostgreSQL
make logs      # follow the API, screener, and writer
make db        # open a SQL prompt
make down      # stop everything and keep the data
```

`make reset` also stops everything, but deletes the local data.

## The path

| Step | Program | What it does | Code |
|---|---|---|---|
| 1 | API | Checks the payment, writes it to Kafka, waits, then replies 202 | [httpapi.go](../internal/httpapi/httpapi.go) |
| 2 | Kafka `paystorm.transactions` | Keeps the accepted payment on disk, in order | [kafka.go](../internal/kafka/kafka.go) |
| 3 | Screener | Reads payments, applies the rules, writes decisions to Kafka | [screener](../cmd/screener/main.go), [rules](../internal/screening/screening.go) |
| 4 | Kafka `paystorm.decisions` | Keeps decisions until the writer is ready | |
| 5 | Writer | Bulk loads decisions into PostgreSQL | [writer](../cmd/writer/main.go), [postgres.go](../internal/storage/postgres.go) |

`setup` runs first each time. It creates the topics and tables if they are missing, then exits.

## Ideas worth understanding

**1. 202 means Kafka has it.** The API replies only from the callback that Kafka triggers once the write is confirmed. If it replied first, a crash in between would lose a payment that the client believes is safe. If Kafka is too slow, the reply is 504 "unknown", because the payment may still be stored. The client retries with the same ID.

**2. Store first, then commit.** Kafka remembers how far each worker has read. The screener and writer move that position only after their result is stored. A crash in between repeats work but never skips it. This is called at-least-once processing, and one short loop does it for both: [pipeline.go](../internal/pipeline/pipeline.go).

**3. Repeats must be harmless.** At-least-once means duplicates will happen. The primary key (run_id, transaction_id) lets PostgreSQL skip a payment it already has. The payload hash then tells a harmless repeat from an ID reused for a different payment, which goes to the `conflicts` table.

**4. Rules must be repeatable.** A payment screened twice must get the same answer. So the rules use no clock and no randomness, and each payment names its rule version.

**5. Kafka between every step.** The screener never waits for PostgreSQL. If the database stops, decisions queue in Kafka and the API keeps accepting.

**6. The key picks the partition.** Payments are keyed by account, so one account's payments stay in order while different accounts are handled in parallel.

One limit to know about: a Kafka confirmation means the broker has the record in the operating system's memory, not always on the disk itself. A crashed Kafka process loses nothing, but a power cut on a single machine could. That is why phase 3 uses three copies and requires two to confirm.

## What was checked

On 2026-12-24, on an 8 GB M1 MacBook, with a few hundred payments sent one at a time by a temporary script. The checker and the repeatable crash test come later in phase 1.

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

The first screener kill had not recovered after 30 seconds. Kafka waits for a silent worker before giving its partitions to another, 45 seconds by default. The timeout is now 10 seconds, and the screener, writer, and API results above were measured with it.

Memory in use while idle was about 375 MB across all containers, most of it Kafka.

## Not built yet

- Quarantine. For now, a message that cannot be read stops the worker instead of being skipped.
- Lookup, reports, backup and restore, the checker, the repeatable crash test, and GitHub Actions.
