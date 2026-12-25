# Tuning log

Every speed measurement, and every change made because of one, with before and after numbers. Newest at the bottom.

All results so far are from one 8 GB M1 MacBook. The load generator, Kafka, PostgreSQL, and every program share its 8 CPUs, with one copy of the data and no standby. They show which part is slowest and whether a change helped. They do not show what the rented servers can do.

## How to measure

```bash
make up
STEPS="10000:30s" make load   # one steady rate
STEPS="1000:10s,2000:10s,4000:10s" make load   # a stepped ramp
```

Watch it at [localhost:3000](http://localhost:3000). When it ends, the checker looks at every payment, and the numbers stay in `data/runs/<run>.json` (not in Git).

- **Change one thing at a time**, and compare the same steps before and after.
- **Use at least 30 seconds** for a number worth keeping. Shorter steps only find the rough limit.
- **A result counts only if the checker passes** and the API and generator agree on the count.
- **Close other programs.** They use the same CPUs.
- Keep a laptop run below about 500,000 payments. The checker holds them all in memory, up to its 1 GB limit.

What the columns mean:

| Column | Meaning |
|---|---|
| missed | Payments that could not be sent on time, because too many were still waiting. Not successful requests |
| confirmed/s | 202 replies that arrived during the step |
| p50, p99 | Time from the planned start to the 202, so waiting for a free connection counts |
| kept up | Nothing missed, and at least 99% of the target confirmed on time |

## Baseline, 2026-12-25

Before any tuning, on top of revision `b09d01e`. The checker passed all three runs, with 890,474 payments in total, and the API and generator counts were equal each time.

| Target/s | Seconds | Confirmed/s | Missed | p50 ms | p99 ms | Kept up |
|---|---|---|---|---|---|---|
| 1,000 | 10 | 1,000 | 0 | 5.5 | 9.9 | Yes |
| 2,000 | 10 | 2,000 | 0 | 5.4 | 10.5 | Yes |
| 4,000 | 10 | 3,998 | 0 | 5.3 | 11.9 | Yes |
| 8,000 | 10 | 7,999 | 0 | 5.7 | 170.0 | Yes |
| **10,000** | **30** | **9,989** | **233** | **6.1** | **109.6** | **No, by 0.08%** |
| 20,000 | 8 | 18,886 | 8,792 | 8.3 | 450.6 | No |
| 30,000 | 8 | 25,848 | 33,001 | 45.1 | 176.1 | No |

The 30-second run at 10,000 is the reference for later changes. At that rate:

| Program | CPU time per payment |
|---|---|
| API | 73 microseconds |
| Screener | 24 microseconds |
| Writer | 37 microseconds |
| Load generator | 72 microseconds |

What this says:

1. **Saving falls behind first.** At 20,000 and above, the writer saved about 17,000 to 19,000 per second while screening kept up, and its backlog reached 67,000. It cleared within seconds of traffic stopping. PostgreSQL used only about 60% of one CPU, so the single writer loop probably spends its time waiting, not computing. That is a guess to test first.
2. **The API costs the most CPU per payment**, three times the screener.
3. **API and screening use about 97 microseconds together**, or about 10,000 payments per second for each CPU. The plan needs 8,000 to 10,000 per rented vCPU. An M1 core is not a rented vCPU, so this is encouraging and nothing more.
4. **p99 jumps from about 12 to over 100 ms at 8,000 and above**, while p50 hardly moves. Something pauses now and then. The cause is not known yet.
5. **The generator uses as much CPU as the API.** On this evidence, 50,000 per second would need about 3.6 of the 4 vCPU on each of the two planned load generators, which is too tight. The aim is about 50 microseconds or less.
