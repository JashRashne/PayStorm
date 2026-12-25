# Final run and live screen

Status: planned. No results yet. The [load generator](../cmd/loadgen/main.go) and a first dashboard run on the laptop. Times and sizes marked "estimate" are to be measured in rehearsal.

The final run is one continuous screen recording for the YouTube video. It shows traffic rising, servers joining, 100k held for ten minutes, a server being killed, and the final check.

## Starting point

7 servers: 3 data, 1 app, 2 load generators, and 1 monitoring. Up to 2 more app servers join, for 9 at the peak. See [system design](system-design.md) for sizes.

Before starting:

- All servers, Kafka copies, and PostgreSQL standbys are healthy.
- Both rehearsals passed, or their problems are fixed and noted.
- Disks have room for the whole run, monitoring is fresh, and clocks are in sync.
- The project owner has approved the cost, and the automatic shutdown is armed with time for the check and export.

## Run sheet

1. Start at 1k requests per second with one app server.
2. Step through 5k, 10k, 20k, 30k, 40k, 50k, 60k, 70k, 80k, 90k, and 100k.
3. Hold each step for about 2 minutes (estimate). If a new server is joining, hold until it is ready and taking traffic.
4. Hold 100k for ten minutes. Screening must keep up; PostgreSQL may lag.
5. Set the minimum to 2 app servers, then drop to 20k.
6. Check the kill conditions, then power off the data server running the active Kafka controller.
7. Keep 20k going while Kafka elects new leaders and PostgreSQL fails over if needed. Record errors, retries, and recovery time.
8. Power the server back on and watch it catch up. Keep about ten minutes at 20k in total (estimate).
9. Stop traffic. PostgreSQL must catch up within 15 minutes.
10. Run the checker and show Pass, Fail, or Inconclusive.
11. Export the evidence, delete everything, and confirm nothing is left.

Use real readiness, not fake events at fixed times. If a step is unstable, stop climbing and report the highest stable rate.

## Load generators

Two servers of 4 vCPU / 8 GB run the same program and share every step equally, so each sends about 50k per second at the peak. DigitalOcean refused the single 8 vCPU server that was planned first.

- Use the Go load generator for every test, from small laptop runs to 100k, so results stay comparable. It sends at a fixed rate regardless of slow replies, retries with the same ID, and records every confirmed ID compactly.
- Built so far: fixed rates in steps, retries, missed starts, latency percentiles, a 49-byte record for each payment, and the comparison with the API. The 100k proof and finding new API copies are not done.
- Both must start together, and each keeps its own record of the same run. The checker combines the two (planned).
- They must keep finding new API copies and connecting to them, or new servers will sit idle.
- Check its counts and latency against the API's own metrics in Prometheus.
- Prove in phase 2 that the two exceed 100k together, about 50k each. Report starts it missed; they are not successful requests.

## Live screen

One Grafana dashboard at 1920x1080, with no scrolling. It runs on the monitoring server and is viewed and recorded from the laptop. The laptop never carries the load traffic.

| Area | Shows |
|---|---|
| Top | Run stage, elapsed time, servers running, target rate, and check status |
| Requests | Sent, confirmed, screened, and saved per second; errors, retries, and p99 times |
| Backlog | Screening and PostgreSQL backlog, with estimated catch-up time |
| Servers | One card per server: role, up or down, CPU, memory, and disk; Kafka controller and PostgreSQL primary marked |
| Scaling | API and screening copies wanted and ready, and app servers from 1 to 3 |
| Event feed | Such as "API load high, adding a copy", "app server 2 ready", "data server killed", and "new Kafka controller elected" |

- Every event must come from a real observation, with its time.
- Show missing data as unknown or stale, not as a failure or as healthy.
- Show "check pending" until the checker finishes. Never show "zero lost" because counters match.
- Refresh about every 1 to 2 seconds (estimate), if the monitoring server can handle it.
- Do not stream every transaction to the screen.

## Killing the server

Kill a data server only, once, at 20k per second. An app server is killed in the first rehearsal.

Conditions:

- All 3 data servers are healthy, and Kafka copies are in sync.
- PostgreSQL has a standby that is safe to promote.
- At least 2 app servers are ready.
- Monitoring is up to date, and automatic node replacement is off.

Record when the kill was requested, when it was confirmed, the last heartbeat, the Kafka controller and partition changes, any PostgreSQL promotion, failed and retried requests, the first new saves, and full recovery.

Kafka's controller election uses Raft. Kafka partition leaders and PostgreSQL failover are separate mechanisms, and the screen and video should say so.

Running 100k during a failure is not part of this plan and must not be claimed.

## What counts as a pass

| Claim | Evidence needed |
|---|---|
| 100k per second | Ten continuous minutes of 100k newly accepted unique transactions/sec, with retries excluded and a stable screening backlog |
| Autoscaling | App servers grow from 1 because of measured load, and new ones take traffic |
| Fault tolerance | Traffic recovers after the data server is killed |
| Zero loss | The full check in [PostgreSQL design](postgresql.md) passes, with an empty quarantine |
| Catch-up | PostgreSQL backlog reaches zero within 15 minutes of traffic stopping |

Report each claim separately, along with server sizes, latency, errors, recovery time, and cost. The loss claim covers this run and this failure only.

## Possible headline

> 100k requests per second on [N] small servers for about $[X] an hour, with a server killed live and zero confirmed transactions lost.

Fill it in only from measured results. The PayStorm servers are expected to cost about $0.75 an hour plus disks (estimate), with load and monitoring servers listed separately.
