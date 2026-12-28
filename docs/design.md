# Design

EvalGrid runs LLM evaluation jobs across many machines. A job is a dataset, a model, a prompt template and a scorer. It is split into one task per dataset item.

**Goal:** workers and coordinators can be killed at any moment, and every task still reaches exactly one final state, with exactly one result for each task that succeeds.

This describes the target design. The README says what is built so far.

```
React dashboard --REST--> Coordinator (Java, Spring Boot) x1-2 --SQL--> Postgres
                               ^  gRPC: lease / heartbeat / complete / fail
                               |
                     Python workers x1-16 --> model backend (fake | local | API)
```

## Decisions

| Decision | Choice | Why |
|---|---|---|
| Queue | Postgres table with `FOR UPDATE SKIP LOCKED` | Task state and results commit together, with no separate broker to run |
| Who starts work | Workers pull | A slow worker asks for less, which gives natural backpressure |
| Crash detection | Leases that expire | A dead worker and a cut-off worker look the same, so both time out |
| Delivery | At-least-once execution, one recorded result | A worker can die after doing the work but before reporting it, so exactly-once execution isn't possible |
| Late results | Fencing by attempt number | A worker that lost its lease can't overwrite a newer attempt |
| Coordinator state | None in memory | Two coordinators can run side by side without leader election |
| Clock | Postgres `now()` only | Avoids clock differences between machines |

The cost of keeping all state in Postgres is that Postgres is a single point of failure.

## Task states

```
PENDING --lease--> RUNNING --complete--> SUCCEEDED
   ^                  |
   |                  +--error or lease expired, attempts left--> PENDING (with backoff)
   |                  +--error or lease expired, none left------> DEAD
   +-- cancel: PENDING or RUNNING --> CANCELLED
```

A periodic job finalizer closes jobs with no `PENDING` or `RUNNING` tasks. Checking on each completion instead would miss the case where the last two tasks finish at the same time.

## Leasing

- `FOR UPDATE` stops two workers picking the same row. `SKIP LOCKED` only affects speed: without it, workers wait for each other but stay correct.
- Rows are picked in a CTE so that `LIMIT` runs exactly once.
- The concurrency test checks that every attempt is 1. A double lease raises the attempt to 2, so looking for a repeated (task, attempt) pair would miss it.
- Ordering is approximate. Workers skip rows that others hold.
