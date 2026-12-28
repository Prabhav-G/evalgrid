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
- Tasks run in the order they became ready, so a retry waits behind everything already queued. In a long queue, one retried task can hold up the end of its job.
- Ordering is approximate. Workers skip rows that others hold.

## Reporting and recovery

- A worker must send back the attempt number it was given. Completing, failing or extending a lease only works if that attempt still holds the task.
- Finishing a task and saving its result is one SQL statement, so both happen or neither does. It also needs one database round trip instead of three, which [raised throughput 1.58x](RESULTS.md#throughput-and-one-bottleneck-fixed).
- Completing twice returns `DUPLICATE`, so a worker can safely retry when a reply is lost. A report from an attempt that lost its lease returns `STALE` and is discarded.
- An expired lease uses up an attempt, just like a reported failure. Otherwise a task that crashes its worker would be retried forever.
- Until an expired lease is taken back, its worker can still finish or extend it. Nobody else has the task yet, so this is safe and avoids wasted work.
- Retries wait 2, 4, 8 seconds and so on, up to 64, each randomly shortened by up to half so that tasks that failed together don't all retry at once.
- Each coordinator checks for expired leases and finished jobs every second. Both checks are safe to run on several coordinators at once.
- Statements that wait on several task rows lock them in id order, so a heartbeat and a cancellation can't deadlock.

## Workers

- A worker leases only as many tasks as it has free slots, so a slow worker takes on less.
- It sends a heartbeat every 10 seconds against a 30 second lease, so two can be missed. The reply lists tasks it no longer owns, and it stops working on them.
- When the coordinator can't be reached, a worker keeps its finished results and repeats the report until it gets an answer. Every call is safe to repeat.
- If a result is refused for another reason, such as being too large, the worker reports a failure. Otherwise its heartbeats would keep the task alive forever.
- On SIGTERM it stops leasing and finishes its current tasks. After 20 seconds it gives back whatever is left, which uses up an attempt.
- Errors that can't be fixed by trying again, such as an unknown model or a missing prompt field, are reported as permanent.

A job spec names the model, the prompt template and the scorer. `{name}` in the prompt is filled from the dataset item:

```json
{"model": {"backend": "fake", "delay_ms": 100}, "prompt": "Q: {question}", "scorer": "exact"}
```

The `chat` backend works with any OpenAI-style server. The worker's environment sets the server address and key, never the job. Otherwise anyone who can submit a job could send requests, and the key, to an address of their choice.

The gRPC port has no authentication yet, so it only accepts connections from the same machine by default.

## Submitting jobs

- A job and all its tasks are created in one transaction, so a crash can't leave a job with only some of its tasks.
- The unique idempotency key makes repeats safe, even at the same moment: the second insert waits for the first, then returns that job. Using a key again for a different job is refused with a 409 rather than silently ignored.
- If Postgres can't be reached, requests get a 503. With the idempotency key, a client can simply send the job again.
- Results are paged by item index rather than by offset, and include unfinished items. Paging through a job that is still running never skips or repeats an item.
- Like the gRPC port, the HTTP port has no authentication yet and only accepts connections from the same machine by default.

## Metrics

- Each coordinator reports its own counts of leases, results, failures and expired leases, so the dashboard adds them up. They are counted after the database commits, so a crash in between can lose a count but never a task.
- Queue depth is read from the shared database every 5 seconds. Every coordinator reports the same number, so the dashboard takes the maximum. If the database can't be reached, it shows a gap rather than an old number.
- Workers have no metrics endpoint of their own. They report how long each task took along with its result.

## Crash testing

`e2e/crash_tests.py` runs Postgres, two coordinators and four workers as separate processes and causes each failure at a random moment. After each one, a checker compares every task and result with what was submitted.

| Failure | How it is caused | What must happen |
|---|---|---|
| Worker crash | `kill -9` | Its leases expire and other workers redo its tasks |
| Worker frozen past its lease | `SIGSTOP`, then `SIGCONT` once another worker has started its tasks | Its late results are rejected |
| Lost replies | A proxy drops 30% of replies after the result is saved | The repeated report is recognised as a duplicate |
| Coordinator crash | `kill -9` one of two | Workers carry on with the other |
| Database crash | Postgres is killed and restarted, once mid-job and once while idle | Work resumes, saved results are kept, workers hold on to unsaved ones, and new jobs are accepted or told to try again |
| Bad input | Some items always fail, some are malformed | They end as `DEAD` and the rest of the job finishes |
| Duplicate submission | 12 identical requests at once, to both coordinators | One job, and no task leased twice |

Each scenario also checks that its failure really happened, so a mistimed crash can't pass by accident. The seed repeats the same choices, but not the exact timing.
