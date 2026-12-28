# Results

## GSM8K on a small local model, with a worker crash

27 December 2026. All 1,319 GSM8K test questions, run on `qwen2.5:1.5b`. One of the four workers was killed with `kill -9` after 301 results.

| | |
|---|---|
| Questions with exactly one recorded result | 1,319 of 1,319 |
| Tasks held by the killed worker | 2, both finished by another worker on their second attempt |
| Failed tasks | 0 |
| Accuracy | 910 of 1,319 = 69.0% (95% confidence interval 66.4% to 71.4%) |
| Time | 33 minutes, about 40 questions a minute |
| Model time per question | median 9.2 s, 95th percentile 15.3 s |

**Setup:** MacBook Air M3 with 24 GB of memory, Ollama 0.40.26 answering 4 questions at once, 4 workers with 2 slots each, temperature 0, at most 512 output tokens.

### How to read this

- **It is not a scaling result.** The workers shared one laptop and one model server, and other work was running on the laptop at the same time. Model time includes waiting for a free place on the server.
- **The accuracy is slightly low.** Half the outputs left out the `####` marker the prompt asks for, so the scorer used the last number instead. That marked at least 17 correct answers wrong, such as "Clyde will pay $12.00 for 5 apples and 5 oranges", which is up to 1.3 points. Outputs marked correct were only spot-checked.
- **It is specific to this prompt and scorer.** Don't compare it with published scores that used a different prompt.

### Reproduce it

Follow "Evaluate a real model" in the [README](../README.md), start four workers with `--slots 2`, leave out `--limit`, and kill one worker partway through.

## 100 crash test runs in a row

27 December 2026. `e2e/crash_tests.py --runs 100 --seed 2000 --clusters 4`, on the same MacBook Air. Each run causes seven kinds of failure in a cluster of two coordinators, four workers and Postgres, all separate processes. [design.md](design.md#crash-testing) describes each one.

| | |
|---|---|
| Runs passed in a row | 100 of 100 |
| Failure scenarios | 700 |
| Tasks checked | 150,000 |
| Tasks lost, or with more than one result | 0 |

After every scenario, a checker compared each task and its result with what was submitted.

### How to read this

- **An earlier attempt stopped at run 13.** The test had frozen a worker that was idle at that moment, so there was nothing to check. The test was fixed and the count restarted from zero.
- **The tests found two bugs, both fixed before this run.** Workers threw away finished results if Postgres died while saving them, and the API returned 500 instead of 503 just after a database crash.
- **It used a fake model and 3 second leases** instead of the default 30, so that recovery is quick enough to repeat.
- **Everything ran on one machine.** Network splits between machines and losing the database's disk were not tested.

## Throughput, and one bottleneck fixed

27 December 2026. **Saving each result with one database round trip instead of three raised throughput 1.58x at 16 workers,** from 2,695 to 4,261 tasks a second.

This measures EvalGrid's own overhead. The model is simulated: it waits 100 ms and returns.

![Tasks per second by number of workers, before and after](../benchmarks/one-round-trip.svg)

| Workers | Before, tasks/s (range) | After, tasks/s (range) | Gain | Limit with no overhead |
|---|---|---|---|---|
| 1 | 463 (452-467) | 486 (483-489) | 1.05x | 640 |
| 2 | 848 (830-866) | 941 (894-1,116) | 1.11x | 1,280 |
| 4 | 1,444 (1,366-1,465) | 1,820 (1,771-1,827) | 1.26x | 2,560 |
| 8 | 2,205 (2,068-2,223) | 3,018 (2,926-3,087) | 1.37x | 5,120 |
| 16 | 2,695 (2,638-2,857) | 4,261 (4,121-4,586) | 1.58x | 10,240 |

Medians of 5 runs. The two builds took turns, and each measured the worker counts in random order.

### How the bottleneck was found

1. **It was waiting, not computing.** At 16 workers, the coordinator, Postgres and the workers together used about 2.6 of 8 cores. Recording a result took 139 ms on average, and 128 ms of that was spent waiting for one of the 10 database connections.
2. **It was not the disk.** Turning off synchronous commit, only as an experiment, gained 3%.
3. **It was round trips.** Sampling `pg_stat_activity` showed most busy connections idle inside a transaction, waiting for the coordinator's next message. Each result took three: update the task, insert the result, commit.

The fix does the update and the insert in one statement, which is still atomic. In two short trials of each option, it also beat raising the pool from 10 to 30 connections on the old code: about 4,500 tasks a second against 3,900.

### How to read this

- **It is not a real model's throughput.** Real models are far slower, so the model would be the limit long before the coordinator.
- **Everything shared one laptop,** a MacBook Air M3 on battery, with one coordinator and 64 tasks at once per worker. Postgres ran in Docker Desktop, whose networking may make round trips slower than they would be on Linux, and that could exaggerate the gain.
- **Scaling is not linear.** 16 workers did 8.8 times the work of one, up from 5.8 times. Waiting for a connection is still the largest delay. A larger pool helps further, at about 5,900 tasks a second with 30 connections in the same short trials, but the default is unchanged.

The raw measurements are in [one-round-trip.json](../benchmarks/one-round-trip.json).

### Reproduce it

Build the coordinator at commits `d624261` (before) and `9c23484` (after), keep both jars, then:

```bash
uv run --project worker python e2e/benchmark.py --jar before=before.jar --jar after=after.jar --out benchmarks/one-round-trip.json
python3 benchmarks/chart.py benchmarks/one-round-trip.json
```
