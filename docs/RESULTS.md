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
- **The accuracy is slightly low.** Half the outputs left out the `####` marker the prompt asks for, so the scorer used the last number instead. That marked about 18 correct answers wrong, such as "Clyde will pay $12.00 for 5 apples and 5 oranges", which is about 1.4 points. Outputs marked correct were only spot-checked.
- **It is specific to this prompt and scorer.** Don't compare it with published scores that used a different prompt.

### Reproduce it

Follow "Evaluate a real model" in the [README](../README.md), start four workers with `--slots 2`, leave out `--limit`, and kill one worker partway through.

## 100 crash test runs in a row

28 December 2026, at commit `32d2cb9`. `e2e/crash_tests.py --runs 100 --seed 9000 --clusters 4`, on the same MacBook Air. Each run goes through nine kinds of failure in a cluster of two coordinators, four workers and Postgres, all separate processes. [design.md](design.md#crash-testing) describes each one.

| | |
|---|---|
| Runs passed in a row | 100 of 100 |
| Failure scenarios | 900 |
| Tasks checked | 181,600 |
| Tasks lost, or with more than one result | 0 |

After every scenario, a checker compared each task and its result with what was submitted. Five tasks in each run are bad on purpose, and it checked that those failed.

### How to read this

- **Getting there took several attempts.** With the first seven scenarios, one attempt stopped at run 13 because of a mistake in the test, and the next passed 100 of 100. Adding a frozen database and large items stopped two more attempts, one in its first run and one at run 13. Each time the cause was fixed and the count restarted from zero.
- **The tests found four bugs, all fixed.** Workers threw away finished results if Postgres died while saving them, and also if a call timed out in an unusual way. The API returned 500 instead of 503 just after a database crash. A very large job could use up the coordinator's memory.
- **It used a fake model and 3 second leases** instead of the default 30, so that recovery is quick enough to repeat.
- **Everything ran on one machine.** Network splits between machines and losing the database's disk were not tested.

## Throughput with a used database

28 December 2026. **With an earlier job in the database, throughput at 16 workers went from 643 to 7,541 tasks a second.** In ordinary use, a second job of 50,000 tasks went from 30 seconds to 8.

This measures EvalGrid's own overhead. The model is simulated: it waits 100 ms and returns.

![Tasks per second by number of workers, before and after](../benchmarks/second-job.svg)

| Workers | Before, tasks/s (range) | After, tasks/s (range) | Gain | Limit with no overhead |
|---|---|---|---|---|
| 1 | 315 (294-328) | 538 (512-544) | 1.7x | 640 |
| 2 | 450 (429-461) | 1,161 (1,127-1,205) | 2.6x | 1,280 |
| 4 | 521 (506-560) | 2,406 (1,747-2,436) | 4.6x | 2,560 |
| 8 | 631 (379-650) | 4,488 (4,348-4,579) | 7.1x | 5,120 |
| 16 | 643 (614-651) | 7,541 (5,798-7,650) | 11.7x | 10,240 |

Medians of 5 runs. The two builds took turns, and each measured the worker counts in random order.

### What was wrong

Postgres chooses how to run a query from statistics about the table. After a finished job, they say that no task is waiting or running. For the next job, Postgres then read a whole index of unfinished tasks to find one task by its id: 97,050 rows in one logged case. At 16 workers it used 7 of the laptop's 8 cores doing that. [design.md](design.md#out-of-date-statistics) describes the fix.

**It happens by itself.** In one trial of each build, two jobs of 50,000 tasks ran one after the other on 16 workers. Between them, Postgres updated its own statistics within 18 seconds.

| | First job | Second job |
|---|---|---|
| Before | 9 s | 30 s |
| After | 9 s | 8 s |

### How much came from what

With an empty database the statistics problem doesn't arise, and the gain is much smaller. At 16 workers, medians of 5 runs:

| Build | Tasks/s (range) |
|---|---|
| Three database round trips per result | 5,781 (5,612-6,024) |
| One round trip | 6,810 (5,573-7,101) |
| Current: also 20 connections instead of 10, and retries first | 7,386 (5,358-7,703) |

### A correction

An earlier version of this page said that saving each result with one round trip instead of three raised throughput 1.58x. That was measured with the coordinator outside Docker and Postgres inside it. On a Mac, traffic between the two goes through Docker Desktop's slow network, which made round trips look more important than they are. With the coordinator next to Postgres, the same change gives 1.18x. That benchmark also always started from an empty database, so it missed the larger problem above. Its [measurements](../benchmarks/one-round-trip.json) are kept for reference.

### How to read this

- **It is not a real model's throughput.** Real models are far slower, so the model would be the limit long before the coordinator.
- **11.7x is for the moments when the statistics are out of date,** which the benchmark sets up on purpose. Postgres updates them now and then, so the effect on a whole job is smaller, like the 30 and 8 seconds above.
- **Everything shared one laptop,** a MacBook Air M3, with one coordinator and 64 tasks at once per worker. The coordinator and Postgres ran in Docker, and the workers outside it.

### Reproduce it

Build the coordinator at commits `9c23484` (before) and `35aa362` (after), keep both jars, then:

```bash
uv run --project worker python e2e/benchmark.py --coordinator-in-docker --after-finished-job --jar before=before.jar --jar after=after.jar --out benchmarks/second-job.json
python3 benchmarks/chart.py benchmarks/second-job.json
```
