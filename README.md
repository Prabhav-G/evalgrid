# EvalGrid

A distributed platform for running LLM evaluation jobs, designed to survive worker and coordinator crashes.

See [docs/design.md](docs/design.md) for how it works and [docs/RESULTS.md](docs/RESULTS.md) for measured results.

## Status

- [x] Database schema
- [x] Task leasing, tested with 32 threads competing for 10,000 tasks
- [x] Complete, fail, heartbeat, expired-lease recovery, cancel and job finalizer
- [x] gRPC service and Python worker
- [x] REST API to submit, check and cancel jobs and fetch results
- [x] Real models through any OpenAI-style chat server
- [x] Crash testing: nine kinds of failure, using real processes
- [x] Metrics, a Grafana dashboard and a throughput benchmark
- [ ] AWS deployment and dashboard

## Run it

Needs Java 25, Docker and [uv](https://docs.astral.sh/uv/).

```bash
docker compose -f deploy/docker-compose.yml up -d --wait
cd coordinator && ./gradlew bootRun
```

Health check: http://localhost:8080/actuator/health

Then start a worker in another terminal:

```bash
worker/generate.sh
uv run --project worker evalgrid-worker --coordinator localhost:9090
```

And submit a job from a third:

```bash
curl -s localhost:8080/jobs -H 'Content-Type: application/json' -H 'Idempotency-Key: first-job' -d @examples/fake-job.json
```

The reply includes the job's id. Use it to see progress and results:

```bash
curl -s localhost:8080/jobs/<id>
curl -s localhost:8080/jobs/<id>/results
```

## Watch it run

This starts Prometheus and Grafana next to the database:

```bash
docker compose -f deploy/docker-compose.yml --profile metrics up -d --wait
```

The dashboard at http://localhost:3000 shows throughput, queue depth, call times, retries and database connections. On Linux, start the coordinator with `HTTP_ADDRESS=0.0.0.0` so that Prometheus can reach it from its container, and only on a network you trust.

## Evaluate a real model

This runs [GSM8K](https://github.com/openai/grade-school-math), a set of grade school math questions, on a small model with [Ollama](https://ollama.com). Start Ollama and download the model:

```bash
OLLAMA_NUM_PARALLEL=4 ollama serve
ollama pull qwen2.5:1.5b
```

With the coordinator and at least one worker running, submit the questions:

```bash
uv run --project worker python examples/gsm8k.py --model qwen2.5:1.5b --limit 100
```

Workers use the model server at `EVALGRID_MODEL_URL`, which defaults to Ollama on the same machine. Set `EVALGRID_MODEL_KEY` if the server needs a key.

## API

| Request | What it does |
|---|---|
| `POST /jobs` | Submits a job. Needs an `Idempotency-Key` header, so a repeated request returns the first job instead of creating another |
| `GET /jobs?limit=50` | Lists jobs, newest first |
| `GET /jobs/{id}` | Shows a job with its task counts and mean score |
| `POST /jobs/{id}/cancel` | Cancels unfinished tasks and keeps results already recorded |
| `GET /jobs/{id}/results?after=-1&limit=100` | Pages through items in dataset order. Pass `nextAfter` back as `after` until it is null |

`meanScore` covers only tasks that succeeded, so check `tasks.dead` before comparing two jobs.

## Test it

```bash
(cd coordinator && ./gradlew test)
(cd worker && ./generate.sh && uv run pytest)
```

The coordinator tests start their own Postgres through Testcontainers.

To kill workers, a coordinator and the database during real jobs, and check that nothing is lost:

```bash
(cd coordinator && ./gradlew bootJar)
uv run --project worker python e2e/crash_tests.py
```

To measure throughput with 1 to 16 workers and a simulated model, starting from a database that has been used before:

```bash
uv run --project worker python e2e/benchmark.py --coordinator-in-docker --after-finished-job
```
