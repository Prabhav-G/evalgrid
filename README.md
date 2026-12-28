# EvalGrid

A distributed platform for running LLM evaluation jobs, designed to survive worker and coordinator crashes.

See [docs/design.md](docs/design.md) for how it works.

## Status

- [x] Database schema
- [x] Task leasing, tested with 32 threads competing for 10,000 tasks
- [x] Complete, fail, heartbeat, expired-lease recovery, cancel and job finalizer
- [x] gRPC service and Python worker, with a fake model for testing
- [ ] REST API, so jobs can be submitted without SQL
- [ ] Real models
- [ ] Crash testing (one worker crash so far, see below)
- [ ] Metrics and benchmarks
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

## Test it

```bash
(cd coordinator && ./gradlew test)
(cd worker && ./generate.sh && uv run pytest)
```

The coordinator tests start their own Postgres through Testcontainers.

To run a 1,000-task job across four worker processes and kill one partway through:

```bash
(cd coordinator && ./gradlew bootJar)
uv run --project worker python e2e/worker_crash.py
```
