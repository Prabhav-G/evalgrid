# EvalGrid

A distributed platform for running LLM evaluation jobs, designed to survive worker and coordinator crashes.

See [docs/design.md](docs/design.md) for how it works.

## Status

- [x] Database schema
- [x] Task leasing, tested with 32 threads competing for 10,000 tasks
- [ ] Complete, fail, heartbeat, expired-lease recovery, cancel and job finalizer
- [ ] gRPC service and Python worker
- [ ] REST API
- [ ] Crash testing
- [ ] Metrics and benchmarks
- [ ] AWS deployment and dashboard

## Run it

Needs Java 25 and Docker.

```bash
docker compose -f deploy/docker-compose.yml up -d --wait
cd coordinator && ./gradlew bootRun
```

Health check: http://localhost:8080/actuator/health

## Test it

```bash
cd coordinator && ./gradlew test
```

Tests start their own Postgres through Testcontainers, so only Docker needs to be running.
