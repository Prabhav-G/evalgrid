"""Runs a real job across separate processes and kills one worker partway through.

Starts a throwaway Postgres, one coordinator and four workers, then checks that every task ended
exactly once. Takes about 45 seconds, mostly waiting for the dead worker's 30 second leases.

Build first:  (cd coordinator && ./gradlew bootJar) && worker/generate.sh
Then run:     uv run --project worker python e2e/worker_crash.py
"""

import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
JAR = ROOT / "coordinator/build/libs/coordinator-0.0.1-SNAPSHOT.jar"
TASKS = 1000
WORKERS = 4
SPEC = """{"model": {"backend": "fake", "delay_ms": 100, "failure_rate": 0.05},
           "prompt": "{answer}", "scorer": "exact"}"""


def main() -> None:
    if not JAR.exists():
        sys.exit(f"{JAR} not found. Build it with ./gradlew bootJar")
    logs = Path(tempfile.mkdtemp(prefix="evalgrid-e2e-"))
    print(f"logs: {logs}")
    processes: list[subprocess.Popen] = []
    container = run("docker", "run", "-d", "--rm", "-p", "127.0.0.1::5432", "-e", "POSTGRES_USER=evalgrid",
                    "-e", "POSTGRES_PASSWORD=evalgrid", "postgres:17")

    def sql(query: str) -> str:
        return run("docker", "exec", container, "psql", "-h", "127.0.0.1", "-U", "evalgrid", "-qtAc", query)

    def count(from_where: str) -> int:
        return int(sql(f"select count(*) from {from_where}"))

    def start(name: str, *command: str, **env: str) -> subprocess.Popen:
        with open(logs / f"{name}.log", "w") as log:
            process = subprocess.Popen(command, env=os.environ | env, stdout=log, stderr=log)
        processes.append(process)
        return process

    try:
        until("Postgres to start", 60, lambda: succeeds(lambda: sql("select 1")))
        database_port = run("docker", "port", container, "5432").rsplit(":", 1)[1]
        grpc_port = free_port()
        start("coordinator", "java", "-jar", str(JAR), SERVER_PORT="0", GRPC_PORT=str(grpc_port),
              DATABASE_URL=f"jdbc:postgresql://127.0.0.1:{database_port}/evalgrid")
        until("the coordinator to start", 60, lambda: accepts_connections(grpc_port))

        job = sql(f"insert into jobs (idempotency_key, spec) values ('e2e', '{SPEC}') returning id")
        sql(f"""insert into tasks (job_id, item_index, payload)
                select '{job}', i, jsonb_build_object('answer', i) from generate_series(1, {TASKS}) i""")
        started = time.monotonic()
        workers = [
            start(f"worker-{i}", sys.executable, "-m", "evalgrid_worker", "--id", f"worker-{i}",
                  "--coordinator", f"127.0.0.1:{grpc_port}")
            for i in range(WORKERS)
        ]

        until("300 results", 60, lambda: count("results") >= 300)
        workers[0].send_signal(signal.SIGKILL)
        workers[0].wait()
        orphaned = sql("select id from tasks where state = 'RUNNING' and worker_id = 'worker-0'").split()
        print(f"killed worker-0 with {count('results')} results recorded, leaving {len(orphaned)} tasks unfinished")

        until("the job to finish", 120, lambda: sql("select state from jobs") == "COMPLETED")
        print(f"job finished after {time.monotonic() - started:.0f} s")

        for worker in workers[1:]:
            worker.send_signal(signal.SIGTERM)
        exit_codes = [worker.wait(timeout=30) for worker in workers[1:]]

        succeeded, dead = count("tasks where state = 'SUCCEEDED'"), count("tasks where state = 'DEAD'")
        retried = count("tasks where attempt > 1")
        print(f"{succeeded} succeeded, {dead} dead, {retried} needed more than one attempt")
        check("the killed worker was holding tasks", len(orphaned) > 0)
        check("every task ended", succeeded + dead == TASKS)
        check("each success has exactly one result", count("results") == succeeded)
        check("each result came from the attempt that finished the task", count(
            "results r join tasks t on t.id = r.task_id and t.attempt = r.attempt and t.state = 'SUCCEEDED'"
        ) == succeeded)
        check("every result was scored correct", count("results where score = 1") == succeeded)
        check("the dead worker's tasks were run again", count(
            f"tasks where id in ({','.join(orphaned) or 'null'}) and attempt > 1") == len(orphaned))
        check("the other workers stopped cleanly", exit_codes == [0] * (WORKERS - 1))
        print("PASSED")
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
        run("docker", "stop", "-t", "1", container)


def run(*command: str) -> str:
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(f"{command[:3]} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def succeeds(action) -> bool:
    try:
        action()
        return True
    except RuntimeError:
        return False


def accepts_connections(port: int) -> bool:
    with socket.socket() as connection:
        return connection.connect_ex(("127.0.0.1", port)) == 0


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def until(what: str, seconds: float, condition) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            sys.exit(f"FAILED: gave up waiting for {what}")
        time.sleep(0.1)


def check(what: str, passed: bool) -> None:
    print(f"  {'ok' if passed else 'FAILED'}: {what}")
    if not passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
