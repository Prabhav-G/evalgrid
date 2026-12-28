"""Measures how many tasks per second the coordinator can hand out and record.

The model is fake and always takes the same time, so this measures EvalGrid itself, not a model.
Each repetition starts a new cluster, warms it up, and measures every worker count in random order.
Each measurement is a fixed window in the middle of jobs that are too large to finish.

Build first:  (cd coordinator && ./gradlew bootJar) && worker/generate.sh
Then run:     uv run --project worker python e2e/benchmark.py --out benchmarks/my-run.json
Plug in the laptop and close other programs first.
"""

import argparse
import json
import random
import re
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psycopg

from cluster import JAR, Cluster, docker, expect, succeeds, until

DELAY_MS = 100
SETTLE_SECONDS = 2
TASKS = 50_000  # the most one job can hold


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    parser.add_argument("--slots", type=int, default=64, help="tasks each worker runs at once")
    parser.add_argument("--coordinators", type=int, default=1)
    parser.add_argument("--coordinator-in-docker", action="store_true", help="run it next to Postgres, to leave out "
                        "Docker Desktop's slow network between the host and its containers")
    parser.add_argument("--after-finished-job", action="store_true", help="start with a finished job in the database, "
                        "so that its statistics say nothing is waiting, instead of an empty database")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=5, help="length of each measurement")
    parser.add_argument("--jar", action="append", metavar="NAME=PATH", help="a coordinator build to test. Repeat it to "
                        "compare builds, which take turns so that both see the same conditions")
    parser.add_argument("--out", type=Path, help="where to save the raw measurements")
    args = parser.parse_args()
    builds = dict(jar.split("=", 1) for jar in args.jar) if args.jar else {"current": str(JAR)}
    for path in builds.values():
        if not Path(path).exists():
            sys.exit(f"{path} not found. Build it with ./gradlew bootJar")
    logs = Path(tempfile.mkdtemp(prefix="evalgrid-benchmark-"))
    print(f"logs in {logs}", flush=True)
    runs = []
    for repeat in range(args.repeats):
        for build in random.sample(list(builds), len(builds)):
            with Cluster(logs / f"{build}-{repeat}", args.coordinators, 0, args.slots, 30, builds[build],
                         args.coordinator_in_docker) as cluster:
                measure(cluster, max(args.workers), 5, False)  # the first seconds of Java are slow, so throw them away
                for workers in random.sample(args.workers, len(args.workers)):
                    run = {"build": build, "repeat": repeat, "workers": workers}
                    runs.append(run | measure(cluster, workers, args.seconds, args.after_finished_job))
                    print(json.dumps(runs[-1]), flush=True)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        settings = {"slots": args.slots, "coordinators": args.coordinators, "delay_ms": DELAY_MS,
                    "coordinator_in_docker": args.coordinator_in_docker,
                    "after_finished_job": args.after_finished_job, "seconds": args.seconds}
        lines = ",\n  ".join(json.dumps(run) for run in runs)
        args.out.write_text(f'{{"settings": {json.dumps(settings)},\n "runs": [\n  {lines}\n]}}\n')
    print(f"\n{'build':>10} {'workers':>7} {'median/s':>9} {'range':>12} {'ideal/s':>8}")
    for build in builds:
        for workers in sorted(args.workers):
            rates = [run["per_second"] for run in runs if (run["build"], run["workers"]) == (build, workers)]
            print(f"{build:>10} {workers:>7} {statistics.median(rates):>9.0f} "
                  f"{f'{min(rates):.0f}-{max(rates):.0f}':>12} {workers * args.slots * 1000 / DELAY_MS:>8.0f}")


def measure(cluster, workers, seconds, after_finished_job):
    # Calls sent by the last workers just before they were killed may still be running.
    until("the last calls to end", 60, lambda: succeeds(
        lambda: cluster.sql_do("truncate jobs, tasks, results"), psycopg.errors.DeadlockDetected))
    if after_finished_job:
        cluster.submit(range(TASKS))
        cluster.sql_do("update tasks set state = 'SUCCEEDED', attempt = 1")
    cluster.sql_do("vacuum analyze jobs, tasks, results")
    jobs = [cluster.submit(range(TASKS), delay_ms=DELAY_MS) for _ in range(2)]
    for _ in range(workers):
        cluster.start_worker()
    names = [worker.name for worker in cluster.workers]
    until("every worker to start", 60, lambda: cluster.sql(
        "select count(distinct worker_id) from tasks where worker_id = any(%s)", names) == [(workers,)])
    time.sleep(SETTLE_SECONDS)
    before = snapshot(cluster)
    time.sleep(seconds)
    after = snapshot(cluster)
    for worker in cluster.workers:
        worker.popen.kill()
    for worker in cluster.workers:
        worker.popen.wait()
    cluster.workers.clear()
    expect(cluster.unfinished(jobs[-1]), "the jobs were too large to finish during the measurement")
    expect(not cluster.sql("select 1 from tasks where attempt > 1 limit 1"), "no task was retried")
    time.sleep(0.5)  # calls already sent by the workers may still be running
    return compare(before, after)


def snapshot(cluster):
    """Running totals. Two snapshots give the averages between them."""
    totals = {"time": time.monotonic(), "tasks": cluster.sql("select count(*) from results")[0][0]}
    for coordinator in cluster.coordinators:
        for line in cluster.get_text(coordinator, "/actuator/prometheus").splitlines():
            name, _, value = line.rpartition(" ")
            if match := re.match(r'grpc_server_seconds_(sum|count)\{.*rpc_method="(\w+)"', name):
                key = f"{match[2]}_{match[1]}"
            elif match := re.match(r"hikaricp_connections_(acquire|usage)_seconds_(sum|count)", name):
                key = f"{match[1]}_{match[2]}"
            else:
                continue
            totals[key] = totals.get(key, 0) + float(value)
    totals["coordinator_cpu"] = sum(container_cpu_seconds(c.container) for c in cluster.coordinators) \
        if cluster.in_docker else cpu_seconds(cluster.coordinators)
    totals["worker_cpu"] = cpu_seconds(cluster.workers)
    totals["postgres_cpu"] = container_cpu_seconds(cluster.container)
    if sys.platform == "darwin":  # Docker Desktop passes network traffic through a program of its own
        pids = subprocess.run(["pgrep", "-f", "com.docker.backend"], capture_output=True, text=True).stdout.split()
        totals["docker_network_cpu"] = cpu_seconds_of(pids)
    return totals


def container_cpu_seconds(container):
    usage = docker("exec", container, "cat", "/sys/fs/cgroup/cpu.stat")
    return int(re.search(r"usage_usec (\d+)", usage)[1]) / 1e6


def cpu_seconds(processes):
    return cpu_seconds_of([str(process.pid) for process in processes])


def cpu_seconds_of(pids):
    lines = subprocess.run(["ps", "-o", "time=", "-p", ",".join(pids)], capture_output=True, text=True, check=True).stdout.split()
    total = 0
    for line in lines:  # such as 1:02.34, or 01:02:03 on Linux
        seconds = 0
        for part in line.split(":"):
            seconds = seconds * 60 + float(part)
        total += seconds
    return total


def compare(before, after):
    change = {key: after[key] - before.get(key, 0) for key in after}
    seconds = change["time"]

    def mean_ms(name):
        return round(1000 * change.get(f"{name}_sum", 0) / max(change.get(f"{name}_count", 0), 1), 2)

    return {
        "per_second": round(change["tasks"] / seconds, 1),
        "lease_ms": mean_ms("LeaseTasks"),
        "complete_ms": mean_ms("CompleteTask"),
        "wait_for_connection_ms": mean_ms("acquire"),
        "connections_busy": round(change["usage_sum"] / seconds, 2),
        "leases_per_second": round(change["LeaseTasks_count"] / seconds, 1),
        "cores": {name: round(change[f"{name}_cpu"] / seconds, 2) for name in ("coordinator", "postgres", "worker", "docker_network")
                  if f"{name}_cpu" in change},
    }


if __name__ == "__main__":
    main()
