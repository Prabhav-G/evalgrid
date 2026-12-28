"""Causes seven kinds of failure in a real cluster and checks that no task is lost or counted twice.

Each cluster is a throwaway Postgres, two coordinators and four workers, all separate processes.
Leases last 3 seconds instead of 30, so recovery is quick. One run goes through every scenario once,
at random moments. A failure prints the seed that repeats the same choices, though not the exact timing.

Build first:  (cd coordinator && ./gradlew bootJar) && worker/generate.sh
Then run:     uv run --project worker python e2e/crash_tests.py --runs 1
"""

import argparse
import concurrent.futures
import json
import os
import queue
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request
import uuid
from pathlib import Path

os.environ.setdefault("GRPC_ENABLE_FORK_SUPPORT", "false")  # silences a warning each time a process starts

import grpc
import psycopg

from evalgrid.v1 import worker_pb2 as pb
from evalgrid.v1 import worker_pb2_grpc

ROOT = Path(__file__).resolve().parent.parent
JAR = Path(os.environ.get("COORDINATOR_JAR", ROOT / "coordinator/build/libs/coordinator-0.0.1-SNAPSHOT.jar"))
LEASE_SECONDS = 3
WORKERS = 4
SLOTS = 4


# --- Scenarios. Each returns a short note proving that the failure really happened. ---


def worker_crash(cluster, rng):
    """kill -9 a worker. Its leases expire and other workers redo its tasks."""
    job = cluster.submit(range(300))
    cluster.wait_for_results(job, rng.randint(10, 150))
    orphans = []
    while not orphans:  # a worker killed between tasks proves nothing, so kill another
        expect(cluster.unfinished(job), "a worker holding tasks was killed before the job ended")
        victim = rng.choice(cluster.workers)
        cluster.kill(victim)
        cluster.workers.remove(victim)
        time.sleep(0.5)  # a result it sent just before dying may still be on its way to being saved
        orphans = cluster.tasks_held_by(job, victim.name)
        cluster.start_worker()
    cluster.finish(job)
    attempts = cluster.attempts(job)
    expect(all(attempts[task] > 1 for task in orphans), "orphaned tasks were run again")
    return f"{len(orphans)} orphaned tasks redone"


def worker_frozen(cluster, rng):
    """Freeze a worker past its leases, then wake it while others redo its tasks."""
    job = cluster.submit(range(80), delay_ms=600)
    cluster.wait_for_results(job, rng.randint(1, 20))
    held = []
    while not held:  # a worker is idle for a few milliseconds between tasks, so freeze another
        expect(cluster.unfinished(job), "a worker holding tasks was frozen before the job ended")
        victim = rng.choice(cluster.workers)
        os.kill(victim.pid, signal.SIGSTOP)
        time.sleep(0.5)  # let results it had already sent be saved
        held = cluster.tasks_held_by(job, victim.name)
        if not held:
            os.kill(victim.pid, signal.SIGCONT)
    try:
        until("a frozen task to be running elsewhere", 30, lambda: cluster.sql(
            "select 1 from tasks where id = any(%s) and attempt > 1 and state = 'RUNNING'", held))
    finally:
        os.kill(victim.pid, signal.SIGCONT)
    cluster.finish(job)
    # It usually reports its results first. If a heartbeat gets there first, it learns that it lost the tasks.
    late = [task for task in held if cluster.logged(f"discarded late result for task {task} attempt 1")]
    told = [task for task in held if cluster.logged(f"task {task} attempt 1 was lost", victim.name)]
    expect(late or told, "the frozen worker's late results were rejected, or it gave the tasks up")
    return f"{len(late)} late results rejected, {len(set(told) - set(late))} tasks given up"


def lost_replies(cluster, rng):
    """Drop replies after the coordinator has saved the result. Workers report again."""
    cluster.stop_workers()
    with LossyProxy(cluster.coordinators[0].grpc_port, random.Random(rng.random())) as proxy:
        for _ in range(WORKERS):
            cluster.start_worker(f"127.0.0.1:{proxy.port}")
        job = cluster.submit(range(200))
        cluster.finish(job)
        cluster.stop_workers()
    for _ in range(WORKERS):
        cluster.start_worker()
    expect(proxy.lost_leases == proxy.LEASES_TO_LOSE, "lease replies were lost")
    expect(proxy.lost_results and proxy.duplicates, "lost results were reported again as duplicates")
    return f"{proxy.lost_results} result replies lost, {proxy.duplicates} duplicates recognised"


def coordinator_crash(cluster, rng):
    """kill -9 one of the two coordinators. Workers carry on with the other."""
    job = cluster.submit(range(300))
    before = cluster.wait_for_results(job, rng.randint(10, 200))
    victim = rng.choice(cluster.coordinators)
    cluster.kill(victim)
    try:
        cluster.finish(job)
    finally:
        cluster.start_coordinator(victim)
    expect(before < 300, "the coordinator died mid-job")
    return f"{300 - before} tasks left when it died"


def database_restart(cluster, rng):
    """Crash Postgres and start it again. Work pauses, then resumes, keeping every saved result."""
    results = "select r.* from results r join tasks t on t.id = r.task_id where job_id = %s"
    job = cluster.submit(range(300))
    cluster.wait_for_results(job, rng.randint(10, 200))
    saved = set(cluster.sql(results, job))
    docker("restart", "-t", "0", cluster.container)
    cluster.wait_for_database()
    cluster.finish(job)
    expect(len(saved) < 300, "the database went down mid-job")
    expect(saved <= set(cluster.sql(results, job)), "results saved before the crash were kept")
    expect(not cluster.logged("result rejected", "worker"), "workers kept finished results until they could be saved")

    # Crash it again while idle. The coordinators are left holding dead connections, so a client
    # that submits a job now must succeed or be told to try again.
    docker("restart", "-t", "0", cluster.container)
    cluster.wait_for_database()
    cluster.finish(cluster.submit(range(20), retry=True))
    return f"{len(saved)} results saved before the crash were kept"


def bad_input(cluster, rng):
    """Some items always fail and some are malformed. They die, and the rest of the job finishes."""
    items = [{"answer": i} for i in range(100)]
    bad = rng.sample(range(100), 5)
    for i in bad[:3]:
        items[i] = {"answer": f"poison {i}"}
    for i in bad[3:]:
        items[i] = {"no answer": i}
    job = cluster.submit_items(items, fail_on="poison")
    cluster.finish(job, dead=set(bad))
    attempts = dict(cluster.sql("select item_index, attempt from tasks where job_id = %s", job))
    expect(all(attempts[i] == 4 for i in bad[:3]), "failing items were tried four times")
    expect(all(attempts[i] == 1 for i in bad[3:]), "malformed items were tried once")
    return "5 bad items died, 95 succeeded"


def duplicate_submission(cluster, rng):
    """Send the same job many times at once, to both coordinators. Only one job is created."""
    key, body = str(uuid.uuid4()), cluster.job_body([{"answer": i} for i in range(200)])
    urls = [f"http://127.0.0.1:{c.http_port}/jobs" for c in cluster.coordinators] * 6
    rng.shuffle(urls)
    with concurrent.futures.ThreadPoolExecutor(len(urls)) as pool:
        replies = list(pool.map(lambda url: request(url, body, key), urls))
    expect(sorted(status for status, _ in replies) == [200] * 11 + [201], "one request created the job")
    jobs = {reply["job"]["id"] for _, reply in replies}
    expect(len(jobs) == 1, "every reply named the same job")
    job = jobs.pop()
    expect(cluster.sql("select count(*) from jobs where idempotency_key = %s", key) == [(1,)], "one job was saved")
    cluster.sizes[job] = 200
    cluster.finish(job)
    # Nothing failed here, so a second attempt would mean two workers were given the same task.
    expect(set(cluster.attempts(job).values()) == {1}, "no task was leased twice")
    return "12 submissions, 1 job"


SCENARIOS = [
    worker_crash, worker_frozen, lost_replies, coordinator_crash, database_restart, bad_input, duplicate_submission,
]


# --- The checker, which runs after every scenario. ---


def check_job(cluster, job, dead):
    """Every task ended once, every success has exactly one result, and nothing is missing."""
    tasks = cluster.sql("""
        select t.item_index, t.state, t.attempt, t.max_attempts, t.payload, r.attempt, r.output, r.score
        from tasks t left join results r on r.task_id = t.id where t.job_id = %s order by t.item_index""", job)
    size = cluster.sizes[job]
    expect([task[0] for task in tasks] == list(range(size)), "every item has exactly one task and at most one result")
    for index, state, attempt, max_attempts, item, result_attempt, output, score in tasks:
        what = f"item {index} ({state}, attempt {attempt})"
        expect(state == ("DEAD" if index in dead else "SUCCEEDED"), f"{what} ended as expected")
        expect(attempt <= max_attempts, f"{what} stayed within its attempts")
        if state == "SUCCEEDED":
            expect(result_attempt == attempt, f"{what} has a result from its final attempt, not {result_attempt}")
            expect(output == str(item["answer"]) and score == 1, f"{what} has its own output")
        else:
            expect(result_attempt is None, f"{what} has no result")
    counts = cluster.get(f"/jobs/{job}")["tasks"]
    expect(counts == {"total": size, "succeeded": size - len(dead), "dead": len(dead), "pending": 0, "running": 0,
                      "cancelled": 0}, f"the API reports the same counts: {counts}")


# --- The cluster. ---


class Process:
    def __init__(self, name, popen, **details):
        self.name, self.popen, self.pid = name, popen, popen.pid
        self.__dict__.update(details)


class Cluster:
    def __init__(self, logs: Path):
        self.logs = logs
        self.logs.mkdir(parents=True)
        self.container = None
        self.coordinators, self.workers, self.started = [], [], 0
        self.sizes = {}  # job id to the number of items submitted

    def __enter__(self):
        try:
            self.database_port, *ports = free_ports(5)
            self.container = docker(
                "run", "-d", "-p", f"127.0.0.1:{self.database_port}:5432", "-e", "POSTGRES_USER=evalgrid",
                "-e", "POSTGRES_PASSWORD=evalgrid", "postgres:17")
            self.wait_for_database()
            for http_port, grpc_port in (ports[:2], ports[2:]):
                self.coordinators.append(self._launch_coordinator(http_port, grpc_port))
            for coordinator in self.coordinators:
                self._wait_for_coordinator(coordinator)
            for _ in range(WORKERS):
                self.start_worker()
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        for process in self.workers + self.coordinators:
            process.popen.kill()
            process.popen.wait()
        if self.container:
            docker("rm", "-fv", self.container)

    def _launch(self, name, command, env=None, **details):
        self.started += 1
        with open(self.logs / f"{self.started:03}-{name}.log", "w") as log:
            popen = subprocess.Popen(command, env=os.environ | (env or {}), stdout=log, stderr=log)
        return Process(name, popen, **details)

    def _launch_coordinator(self, http_port, grpc_port):
        return self._launch("coordinator", ["java", "-Xmx256m", "-XX:+UseSerialGC", "-jar", str(JAR)], {
            "SERVER_PORT": str(http_port), "GRPC_PORT": str(grpc_port), "LEASE_DURATION": f"{LEASE_SECONDS}s",
            "DATABASE_URL": f"jdbc:postgresql://127.0.0.1:{self.database_port}/evalgrid",
        }, http_port=http_port, grpc_port=grpc_port)

    def _wait_for_coordinator(self, coordinator):
        until("a coordinator to start", 60, lambda: accepts_connections(coordinator.http_port)
              and accepts_connections(coordinator.grpc_port))

    def start_coordinator(self, old):
        """Replaces a dead coordinator with a new one on the same ports."""
        new = self._launch_coordinator(old.http_port, old.grpc_port)
        self.coordinators[self.coordinators.index(old)] = new
        self._wait_for_coordinator(new)

    def start_worker(self, target=None):
        target = target or "ipv4:" + ",".join(f"127.0.0.1:{c.grpc_port}" for c in self.coordinators)
        name = f"worker-{self.started}"
        self.workers.append(self._launch(name, [
            sys.executable, "-m", "evalgrid_worker", "--id", name, "--slots", str(SLOTS), "--coordinator", target]))

    def stop_workers(self):
        for worker in self.workers:
            worker.popen.send_signal(signal.SIGTERM)
        codes = {worker.popen.wait(timeout=30) for worker in self.workers}
        self.workers.clear()
        expect(codes == {0}, f"workers stop cleanly: {codes}")

    @staticmethod
    def kill(process):
        process.popen.kill()
        process.popen.wait()

    def sql(self, query, *params):
        with psycopg.connect(host="127.0.0.1", port=self.database_port, user="evalgrid", password="evalgrid",
                             connect_timeout=5) as connection:
            return connection.execute(query, params).fetchall()

    def wait_for_database(self):
        until("Postgres", 60, lambda: succeeds(lambda: self.sql("select 1"), psycopg.OperationalError))

    def get(self, path):
        coordinator = next(c for c in self.coordinators if c.popen.poll() is None)
        return request(f"http://127.0.0.1:{coordinator.http_port}{path}")[1]

    @staticmethod
    def job_body(items, delay_ms=100, **model):
        model = {"backend": "fake", "delay_ms": delay_ms} | model
        return {"spec": {"model": model, "prompt": "{answer}", "scorer": "exact"}, "items": items}

    def submit(self, answers, **options):
        return self.submit_items([{"answer": answer} for answer in answers], **options)

    def submit_items(self, items, retry=False, **model):
        """With retry, repeats the request when told to try again. Any other error still fails."""
        url = f"http://127.0.0.1:{self.coordinators[0].http_port}/jobs"
        body, key = self.job_body(items, **model), str(uuid.uuid4())
        for attempts_left in reversed(range(100 if retry else 1)):
            try:
                job = request(url, body, key)[1]["job"]["id"]
                break
            except urllib.error.HTTPError as error:
                if error.code != 503 or not attempts_left:
                    raise
                time.sleep(0.1)
        self.sizes[job] = len(items)
        return job

    def unfinished(self, job):
        return self.sql("select 1 from tasks where job_id = %s and state in ('PENDING', 'RUNNING') limit 1", job)

    def wait_for_results(self, job, count):
        """Waits for at least this many results and returns how many there are."""
        def results():
            return self.sql("select count(*) from results r join tasks t on t.id = r.task_id where job_id = %s", job)[0][0]
        until(f"{count} results", 30, lambda: results() >= count)
        return results()

    def tasks_held_by(self, job, worker):
        return [row[0] for row in self.sql(
            "select id from tasks where job_id = %s and state = 'RUNNING' and worker_id = %s", job, worker)]

    def attempts(self, job):
        return dict(self.sql("select id, attempt from tasks where job_id = %s", job))

    def logged(self, text, process="coordinator"):
        return any(text in path.read_text() for path in self.logs.glob(f"*-{process}*.log"))

    def finish(self, job, dead=frozenset()):
        until("the job to finish", 60, lambda: self.sql("select 1 from jobs where id = %s and state = 'COMPLETED'", job))
        check_job(self, job, dead)


class LossyProxy(worker_pb2_grpc.WorkerServiceServicer):
    """Passes calls on to a coordinator, but sometimes loses the reply after the work is done."""

    LEASES_TO_LOSE = 2
    RESULT_LOSS = 0.3

    def __init__(self, coordinator_port, rng):
        self.rng, self.lock = rng, threading.Lock()
        self.lost_leases = self.lost_results = self.duplicates = 0
        self.channel = grpc.insecure_channel(f"127.0.0.1:{coordinator_port}")
        self.coordinator = worker_pb2_grpc.WorkerServiceStub(self.channel)

    def __enter__(self):
        self.server = grpc.server(concurrent.futures.ThreadPoolExecutor(32))
        worker_pb2_grpc.add_WorkerServiceServicer_to_server(self, self.server)
        self.port = self.server.add_insecure_port("127.0.0.1:0")
        self.server.start()
        return self

    def __exit__(self, *_):
        self.server.stop(None).wait()
        self.channel.close()

    def LeaseTasks(self, request, context):
        reply = self.coordinator.LeaseTasks(request, timeout=5)
        with self.lock:
            lose = bool(reply.tasks) and self.lost_leases < self.LEASES_TO_LOSE
            self.lost_leases += lose
        return self._reply(reply, lose, context)

    def Heartbeat(self, request, context):
        return self.coordinator.Heartbeat(request, timeout=5)

    def CompleteTask(self, request, context):
        reply = self.coordinator.CompleteTask(request, timeout=5)
        with self.lock:
            self.duplicates += reply.outcome == pb.CompleteTaskResponse.DUPLICATE
            lose = self.rng.random() < self.RESULT_LOSS
            self.lost_results += lose
        return self._reply(reply, lose, context)

    def FailTask(self, request, context):
        return self.coordinator.FailTask(request, timeout=5)

    @staticmethod
    def _reply(reply, lose, context):
        if lose:
            context.abort(grpc.StatusCode.UNAVAILABLE, "reply lost on purpose")
        return reply


# --- Helpers. ---


class CheckFailed(Exception):
    pass


def expect(condition, what):
    if not condition:
        raise CheckFailed(f"expected: {what}")


def until(what, seconds, condition):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise CheckFailed(f"gave up after {seconds} s waiting for {what}")
        time.sleep(0.05)


def succeeds(action, error):
    try:
        action()
        return True
    except error:
        return False


def request(url, body=None, key=""):
    """Returns the status and reply. Sends a POST if there is a body."""
    data = json.dumps(body).encode() if body else None
    headers = {"Content-Type": "application/json", "Idempotency-Key": key}
    with urllib.request.urlopen(urllib.request.Request(url, data, headers), timeout=30) as response:
        return response.status, json.load(response)


def docker(*args):
    result = subprocess.run(["docker", *args], capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def accepts_connections(port):
    with socket.socket() as connection:
        return connection.connect_ex(("127.0.0.1", port)) == 0


def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for probe in sockets:
            probe.bind(("127.0.0.1", 0))
        return [probe.getsockname()[1] for probe in sockets]
    finally:
        for probe in sockets:
            probe.close()


# --- Running it. ---


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--seed", type=int, default=random.randrange(10**6), help="seed of the first run")
    parser.add_argument("--clusters", type=int, default=1, help="clusters to spread the runs over")
    parser.add_argument("--only", choices=[s.__name__ for s in SCENARIOS], help="run just one scenario")
    args = parser.parse_args()
    if not JAR.exists():
        sys.exit(f"{JAR} not found. Build it with ./gradlew bootJar")
    scenarios = [s for s in SCENARIOS if args.only in (None, s.__name__)]
    logs = Path(tempfile.mkdtemp(prefix="evalgrid-crash-"))
    print(f"{args.runs} runs from seed {args.seed}, logs in {logs}", flush=True)

    runs, failed, passed = queue.SimpleQueue(), threading.Event(), []
    for seed in range(args.seed, args.seed + args.runs):
        runs.put(seed)

    def run_once(cluster, seed):
        for scenario in scenarios:
            if failed.is_set():
                return
            started = time.monotonic()
            try:
                note = scenario(cluster, random.Random(f"{seed}-{scenario.__name__}"))
            except Exception as error:
                failed.set()
                if not isinstance(error, CheckFailed):
                    traceback.print_exc()
                print(f"FAILED seed {seed} {scenario.__name__}: {error}\n"
                      f"  repeat with: --seed {seed} --only {scenario.__name__}", flush=True)
                return
            if args.runs == 1:
                print(f"  ok {scenario.__name__}: {note} ({time.monotonic() - started:.1f} s)", flush=True)
        passed.append(seed)
        if args.runs > 1:
            print(f"  run {len(passed)} of {args.runs} passed (seed {seed})", flush=True)

    def work(number):
        try:
            with Cluster(logs / f"cluster-{number}") as cluster:
                while not failed.is_set():
                    try:
                        seed = runs.get_nowait()
                    except queue.Empty:
                        return
                    run_once(cluster, seed)
        except Exception:
            failed.set()
            traceback.print_exc()

    started = time.monotonic()
    threads = [threading.Thread(target=work, args=(n,)) for n in range(min(args.clusters, args.runs))]
    for thread in threads:
        thread.start()
    try:
        for thread in threads:
            thread.join()
    except KeyboardInterrupt:
        print("stopping after the current scenarios, to clean up", flush=True)
        failed.set()
        for thread in threads:
            thread.join()
    if failed.is_set() or len(passed) != args.runs:
        sys.exit(f"FAILED after {len(passed)} good runs")
    print(f"PASSED {len(passed)} runs, {len(passed) * len(scenarios)} failures caused, "
          f"in {(time.monotonic() - started) / 60:.1f} min")


if __name__ == "__main__":
    main()
