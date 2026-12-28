"""A real EvalGrid cluster on this machine, for the crash tests and the benchmark."""

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

os.environ.setdefault("GRPC_ENABLE_FORK_SUPPORT", "false")  # silences a warning each time a process starts

import psycopg

ROOT = Path(__file__).resolve().parent.parent
JAR = Path(os.environ.get("COORDINATOR_JAR", ROOT / "coordinator/build/libs/coordinator-0.0.1-SNAPSHOT.jar"))


class Process:
    def __init__(self, name, popen, **details):
        self.name, self.popen, self.pid = name, popen, popen.pid
        self.__dict__.update(details)


class Cluster:
    """A throwaway Postgres, coordinators and workers, all separate processes."""

    def __init__(self, logs: Path, coordinators=2, workers=4, slots=4, lease_seconds=3, jar=JAR, coordinators_in_docker=False):
        self.size = coordinators, workers
        self.slots, self.lease_seconds, self.jar = slots, lease_seconds, jar
        self.in_docker = coordinators_in_docker
        self.logs = logs
        self.logs.mkdir(parents=True)
        self.container = None
        self.coordinators, self.workers, self.started = [], [], 0
        self.sizes = {}  # job id to the number of items submitted

    def __enter__(self):
        try:
            coordinators, workers = self.size
            self.database_port, *ports = free_ports(1 + 2 * coordinators)
            self.container = docker(
                "run", "-d", "-p", f"127.0.0.1:{self.database_port}:5432", "-e", "POSTGRES_USER=evalgrid",
                "-e", "POSTGRES_PASSWORD=evalgrid", "postgres:17")
            self.wait_for_database()
            for http_port, grpc_port in zip(ports[::2], ports[1::2]):
                self.coordinators.append(self._launch_coordinator(http_port, grpc_port))
            for coordinator in self.coordinators:
                self._wait_for_coordinator(coordinator)
            for _ in range(workers):
                self.start_worker()
            return self
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_):
        for process in self.workers + self.coordinators:
            process.popen.kill()
            process.popen.wait()
            if getattr(process, "container", None):
                docker("rm", "-f", process.container)
        if self.container:
            docker("rm", "-fv", self.container)

    def _launch(self, name, command, env=None, **details):
        self.started += 1
        with open(self.logs / f"{self.started:03}-{name}.log", "w") as log:
            popen = subprocess.Popen(command, env=os.environ | (env or {}), stdout=log, stderr=log)
        return Process(name, popen, **details)

    def _launch_coordinator(self, http_port, grpc_port):
        if self.in_docker:
            return self._launch_coordinator_in_docker(http_port, grpc_port)
        return self._launch("coordinator", ["java", "-Xmx256m", "-XX:+UseSerialGC", "-jar", str(self.jar)], {
            "SERVER_PORT": str(http_port), "GRPC_PORT": str(grpc_port), "LEASE_DURATION": f"{self.lease_seconds}s",
            "DATABASE_URL": f"jdbc:postgresql://127.0.0.1:{self.database_port}/evalgrid",
        }, http_port=http_port, grpc_port=grpc_port)

    def _launch_coordinator_in_docker(self, http_port, grpc_port):
        """Next to Postgres on Docker's own network, as on a Linux server. Not for tests that kill it."""
        database = docker("inspect", "-f", "{{.NetworkSettings.Networks.bridge.IPAddress}}", self.container)
        name = f"evalgrid-coordinator-{uuid.uuid4().hex[:8]}"
        settings = {"HTTP_ADDRESS": "0.0.0.0", "GRPC_ADDRESS": "0.0.0.0", "LEASE_DURATION": f"{self.lease_seconds}s",
                    "DATABASE_URL": f"jdbc:postgresql://{database}:5432/evalgrid"}
        settings |= {key: value for key, value in os.environ.items() if key.startswith("SPRING_")}
        return self._launch("coordinator", [
            "docker", "run", "--rm", "--name", name, "-p", f"127.0.0.1:{http_port}:8080",
            "-p", f"127.0.0.1:{grpc_port}:9090", "-v", f"{Path(self.jar).resolve()}:/coordinator.jar:ro",
            *(part for key, value in settings.items() for part in ("-e", f"{key}={value}")),
            "eclipse-temurin:25-jre", "java", "-Xmx256m", "-XX:+UseSerialGC", "-jar", "/coordinator.jar",
        ], http_port=http_port, grpc_port=grpc_port, container=name)

    def _wait_for_coordinator(self, coordinator):
        # Asks for a real answer, because Docker accepts connections before the program inside is ready.
        until("a coordinator to start", 60, lambda: succeeds(
            lambda: self.get_text(coordinator, "/actuator/health"), OSError) and accepts_connections(coordinator.grpc_port))

    def start_coordinator(self, old):
        """Replaces a dead coordinator with a new one on the same ports."""
        new = self._launch_coordinator(old.http_port, old.grpc_port)
        self.coordinators[self.coordinators.index(old)] = new
        self._wait_for_coordinator(new)

    def start_worker(self, target=None, slots=None):
        target = target or "ipv4:" + ",".join(f"127.0.0.1:{c.grpc_port}" for c in self.coordinators)
        name = f"worker-{self.started}"
        self.workers.append(self._launch(name, [
            sys.executable, "-m", "evalgrid_worker", "--id", name, "--slots", str(slots or self.slots), "--coordinator", target]))

    def stop_workers(self):
        for worker in self.workers:
            # Before it says this, a worker has not set up its clean stop yet.
            until("a worker to start", 30, lambda: self.logged(" using ", worker.name))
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

    def sql_do(self, statement):
        """Runs a statement that returns no rows."""
        with psycopg.connect(host="127.0.0.1", port=self.database_port, user="evalgrid", password="evalgrid",
                             connect_timeout=5, autocommit=True) as connection:
            connection.execute(statement)

    def wait_for_database(self):
        until("Postgres", 60, lambda: succeeds(lambda: self.sql("select 1"), psycopg.OperationalError))

    def get(self, path):
        coordinator = next(c for c in self.coordinators if c.popen.poll() is None)
        return request(f"http://127.0.0.1:{coordinator.http_port}{path}")[1]

    @staticmethod
    def get_text(coordinator, path):
        with urllib.request.urlopen(f"http://127.0.0.1:{coordinator.http_port}{path}", timeout=30) as response:
            return response.read().decode()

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


def request(url, body=None, key="", timeout=30):
    """Returns the status and reply. Sends a POST if there is a body."""
    data = json.dumps(body).encode() if body else None
    headers = {"Content-Type": "application/json", "Idempotency-Key": key}
    with urllib.request.urlopen(urllib.request.Request(url, data, headers), timeout=timeout) as response:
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
