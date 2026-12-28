import asyncio
import json
from contextlib import asynccontextmanager

import grpc

from evalgrid.v1 import worker_pb2 as pb
from evalgrid.v1 import worker_pb2_grpc
from evalgrid_worker.backends import BACKENDS
from evalgrid_worker.worker import Worker


class FakeCoordinator(worker_pb2_grpc.WorkerServiceServicer):
    """Hands out queued tasks and records what the worker reports."""

    def __init__(self):
        self.queue: list[pb.Task] = []
        self.leased = 0
        self.lease_ms = 0
        self.completed: list[pb.CompleteTaskRequest] = []
        self.failed: list[pb.FailTaskRequest] = []
        self.heartbeats: list[pb.HeartbeatRequest] = []
        self.lost: list[pb.TaskRef] = []
        self.complete_errors: list[grpc.StatusCode] = []

    def add(self, count=1, **model):
        for _ in range(count):
            self.queue.append(
                pb.Task(
                    ref=pb.TaskRef(task_id=len(self.queue) + 1, attempt=1),
                    payload_json=json.dumps({"answer": "42"}),
                    spec_json=json.dumps({"model": {"backend": "fake"} | model, "prompt": "{answer}", "scorer": "exact"}),
                )
            )

    async def LeaseTasks(self, request, context):
        batch, self.queue = self.queue[: request.max_tasks], self.queue[request.max_tasks :]
        self.leased += len(batch)
        return pb.LeaseTasksResponse(tasks=batch, lease_ms=self.lease_ms)

    async def Heartbeat(self, request, context):
        self.heartbeats.append(request)
        return pb.HeartbeatResponse(lost=self.lost)

    async def CompleteTask(self, request, context):
        self.completed.append(request)
        if self.complete_errors:
            await context.abort(self.complete_errors.pop(0), "injected")
        return pb.CompleteTaskResponse(outcome=pb.CompleteTaskResponse.ACCEPTED)

    async def FailTask(self, request, context):
        self.failed.append(request)
        return pb.FailTaskResponse(outcome=pb.FailTaskResponse.RETRYING)


@asynccontextmanager
async def running_worker(coordinator, slots=4, **options):
    server = grpc.aio.server()
    worker_pb2_grpc.add_WorkerServiceServicer_to_server(coordinator, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    async with grpc.aio.insecure_channel(f"127.0.0.1:{port}") as channel:
        settings = {"heartbeat_every": 0.05, "poll_every": 0.01, "grace": 5} | options
        worker = Worker(worker_pb2_grpc.WorkerServiceStub(channel), "w1", slots, **settings)
        run = asyncio.create_task(worker.run())
        try:
            yield worker
        finally:
            worker.stop()
            await asyncio.wait_for(run, 10)
            await server.stop(None)


async def until(condition):
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)


async def test_runs_tasks_and_reports_results():
    coordinator = FakeCoordinator()
    coordinator.add(20)
    async with running_worker(coordinator):
        await until(lambda: len(coordinator.completed) == 20)

    assert {r.ref.task_id for r in coordinator.completed} == set(range(1, 21))
    assert all(r.output == "42" and r.score == 1.0 and r.ref.attempt == 1 for r in coordinator.completed)
    assert not coordinator.failed


async def test_never_holds_more_tasks_than_slots():
    coordinator = FakeCoordinator()
    coordinator.add(10, delay_ms=60_000)
    async with running_worker(coordinator, slots=3, grace=0):
        await until(lambda: len(coordinator.heartbeats) >= 2)

        assert coordinator.leased == 3
        assert len(coordinator.heartbeats[-1].held) == 3


async def test_repeats_a_report_until_it_gets_a_reply():
    coordinator = FakeCoordinator()
    coordinator.add()
    coordinator.complete_errors = [
        grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.CANCELLED,
    ]
    async with running_worker(coordinator):
        await until(lambda: len(coordinator.completed) == 4)

    assert not coordinator.failed


async def test_a_rejected_result_fails_the_task():
    coordinator = FakeCoordinator()
    coordinator.add()
    coordinator.complete_errors = [grpc.StatusCode.RESOURCE_EXHAUSTED]
    async with running_worker(coordinator):
        await until(lambda: coordinator.failed)

    assert "RESOURCE_EXHAUSTED" in coordinator.failed[0].error
    assert len(coordinator.completed) == 1


async def test_half_characters_do_not_lose_the_result(monkeypatch):
    async def cut_off(prompt, options):
        return "ok \ud83d"

    monkeypatch.setitem(BACKENDS, "fake", cut_off)
    coordinator = FakeCoordinator()
    coordinator.add()
    async with running_worker(coordinator):
        await until(lambda: coordinator.completed)

    assert coordinator.completed[0].output == "ok ?"


async def test_says_whether_a_failure_is_worth_retrying():
    coordinator = FakeCoordinator()
    coordinator.add(failure_rate=1)
    coordinator.add(backend="nope")
    async with running_worker(coordinator):
        await until(lambda: len(coordinator.failed) == 2)

    assert {r.ref.task_id: r.retryable for r in coordinator.failed} == {1: True, 2: False}


async def test_heartbeats_three_times_per_lease():
    coordinator = FakeCoordinator()
    coordinator.lease_ms = 150
    coordinator.add(delay_ms=60_000)
    async with running_worker(coordinator, heartbeat_every=10, grace=0):
        await until(lambda: len(coordinator.heartbeats) >= 3)


async def test_drops_tasks_it_no_longer_owns():
    coordinator = FakeCoordinator()
    coordinator.add(delay_ms=60_000)
    coordinator.lost = [pb.TaskRef(task_id=1, attempt=1)]
    async with running_worker(coordinator, slots=1):
        await until(lambda: coordinator.heartbeats)
        coordinator.add()  # only runs if the lost task freed its slot
        await until(lambda: coordinator.completed)

    assert not coordinator.failed


async def test_finishes_current_tasks_before_stopping():
    coordinator = FakeCoordinator()
    coordinator.add(6, delay_ms=200)
    async with running_worker(coordinator, slots=4) as worker:
        await until(lambda: coordinator.leased == 4)
        worker.stop()

    assert len(coordinator.completed) == 4
    assert len(coordinator.queue) == 2


async def test_gives_back_tasks_that_outlast_the_grace_period():
    coordinator = FakeCoordinator()
    coordinator.add(delay_ms=60_000)
    async with running_worker(coordinator, grace=0.05):
        await until(lambda: coordinator.leased)

    assert [(r.ref.task_id, r.retryable, r.error) for r in coordinator.failed] == [(1, True, "worker shut down")]
