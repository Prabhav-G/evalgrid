"""Leases tasks from the coordinator, runs them, and reports what happened."""

import asyncio
import logging

import grpc

from evalgrid.v1 import worker_pb2 as pb

from .errors import PermanentError
from .evaluate import evaluate

log = logging.getLogger(__name__)

RPC_TIMEOUT = 5
MAX_LEASE = 100
HEARTBEATS_PER_LEASE = 3  # so two in a row can be missed
# The coordinator may be restarting, so these are worth repeating. Every call is safe to repeat.
# When a call runs out of time, the coordinator sometimes ends it first, and that arrives as CANCELLED.
TRANSIENT = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.CANCELLED}


class Worker:
    def __init__(self, stub, worker_id: str, slots: int, *, heartbeat_every=10.0, poll_every=0.5, grace=20.0):
        self._stub = stub
        self._id = worker_id
        self._slots = slots
        self._heartbeat_every = heartbeat_every
        self._poll_every = poll_every
        self._grace = grace
        self._stopping = asyncio.Event()
        self._leased = asyncio.Event()  # set once the coordinator has said how long leases last
        # Keyed by (task id, attempt), as one worker can be given a newer attempt at a task
        # while it is still running an older one.
        self._running: dict[tuple[int, int], asyncio.Task] = {}

    def stop(self) -> None:
        """Stops leasing. run() returns once current tasks finish or the grace period ends."""
        self._stopping.set()

    async def run(self) -> None:
        heartbeats = asyncio.create_task(self._heartbeat_forever())
        stopping = asyncio.create_task(self._stopping.wait())
        try:
            while not self._stopping.is_set():
                free = self._slots - len(self._running)
                if free == 0:
                    await asyncio.wait({stopping, *self._running.values()}, return_when=asyncio.FIRST_COMPLETED)
                elif not await self._lease(free):
                    await asyncio.wait({stopping}, timeout=self._poll_every)
            await self._drain()
        finally:
            heartbeats.cancel()
            stopping.cancel()

    async def _lease(self, count: int) -> bool:
        """Starts up to `count` new tasks. Returns False if there were none."""
        request = pb.LeaseTasksRequest(worker_id=self._id, max_tasks=min(count, MAX_LEASE))
        try:
            reply = await self._stub.LeaseTasks(request, timeout=RPC_TIMEOUT)
        except grpc.aio.AioRpcError as error:
            log.warning("could not lease tasks: %s %s", error.code().name, error.details())
            return False
        if reply.lease_ms:
            self._heartbeat_every = reply.lease_ms / 1000 / HEARTBEATS_PER_LEASE
        self._leased.set()
        for task in reply.tasks:
            key = (task.ref.task_id, task.ref.attempt)
            running = asyncio.create_task(self._process(task))
            self._running[key] = running
            running.add_done_callback(lambda _, key=key: self._running.pop(key, None))
        return bool(reply.tasks)

    async def _process(self, task: pb.Task) -> None:
        try:
            result = await evaluate(task.spec_json, task.payload_json)
        except PermanentError as error:
            await self._fail(task.ref, str(error), retryable=False)
        except Exception as error:
            await self._fail(task.ref, repr(error), retryable=True)
        else:
            await self._complete(task.ref, result)

    async def _complete(self, ref: pb.TaskRef, result) -> None:
        request = pb.CompleteTaskRequest(
            ref=ref, output=sendable(result.output), score=result.score, latency_ms=result.latency_ms
        )
        try:
            await self._call(self._stub.CompleteTask, request)
        except grpc.aio.AioRpcError as error:
            # For example, the output is too large. Fail the task, or it would be kept alive forever.
            await self._fail(ref, f"result rejected: {error.code().name} {error.details()}", retryable=True)

    async def _fail(self, ref: pb.TaskRef, message: str, *, retryable: bool) -> None:
        log.info("task %s attempt %s failed: %s", ref.task_id, ref.attempt, message)
        try:
            await self._call(self._stub.FailTask, pb.FailTaskRequest(ref=ref, error=sendable(message[:2000]), retryable=retryable))
        except grpc.aio.AioRpcError as error:
            log.error("could not report failure of task %s, its lease will expire: %s", ref.task_id, error.code().name)

    async def _call(self, method, request):
        """Repeats a call until the coordinator answers. A heartbeat cancels it if the lease is lost."""
        delay = 0.1
        while True:
            try:
                return await method(request, timeout=RPC_TIMEOUT)
            except grpc.aio.AioRpcError as error:
                if error.code() not in TRANSIENT:
                    raise
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5)

    async def _heartbeat_forever(self) -> None:
        await self._leased.wait()
        while True:
            await asyncio.sleep(self._heartbeat_every)
            if not self._running:
                continue
            held = [pb.TaskRef(task_id=task_id, attempt=attempt) for task_id, attempt in self._running]
            try:
                reply = await self._stub.Heartbeat(pb.HeartbeatRequest(held=held), timeout=RPC_TIMEOUT)
            except grpc.aio.AioRpcError as error:
                log.warning("heartbeat failed: %s %s", error.code().name, error.details())
                continue
            for ref in reply.lost:
                # Already gone if the task finished while the heartbeat was on its way.
                if running := self._running.get((ref.task_id, ref.attempt)):
                    log.info("task %s attempt %s was lost or cancelled", ref.task_id, ref.attempt)
                    running.cancel()

    async def _drain(self) -> None:
        if not self._running:
            return
        log.info("stopping: finishing %d tasks", len(self._running))
        await asyncio.wait(self._running.values(), timeout=self._grace)
        unfinished = dict(self._running)
        for running in unfinished.values():
            running.cancel()
        give_back = [
            self._fail(pb.TaskRef(task_id=task_id, attempt=attempt), "worker shut down", retryable=True)
            for task_id, attempt in unfinished
        ]
        if give_back:
            # If the coordinator can't be reached either, the leases expire instead.
            await asyncio.wait([asyncio.create_task(call) for call in give_back], timeout=RPC_TIMEOUT)


def sendable(text: str) -> str:
    """Replaces half characters, such as an emoji that was cut in two, which gRPC refuses to send."""
    return text.encode("utf-8", "replace").decode()
