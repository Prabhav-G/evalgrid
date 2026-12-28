import argparse
import asyncio
import logging
import os
import signal
import socket
import uuid

import grpc

from evalgrid.v1 import worker_pb2_grpc

from .worker import Worker


def main() -> None:
    parser = argparse.ArgumentParser(prog="evalgrid-worker", description="Runs EvalGrid evaluation tasks.")
    parser.add_argument("--coordinator", default="localhost:9090",
                        help="coordinator address. For several, use ipv4:10.0.0.1:9090,10.0.0.2:9090 (default: %(default)s)")
    parser.add_argument("--slots", type=int, default=8, help="tasks to run at once (default: %(default)s)")
    parser.add_argument("--id", default=f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}")
    args = parser.parse_args()
    if args.slots < 1:
        parser.error("--slots must be at least 1")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # otherwise logs a line for every model call
    asyncio.run(serve(args))


async def serve(args: argparse.Namespace) -> None:
    # By default gRPC waits up to two minutes between reconnects, far longer than a lease lasts.
    options = [
        # The default of 4 MB can be less than one batch of long prompts. Those tasks would be leased
        # but never arrive.
        ("grpc.max_receive_message_length", -1),
        ("grpc.initial_reconnect_backoff_ms", 500),
        ("grpc.max_reconnect_backoff_ms", 5000),
        # Spread calls over every coordinator that is up, so losing one doesn't stop the worker.
        ("grpc.service_config", '{"loadBalancingConfig": [{"round_robin": {}}]}'),
    ]
    async with grpc.aio.insecure_channel(args.coordinator, options=options) as channel:
        worker = Worker(worker_pb2_grpc.WorkerServiceStub(channel), args.id, args.slots)
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, worker.stop)
        logging.info("worker %s using %s with %d slots", args.id, args.coordinator, args.slots)
        await worker.run()
        logging.info("worker %s stopped", args.id)


if __name__ == "__main__":
    main()
