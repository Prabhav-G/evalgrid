#!/bin/sh
# Generates the Python gRPC code from ../proto into src/evalgrid. Run it after changing the contract.
set -e
cd "$(dirname "$0")"
uv sync --quiet --no-install-project
uv run --no-sync python -m grpc_tools.protoc -I ../proto \
  --python_out=src --pyi_out=src --grpc_python_out=src ../proto/evalgrid/v1/worker.proto
