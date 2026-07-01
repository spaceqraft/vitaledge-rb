#!/usr/bin/env bash
# Regenerate Ruby gRPC stubs from the VitalEdge proto definitions.
# Run from the vitaledge-rb repository root.
set -euo pipefail

grpc_tools_ruby_protoc \
    -I protos \
    --ruby_out=lib \
    --grpc_out=lib \
    ddl.proto

grpc_tools_ruby_protoc \
    -I protos \
    --ruby_out=lib \
    --grpc_out=lib \
    dml.proto
