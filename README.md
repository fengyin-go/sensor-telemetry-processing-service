# Sensor Telemetry Processing Service

This repository contains a backend service written in Go for accepting sensor frames, decoding payloads, maintaining stream checkpoints, routing batches to downstream sinks, and shutting down active processing sessions cleanly.

The project uses only the Go standard library. It exposes an HTTP health endpoint and keeps its processing components available as regular Go packages so they can be embedded in other services.

## Run

```bash
go run ./cmd/server
```

The server listens on `:8080` by default. Set `ADDR` to choose another address.

## Verify

```bash
go build ./...
go test ./...
```

## Packages

- `internal/model`: telemetry domain values and typed processing errors.
- `internal/store`: synchronized in-memory state, snapshots, checkpoints, and leases.
- `internal/codec`: payload decoding, reusable envelopes, and schema construction.
- `internal/delivery`: sink calls, retry classification, queues, and receipts.
- `internal/pipeline`: request lifecycle and cross-package processing workflows.
- `internal/transport`: HTTP transport for health and frame ingestion.
