# Für Elisa – Enron Email Ingestion Service

A lightweight, concurrent email ingestion service written in Go. The application streams the Enron email dataset (over HTTP or from a local `.tar.gz` archive), extracts email headers without writing temporary files to disk, parses sender addresses concurrently, and exposes HTTP endpoints for starting and monitoring ingestion progress and retrieving top sender statistics.

## Features

- Streams and decompresses the Enron `.tar.gz` dataset on the fly without extracting ~500k files to disk.
- Supports both remote HTTP streaming (`POST /start`) and local archive ingestion (`POST /start-local`).
- Uses parallel GZIP decompression (`https://github.com/klauspost/pgzip`) and header-only bounded reads (`4 KB`) for low memory usage and high throughput.
- Processes emails concurrently using a configurable worker pool coordinated via `errgroup`.
- Parses email headers using Go's standard `net/mail` package.
- Each worker maintains its own local metrics accumulator to minimize lock contention.
- Accumulators periodically merge their results into a shared, thread-safe metrics collector.
- Remaining metrics are flushed when workers exit, including during cancellation.
- `/status` reports live ingestion progress, with a small batching delay.
- Skips malformed emails gracefully without interrupting the ingestion pipeline.
- Supports graceful shutdown and context-based cancellation.
- Supports containerized execution using Docker and Docker Compose.
- Tracks successfully processed and failed messages separately.

## Technology Stack

| Technology | Purpose |
|---|---|
| Go 1.27+ | Application implementation |
| `net/http` | HTTP API & routing (`ServeMux` method patterns) |
| `https://github.com/klauspost/pgzip` | Parallel multi-core GZIP decompression |
| `archive/tar` | Sequential TAR archive streaming |
| `net/mail` | RFC 5322 email header parsing |
| `golang.org/x/sync/errgroup` | Coordinated worker pool lifecycle & cancellation |
| `sync` | Thread-safe metrics collection (`RWMutex`) |
| Docker / Docker Compose | Containerization & local execution |

## Architecture

The application follows a bounded producer-consumer streaming architecture:

```text
                    HTTP API
                       |
                       v
                Ingestion Manager
                       |
                       v
          Archive Reader (HTTP or Local)
                       |
                       v
             pgzip (Parallel Decompress)
                       |
                       v
             TAR Reader (4 KB Header Cap)
                       |
                       v
                  Jobs Channel
                       |
             +---------+---------+
             |         |         |
             v         v         v
           Worker  Worker  ... Worker
             |         |         |
             v         v         v
          Parser    Parser    Parser
             |         |         |
             v         v         v
        Local Acc. Local Acc. Local Acc.
             |         |         |
             +---------+---------+
                       |
                Periodic Merge
                       |
                       v
                Metrics Collector
                       |
             +---------+---------+
             |                   |
             v                   v
          /status           /top-senders
```

### Processing Workflow

1. A client triggers ingestion via `POST /start` (remote URL) or `POST /start-local` (local archive).
2. The `Ingestion Manager` validates that no job is currently running (`409 Conflict` if active), resets metrics, and launches the pipeline asynchronously.
3. The archive stream is wrapped in `pgzip` for parallel multi-core decompression and fed into a sequential `tar.Reader`.
4. For each regular file entry, only the first **4 KB** is read and dispatched to a buffered `jobs` channel.
5. A configurable pool of workers consumes jobs concurrently, extracts and normalizes the `From` address via `net/mail`, and records successful parses in worker-local accumulators.
6. Each worker periodically merges its accumulated metrics into the shared collector. This reduces contention on the collector's mutex while keeping status updates reasonably fresh.
7. When a worker exits, it flushes any remaining accumulated metrics, ensuring partial results are preserved even if ingestion is cancelled.
8. Once all entries are processed and workers have finished, the manager transitions the ingestion state to `completed`. Unrecoverable stream/archive errors result in `failed`, while graceful shutdown or cancellation results in `cancelled`.

### Concurrency & Lifecycle States

- **Sequential TAR + Parallel Workers:** `archive/tar` is read by a single producer goroutine because `tar.Reader` is not concurrency-safe. Email parsing runs across `WORKER_COUNT` parallel goroutines.
- **Bounded Pipeline:** The buffered jobs channel limits the number of email contents waiting for processing, helping control memory usage.
- **Worker-local Metrics:** Each worker updates its own accumulator without acquiring a shared lock for every email. Periodic merges update the shared collector.
- **Fault Tolerance:** Malformed messages or missing `From` headers are skipped without aborting the ingestion pipeline.
- **Cancellation:** Context cancellation stops ingestion and workers flush their remaining metrics before exiting.
- **Lifecycle States:** `idle` → `running` → `completed` | `failed` | `cancelled`.

## Performance & Benchmarks

Tested locally inside Docker on a **MacBook Neo (6-core Apple Silicon, 8 GB unified RAM)** against the full Enron dataset (~443 MB compressed / ~517,400 messages):

| Optimization Stage | Local Archive Runtime | Throughput | Notes |
|---|---|---|---|
| Baseline (`compress/gzip` + full body read) | ~10.0s | ~51,700 emails/sec | Single-threaded gzip decompression bottleneck |
| **Optimized (`pgzip` + 4 KB header cap, 8 workers)** | **~5.0s** | **~103,400 emails/sec** | **2x speedup** via multi-core decompression & bounded header reads |

*(Note: When ingesting over the internet via `POST /start`, end-to-end runtime is network-bound—for example, ~75–80 seconds on a 49 Mbps connection—while CPU and memory overhead remain minimal.)*

## Dataset

Default dataset URL:

`https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz`

You can also place a local copy at `./data/enron_mail.tar.gz` (or configure `DATASET_PATH`) and trigger `POST /start-local` for offline testing.

## Getting Started

### Prerequisites

- Go 1.27.4 or newer
- Docker and Docker Compose (optional, for containerized execution)

### Running Locally with Go

```bash
git clone <repository-url>
cd forelisa
go mod download
go run ./cmd/server
```

The server listens on `http://localhost:8080` by default.

### Running with Docker Compose

Build and start the service:

```bash
docker compose up --build
```

Follow logs:

```bash
docker compose logs -f
```

Stop the service:

```bash
docker compose down
```

## Configuration

Configure the service using environment variables:

| Variable | Description | Default |
|---|---|---|
| `SERVER_ADDRESS` | HTTP server listening address | `:8080` |
| `DATASET_URL` | Remote URL of the Enron `.tar.gz` dataset | `https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz` |
| `DATASET_PATH` | Local filesystem path for `/start-local` | `./data/enron_mail.tar.gz` |
| `WORKER_COUNT` | Number of concurrent email-processing workers | `4` |

## REST API

### Start Remote Ingestion

`POST /start`

Starts asynchronous ingestion from `DATASET_URL`.

```bash
curl -X POST http://localhost:8080/start
```

- **202 Accepted:** Ingestion started.
- **409 Conflict:** Ingestion is already running.
- **503 Service Unavailable:** The service is shutting down.

### Start Local Ingestion

`POST /start-local`

Starts asynchronous ingestion from `DATASET_PATH` on the local filesystem.

```bash
curl -X POST http://localhost:8080/start-local
```

- **202 Accepted:** Ingestion started.
- **409 Conflict:** Ingestion is already running.
- **503 Service Unavailable:** The service is shutting down.

### Get Ingestion Status

`GET /status`

Returns the current lifecycle state, whether ingestion has finished,
the number of successfully processed messages, and the number of
messages that failed parsing.

```bash
curl http://localhost:8080/status
```

Example response (in progress):

```json
{
  "status": "running",
  "finished": false,
  "processed_messages": 142850
}
```

The processed count is updated periodically as worker-local metrics are merged into the shared collector.

Example response (completed):

```json
{
  "status": "completed",
  "finished": true,
  "processed_messages": 517401,
  "failed_messages": 30
}
```

Example response (failed):

```json
{
  "status": "failed",
  "finished": true,
  "processed_messages": 10530,
  "error": "download failed: 503 Service Unavailable"
}
```

Example response (cancelled):

```json
{
  "status": "cancelled",
  "finished": true,
  "processed_messages": 10530
}
```

`processed_messages` counts messages whose sender address was successfully
parsed. `failed_messages` counts messages that could not be parsed.
Failed messages do not interrupt ingestion. Archive and download errors
are reported through the ingestion lifecycle state and `error` field,
not through `failed_messages`.

### Get Top 10 Senders

`GET /top-senders`

Returns the 10 senders with the highest message counts, sorted descending.

```bash
curl http://localhost:8080/top-senders
```

Example response:

```json
[
  {
    "Key": "kay.mann@enron.com",
    "Value": 16735
  },
  {
    "Key": "vince.kaminski@enron.com",
    "Value": 14368
  }
]
```

## Project Structure

```text
forelisa/
├── cmd/
│   └── server/
│       └── main.go              # Entry point & HTTP server setup
├── internal/
│   ├── api/
│   │   ├── api.go               # HTTP router & endpoint registration
│   │   ├── api_test.go          # HTTP handler integration tests
│   │   ├── handlers.go          # Request handlers (/start, /status, /top-senders)
│   │   └── response.go          # API response models
│   ├── config/
│   │   └── config.go            # Environment variable configuration loader
│   ├── email/
│   │   └── parser.go            # RFC 5322 header parser & address normalization
│   ├── helpers/
│   │   └── sorters.go           # Deterministic map sorting utilities
│   ├── ingestion/
│   │   ├── downloader.go        # HTTP & local archive stream openers (pgzip)
│   │   ├── ingestion_test.go    # Unit & concurrency lifecycle tests
│   │   ├── manager.go           # Ingestion state machine & job orchestration
│   │   └── worker.go            # TAR producer & errgroup worker pool
│   └── metrics/
│       ├── collector.go         # Worker accumulators and shared metrics collector
│       └── models.go            # Metrics data structures
│   ├── testutil/
│   │   └── archive.go           # Shared synthetic TAR archive test helper
├── Dockerfile
├── docker-compose.yml
├── go.mod
├── go.sum
└── README.md
```

## Development & Testing

Format code:

```bash
gofmt -w .
```

Run unit and integration tests with the Go race detector:

```bash
go test -v -race ./...
```
