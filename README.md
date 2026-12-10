# Für Elisa – Enron Email Ingestion Service

A lightweight, concurrent email ingestion service written in Go. The application downloads the Enron email dataset, extracts individual emails from a TAR.GZ archive, parses sender information and exposes HTTP endpoints for starting and monitoring ingestion progress and retrieving sender statistics.

## Features

- Downloads and streams the Enron email dataset.
- Extracts emails from a TAR.GZ archive without extracting the entire archive to disk.
- Processes emails concurrently using a configurable worker pool.
- Parses email headers using Go's standard `net/mail` package.
- Aggregates email counts per sender.
- Handles malformed emails without interrupting the entire ingestion process.
- Exposes a REST API for starting and monitoring ingestion.
- Supports containerized execution using Docker Compose.

## Technology Stack

| Technology | Purpose |
|---|---|
| Go | Application implementation |
| `net/http` | HTTP API |
| `archive/tar` | TAR archive processing |
| `compress/gzip` | GZIP decompression |
| `net/mail` | Email header parsing |
| `sync` | Thread-safe metrics collection |
| `errgroup` | Coordinating concurrent goroutines |
| Docker | Containerization |
| Docker Compose | Local execution |

The implementation primarily uses Go's standard library to keep the application lightweight and minimize external dependencies.

## Architecture

The application follows a producer-consumer architecture.

```text
                    HTTP API
                       |
                       v
                Ingestion Manager
                       |
                       v
                Archive Downloader
                       |
                       v
                 TAR Reader
                       |
                       v
                  Jobs Channel
                       |
             +---------+---------+
             |         |         |
             v         v         v
           Worker  Worker  ... Worker
             |         |         |
             +---------+---------+
                       |
                       v
                Email Parser
                       |
                       v
                Metrics Collector
                       |
             +---------+---------+
             |                   |
             v                   v
          /status           /top-senders
```

### Processing workflow

1. A client sends a `POST /start` request.
2. The ingestion manager starts ingestion asynchronously.
3. The application downloads the dataset and opens the compressed TAR archive.
4. A single TAR reader iterates through archive entries sequentially.
5. Email contents are submitted to a buffered jobs channel.
6. A configurable number of workers consume jobs concurrently.
7. Workers parse email headers and extract sender addresses.
8. Successfully parsed emails are recorded in the thread-safe metrics collector.
9. When the archive has been processed, workers finish and the manager updates the ingestion state.

The TAR reader operates sequentially because a TAR reader should not be accessed concurrently. Parallelism is introduced at the email-processing stage instead.

### Concurrency and error handling

The application uses a bounded worker pool and buffered channel to control concurrent processing and avoid loading the entire dataset into memory.

Malformed emails and invalid sender addresses are skipped rather than terminating ingestion. Errors related to downloading, archive reading or unexpected processing failures are propagated to the ingestion manager.

The ingestion lifecycle has four states:

- `idle`
- `running`
- `completed`
- `failed`

Metrics are protected by a mutex to ensure safe concurrent updates from multiple workers.

## Dataset

The application uses the Enron Email Dataset:

https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz

The dataset is downloaded automatically when ingestion starts.

## Getting Started

### Prerequisites

- Go 1.22 or newer
- Docker and Docker Compose (for containerized execution)

### Running locally with Go

Clone the repository:

```bash
git clone <repository-url>
cd forelisa
```

Download dependencies:

```bash
go mod download
```

Run the application:

```bash
go run ./cmd/server
```

The API will be available at:

```text
http://localhost:8080
```

### Running with Docker Compose

Build and start the application:

```bash
docker compose up --build
```

Follow application logs:

```bash
docker compose logs -f forelisa
```

Stop the application:

```bash
docker compose down
```

## Configuration

Application settings can be configured through environment variables.

| Variable | Description | Default |
|---|---|---|
| `SERVER_ADDRESS` | HTTP server listening address | `:8080` |
| `DATASET_URL` | URL of the Enron dataset | Enron dataset URL |
| `WORKER_COUNT` | Number of concurrent email-processing workers | `4` |

Example:

```env
SERVER_ADDRESS=:8080
DATASET_URL=https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz
WORKER_COUNT=4
```

## REST API

### Start ingestion

`POST /start`

Starts asynchronous ingestion of the Enron dataset.

Example:

```bash
curl -X POST http://localhost:8080/start
```

Successful response:

```text
Ingestion started
```

Returns HTTP `202 Accepted`.

If ingestion is already running, the API returns HTTP `409 Conflict`.

### Get ingestion status

`GET /status`

Returns the current ingestion state and the number of successfully processed emails.

Example:

```bash
curl http://localhost:8080/status
```

Example response:

```json
{
  "status": "running",
  "processed_messages": 10530
}
```

When ingestion fails, the response also includes an error message:

```json
{
  "status": "failed",
  "processed_messages": 10530,
  "error": "example error message"
}
```

### Get top senders

`GET /top-senders`

Returns the ten senders with the highest number of successfully processed emails, ordered by message count.

Example:

```bash
curl http://localhost:8080/top-senders
```

## Project Structure

```text
forelisa/
├── cmd/
│   └── server/
│       └── main.go
├── internal/
│   ├── api/
│   │   ├── api.go
│   │   └── handlers.go
│   ├── config/
│   │   └── config.go
│   ├── email/
│   │   └── parser.go
│   ├── helpers/
│   │   └── ...
│   ├── ingestion/
│   │   ├── manager.go
│   │   └── ...
│   └── metrics/
│       ├── collector.go
│       └── models.go
├── Dockerfile
├── docker-compose.yml
├── go.mod
├── go.sum
└── README.md
```

### Package responsibilities

| Package | Responsibility |
|---|---|
| `cmd/server` | Application entry point and dependency initialization |
| `internal/api` | HTTP routes and request handlers |
| `internal/config` | Application configuration |
| `internal/email` | Email parsing and sender extraction |
| `internal/ingestion` | Downloading, archive processing and worker coordination |
| `internal/metrics` | Thread-safe processing statistics |
| `internal/helpers` | Shared utility functions |

## Development

Format the code:

```bash
gofmt -w .
```

Run tests:

```bash
go test ./...
```

Run tests with the race detector:

```bash
go test -race ./...
```

Build the application:

```bash
go build ./...
```

## Design Decisions

### Why Go?

Go provides a straightforward concurrency model through goroutines and channels. This makes it well suited for a workload involving sequential archive reading and concurrent processing of independent email messages.

### Why a worker pool?

A bounded worker pool provides controlled concurrency without creating an unbounded number of goroutines. The number of workers can be adjusted through configuration.

### Why in-memory metrics?

The requirements focus on processing a dataset and exposing aggregated results. An in-memory collector avoids introducing unnecessary infrastructure such as a database or message broker.

### Why not Kafka or Kubernetes?

For this workload, a single containerized service with a worker pool is sufficient. Introducing distributed messaging or orchestration would add operational complexity without providing a meaningful benefit for the current requirements.

## Limitations

- Metrics are stored in memory and are lost when the application restarts.
- Only one ingestion process is intended to run at a time.
- The service currently processes one dataset per ingestion run.
- Malformed emails are skipped rather than repaired.
- The service is designed as a local, single-instance application rather than a distributed ingestion platform.

## License

This project was created as a software engineering assignment. Dataset ownership and usage are subject to the original dataset's terms.
