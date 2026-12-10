
# Build stage
FROM golang:1.27.4-alpine AS builder

WORKDIR /app

# Download dependencies first (better build caching)
COPY go.mod go.sum ./
RUN go mod download

# Copy source code
COPY . .

# Build executable
RUN CGO_ENABLED=0 GOOS=linux go build -o /server ./cmd/server

# Runtime stage
FROM alpine:3.22

WORKDIR /app

COPY --from=builder /server ./server

EXPOSE 8080

CMD ["./server"]
