# Build stage
FROM golang:1.27-alpine AS builder

WORKDIR /app

COPY ./internal ./internal
COPY ./main.go ./main.go
COPY go.mod go.sum ./

RUN go mod download

RUN go build -ldflags="-s -w -buildid=" -trimpath -o gbfs-collector .

# Runtime stage
FROM alpine:latest

WORKDIR /app

# Copy only the binary from the builder stage
COPY --from=builder /app/gbfs-collector /app/gbfs-collector

CMD ["/app/gbfs-collector", "values.yaml"]