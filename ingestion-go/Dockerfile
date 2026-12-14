FROM golang:1.25-alpine AS builder

ENV GOTOOLCHAIN=local
WORKDIR /src
COPY ingestion-go/go.mod ingestion-go/go.sum* ./
RUN go mod download
COPY ingestion-go/ ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/rodalies-producer ./cmd/producer

FROM alpine:3.21
RUN adduser -D -u 10001 rodalies && apk add --no-cache ca-certificates tzdata
WORKDIR /app
COPY --from=builder /out/rodalies-producer /app/rodalies-producer
COPY contracts /contracts
COPY schemas /schemas
COPY data/replay /data/replay

ENV CONTRACTS_DIR=/contracts \
    SCHEMAS_DIR=/schemas \
    REPLAY_DIR=/data/replay

USER rodalies
ENTRYPOINT ["/app/rodalies-producer"]
