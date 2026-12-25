# syntax=docker/dockerfile:1

# --- build -------------------------------------------------------------------
FROM golang:1.22-alpine AS builder

WORKDIR /src

RUN apk add --no-cache git ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG VERSION=dev
ARG COMMIT=none
ARG BUILD_DATE=unknown

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags="-s -w \
      -X github.com/suhr25/chronicle/internal/version.Version=${VERSION} \
      -X github.com/suhr25/chronicle/internal/version.Commit=${COMMIT} \
      -X github.com/suhr25/chronicle/internal/version.BuildDate=${BUILD_DATE}" \
    -o /out/chronicle ./cmd/chronicle

# --- runtime -----------------------------------------------------------------
FROM alpine:3.20

RUN apk add --no-cache ca-certificates \
    && addgroup -S chronicle \
    && adduser -S -D -H -G chronicle chronicle \
    && mkdir -p /var/lib/chronicle \
    && chown chronicle:chronicle /var/lib/chronicle

COPY --from=builder /out/chronicle /usr/local/bin/chronicle

USER chronicle
WORKDIR /var/lib/chronicle

ENV CHRONICLE_STORAGE_DATA_DIR=/var/lib/chronicle \
    CHRONICLE_SERVER_HTTP_ADDR=:8080 \
    CHRONICLE_OTLP_GRPC_ADDR=:4317

EXPOSE 8080 4317

VOLUME ["/var/lib/chronicle"]

HEALTHCHECK --interval=10s --timeout=3s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1

ENTRYPOINT ["/usr/local/bin/chronicle"]
CMD ["serve"]
