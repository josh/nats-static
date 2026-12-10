FROM golang:1.27-alpine@sha256:cf2fc05a29c7c40e7e14c6528ed5ca016d2b82daa1104c8004d9679589c7ed4d AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -mod=readonly -ldflags="-s -w" -o nats-static .

FROM scratch

COPY --from=builder /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=builder /src/nats-static /usr/local/bin/

LABEL org.opencontainers.image.source="https://github.com/josh/nats-static"
LABEL org.opencontainers.image.description="Serve static files from a NATS object store"
LABEL org.opencontainers.image.licenses="MIT"

ENTRYPOINT ["nats-static"]
