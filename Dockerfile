FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvnode ./cmd/kvnode
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/kvctl ./cmd/kvctl

FROM alpine:3.21
RUN adduser -D -u 10001 appuser && mkdir -p /data && chown appuser:appuser /data
COPY --from=builder /out/kvnode /usr/local/bin/kvnode
COPY --from=builder /out/kvctl /usr/local/bin/kvctl
USER appuser
EXPOSE 50051 7000
ENTRYPOINT ["kvnode"]
