FROM golang:1.26-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o qbit ./cmd/qbit

FROM alpine:3.21
RUN apk add --no-cache ca-certificates

WORKDIR /app
RUN mkdir -p /data /downloads
COPY --from=builder /app/qbit .

EXPOSE 8080 6881
ENTRYPOINT ["./qbit"]
CMD ["--port", "8080", "--listen-port", "6881", "--download-dir", "/downloads", "--db-path", "/data/qbit.db"]
