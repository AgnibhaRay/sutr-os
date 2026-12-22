# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder
ENV GOTOOLCHAIN=auto CGO_ENABLED=0
WORKDIR /src

RUN apk add --no-cache ca-certificates git
COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN go build -trimpath -ldflags="-s -w" -o /out/api ./cmd/api \
 && go build -trimpath -ldflags="-s -w" -o /out/worker ./cmd/worker \
 && go build -trimpath -ldflags="-s -w" -o /out/sim ./cmd/sim

FROM alpine:3.21
RUN apk add --no-cache ca-certificates tzdata curl
WORKDIR /app
COPY --from=builder /out/api /out/worker /out/sim /usr/local/bin/

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/api"]
