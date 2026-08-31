# Multi-stage build shared by all five Go services.
# The service to build is selected with --build-arg SERVICE=<name>.

FROM golang:1.24-alpine AS builder

ARG SERVICE
ARG VERSION=dev

WORKDIR /src

RUN apk add --no-cache ca-certificates git

# Dependencies are cached in their own layer so code changes rebuild fast.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN test -n "$SERVICE" || { echo "SERVICE build-arg is required"; exit 1; }

RUN CGO_ENABLED=0 GOOS=linux go build \
      -trimpath \
      -ldflags "-s -w -X main.version=${VERSION}" \
      -o /out/service ./cmd/${SERVICE}

FROM alpine:3.20 AS runtime

RUN apk add --no-cache ca-certificates tzdata wget && \
    adduser -D -u 10001 crawler

COPY --from=builder /out/service /usr/local/bin/service

USER crawler
WORKDIR /home/crawler

EXPOSE 8080 9100

ENTRYPOINT ["/usr/local/bin/service"]
