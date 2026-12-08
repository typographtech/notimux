# syntax=docker/dockerfile:1
# notimux self-host image: one static binary (modernc SQLite is pure Go,
# so CGO_ENABLED=0 works) + a /data volume holding everything persistent
# (SQLite DB, JetStream store, and the key file — pinned next to the DB
# by the entrypoint, per issue #7: the key must live with the data).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/notimux ./cmd/notimux

FROM alpine:3.21
COPY --from=build /out/notimux /usr/local/bin/notimux
VOLUME /data
EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=3s --start-period=2s \
    CMD wget -qO- http://127.0.0.1:8080/healthz >/dev/null || exit 1
ENTRYPOINT ["notimux", "serve", \
    "--db", "/data/notimux.db", \
    "--jsdir", "/data/jetstream", \
    "--secret-key-file", "/data/notimux.db.key"]
