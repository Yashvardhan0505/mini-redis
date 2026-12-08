FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /mini-redis ./cmd/mini-redis && mkdir /data

# Just the static binary: no shell, no package manager, nothing to patch.
FROM scratch
COPY --from=build /mini-redis /mini-redis
COPY --from=build --chown=65532:65532 /data /data
USER 65532:65532
EXPOSE 6379
# All interfaces inside the container, so the port can be published;
# compose.yaml publishes it on the host's localhost only (there is no password).
ENTRYPOINT ["/mini-redis", "-addr", ":6379"]
CMD ["-aof", "/data/appendonly.aof"]
