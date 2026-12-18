# Single multi-stage Dockerfile for the Go services.
# Build one binary per service via the SERVICE build argument:
#   docker build -f deploy/Dockerfile --build-arg SERVICE=gateway ..
#   docker build -f deploy/Dockerfile --build-arg SERVICE=aggregator ..
# Keep this filename free of a .go suffix: Go tooling would treat it as a
# source file and `go vet ./...` would fail on it.
FROM golang:1.27-alpine AS build

ARG SERVICE=gateway
# A pipe separator makes the go command fall back on any error (a comma only
# falls back on 404/410). goproxy.cn is tried first for networks that cannot
# reach proxy.golang.org directly; override with --build-arg GOPROXY=... if
# your environment differs.
ARG GOPROXY=https://goproxy.cn|https://proxy.golang.org|direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src

# Cache module downloads separately from source changes.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/app ./cmd/${SERVICE}

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /out/app /usr/local/bin/app
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/app"]
