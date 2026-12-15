# syntax=docker/dockerfile:1

# fake-signals: the in-memory turf.Signals endpoint, for tests only
# (hack/e2e.sh), from the shared library at the version go.mod names. It is
# never published.
FROM --platform=$BUILDPLATFORM golang:1.27.5@sha256:69a66737734b5ce5a8fd0d5f4a6f2cfa052d4c5771d9617947b0603680551deb AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -o /out/fake-signals github.com/turfbuild/turf-watcher-go/cmd/fake-signals

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
LABEL org.opencontainers.image.title="fake-signals" \
      org.opencontainers.image.description="A test double of the Turf engine's turf.Signals endpoint, for tests" \
      org.opencontainers.image.source="https://github.com/turfbuild/turf-watcher-kubernetes" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/fake-signals /fake-signals
USER 65532:65532
ENTRYPOINT ["/fake-signals"]
