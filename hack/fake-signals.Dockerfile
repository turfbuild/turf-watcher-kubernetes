# syntax=docker/dockerfile:1

# fake-signals: the in-memory turf.Signals endpoint, for tests only
# (hack/e2e.sh). It is never published.
FROM --platform=$BUILDPLATFORM golang:1.27.4@sha256:6c84d962396dfb090cedb41e7ec9e9f979888641bb159a317a2bcb11c4f99bd5 AS build
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY watcher ./watcher
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -o /out/fake-signals ./watcher/signalstest/cmd/fake-signals

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
LABEL org.opencontainers.image.title="fake-signals" \
      org.opencontainers.image.description="A test double of the Turf engine's turf.Signals endpoint, for tests" \
      org.opencontainers.image.source="https://github.com/turfbuild/turf-watcher-kubernetes" \
      org.opencontainers.image.licenses="Apache-2.0"
COPY --from=build /out/fake-signals /fake-signals
USER 65532:65532
ENTRYPOINT ["/fake-signals"]
