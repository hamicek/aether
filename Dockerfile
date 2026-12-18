# Canonical Go image for aether (AE-064). Builds the aether runtime and the Go counter thrall,
# then runs a Go-only demo manifest on an embedded NATS. Thralls are just `cmd`, so a polyglot
# deployment (TS/Python thralls) builds its own image on top of the same idea - see the README
# "Deployment (Docker)" section for the recipe.

# ---- build stage ---------------------------------------------------------
FROM golang:1.23-bookworm AS build

# The toolchain in the base image already matches go.mod (1.23); never fetch a different one.
ENV GOTOOLCHAIN=local
WORKDIR /src

# Warm the module cache on the manifests before copying the full tree, so code-only edits do not
# re-download dependencies.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Static binaries (CGO off) so they run on a slim base without libc surprises.
RUN CGO_ENABLED=0 go build -o /out/aether       ./cmd/aether \
 && CGO_ENABLED=0 go build -o /out/counter-go   ./examples/counter

# ---- runtime stage -------------------------------------------------------
# debian-slim (not distroless/scratch) is the batteries-included default: it has the `sh` every
# thrall starts through, `procps` gives `ps` for debugging inside the container (the RSS/CPU metrics
# read /proc on Linux and do not need it), and `tini` is a real PID 1 that reaps orphaned
# grandchildren. A base without procps keeps the metrics; see the README.
FROM debian:bookworm-slim AS runtime

RUN apt-get update \
 && apt-get install -y --no-install-recommends procps tini \
 && rm -rf /var/lib/apt/lists/*

# Run as a non-root system user. /app must be writable: the lord writes .aether-endpoint there, and
# /app/data is where a mounted store_dir volume lands - a named volume inherits this directory's
# ownership on first use, so embedded persistence works without root.
RUN useradd --system --uid 10001 --home-dir /app aether \
 && mkdir -p /app/data

WORKDIR /app
COPY --from=build --chown=aether:aether /out/aether     /app/bin/aether
COPY --from=build --chown=aether:aether /out/counter-go /app/bin/counter-go
COPY --chown=aether:aether examples/counter/aether-docker.toml /app/aether-docker.toml
RUN chown -R aether:aether /app

USER aether

# tini as PID 1 reaps the grandchildren the lord does not Wait on directly: the thrall under a
# `sh -c <cmd>` (or under a launcher that does not exec it) when its parent dies first.
# Equivalent to `docker run --init`; baking it in means a plain `docker run` is already correct.
ENTRYPOINT ["/usr/bin/tini", "--"]

# SIGTERM (docker stop) reaches the lord, which drains within its 2s grace, inside Docker's 10s
# window. Override CMD to point at your own manifest.
CMD ["/app/bin/aether", "up", "-f", "/app/aether-docker.toml"]
