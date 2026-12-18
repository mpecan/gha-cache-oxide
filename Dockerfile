# syntax=docker/dockerfile:1.7
#
# Multi-stage build for gha-cache-oxide.
#
# Stage 1 — `rust:alpine` produces a fully-static binary against musl
# libc, so the runtime stage can be a distroless/static image. The
# `--mount=type=cache` directives keep the cargo registry and the
# `target/` dir out of the image while reusing them across builds —
# the binary is `cp`'d to /tmp before the layer ends so it survives
# the cache mount.
#
# Stage 2 — `gcr.io/distroless/static-debian13:nonroot` is ~2 MiB,
# has no shell, runs as the non-root UID 65532 by default, and matches
# the issue #20 brief verbatim. No HEALTHCHECK directive: distroless
# has no curl/wget/sh; the README's `curl /health` step is the
# acceptance-criteria probe instead.

# Both base images are pinned as literal `tag@digest` (multi-arch index
# digests, so amd64 and arm64 builds resolve the same release). The tag
# documents intent; the digest is what is pulled. Keep them literal —
# no ARG interpolation — so Dependabot can bump tag and digest together
# and a tag edit can never silently build against a stale digest.
#
# Builder tag matches `rust-toolchain.toml` (1.100.1).
FROM rust:1.100.1-alpine3.22@sha256:9a52186c6d74d6bd044a647fa5190ee9883b762e6b945f34be3c30abfdc3b94d AS builder

# musl-dev is the toolchain — the `rust:alpine` image already targets
# x86_64-unknown-linux-musl, but the C runtime headers aren't on the
# image by default (sqlx uses none, but pulling musl-dev keeps the
# build immune to future deps that bring in `cc`).
RUN apk add --no-cache musl-dev

# sccache, used by the release build below only when CI hands it S3
# credentials (see the build step). A static musl binary, checksum-pinned.
# Its own layer before the COPYs, so source changes don't re-download it.
ARG SCCACHE_VERSION=0.18.0
RUN set -eu; \
    case "$(uname -m)" in \
      x86_64)  arch=x86_64;  sum=45f1447fbe231e3037bde351ef70677dd212216c8d62ae7ca409fecc4d6acc89 ;; \
      aarch64) arch=aarch64; sum=2b3284d5da3b46a47dc4229e75bb7b88ac4aa99c8d754fb7d2f84997e5a4354a ;; \
      *) echo "no sccache build for $(uname -m)" >&2; exit 1 ;; \
    esac; \
    name="sccache-v${SCCACHE_VERSION}-${arch}-unknown-linux-musl"; \
    wget -qO /tmp/sccache.tgz "https://github.com/mozilla/sccache/releases/download/v${SCCACHE_VERSION}/${name}.tar.gz"; \
    echo "${sum}  /tmp/sccache.tgz" | sha256sum -c -; \
    tar -xzf /tmp/sccache.tgz -C /tmp; \
    install -m 0755 "/tmp/${name}/sccache" /usr/local/bin/sccache; \
    rm -rf /tmp/sccache.tgz "/tmp/${name}"; \
    sccache --version

WORKDIR /build

# Manifests + source. `clippy.toml` is harmless (lint-only) but copying
# it keeps the build context shape predictable. `.sqlx/` is not used by
# this project — sqlx queries are runtime-checked via `query_as`.
COPY Cargo.toml Cargo.lock clippy.toml ./
COPY src ./src
COPY migrations ./migrations
# `[[bench]]` in Cargo.toml (#43) declares `benches/protocol.rs`. Cargo
# parses every declared target during ANY build (even `--bin <name>`),
# so the file must exist on disk or the manifest fails to parse.
COPY benches ./benches
# Workspace member `orpc-server` (#77 Phase B refactor). The root
# Cargo.toml's `[workspace] members = ["crates/orpc-server"]` line
# triggers manifest resolution at parse time, so the sub-crate's
# `Cargo.toml` must be present even for a bin-only build.
COPY crates ./crates

# Optional sccache backed by S3. BuildKit cache mounts are never exported
# (a CI build starts with an empty `target/`), so without it every CI build
# recompiles every crate. It turns on only when both credentials arrive as
# BuildKit secrets AND SCCACHE_BUCKET is set:
#
#   docker buildx build \
#     --secret id=aws_access_key_id,env=AWS_ACCESS_KEY_ID \
#     --secret id=aws_secret_access_key,env=AWS_SECRET_ACCESS_KEY \
#     --build-arg SCCACHE_BUCKET=... --build-arg SCCACHE_ENDPOINT=... .
#
# Secrets never reach a layer or the cache key. A plain `docker build`
# passes neither, so it builds exactly as before. If the cache server cannot
# start, or S3 fails mid-build, the build falls back to plain rustc
# (SCCACHE_IGNORE_SERVER_IO_ERROR).
ARG SCCACHE_BUCKET=""
ARG SCCACHE_ENDPOINT=""
ARG SCCACHE_REGION=""
ARG SCCACHE_S3_USE_SSL=""
ARG SCCACHE_S3_KEY_PREFIX=""
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    --mount=type=secret,id=aws_access_key_id \
    --mount=type=secret,id=aws_secret_access_key \
    set -eu; \
    if [ -n "$SCCACHE_BUCKET" ] && [ -s /run/secrets/aws_access_key_id ] && [ -s /run/secrets/aws_secret_access_key ]; then \
      AWS_ACCESS_KEY_ID="$(cat /run/secrets/aws_access_key_id)"; \
      AWS_SECRET_ACCESS_KEY="$(cat /run/secrets/aws_secret_access_key)"; \
      export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY SCCACHE_IGNORE_SERVER_IO_ERROR=1; \
      for v in SCCACHE_ENDPOINT SCCACHE_REGION SCCACHE_S3_USE_SSL SCCACHE_S3_KEY_PREFIX; do \
        eval "[ -n \"\${$v}\" ]" || unset "$v"; \
      done; \
      if sccache --start-server; then export RUSTC_WRAPPER=sccache; \
      else echo "sccache did not start; building without it"; fi; \
    fi; \
    cargo build --release --locked --bin gha-cache-oxide; \
    if [ -n "${RUSTC_WRAPPER:-}" ]; then sccache --show-stats; sccache --stop-server > /dev/null; fi; \
    cp target/release/gha-cache-oxide /tmp/gha-cache-oxide

# Pre-seed the volume mount point so it inherits non-root ownership
# when Docker creates the named volume on first run. Without this,
# Docker creates `/var/lib/gha-cache` as `root:root 0755` and the
# UID 65532 nonroot user gets `EACCES` on `create_dir_all` /
# `cache.db` open. Distroless has no shell, so we can't `mkdir` in
# the runtime stage — seed it here and `COPY --chown` it across.
RUN mkdir -p /seed/gha-cache

# ----------------------------------------------------------------------

FROM gcr.io/distroless/static-debian13:nonroot@sha256:d62067879de890a1def9da0e7766b7d20810a5e5555cef8506b752437d7a3e88 AS runtime

COPY --from=builder /tmp/gha-cache-oxide /usr/local/bin/gha-cache-oxide
# `nonroot` resolves to UID 65532 via the distroless image's
# `/etc/passwd`. Numeric form would also work and is included as a
# comment for operators who customise the base image.
COPY --from=builder --chown=nonroot:nonroot /seed/gha-cache /var/lib/gha-cache

# Default port; the binary itself reads PORT (and every other knob)
# from the environment. Documented in `src/config/mod.rs`.
ENV PORT=3000
EXPOSE 3000

USER nonroot

ENTRYPOINT ["/usr/local/bin/gha-cache-oxide"]
