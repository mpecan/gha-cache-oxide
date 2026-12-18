#!/bin/sh
# Runs a cargo command in the Dockerfile's builder, through sccache when
# CI hands it S3 credentials, otherwise as is.
#
# sccache turns on only when both credentials arrive as BuildKit secrets
# (/run/secrets/aws_access_key_id, /run/secrets/aws_secret_access_key) AND
# SCCACHE_BUCKET is set. Secrets never reach a layer or the cache key. If
# the cache server cannot start, or S3 fails mid-build, the build falls
# back to plain rustc (SCCACHE_IGNORE_SERVER_IO_ERROR).
#
# Usage: with-sccache.sh cargo <args...>
set -eu

if [ -n "${SCCACHE_BUCKET:-}" ] \
  && [ -s /run/secrets/aws_access_key_id ] \
  && [ -s /run/secrets/aws_secret_access_key ]; then
  AWS_ACCESS_KEY_ID="$(cat /run/secrets/aws_access_key_id)"
  AWS_SECRET_ACCESS_KEY="$(cat /run/secrets/aws_secret_access_key)"
  export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY SCCACHE_IGNORE_SERVER_IO_ERROR=1
  # An empty build arg is still set; sccache treats an empty endpoint or
  # region as a value, so drop the empty ones.
  for v in SCCACHE_ENDPOINT SCCACHE_REGION SCCACHE_S3_USE_SSL SCCACHE_S3_KEY_PREFIX; do
    eval "[ -n \"\${$v:-}\" ]" || unset "$v"
  done
  if sccache --start-server; then
    export RUSTC_WRAPPER=sccache
  else
    echo "sccache did not start; building without it"
  fi
fi

"$@"

if [ -n "${RUSTC_WRAPPER:-}" ]; then
  sccache --show-stats
  sccache --stop-server > /dev/null
fi
