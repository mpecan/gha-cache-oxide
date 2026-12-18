#!/bin/sh
# Smoke-tests a gha-cache-oxide image: starts it with the docker-compose
# settings (filesystem storage + sqlite on the container's volume) and
# waits up to 30 seconds for /health to answer. Used by the Docker
# workflow on PR builds (loaded image) and main pushes (pulled index).
#
# Usage: docker-smoke.sh <image reference>
set -eu

image="${1:?usage: docker-smoke.sh <image reference>}"

docker run -d --name cache-server -p 3000:3000 \
  -e API_BASE_URL=http://localhost:3000 \
  -e STORAGE_DRIVER=filesystem \
  -e STORAGE_FILESYSTEM_PATH=/var/lib/gha-cache/storage \
  -e DB_DRIVER=sqlite \
  -e DB_SQLITE_PATH=/var/lib/gha-cache/cache.db \
  -e LOG_FORMAT=json \
  "$image"

for _ in $(seq 1 30); do
  if curl -fsS http://localhost:3000/health >/dev/null 2>&1; then
    echo "smoke test passed"
    docker logs cache-server
    exit 0
  fi
  sleep 1
done

echo "smoke test FAILED: container did not report healthy in 30s"
docker logs cache-server
exit 1
