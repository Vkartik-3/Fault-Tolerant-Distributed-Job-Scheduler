#!/usr/bin/env bash
# Builds every image and packs them with the files the VM needs.
#   deploy/gcp/bundle.sh <output.tar> <commit>
# POSTGRES_* must be set because docker-compose.yml requires them; they are not
# written to the bundle.
set -euo pipefail
out=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
commit=$2
cd "$(dirname "$0")/../.."
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT

docker compose --profile bench build
docker compose --profile bench config --images | sort -u | xargs docker save | gzip -1 > "$tmp/images.tar.gz"
mkdir "$tmp/scripts"
cp docker-compose.yml "$tmp/"
cp scripts/bench.sh "$tmp/scripts/"
echo "$commit" > "$tmp/COMMIT"
tar -cf "$out" -C "$tmp" .
