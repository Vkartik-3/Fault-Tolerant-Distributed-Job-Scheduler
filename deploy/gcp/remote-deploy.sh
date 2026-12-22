#!/usr/bin/env bash
# Runs on the VM as root. Reads the .env contents on stdin.
#   remote-deploy.sh <bundle.tar> <install-dir>
set -euo pipefail
bundle=$1 dir=$2

# On a new VM the startup script may still be installing Docker.
for _ in $(seq 60); do docker compose version >/dev/null 2>&1 && break; sleep 5; done

mkdir -p "$dir"
(umask 077; cat > "$dir/.env")
tar -xf "$bundle" -C "$dir"
rm -f "$bundle"
cd "$dir"
docker load < images.tar.gz
rm -f images.tar.gz
docker compose up -d --no-build --remove-orphans --wait --wait-timeout 180
docker image prune -f >/dev/null
echo "deployed $(cat COMMIT)"
