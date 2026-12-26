#!/usr/bin/env bash
# One-time bootstrap for an Ubuntu 24.04 VM (e.g. a GCE instance) that runs
# the recorder stack. Run as root on the VM:
#
#   sudo bash vm-bootstrap.sh
#
# Installs Docker Engine + Compose plugin and clones the repository into
# APP_DIR at REPO_REF. The R2 credentials are NOT handled here: copy .env
# into APP_DIR separately (chmod 600), then run `docker compose up -d --build`.
set -euo pipefail

REPO_URL="${REPO_URL:-https://github.com/mafio7nik/polymarket-5m-recorder.git}"
REPO_REF="${REPO_REF:-main}"
APP_DIR="${APP_DIR:-/opt/polymarket-5m-recorder}"

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends ca-certificates curl git

if ! command -v docker >/dev/null 2>&1; then
  curl -fsSL https://get.docker.com | sh
fi
systemctl enable --now docker

if [ ! -d "$APP_DIR/.git" ]; then
  git clone "$REPO_URL" "$APP_DIR"
fi
cd "$APP_DIR"
git fetch --quiet origin
git checkout --quiet "$REPO_REF"
git reset --quiet --hard "$REPO_REF"

echo "bootstrap done: $APP_DIR at $(git rev-parse --short HEAD) ($(git rev-parse --abbrev-ref HEAD))"
docker --version
docker compose version
