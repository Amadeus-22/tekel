#!/usr/bin/env bash
# Deploys deploy/ to the public instance and restarts what changed.
# Usage: TEKEL_DEPLOY_HOST=user@host scripts/deploy-public.sh
# The server keeps only .env (secrets, TEKEL_VERSION, COMPOSE_FILE, COMPOSE_PROFILES)
# and caddy-sites/ (other sites served by the same proxy).
#
# Compose mounts single files (prometheus/rules.yml, caddy/Caddyfile, Grafana
# branding). rsync --inplace rewrites them without a new inode, so the running
# containers see the new content; Prometheus and Caddy then reload only when
# their own files changed (Grafana rereads its dashboards on its own).
set -euo pipefail
host="${TEKEL_DEPLOY_HOST:?set TEKEL_DEPLOY_HOST=user@host}"
dir="${TEKEL_DEPLOY_DIR:-tekel}"
cd "$(dirname "$0")/../deploy"
changed=$(rsync -a --inplace --delete-after --itemize-changes --exclude .env \
  docker-compose.yml compose.public.yml caddy grafana prometheus "$host:$dir/")
reload=""
if grep -q ' prometheus/' <<<"$changed"; then
  reload+=" && docker compose kill -s HUP prometheus"
fi
if grep -q ' caddy/' <<<"$changed"; then
  reload+=" && docker compose exec -T caddy caddy reload --config /etc/caddy/Caddyfile"
fi
ssh "$host" "cd $dir && docker compose config --quiet && docker compose pull --quiet && docker compose up -d --remove-orphans$reload"
echo "deployed${reload:+; reloaded:$reload}"
