#!/bin/bash
# Déploiement Labo 07 sur la VM LXD (Ubuntu 22.04)
# Usage (sur la VM, en root) :
#   chmod +x scripts/vm-deploy-labo7.sh
#   ./scripts/vm-deploy-labo7.sh

set -e

LABO5_DIR="${LABO5_DIR:-/root/log430-labo5}"
LABO7_DIR="${LABO7_DIR:-/root/log430-labo7}"

DC="docker-compose"
if ! command -v docker-compose >/dev/null 2>&1; then
  DC="docker compose"
fi

recreate_service() {
  local dir="$1"
  local service="$2"
  cd "$dir"
  docker ps -a --filter "name=${service}" -q | xargs -r docker rm -f
  $DC build "$service"
  $DC up -d --no-deps --force-recreate "$service"
}

echo "==> Réseau Docker labo05-network"
docker network create labo05-network 2>/dev/null || true

for dir in "$LABO5_DIR" "$LABO7_DIR"; do
  if [ ! -d "$dir" ]; then
    echo "ERREUR: dossier manquant: $dir"
    exit 1
  fi
done

echo "==> Labo 5 — Store Manager + dépendances"
if [ ! -f "$LABO5_DIR/.env" ] && [ -f "$LABO5_DIR/.env.example" ]; then
  cp "$LABO5_DIR/.env.example" "$LABO5_DIR/.env"
fi
# Garantir KAFKA_HOST
grep -q '^KAFKA_HOST=' "$LABO5_DIR/.env" 2>/dev/null || echo 'KAFKA_HOST=kafka:9092' >> "$LABO5_DIR/.env"

cd "$LABO5_DIR"
$DC up -d mysql redis 2>/dev/null || true
recreate_service "$LABO5_DIR" store_manager
cd "$LABO5_DIR"
$DC up -d krakend 2>/dev/null || true

echo "==> Labo 6 — Jaeger (si présent, pour OTEL store_manager)"
if [ -d /root/log430-labo6 ]; then
  (cd /root/log430-labo6 && $DC up -d jaeger 2>/dev/null) || true
fi

echo "==> Labo 7 — Kafka + Coolriel"
if [ ! -f "$LABO7_DIR/.env" ] && [ -f "$LABO7_DIR/.env.example" ]; then
  cp "$LABO7_DIR/.env.example" "$LABO7_DIR/.env"
fi
mkdir -p "$LABO7_DIR/output"
cd "$LABO7_DIR"
docker ps -a --filter "name=kafka" -q | xargs -r docker rm -f
docker ps -a --filter "name=coolriel" -q | xargs -r docker rm -f
$DC build
$DC up -d

echo "==> État des conteneurs"
docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' | grep -E 'store_manager|coolriel|kafka|api-gateway|mysql|redis|jaeger' || docker ps

echo ""
echo "Tests rapides (depuis la VM) :"
echo "  curl -s http://localhost:5000/health-check"
echo "  docker logs coolriel --tail 30"
echo ""
echo "Déploiement terminé."
