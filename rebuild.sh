#!/usr/bin/env bash
# Reconstruye la imagen y recrea head, workers, gateway y API (los comandos del README).
# Todos los nodos deben correr el MISMO codigo: por eso se recrean todos juntos.
#
#   ./rebuild.sh              build + recrear todo
#   ./rebuild.sh --dev        igual, pero montando ./src en /app/src (ver abajo)
#   ./rebuild.sh --restart    solo `docker restart` (sin build ni recrear; requiere haber
#                             creado los contenedores antes con --dev)
#   ./rebuild.sh --no-build   recrear con la imagen actual (sin docker build)
#   WORKERS=3 ./rebuild.sh    numero de workers (por defecto 1)
#
# Con --dev, un cambio en src/ solo necesita `./rebuild.sh --restart`. Los cambios en web/
# siguen pidiendo build (el front se compila dentro de la imagen).
# Ojo: reiniciar vacia la cache de tareas y los jobs (viven en memoria del actor).
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=evil-builder:latest
NET=ci-net
WORKERS=${WORKERS:-1}
DEV=0; BUILD=1; RESTART=0
for arg in "$@"; do
  case "$arg" in
    --dev) DEV=1 ;;
    --no-build) BUILD=0 ;;
    --restart) RESTART=1 ;;
    -h|--help) sed -n '2,13p' "$0"; exit 0 ;;
    *) echo "opcion desconocida: $arg" >&2; exit 2 ;;
  esac
done

workers=(); for i in $(seq 1 "$WORKERS"); do workers+=("ray-worker-$i"); done
all=(ray-head "${workers[@]}" ci-gateway ci-api)

if [ "$RESTART" = 1 ]; then
  # Orden: head primero; los demas se unen a el.
  docker restart ray-head >/dev/null
  wait_head=1
else
  wait_head=1
  if [ "$BUILD" = 1 ]; then
    echo "==> docker build"
    docker build -t "$IMAGE" .
  fi

  echo "==> recreando contenedores (solo los de este proyecto)"
  docker rm -f "${all[@]}" >/dev/null 2>&1 || true
  docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null

  mount=(); [ "$DEV" = 1 ] && mount=(-v "$PWD/src:/app/src")

  docker run -d --name ray-head --network "$NET" --shm-size=1g -p 8265:8265 \
    -e NODE_NAME=ray-head ${mount[@]+"${mount[@]}"} "$IMAGE" \
    ray start --head --port=6379 --ray-client-server-port=10001 \
    --dashboard-host=0.0.0.0 --num-cpus=0 --block >/dev/null
fi

echo "==> esperando al head"
for _ in $(seq 1 30); do
  docker exec ray-head ray status >/dev/null 2>&1 && break
  sleep 1
done
docker exec ray-head ray status >/dev/null 2>&1 || { echo "el head no arranco" >&2; exit 1; }

if [ "$RESTART" = 1 ]; then
  docker restart "${workers[@]}" ci-gateway ci-api >/dev/null
else
  for w in "${workers[@]}"; do
    docker run -d --name "$w" --network "$NET" --shm-size=1g --cpus=2 --memory=2g \
      -e NODE_NAME="$w" ${mount[@]+"${mount[@]}"} "$IMAGE" \
      ray start --address=ray-head:6379 --num-cpus=2 --block >/dev/null
  done

  docker run -d --name ci-gateway --network "$NET" --shm-size=1g \
    -e NODE_NAME=ci-gateway -e RAY_ADDRESS=auto ${mount[@]+"${mount[@]}"} "$IMAGE" \
    sh -c "ray start --address=ray-head:6379 --num-cpus=0 && tail -f /dev/null" >/dev/null

  docker run -d --name ci-api --network "$NET" --shm-size=1g -p 8000:8000 \
    -e NODE_NAME=ci-api -e CI_HTTP_HOST=0.0.0.0 -e RAY_ADDRESS=auto \
    ${mount[@]+"${mount[@]}"} "$IMAGE" \
    sh -c "ray start --address=ray-head:6379 --num-cpus=0 && python -m gateway.http_api" >/dev/null
fi

echo "==> listo"
docker ps --filter "network=$NET" --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'
echo "API/web: http://localhost:8000   Dashboard Ray: http://localhost:8265"
