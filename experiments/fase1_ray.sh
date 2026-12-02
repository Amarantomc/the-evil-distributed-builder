#!/usr/bin/env bash
# Experimento inicial de la Fase 1: que hace el runtime de Ray cuando algo va mal.
#
# Levanta un cluster AISLADO (contenedores exp-*, red exp-net, sin puertos al host), corre
# E0..E7 y deja la evidencia en docs/fase1/evidencia/. Al acabar borra SOLO los contenedores
# exp-* (KEEP=1 para conservarlos). Docker necesita ~3 GB libres: para antes otro cluster.
#
#   ./experiments/fase1_ray.sh                 # todo (~6 min)
#   ONLY="E1 E4" ./experiments/fase1_ray.sh    # solo algunos
#
#   E0  reparto de tareas entre nodos y envio idempotente (client_request_id)
#   E1  8 envios concurrentes contra 4 slots de CPU (saturacion y cola)
#   E1b (observado, no se repite aqui) 8 procesos `ci` a la vez: Ray mata al coordinador por OOM
#   E2  tarea que pide mas CPU de las que tiene cualquier nodo
#   E3  el comando mata a su proceso worker (el nodo sigue vivo)
#   E4  se cae un nodo entero en mitad de una tarea
#   E5  tarea fijada (--pin) a un nodo muerto
#   E6  muere el coordinador (actor JobManager) con un job terminado y otro en curso
#   E7  el resultado se confirma pero se pierde el ACK (CI_FAULT_DROP_ACK=1)
set -uo pipefail
cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-evil-builder:exp}
NET=exp-net
HEAD=exp-head; W1=exp-w1; W2=exp-w2; GW=exp-gw
OUT=docs/fase1/evidencia
ONLY=${ONLY:-"E0 E1 E2 E3 E4 E5 E6 E7"}
TMP=$(mktemp -d)
mkdir -p "$OUT"
LOG="$OUT/experimento.log"
: > "$LOG"

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$LOG"; }
now() { python3 -c 'import time; print(f"{time.time():.2f}")'; }
ci() { docker exec "$GW" python -m gateway.cli "$@"; }
want() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# --- cluster -----------------------------------------------------------------------------
start_head() {   # argumentos extra para `docker run` (p.ej. -e CI_FAULT_DROP_ACK=1)
  docker run -d --name "$HEAD" --hostname "$HEAD" --network "$NET" --shm-size=1g \
    -e NODE_NAME="$HEAD" "$@" "$IMAGE" \
    ray start --head --port=6379 --num-cpus=0 --include-dashboard=false --block >/dev/null
  for _ in $(seq 1 60); do docker exec "$HEAD" ray status >/dev/null 2>&1 && return 0; sleep 1; done
  echo "el head no arranco" >&2; exit 1
}

start_worker() {
  docker rm -f "$1" >/dev/null 2>&1 || true
  docker run -d --name "$1" --hostname "$1" --network "$NET" --shm-size=1g --cpus=2 --memory=2g \
    -e NODE_NAME="$1" "$IMAGE" ray start --address="$HEAD:6379" --num-cpus=2 --block >/dev/null
}

alive_nodes() {
  docker exec "$HEAD" python -c "import ray; ray.init(address='auto', logging_level='ERROR'); \
print(sum(1 for n in ray.nodes() if n['Alive']))" 2>/dev/null | tail -1
}

wait_nodes() {
  for _ in $(seq 1 60); do [ "$(alive_nodes)" = "$1" ] && return 0; sleep 1; done
  echo "el cluster no llego a $1 nodos" >&2; exit 1
}

up() {
  docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null
  start_head "$@"
  start_worker "$W1"; start_worker "$W2"
  docker run -d --name "$GW" --hostname "$GW" --network "$NET" --shm-size=1g \
    -e NODE_NAME="$GW" -e RAY_ADDRESS=auto "$IMAGE" \
    sh -c "ray start --address=$HEAD:6379 --num-cpus=0 && tail -f /dev/null" >/dev/null
  wait_nodes 4
  log "cluster: $HEAD (0 CPU) + $W1, $W2 (2 CPU c/u) + $GW (0 CPU)"
}

down() {
  docker rm -f "$HEAD" "$W1" "$W2" "$GW" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}

cleanup() { rm -rf "$TMP"; [ "${KEEP:-0}" = 1 ] || down; }
trap cleanup EXIT

# --- utilidades de jobs ------------------------------------------------------------------
wait_job() {   # $1 id, $2 timeout s -> imprime el JSON final
  local deadline=$(( $(date +%s) + ${2:-120} )) s
  while [ "$(date +%s)" -lt "$deadline" ]; do
    s=$(ci status "$1")
    if echo "$s" | jq -e '(.state != "RUNNING") and (.retrying | not)' >/dev/null 2>&1; then
      echo "$s"; return 0
    fi
    sleep 1
  done
  ci status "$1"; return 1
}

attempts_summary() {   # JSON de estado -> una linea por intento
  jq -r '"  state=\(.state) failure_kind=\(.failure_kind)",
         (.attempts[] | "  a\(.attempt) node=\(.node) cause=\(.cause) exit=\(.exit_code) replayed=\(.replayed) dur=\(.duration_s|.*100|round/100)s :: \(.detail|.[0:110])")'
}

# =========================================================================================
docker image inspect "$IMAGE" >/dev/null 2>&1 || docker build -t "$IMAGE" .
down
up

if want E0; then
  log "E0: reparto de 8 tareas cortas (ping) entre nodos"
  ci ping --n 8 > "$OUT/E0_ping.json"
  log "    $(jq -c '.task_distribution' "$OUT/E0_ping.json")"
  a=$(ci submit "echo idem" --request-id exp-idem); b=$(ci submit "echo idem" --request-id exp-idem)
  log "E0: mismo client_request_id dos veces -> job $a y job $b"
fi

if want E1; then
  # Un solo driver con 8 hilos: 8 procesos `ci` (un driver Ray de ~300 MB cada uno) llevan la
  # VM de Docker al umbral del monitor de memoria de Ray, que mata al coordinador (ver E1b).
  log "E1: 8 envios concurrentes de 'sleep 5' (1 CPU c/u) contra 4 slots de CPU"
  docker exec -i "$GW" python - > "$OUT/E1_concurrencia.json" 2>"$TMP/e1_err" <<'PY'
import json, time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from api.job_status import JobSpec
from gateway.ray_gateway import RayGateway

gw = RayGateway()
cmd = "echo start=$(date +%s.%N); sleep 5; echo end=$(date +%s.%N) job-{}"
t0 = time.time()
with ThreadPoolExecutor(8) as ex:
    ids = list(ex.map(lambda i: gw.submit_job(JobSpec(command=cmd.format(i), no_cache=True)),
                      range(1, 9)))
submit_s = time.time() - t0
deadline = time.time() + 90
while True:
    st = [gw.get_job(i) for i in ids]
    if all(s.state.value != "RUNNING" and not s.retrying for s in st) or time.time() > deadline:
        break
    time.sleep(0.5)
rows = []
for s in st:
    lines = gw.stream_logs(s.job_id).lines
    start = next((float(l[6:]) for l in lines if l.startswith("start=")), None)
    end = next((float(l.split()[0][4:]) for l in lines if l.startswith("end=")), None)
    rows.append(dict(job=s.job_id, node=s.node, state=s.state.value,
                     submitted_at=s.submitted_at, start=start, end=end))
done = [r for r in rows if r["start"] and r["end"]]
first = min(r["start"] for r in done)
print(json.dumps({
    "submit_8_jobs_s": round(submit_s, 2),
    "makespan_s": round(max(r["end"] for r in done) - first, 2),
    "per_node": Counter(r["node"] for r in rows),
    "states": Counter(r["state"] for r in rows),
    "jobs": [dict(job=r["job"], node=r["node"], state=r["state"],
                  wait_in_queue_s=round(r["start"] - r["submitted_at"], 2),
                  starts_at_s=round(r["start"] - first, 2), ran_s=round(r["end"] - r["start"], 2))
             for r in sorted(done, key=lambda r: r["start"])],
}, indent=2))
PY
  if jq -e . "$OUT/E1_concurrencia.json" >/dev/null 2>&1; then
    log "    $(jq -c '{submit_8_jobs_s, makespan_s, per_node, states}' "$OUT/E1_concurrencia.json")"
    log "    arranques (s desde el primero): $(jq -c '[.jobs[].starts_at_s]' "$OUT/E1_concurrencia.json")"
    E1_DONE=$(jq -r '.jobs[0].job' "$OUT/E1_concurrencia.json")
  else
    log "    E1 fallo: $(tail -3 "$TMP/e1_err" | tr '\n' ' ')"
  fi
fi

if want E2; then
  log "E2: tarea que pide 4 CPU (ningun nodo tiene mas de 2)"
  printf 'name: e2-infeasible\ntasks:\n  - id: big\n    command: echo nunca\n    resources: {cpus: 4}\n' > "$TMP/e2.yaml"
  docker cp "$TMP/e2.yaml" "$GW:/tmp/e2.yaml"
  id=$(ci submit -f /tmp/e2.yaml --no-cache)
  sleep 20
  ci status "$id" > "$OUT/E2_infactible_status.json"
  docker exec "$HEAD" ray status > "$OUT/E2_ray_status.txt" 2>&1
  log "    tras 20 s: job $id state=$(jq -r .state "$OUT/E2_infactible_status.json") task=$(jq -r '.tasks[0].state' "$OUT/E2_infactible_status.json")"
  log "    ray status: $(grep -iE 'infeasible|pending|CPU: 4' "$OUT/E2_ray_status.txt" | tr -s ' ' | tr '\n' ' ')"
fi

if want E3; then
  log "E3: el comando mata a su proceso worker (kill -9 \$PPID); politica por defecto WORKER x3"
  id=$(ci submit 'echo "attempt on $NODE_NAME"; kill -9 $PPID; sleep 30' --no-cache)
  wait_job "$id" 180 > "$OUT/E3_crash_proceso.json"
  attempts_summary < "$OUT/E3_crash_proceso.json" | tee -a "$LOG"
fi

if want E4; then
  log "E4: cae un nodo entero en mitad de 'sleep 25'"
  id=$(ci submit 'echo "start on $NODE_NAME"; sleep 25; echo recovered' --no-cache)
  victim=""
  for _ in $(seq 1 40); do
    for w in "$W1" "$W2"; do
      docker exec "$w" sh -c "ls /tmp/ci-work 2>/dev/null | grep -q 'attempt-$id-main-a1'" && victim=$w
    done
    [ -n "$victim" ] && break; sleep 0.5
  done
  if [ -z "$victim" ]; then
    log "    no se encontro el worker que ejecuta $id; E4/E5 omitidos"
  else
    tk=$(now); docker kill "$victim" >/dev/null
    log "    job $id corria en $victim -> docker kill"
    td=""
    for _ in $(seq 1 90); do
      if ci status "$id" | jq -e '.attempts | length >= 1' >/dev/null 2>&1; then td=$(now); break; fi
      sleep 0.5
    done
    [ -n "$td" ] && log "    el fallo del intento 1 fue visible a los $(python3 -c "print(round($td-$tk,1))") s del kill"
    docker exec "$HEAD" ray status > "$OUT/E4_ray_status_tras_kill.txt" 2>&1
    wait_job "$id" 120 > "$OUT/E4_caida_nodo.json"
    attempts_summary < "$OUT/E4_caida_nodo.json" | tee -a "$LOG"

    if want E5; then
      log "E5: tarea fijada a $victim, que esta muerto"
      id5=$(ci submit "echo pinned" --pin "main=$victim" --no-cache)
      wait_job "$id5" 60 > "$OUT/E5_pin_nodo_muerto.json"
      attempts_summary < "$OUT/E5_pin_nodo_muerto.json" | tee -a "$LOG"
    fi
    start_worker "$victim"; wait_nodes 4
    log "    $victim recreado; vuelve a haber 4 nodos"
  fi
fi

if want E6; then
  log "E6: muere el actor JobManager (coordinador) con un job terminado y otro en curso"
  done_id=${E1_DONE:-$(ci submit "echo done" --no-cache)}
  [ -n "${E1_DONE:-}" ] || wait_job "$done_id" 60 >/dev/null
  run_id=$(ci submit 'sleep 8; echo orphan-finished' --no-cache)
  sleep 3
  ci ping --n 1 | jq -c .artifact_store > "$TMP/e6_store_before"
  docker exec -i "$GW" python - > "$OUT/E6_kill_actor.txt" 2>&1 <<'EOF'
import ray
ray.init(address="auto", namespace="ci", logging_level="ERROR")
for a in ray.util.list_named_actors(all_namespaces=True):
    if a["namespace"] == "ci" and a["name"].startswith("job_manager"):
        ray.kill(ray.get_actor(a["name"], namespace="ci"))
        print("killed", a["name"])
EOF
  log "    $(tr '\n' ' ' < "$OUT/E6_kill_actor.txt")"
  sleep 12
  {
    echo "## status del job terminado ($done_id)"; ci status "$done_id" 2>&1; echo "exit=$?"
    echo "## status del job en curso ($run_id)"; ci status "$run_id" 2>&1; echo "exit=$?"
    echo "## ledger para $run_id:main (lo escribe el worker, no el coordinador)"
    docker exec -i "$GW" python - "$run_id:main" 2>&1 <<'EOF'
import json, sys
from ray_runtime import cluster
from ray_runtime.artifact_store import RayBlobStore
cluster.connect()
r = RayBlobStore().get_result(sys.argv[1])
print(json.dumps(r and {"attempt_id": r["attempt_id"], "status": r["result"]["status"],
                        "output": r["result"]["output"].strip()}))
EOF
    echo "## artifact store antes / despues"
    cat "$TMP/e6_store_before"; ci ping --n 1 | jq -c .artifact_store
  } > "$OUT/E6_perdida_coordinador.txt"
  sed 's/^/    /' "$OUT/E6_perdida_coordinador.txt" | grep -vE '^\s+[{}\[\]]|^\s+"' | tee -a "$LOG"
fi

if want E7; then
  log "E7: ACK perdido tras el commit (cluster nuevo con CI_FAULT_DROP_ACK=1 en el head)"
  down; up -e CI_FAULT_DROP_ACK=1
  docker cp tests/docker/fault-drop-ack.yaml "$GW:/tmp/fault-drop-ack.yaml"
  id=$(ci submit -f /tmp/fault-drop-ack.yaml --no-cache)
  wait_job "$id" 60 > "$OUT/E7_ack_perdido.json"
  attempts_summary < "$OUT/E7_ack_perdido.json" | tee -a "$LOG"
  log "    artefactos: $(jq -c '.artifacts | keys' "$OUT/E7_ack_perdido.json")"
fi

log "fin; evidencia en $OUT/"
