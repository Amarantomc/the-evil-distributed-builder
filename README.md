# the-evil-distributed-builder

A Distributed System to Build and Test projects

**Entrega de la Fase 1 (prototipo con Ray):** ver [docs/fase1/](docs/fase1/README.md): arquitectura, contrato, mapa de dependencias del middleware y experimento (`experiments/fase1_ray.sh`).

## Runtime propio sin Ray(worker pull)

La implementación inicial del coordinador propio se activa con `CI_RUNTIME=own` al
arrancar la API. Reutiliza el `JobManager` de dominio y ejecuta localmente con un
worker embebido (configurable con `CI_OWN_WORKERS`):

```bash
CI_RUNTIME=own PYTHONPATH=src python -m gateway.http_api
```

## Pasos para runear y testear esta versión

* **Crear la red de Docker** (una sola vez; los contenedores se hablan por ella usando su nombre)

```bash
docker network create ci-net
```

* **Construir la imagen de Docker**

```bash
docker build -t evil-builder:latest .
```

* **Levantar Primero el Container Head de Ray**

```bash  
docker run -d --name ray-head --network ci-net --shm-size=1g -p 8265:8265 -e NODE_NAME=ray-head evil-builder:latest ray start --head --port=6379 --ray-client-server-port=10001  --dashboard-host=0.0.0.0 --num-cpus=0 --block
```

* **Levantar los Worker cambiando el id**

```bash

docker run -d --name ray-worker-1 --hostname=ray-worker-1 --network ci-net --shm-size=1g --cpus=2 --memory=2g -e NODE_NAME=ray-worker-1 evil-builder:latest ray start --address=ray-head:6379 --num-cpus=2 --block
```

* **Levantar el Gateway**

```bash
docker run -d --name ci-gateway --network ci-net --shm-size=1g -e NODE_NAME=ci-gateway -e RAY_ADDRESS=auto evil-builder:latest sh -c "ray start --address=ray-head:6379 --num-cpus=0 && tail -f /dev/null"
```

* **Levantar la API REST + la web** (en el mismo contenedor gateway, o uno aparte)

```bash
docker run -d --name ci-api --network ci-net --shm-size=1g -p 8000:8000 -e NODE_NAME=ci-api -e CI_HTTP_HOST=0.0.0.0 -e RAY_ADDRESS=auto evil-builder:latest sh -c "ray start --address=ray-head:6379 --num-cpus=0 && python -m gateway.http_api"
```

Abrir http://localhost:8000. **La API no tiene autenticacion y ejecuta comandos en los workers: no la expongas fuera de una red de confianza.** Documentacion interactiva de la API en http://localhost:8000/api/docs.

> **Por que el gateway y la API se unen como nodo (`ray start --address=... --num-cpus=0`) y no usan `ray://`:**
> con `ray://ray-head:10001` (Ray Client) el head de Ray 2.60.1 no logra arrancar el proceso por cliente
> ("Starting Ray client server failed") y la API no inicia. Unido como nodo sin CPUs, el contenedor
> solo coordina: las tareas siguen corriendo unicamente en los `ray-worker-*`.


### Web (React) - desarrollo

```bash
cd web && npm install
npm run dev          # http://localhost:5173, reenvia /api a localhost:8000 (CI_API=... para cambiarlo)
```
#### Validar un pipeline (DAG de tareas)

```bash
docker exec -it ci-gateway python -m gateway.cli validate -f /workspace/pipeline.yaml
docker exec -it ci-gateway python -m gateway.cli submit -f /workspace/pipeline.yaml
```

Formato de ejemplo en `tests/fixtures/pipeline.yaml`. Tests: `PYTHONPATH=src python -m unittest discover -s tests -t .`

La política opcional `retry` se configura por tarea, por ejemplo:

```yaml
retry: {on: [WORKER, NETWORK], max: 3, backoff_s: 2}
```

`max` cuenta reintentos adicionales al intento inicial. Por defecto se reintentan
fallos `WORKER` y `NETWORK` hasta tres veces, con dos segundos de espera; `TASK`
y `TIMEOUT` no se reintentan. El estado expone `attempts[]` con número, nodo,
causa, duración, detalle y código de salida.

### Semántica de resultados y reintentos

Cada ejecución usa un ID `job-task-aN`. Antes de devolver su ACK, el worker
publica los artefactos por SHA-256 y confirma el resultado en el ledger del
artifact store. El `JobManager` confirma como máximo una vez cada época y omite
respuestas de intentos anteriores. Si el ACK se pierde, el siguiente intento
consulta primero el ledger y reproduce el resultado confirmado; `attempts[]`
marca esa recuperación con `replayed: true` y `replayed_from`.

La ejecución del comando es **at-least-once**: si el worker cae antes del commit,
puede ser necesario ejecutarlo otra vez. La confirmación del resultado y del
manifiesto de artefactos es **exactly-once dentro de la vida del actor ledger**.
Los efectos externos arbitrarios del comando necesitan su propia clave de
idempotencia o transacción para ofrecer exactly-once. El ledger es memoria del
actor del artifact store, colocado en el head; no sobrevive al reinicio de ese
actor o del cluster.

Para probar un ACK perdido, inicia el head con `CI_FAULT_DROP_ACK=1` y ejecuta
`./tests/docker/test-idempotent-result.ps1` desde PowerShell. La variable hace
que el worker descarte el ACK después del commit.
