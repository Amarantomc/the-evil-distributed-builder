# Diagrama de arquitectura (Fase 1)

El código está partido en dos mitades a propósito:

- **Python puro, sin Ray** (`src/api`, `src/domain`, `src/worker_exec`): contrato, DAG,
  scheduler de tareas, reintentos, caché, ledger de resultados, sandbox y logs. Pasa a la
  Fase 2 sin cambios.
- **Adaptadores a Ray** (`src/ray_runtime`, `src/gateway/ray_gateway.py`): todo lo que se
  retira. Implementan dos interfaces del dominio: `Runtime` (`src/domain/i_runtime.py`) y
  `BlobStore` (`src/domain/i_blob_store.py`).

## Vista lógica + runtime

```mermaid
flowchart TB
  subgraph Clientes
    CLI["CLI<br/>gateway/cli.py"]
    WEB["Web React<br/>web/"]
  end

  subgraph GW["Contenedor ci-api / ci-gateway (nodo Ray con 0 CPU)"]
    HTTP["API REST FastAPI<br/>gateway/http_api.py"]
    SVC["CiService<br/>(contrato)"]
    RG["RayGateway<br/>(adaptador)"]
  end

  subgraph HEAD["Contenedor ray-head (0 CPU)"]
    subgraph JMA["JobManagerActor · detached · nombre = hash del código"]
      JM["JobManager (dominio)<br/>DAG · reintentos · caché · épocas"]
      RR["RayRuntime<br/>implementa Runtime"]
    end
    LSA["LogStoreActor<br/>logs en vivo (hijo de JMA)"]
    ASA["ArtifactStoreActor · detached<br/>índice sha256→ObjectRef + ResultLedger"]
    GCS[("GCS<br/>actores con nombre · membresía<br/>health checks · metadatos de nodos")]
  end

  subgraph W1["Contenedor ray-worker-N (2 CPU)"]
    RT["run_attempt (Ray task)<br/>ray_runtime/executor.py"]
    SB["sandbox.run_command<br/>worker_exec/ (dominio)"]
    RL[("Raylet<br/>scheduler local · pool de workers<br/>recursos · monitor de memoria")]
    OS[("Object store<br/>(plasma)")]
  end

  CLI --> RG
  WEB -->|HTTP JSON / tar| HTTP --> SVC --> RG
  RG -- "llamada a actor" --> JMA
  RG -- "put/get blob" --> ASA
  JM --> RR
  RR -- "ray.remote(...).options(num_cpus, memory, affinity)" --> RT
  RR -- "ray.wait(timeout=0) / ray.get" --> RT
  RT --> SB
  RT -- "prepare / commit resultado,<br/>put artefactos" --> ASA
  RT -- "append líneas" --> LSA
  ASA -. "ray.put → bytes" .-> OS
  RR -. "resuelve actores por nombre" .-> GCS
  RL -. "latidos, registro" .-> GCS
```

## Componentes de la aplicación

| Componente | Fichero | Responsabilidad | Ray lo aloja como |
|---|---|---|---|
| CLI / Web | `gateway/cli.py`, `web/` | clientes; solo ven `CiService` / REST | — |
| API REST | `gateway/http_api.py` | HTTP ↔ `CiService`, subida de entradas | — (proceso normal) |
| `RayGateway` | `gateway/ray_gateway.py` | traduce el contrato a llamadas a actores | **driver** Ray |
| `JobManager` | `domain/job_manager.py` | avanza el DAG, lanza intentos, clasifica, reintenta, cachea, descarta respuestas de épocas antiguas | estado dentro de un **actor detached** fijado al head |
| `RayRuntime` | `ray_runtime/ray_runtime.py` | `submit_attempt` / `poll` / `read_log` | objeto dentro de ese actor |
| `run_attempt` | `ray_runtime/executor.py` | trae entradas, ejecuta, publica artefactos, confirma en el ledger | **task** con `max_retries=0` |
| sandbox | `worker_exec/sandbox.py` | workdir temporal, `Popen` en grupo propio, timeout, outputs | código normal dentro de la task |
| `ResultLedger` | `domain/result_ledger.py` | primer commit válido gana, épocas por intento | estado dentro de `ArtifactStoreActor` |
| artifact store | `ray_runtime/artifact_store.py` | CAS sha256 → bytes | **actor detached** + **object store** |
| log store | `ray_runtime/log_store.py` + `domain/log_store.py` | líneas en vivo por intento | **actor** hijo del JobManager |
| error mapping | `ray_runtime/error_mapping.py` | excepción de Ray → `WORKER` / `NETWORK` / `INFRA` | — |

## Componentes de Ray de los que dependemos

| Componente Ray | Qué nos da | Dónde lo vimos |
|---|---|---|
| **GCS** (head) | registro de actores con nombre (`get_if_exists`), tabla de nodos vivos, detección de nodos caídos | E4, E5, E6 |
| **Raylet** (cada nodo) | concesión de workers, contabilidad de CPU/memoria lógicas, cola de tareas pendientes, relanzar procesos worker | E1, E2, E3 |
| **Core worker / ownership** | `ObjectRef`, `ray.wait` sin bloquear, propagación de errores (`WorkerCrashedError`, `NodeDiedError`, `RayTaskError`), fate‑sharing del propietario | E3, E4, E6, E7 |
| **Object store + transferencia** | serialización y movimiento de bytes de artefactos entre nodos | `tests/docker/test-dag-artifact-transfer.ps1` |
| **Scheduler** | reparto entre nodos, afinidad estricta (`NodeAffinitySchedulingStrategy`) | E0, E5 |
| **Monitor de memoria** | mata procesos por OOM al 95 % de la memoria que ve | E1b |
| **Serialización / RPC** | llamadas a actores y tasks con argumentos Python arbitrarios | todo |

## Flujo de un intento

1. `submit` llega al `JobManagerActor` → `validate_job` → DAG en memoria.
2. Para cada tarea lista: clave de caché → *hit* (`CACHED`), espera a una idéntica en curso,
   o `RayRuntime.submit_attempt`.
3. `submit_attempt` consulta el ledger (`prepare_attempt`): si ya hay resultado confirmado
   se reproduce (`replayed`) sin lanzar nada; si no, lanza `run_attempt` como task Ray.
4. El worker registra su época en el ledger, trae entradas por hash, ejecuta en la sandbox
   enviando líneas al log store, publica artefactos por SHA‑256 y **confirma** el resultado.
5. El JobManager no tiene bucle propio: avanza el DAG cada vez que alguien consulta estado
   o logs (`ray.wait(timeout=0)` sobre cada intento en curso). Un fallo pasa por
   `map_exception` y la política `retry` decide si se reintenta tras `backoff_s`.
