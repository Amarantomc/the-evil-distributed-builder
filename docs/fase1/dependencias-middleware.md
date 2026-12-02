# Mapa de dependencias del middleware

Para cada requisito distribuido: qué lo proporciona hoy, qué observamos (experimento) y qué
pregunta deja para el rediseño nativo. "Código propio" significa que el comportamiento ya
está en el dominio y sobrevive a la retirada de Ray.

| Requisito | Mecanismo en Fase 1 | Evidencia observada | Pregunta / decisión para el rediseño nativo |
|---|---|---|---|
| **Ejecución remota** | Ray task `run_attempt` (`executor.py`), `max_retries=0` | E0: 8 tareas → 4 + 4 en dos workers | Protocolo explícito *worker pull*: el worker pide trabajo (`lease`) con sus recursos libres, recibe `{attempt_id, spec, hashes}`, devuelve resultado. Pull simplifica NAT/membresía (como Buildkite). |
| **Aislamiento** | **Código propio**: sandbox con workdir temporal + grupo de procesos (`sandbox.py`) | casos 15 y 17 de `tests/fixtures` | Sin cambios. Opcional: contenedor por tarea. |
| **Worker con estado / coordinador** | `JobManagerActor` detached, fijado al head; estado en memoria | E6: matar el actor → todos los jobs dan 404. E1b: Ray lo mató él solo por OOM | Un proceso **coordinador** dueño del estado, con **log de eventos en disco** (append‑only, SQLite/WAL) y recuperación al arrancar. Sin esto no hay contrato que sobreviva a un reinicio. |
| **Scheduling** | Raylet: cola por recursos lógicos, reparto entre nodos | E1: 4 slots → 8 jobs en 2 oleadas, makespan 10,1 s para 5 s de trabajo; segunda oleada esperó 5,5 s | Basta una **cola FIFO por recursos** en el coordinador (CPU/memoria declaradas). No hace falta scheduling dinámico ni bin‑packing. |
| **Tareas imposibles** | Raylet: la deja pendiente para siempre (`Pending Demands: {'CPU': 4.0}`) | E2: job `RUNNING` indefinidamente, ningún error | Rechazar en `submit` (o marcar `FAILED_INFRA` tras un plazo) si ningún worker registrado puede satisfacer los recursos. |
| **Resultado remoto** | `ObjectRef` + `ray.wait`/`ray.get` en el JobManager | E3/E4: el error llega por la referencia | Basta **attempt ID + result store**: el worker sube el resultado al coordinador con `attempt_id`; no hace falta ownership distribuido. |
| **Exactly‑once del resultado** | **Código propio**: `ResultLedger` (épocas, primer commit gana) alojado en un actor | E7: ACK perdido → a2 `replayed: true`, un solo artefacto | El ledger pasa al coordinador y a disco; el protocolo de épocas no cambia. |
| **Membresía** | GCS: registro de raylets + health checks | E4: el fallo de la tarea se vio 1,3 s tras `docker kill`, pero `ray status` seguía listando 4 nodos vivos | **Registro + heartbeat** al coordinador (bootstrap estático por dirección). Un worker sin latido en *T* s se declara muerto y sus intentos `WORKER`. Gossip/DHT no compensan con un coordinador único. |
| **Detección de fallos** | Core worker: `WorkerCrashedError`, `NodeDiedError`, `RayTaskError` → `map_exception` | E3: `WORKER` pero `node=null`; E4: `NodeDiedError` con IP y node ID | Fallos explícitos: conexión rota / lease expirado → `WORKER`; timeout RPC → `NETWORK`. El worker debe identificarse siempre (el nodo nunca puede quedar `null`). |
| **Reintento** | **Código propio**: `RetryPolicy` por tarea en el JobManager; Ray con `max_retries=0` | E3: crash determinista reintentado 4 veces (≈ 8 s perdidos). E4: reintento en otro nodo → `SUCCEEDED` | Semántica real: reintentar solo `WORKER`/`NETWORK` con backoff; **at‑least‑once** de ejecución. Pregunta abierta: limitar reintentos de un crash que se repite en nodos distintos. |
| **Afinidad / pin** | `NodeAffinitySchedulingStrategy(soft=False)` | E5: nodo muerto → `INFRA` inmediato (lo detecta nuestro código, no Ray) | Fuera del contrato; si se conserva, son etiquetas de worker. |
| **Recursos** | Recursos lógicos Ray (`num_cpus`, `memory`) | E1 (CPU), E2 (infactible) | Solo importan **CPU y memoria declaradas** por tarea y la capacidad que anuncia cada worker. Son reservas lógicas, no límites (igual que en Ray). |
| **Transferencia de artefactos** | Object store + `ray.put` dentro del actor store, índice sha256 → `ObjectRef` | `test-dag-artifact-transfer.ps1` (build en w1 → test en w2) | **CAS** propio: `PUT/GET /blobs/{sha256}` sobre HTTP en el coordinador (o en cada worker con índice central). Verificación por hash ya existe. |
| **Logs en vivo** | `LogStoreActor` + llamadas asíncronas `append.remote` en orden | caso 21 de fixtures | El worker envía lotes de líneas `{attempt_id, offset}` al coordinador; el offset por líneas ya es propio. |
| **Ciclo de vida / fate‑sharing** | Ownership de Ray: las tareas mueren con su propietario | E6: el job en curso no llegó a confirmar nada en el ledger | Explícito: el worker sigue y **reporta igualmente** al coordinador reiniciado; el ledger por `result_key` decide. |
| **Protección de memoria** | Monitor de memoria de Ray (umbral 95 % de lo que ve) | E1b: eligió y mató al `JobManagerActor` y al `ArtifactStoreActor` | El coordinador no debe ser candidato a muerte por la carga de las tareas: **procesos separados** y límites por contenedor/cgroup en los workers. |
| **Observabilidad** | `ray status`, logs de GCS/raylet, dashboard | E2/E4/E1b solo se entendieron leyendo `ray status` y `gcs_server.out` | Exponer en la API: workers registrados y su último latido, cola pendiente con motivo, intentos con nodo y causa, tiempo en cola vs. tiempo de ejecución. |
| **Envío idempotente** | **Código propio**: `client_request_id` en el JobManager | E0: mismo id → mismo `job_id` | Persistirlo junto a los jobs. |
| **Caché por contenido** | **Código propio**: `TaskCache` + comprobación de blobs | `tests/test_cache.py` | Persistirla; su validez depende de que el CAS sobreviva. |

## Resumen

Ray aporta hoy **cinco** capacidades que tendremos que escribir: transporte de tareas a
workers, membresía + detección de caídas, cola por recursos, almacén de bytes entre nodos y
alojamiento del estado del coordinador. Las otras (DAG, clasificación, reintentos, épocas,
ledger, caché, sandbox, logs por offset) ya son código propio.

Lo que **no** necesitamos de Ray: ownership distribuido de objetos, scheduling
descentralizado, autoscaling, actores genéricos, serialización arbitraria, placement groups
ni object spilling. Con un coordinador, una cola, un CAS y un protocolo
*lease / heartbeat / report* se cubre el contrato.
