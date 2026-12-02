# Contrato de comportamiento / API

Este documento fija lo que **un cliente puede observar** del ejecutor distribuido de
compilación y pruebas. No menciona Ray: ningún cliente llama a un actor, recibe un
`ObjectRef` o conoce un `NodeID`. La implementación nativa de la Fase 2 debe cumplirlo
tal cual; cualquier cambio posterior se justifica explícitamente en el informe.

La interfaz de referencia es `CiService` (`src/api/ci_service.py`) con los tipos de
`src/api/job_status.py`. La exponen dos adaptadores que no saben nada de Ray:
la API REST (`src/gateway/http_api.py`) y la CLI (`src/gateway/cli.py`).

## 1. Operaciones

| Operación | `CiService` | HTTP | CLI | Resultado |
|---|---|---|---|---|
| Validar un pipeline | — (dominio puro) | `POST /api/validate` (multipart `pipeline`) | `ci validate -f P` | orden topológico o lista **completa** de errores (422) |
| Enviar trabajo | `submit_job(spec) -> job_id` | `POST /api/jobs` (multipart `pipeline`, `files[]`) → **202** + `Location` | `ci submit -f P` / `ci submit "CMD"` | `job_id` opaco |
| Consultar trabajo | `get_job(job_id) -> JobStatus` | `GET /api/jobs/{id}` | `ci status ID` | ver §3 |
| Listar trabajos | `list_jobs()` | `GET /api/jobs` (más reciente primero) | `ci list` | `JobStatus[]` |
| Leer logs | `stream_logs(job_id, offset, task_id?) -> LogChunk` | `GET /api/jobs/{id}/logs?offset=N`, `GET /api/jobs/{id}/tasks/{t}/logs?offset=N` | `ci logs ID [--task T] [--follow]` | `{lines, next_offset, finished, attempt}` |
| Almacenar objeto (entrada) | `put_blob(bytes) -> sha256` | implícito en `POST /api/jobs` (`files[]`) | implícito en `--input LOCAL:DEST` | hash SHA‑256 del contenido |
| Leer objeto (artefacto) | `get_artifact(job, task, path) -> bytes` | `GET /api/jobs/{id}/tasks/{t}/artifacts/{path}` (tar) | `ci artifacts get ID TASK PATH` | tar del artefacto, verificado por hash |

`ci ping` y `ci submit --pin` existen solo como herramientas de diagnóstico del
prototipo (ver §6) y **no** forman parte del contrato.

## 2. Formato del trabajo

Un trabajo es un DAG de tareas (YAML o JSON, ver `src/domain/pipeline.py`):

```yaml
name: demo                      # opcional
client_request_id: build-42     # opcional: envío idempotente
tasks:
  - id: compile                 # [A-Za-z0-9][A-Za-z0-9_.-]{0,63}, único
    command: make build         # se ejecuta con /bin/sh en un directorio vacío propio
    inputs: ["./src:src"]       # ficheros del cliente, LOCAL[:DEST]
    outputs: [dist]             # rutas relativas a publicar como artefactos
    env: {CC: gcc}
    resources: {cpus: 2, memory: 512MB}
    timeout_s: 300              # por defecto 60
    cache: true                 # por defecto true
    retry: {on: [WORKER, NETWORK], max: 3, backoff_s: 2}   # valores por defecto
  - id: test
    command: ./dist/run-tests
    deps: [compile]             # deben terminar con éxito antes
    uses: ["compile:dist"]      # artefacto de una dependencia, montado en el workdir
```

Un comando suelto (`ci submit "make test"`) es un trabajo de una sola tarea con id `main`.

**Validación (antes de ejecutar nada):** ids válidos y únicos, dependencias existentes, sin
ciclos, `uses` apunta a una dependencia declarada, rutas relativas sin `..`, variables de
entorno con nombre válido. Si hay errores se devuelven **todos** juntos y no se crea el job.

## 3. Estados y resultados observables

### Tarea

| Estado | Significado |
|---|---|
| `PENDING` | espera a sus dependencias |
| `RUNNING` | lanzada (o en espera de reintento con `retrying`) |
| `SUCCEEDED` | exit 0 y todos los `outputs` declarados existen |
| `CACHED` | no se ejecutó: se reutilizó un resultado idéntico (`cached_from`) |
| `FAILED_TASK` | culpa del código del usuario: exit ≠ 0, timeout, output declarado ausente, entrada inexistente |
| `FAILED_INFRA` | culpa de la infraestructura: worker caído, red, ACK perdido; no hay exit code fiable |
| `SKIPPED` | una dependencia no terminó bien; nunca se ejecutó |

`CACHED` cuenta como éxito para sus dependientes.

### Trabajo

- `SUCCEEDED` si todas las tareas terminan en `SUCCEEDED`/`CACHED`.
- `FAILED_INFRA` si alguna tarea terminó en `FAILED_INFRA` (tiene prioridad).
- `FAILED_TASK` si no, y alguna tarea es `FAILED_TASK` o `SKIPPED`.
- `RUNNING` mientras quede alguna tarea por terminar. Si una tarea espera su backoff,
  el job muestra el último fallo con `retrying: true` (estado transitorio, no terminal).
- `CANCELLED` está reservado: no hay operación de cancelar en esta fase.

Las ramas del DAG que no dependen de una tarea fallida **siguen ejecutándose** hasta el final.

### Clasificación de fallos (`failure_kind` / `attempts[].cause`)

`NONE`, `TASK`, `TIMEOUT` (fallos del usuario), `WORKER`, `NETWORK`, `INFRA` (fallos de la
infraestructura). La política de reintento por defecto reintenta solo `WORKER` y `NETWORK`:
`TASK` y `TIMEOUT` son deterministas y reintentarlos no cambiaría el resultado.

### Intentos

Cada ejecución física es un intento `"{job}-{task}-a{N}"`. `JobStatus.attempts[]` y
`TaskStatus.attempt_history[]` registran, por intento: número, nodo, causa, duración,
código de salida, detalle y `replayed`/`replayed_from` cuando el resultado se recuperó en
vez de recalcularse. `max` cuenta reintentos **adicionales** al primer intento.

## 4. Garantías

1. **Envío idempotente.** Dos `submit` con el mismo `client_request_id` devuelven el mismo
   `job_id` y crean un único trabajo.
2. **Ejecución at‑least‑once, confirmación exactly‑once.** Un comando puede ejecutarse más
   de una vez si su worker cae antes de confirmar. El **resultado** de cada tarea (estado,
   exit code, manifiesto de artefactos) se confirma una única vez: si la confirmación se hizo
   pero el aviso se perdió, el siguiente intento recupera el resultado confirmado sin volver
   a ejecutar el comando (`replayed: true`). Un resultado de un intento anterior nunca
   sobrescribe al de un intento posterior.
3. **Artefactos direccionados por contenido.** Toda entrada y artefacto se identifica por el
   SHA‑256 de su tar; se verifica al leerlo (`BlobCorrupt` → fallo de infraestructura).
   Un artefacto descargado es exactamente el que publicó la tarea.
4. **Caché por contenido.** La clave de una tarea es el SHA‑256 de comando, entorno,
   recursos, hashes de entradas, outputs declarados y la identidad de lo que consume de sus
   dependencias. Mismo contenido → mismo resultado reutilizado, en cualquier job; el id de
   la tarea no cuenta. Solo se cachean éxitos. `cache: false` o `--no-cache` la desactivan.
   Si dos tareas idénticas coinciden en el tiempo, una espera a la otra en vez de duplicar
   trabajo.
5. **Logs por offset estable.** `offset` cuenta líneas completas; lo ya leído nunca cambia.
   Mientras una tarea corre se sirven sus líneas en vivo; al terminar, el log final (mismo
   corte en líneas, el offset sigue siendo válido). Solo se sirve el último intento. Por
   encima de 1 MB el log se corta y se marca `log_truncated`.
6. **Aislamiento.** Cada intento corre en un directorio temporal nuevo que solo contiene sus
   entradas; al terminar o al vencer el timeout se mata el grupo de procesos entero y el
   directorio se borra. (No hay aislamiento de red ni de sistema de ficheros más allá de
   eso; es una limitación declarada.)
7. **Recursos.** Una tarea no empieza hasta que haya un worker con las CPUs y la memoria que
   declara libres. Las tareas sin dependencia entre sí pueden correr en paralelo.

## 5. Errores visibles

| Situación | HTTP | CLI (exit) |
|---|---|---|
| pipeline inválido | 422 `{error, errors[]}` | 4 |
| job / tarea / artefacto inexistente | 404 | 2 |
| ruta o fichero inválido | 400 | 3 |
| pipeline > 1 MB o subida > límite | 413 | — |
| `submit --wait` de un job que no acaba en `SUCCEEDED` | — | 1 |

Límites: artefacto 50 MB, artefactos por job 200 MB, log 1 MB (configurables por entorno).

## 6. Fuera del contrato (detalles del prototipo)

Estos campos y opciones existen en la Fase 1 pero **no** deben sobrevivir como contrato,
porque filtran el runtime:

- `attempts[].node_id` / `node_ip`: identificador de nodo de Ray. En la versión nativa
  pasarán a ser el id/dirección del worker registrado.
- `pin` / `--pin TASK=NODE`: afinidad estricta a un nodo, útil solo para demostrar la
  transferencia de artefactos entre máquinas.
- `ci ping`: reparto de tareas triviales por nodo.

## 7. Durabilidad (lo que el contrato **no** promete en esta fase)

Jobs, caché, ledger de resultados y artefactos viven en memoria del coordinador. Si el
coordinador se reinicia, los trabajos anteriores dejan de existir (404). El experimento E6/E1b
muestra que esto ocurre también sin reinicio voluntario. Es la primera decisión de la Fase 2.
