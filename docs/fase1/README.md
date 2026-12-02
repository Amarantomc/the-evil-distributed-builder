# Fase 1: prototipo distribuido con Ray

Proyecto P17: ejecutor distribuido de compilación y pruebas.

## Artefactos de la entrega

| # | Artefacto | Dónde |
|---|---|---|
| 1 | Prototipo Ray funcional | `src/` · cómo levantarlo: [README raíz](../../README.md) · 102 tests unitarios (`PYTHONPATH=src python -m unittest discover -s tests -t .`) · 21 pipelines de prueba en `tests/fixtures/` con [resultados esperados](../../tests/fixtures/RESULTADOS_ESPERADOS.md) · pruebas de fallo en Docker en `tests/docker/` |
| 2 | Diagrama de arquitectura | [arquitectura.md](arquitectura.md) |
| 3 | Contrato de comportamiento / API | [contrato.md](contrato.md) |
| 4 | Mapa de dependencias del middleware | [dependencias-middleware.md](dependencias-middleware.md) |
| 5 | Experimento inicial | [experimento.md](experimento.md) · script `experiments/fase1_ray.sh` · evidencia en [evidencia/](evidencia/) |

### Ejecución distribuida real

Head con 0 CPU (no ejecuta tareas) y workers en contenedores separados que se comunican por
red. Hay evidencia de reparto (E0: 4 + 4 tareas), de paralelismo limitado por recursos (E1:
4 slots, dos oleadas), de reintento en **otro** nodo tras una caída (E4) y de transferencia
de artefactos entre nodos (`tests/docker/test-dag-artifact-transfer.ps1`: `build` en
`ray-worker-1`, `test` lee su artefacto en `ray-worker-2`).

## Puerta de salida

### ¿Qué problema resuelve la aplicación?

Un cliente envía un trabajo de compilación o pruebas: un DAG de comandos con dependencias,
ficheros de entrada, artefactos que se pasan entre tareas y recursos declarados. El sistema
lo ejecuta en workers remotos, cada tarea aislada en su propio directorio, en paralelo cuando
el DAG y los recursos lo permiten. Devuelve el estado por tarea, los logs en vivo y los
artefactos, distingue si el fallo fue del código del usuario o de la infraestructura,
reintenta solo lo segundo y no repite trabajo cuyo contenido ya se calculó.

### ¿Qué comportamiento externo debe sobrevivir al rediseño?

El de [contrato.md](contrato.md), congelado desde aquí:

- operaciones: validar, enviar, consultar, listar, leer logs por offset, subir entradas,
  descargar artefactos (REST + CLI);
- estados de tarea y job, y la regla de agregación (`FAILED_INFRA` > `FAILED_TASK`/`SKIPPED`);
- clasificación `TASK` / `TIMEOUT` / `WORKER` / `NETWORK` / `INFRA` y política `retry`;
- `attempts[]` con causa, nodo, duración y `replayed`;
- envío idempotente por `client_request_id`;
- at‑least‑once de ejecución, exactly‑once de confirmación del resultado;
- artefactos y caché direccionados por SHA‑256;
- offsets de log estables y log en vivo.

Quedan **fuera** del contrato: `node_id`/`node_ip` de Ray, `--pin` y `ci ping`.

### ¿Qué comportamiento viene de mi código?

Todo lo que está en `src/api`, `src/domain` y `src/worker_exec`, sin importar Ray:
validación y orden del DAG, saltar dependientes de un fallo, clasificación de fallos
(`error_mapping.py` traduce excepciones, pero la taxonomía es nuestra), política de
reintentos con backoff, épocas por intento y descarte de respuestas antiguas, ledger
*first‑commit‑wins* y reproducción tras ACK perdido (E7), caché por contenido con espera a
una tarea idéntica en curso, sandbox con timeout que mata el grupo de procesos, publicación y
verificación de artefactos por hash, offsets de log, idempotencia del envío (E0) y la
detección de un `pin` a un nodo muerto (E5).

### ¿Qué comportamiento viene de Ray?

Llevar la ejecución a otra máquina, elegir el nodo y encolar por CPU/memoria (E0, E1); saber
qué nodos existen y detectar que uno murió (E4); convertir la muerte de un proceso o de un
nodo en una excepción en el `ObjectRef` (E3, E4); mover los bytes de los artefactos entre
nodos (object store); alojar el estado del coordinador y del almacén en actores con nombre
encontrables desde cualquier cliente; matar tareas cuyo propietario muere (E6); dejar
pendiente para siempre lo que no cabe (E2); y matar procesos por presión de memoria,
coordinador incluido (E1b).

### ¿Qué semántica de fallo observé en vez de asumir?

- Un nodo caído se detecta en ~1,3 s si el socket se cierra, y el intento se reintenta en
  otro nodo con éxito (E4). La vista de membresía tarda más que eso.
- Un proceso worker caído **no** informa del nodo (`node = null`) y, si lo provoca el propio
  comando, se reintenta inútilmente hasta agotar la política (E3).
- Una tarea imposible no falla nunca: queda `RUNNING` (E2).
- Matar el coordinador borra **todos** los jobs, terminados o en curso, sin error explícito:
  el siguiente cliente crea uno vacío (E6). La tarea en curso tampoco llega a confirmar.
- Ray puede matar el coordinador y el almacén por OOM sin que nadie lo pida (E1b): el estado
  en memoria de un actor no es un lugar seguro.
- Un ACK perdido tras el commit no provoca una segunda ejecución: el resultado se reproduce
  desde el ledger (E7).

## Frontera de retirada de Ray

A partir de aquí Ray deja de ser una dependencia de runtime. Lo que hay que escribir (ver
[dependencias-middleware.md](dependencias-middleware.md#resumen)): un coordinador con
estado en disco, un protocolo *lease / heartbeat / report* con los workers, una cola FIFO
por recursos, un CAS por HTTP y logs por lotes. No hace falta ownership distribuido,
scheduling descentralizado, autoscaling ni actores genéricos.

## Correcciones hechas al preparar la entrega

- `src/ray_runtime/ray_runtime.py`: el merge `7f54cf2` (develop → feat/cache) borró
  `_replayed_result` y `_resolve_node_id`, que seguían en uso. Sin ellas, `--pin` y la
  reproducción de un resultado confirmado fallaban con `NameError` dentro del actor. Se
  restauraron tal como estaban en `2dd84f2`; E5 y E7 las ejercitan.
