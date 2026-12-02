# Experimento inicial: comportamiento observado del runtime

**Script:** `experiments/fase1_ray.sh` · **Evidencia cruda:** `docs/fase1/evidencia/`
**Fecha:** 2026‑12‑02 · Ray 2.60.1 · Python 3.12 · Docker Desktop (VM de 4 GB, 8 CPU)

## Montaje

Un cluster aislado en la red `exp-net`, con la misma imagen y los mismos comandos que el
README:

| Contenedor | Rol | CPU Ray |
|---|---|---|
| `exp-head` | GCS, `JobManagerActor`, `ArtifactStoreActor` | 0 |
| `exp-w1`, `exp-w2` | ejecutan tareas | 2 cada uno (límite Docker 2 CPU / 2 GB) |
| `exp-gw` | driver: CLI / `RayGateway` | 0 |

Hay 4 slots de CPU en total. El experimento entero dura unos 3 minutos:

```bash
docker build -t evil-builder:exp .
./experiments/fase1_ray.sh            # ONLY="E1 E4" para repetir solo algunos
```

## Resultados

| # | Qué se provoca | Observado | ¿De quién es el comportamiento? |
|---|---|---|---|
| E0 | 8 tareas triviales; mismo `client_request_id` dos veces | reparto 4/4 entre `exp-w1` y `exp-w2`; los dos envíos devolvieron el mismo job | reparto: **Ray**. Idempotencia: **nuestro** |
| E1 | 8 envíos concurrentes de `sleep 5` (1 CPU) contra 4 slots | 8/8 `SUCCEEDED`; arranques a 0,0 / 0,0 / 0,02 / 0,03 s y a 5,06 / 5,07 / 5,12 / 5,12 s; makespan **10,12 s**; espera en cola de la 2.ª oleada **5,5 s** | cola por recursos: **Ray** |
| E1b | lo mismo con 8 procesos `ci` (8 drivers Ray) | el monitor de memoria de Ray superó el 95 % de la VM y **mató al `JobManagerActor` y al `ArtifactStoreActor`**; sin `max_restarts`, el siguiente cliente creó un coordinador vacío y los 8 jobs pasaron a "no encontrado" | **Ray** (política OOM) + nuestra elección de estado en memoria |
| E2 | tarea con `cpus: 4` (ningún nodo tiene más de 2) | tras 20 s el job sigue `RUNNING`; `ray status`: `Pending Demands: {'CPU': 4.0}: 1+ pending tasks`. No hay ningún error | **Ray** (espera a que el autoscaler traiga un nodo) |
| E3 | el comando hace `kill -9 $PPID` (muere el proceso worker; el nodo sigue vivo) | `WorkerCrashedError` → `WORKER`; política por defecto → 4 intentos, todos `WORKER`, final `FAILED_INFRA`; **`node = null`** en los 4 intentos | detección: **Ray**. Clasificación y reintentos: **nuestro** |
| E4 | `docker kill` del nodo que ejecuta `sleep 25` | a1 `NodeDiedError` → `WORKER` (nodo `exp-w1`, con IP y node ID) **1,3 s** después del kill; a2 en `exp-w2` → `SUCCEEDED` (25,0 s). `ray status` justo después seguía listando 4 nodos activos | detección: **Ray**. Reintento en otro nodo: **nuestro** + scheduler Ray |
| E5 | tarea con `--pin` al nodo muerto | `FAILED_INFRA` / `INFRA` inmediato: "Ray node 'exp-w1' is not alive"; sin reintento | **nuestro** (`_resolve_node_id`); Ray la habría dejado pendiente como en E2 |
| E6 | `ray.kill` del `JobManagerActor` con un job terminado y otro en curso (`sleep 8`) | ambos jobs → **404** "no encontrado"; el ledger no tiene resultado del job en curso 12 s después (el comando no llegó a confirmar); el artifact store sigue con 10 blobs | estado en memoria: **nuestro**. La tarea murió con su propietario: **Ray** (fate‑sharing) |
| E7 | resultado confirmado y ACK perdido (`CI_FAULT_DROP_ACK=1`) | a1 `RayTaskError(ResultAckDroppedError)` → `NETWORK`; a2 `replayed: true`, `SUCCEEDED`, 0 s, sin volver a ejecutar; un solo artefacto `result.txt` | **nuestro** (ledger con épocas) |

## Lecturas

1. **La cola es invisible para nuestro estado.** En E1 la segunda oleada esperó 5,5 s, pero
   el `JobStatus` la muestra `RUNNING` desde que se entrega a Ray (`started_at` se fija al
   lanzar). Solo se supo midiendo dentro del comando. La versión nativa debe distinguir
   *encolada* de *ejecutando*.
2. **Ray no falla lo imposible: espera.** E2 queda pendiente para siempre porque Ray asume
   un autoscaler. Para un CI eso es un job colgado. La decisión es nuestra: rechazar al
   enviar o fallar con `INFRA` tras un plazo.
3. **Proceso caído y nodo caído no se parecen.** E3 (`WorkerCrashedError`) no dice en qué
   nodo pasó; E4 (`NodeDiedError`) sí. Ambos se clasifican `WORKER`, pero el reintento solo
   tiene sentido en E4: en E3 el "fallo de infraestructura" lo provoca el propio comando y
   se repite 4 veces. La clasificación por tipo de excepción no basta para distinguir
   culpa del usuario de culpa del worker.
4. **La detección fue rápida, la membresía no.** El intento se marcó fallido en 1,3 s
   porque `docker kill` cierra los sockets, pero la vista de nodos de `ray status` aún no
   había cambiado. Son dos mecanismos distintos (conexión del owner y health check de la
   GCS) y la versión nativa necesitará los dos: conexión rota y heartbeat con plazo.
5. **El coordinador es el punto débil, y Ray puede matarlo.** E6 era un fallo provocado;
   E1b no. Con 8 clientes CLI concurrentes en una VM de 4 GB, Ray eligió matar los dos
   actores que guardan **todo** el estado. Que `get_if_exists` cree uno nuevo vacío hace que
   la pérdida sea silenciosa: no hay error, solo jobs que ya no existen. Es la prioridad 1
   de la Fase 2: estado en disco y coordinador en su propio proceso.
6. **Fate‑sharing.** En E6 la tarea en curso no confirmó nada en el ledger, aunque su
   `sleep 8` debía haber acabado: la tarea no sobrevive a su propietario, y aunque lo
   hiciera, nadie la estaría esperando. En la versión nativa el worker
   sobrevive al coordinador y reporta cuando vuelve; el ledger decide si se acepta.
7. **El ledger funciona como se diseñó** (E7): at‑least‑once de ejecución, exactly‑once de
   confirmación, siempre que el actor que lo aloja viva (E1b lo contradice).

## Limitaciones del experimento

- Una sola máquina con Docker: la "red" es un bridge local. No se probaron particiones ni
  latencia; `NETWORK` solo se provoca por inyección (E7).
- La espera en cola de E1 incluye ~0,4 s de envío y arranque del proceso worker de Ray.
- E1b se observó en una ejecución previa (`evidencia/E1b_oom_coordinador.txt`); el script
  ya no lo repite porque tumba el cluster. Para reproducirlo: lanzar 8 `ci submit` en
  procesos paralelos sobre una VM de Docker de 4 GB.
- En la primera ejecución también se observó un SIGTERM al head sin causa identificada
  (probablemente la misma presión de memoria); no se incluye en las conclusiones.
