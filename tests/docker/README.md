# Pruebas de reintentos en Docker

## DAG y transferencia de artefactos entre workers

Con `ray-worker-1` y `ray-worker-2` activos, ejecuta desde PowerShell en la
raíz del repositorio:

```powershell
docker run -d --name ray-worker-2 --hostname=ray-worker-2 --network ci-net --shm-size=1g --cpus=2 --memory=2g `
  -e NODE_NAME=ray-worker-2 evil-builder:latest ray start --address=ray-head:6379 --num-cpus=2 --block

./tests/docker/test-dag-artifact-transfer.ps1
```

El script confirma que Ray alcanza ambos workers y envía el pipeline con
`--pin build=ray-worker-1` y `--pin test=ray-worker-2`. Verifica que las tareas
terminen correctamente en esos nodos y que `test` pudo leer el artefacto
`out/builder.txt` transferido por `uses`. Después descarga ese mismo artefacto con
`artifacts get`, lo copia al host y compara el contenido con el nodo registrado
para `build`.

Al modificar el código, reconstruye la imagen y recrea el gateway y los workers
para que ejecuten la misma versión.

Estas pruebas necesitan el cluster de Ray del README raíz, con `ray-head`,
`ci-gateway` y `ray-worker-1` levantados. El head debe tener cero CPUs y el
worker inicial debe tener dos CPUs y `--hostname=ray-worker-1`. La prueba automatizada añade `ray-worker-2`
después de matar el primero; el gateway debe poder alcanzar Docker para arrancar
ese contenedor desde el host.

Desde PowerShell en la raíz del repositorio:

```powershell
docker build -t evil-builder:latest .
# Levanta el cluster según README.md y deja ray-worker-2 detenido/eliminado.
./tests/docker/test-retry.ps1
```

Al modificar el código, reconstruye la imagen y vuelve a crear el contenedor
`ci-gateway` antes de correr la prueba. Los actores detached antiguos se
reemplazan al conectar; su estado en memoria (incluidos jobs de ejecuciones
anteriores) no se puede recuperar.

La prueba envía `sleep 30; echo recovered` cuando `ray-worker-1` es el único
worker, lo mata durante la ejecución y levanta `ray-worker-2`. Comprueba que el
job termina en `SUCCEEDED`, que `attempts[0].cause` es `WORKER`, que hay un
intento exitoso posterior y que ambos intentos registran nodos distintos.
Después envía `exit 1` y comprueba `FAILED_TASK` con un único intento `TASK`.

## Caso manual: fallo de tarea sin reintento

Con el cluster activo, ejecuta:

```powershell
docker exec ci-gateway python -m gateway.cli submit "exit 1" --wait
```

El comando devuelve código de salida 1 (es el resultado esperado del job).
En el JSON final comprueba `state: FAILED_TASK`, `failure_kind: TASK` y un
único elemento en `attempts[]`, con `cause: TASK` y `exit_code: 1`.

## Caso manual: caída de worker

Para inspeccionar la transición sin la prueba automatizada, deja únicamente
`ray-worker-1` activo, envía la tarea y conserva el ID que imprime:

```powershell
docker exec ci-gateway python -m gateway.cli submit "sleep 30; echo recovered"
```

En otra consola, mata el worker y levanta el segundo:

```powershell
docker kill ray-worker-1
docker run -d --name ray-worker-2 --hostname=ray-worker-2 --network ci-net --shm-size=1g --cpus=2 --memory=2g `
  -e NODE_NAME=ray-worker-2 evil-builder:latest ray start --address=ray-head:6379 --num-cpus=2 --block
```

Consulta el job sustituyendo `<JOB_ID>`:

```powershell
docker exec ci-gateway python -m gateway.cli status <JOB_ID>
```

Durante la recuperación puede verse `FAILED_INFRA` con `retrying: true` y el intento `WORKER`;
tras el backoff y el segundo intento debe terminar en `SUCCEEDED`. En
`attempts[]`, compara el nodo del primer intento con el del intento exitoso.

## Resultado confirmado con ACK perdido

El ledger de resultados vive en el actor del artifact store, colocado en el head.
Para inyectar una pérdida después del commit, levanta `ray-head` con
`-e CI_FAULT_DROP_ACK=1` antes de iniciar Ray. El `JobManagerActor` hereda esa
variable; el worker también puede activarla en su propio entorno. Ejecuta desde
PowerShell:

```powershell
./tests/docker/test-idempotent-result.ps1
```

El script espera dos registros de intento: `NETWORK` para el ACK perdido y un
segundo intento con `replayed: true`, que recupera el resultado confirmado sin
volver a ejecutar el comando. El job debe quedar `SUCCEEDED` con un solo artefacto.
Quita `CI_FAULT_DROP_ACK` al recrear `ray-head` para desactivar la inyección.

La garantía es at-least-once para ejecutar el comando y exactly-once para
confirmar el resultado y su manifiesto de artefactos mientras viva el actor
ledger. Efectos externos arbitrarios del comando (por ejemplo, una petición a
un servicio externo) no se pueden deshacer ni deduplicar sin cooperación de ese
servicio. Si un worker cae antes de registrar el resultado, el comando puede
ejecutarse otra vez. Los blobs se deduplican por SHA-256 en el artifact store.
Cada intento también incluye `node_id` y `node_ip`. Ray conserva estos datos en
el error de caída; el gateway asocia el ID con el hostname/IP que observó al
enviar la tarea. Para que `node` muestre `ray-worker-1`, configura el hostname
del contenedor con `--hostname=ray-worker-1`.
