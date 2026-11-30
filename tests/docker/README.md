# Pruebas de reintentos en Docker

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
Cada intento también incluye `node_id` y `node_ip`. Ray conserva estos datos en
el error de caída; el gateway asocia el ID con el hostname/IP que observó al
enviar la tarea. Para que `node` muestre `ray-worker-1`, configura el hostname
del contenedor con `--hostname=ray-worker-1`.
