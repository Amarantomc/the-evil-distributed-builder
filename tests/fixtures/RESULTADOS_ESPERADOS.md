# Resultados esperados de los casos de prueba

Cada `NN_*.yaml` de esta carpeta es un pipeline que se sube desde la web (o con
`gateway.cli submit -f`). Todos son autocontenidos: no usan `inputs`, el codigo va escrito
dentro del propio YAML. La cabecera de cada archivo repite `Requiere` y `Esperado`.

## Resumen

| #  | Que prueba                                                              | Requiere                  | Esperado (job) |
|----|-------------------------------------------------------------------------|---------------------------|----------------|
| 01 | Python puro con unittest, sin red                                       | python3                   | SUCCEEDED      |
| 02 | pip + pytest (fixtures, parametrize, skip, xfail)                       | python3, pip, red         | SUCCEEDED      |
| 03 | jinja2 + pyyaml generando un informe HTML                               | python3, pip, red         | SUCCEEDED      |
| 04 | "Matriz" de variables de entorno en paralelo, con anclas YAML           | python3, pip, red         | SUCCEEDED      |
| 05 | C: `-O0` y `-O2` en paralelo y comparacion de resultados               | cc                        | SUCCEEDED      |
| 06 | Proyecto C multi-fichero con Makefile: build, test, package, smoke      | cc, make                  | SUCCEEDED      |
| 07 | Node con su runner de tests integrado (sin `npm install`)               | node >= 18                | SUCCEEDED      |
| 08 | npm + lodash                                                            | node, npm, red            | SUCCEEDED      |
| 09 | CI en diamante con un `.pyz` empaquetado                                | python3, pip, red         | SUCCEEDED      |
| 10 | El worker muere de verdad (`kill -9 $PPID`)                             | nada                      | FAILED_INFRA   |
| 11 | Python -> C -> Node -> Python, verificando entre lenguajes              | python3, cc, node         | SUCCEEDED      |
| 12 | Pipeline de datos con CSV: fan-out de 3 analisis y fan-in a un informe  | python3                   | SUCCEEDED      |
| 13 | Un test falla; los pasos siguientes se saltan, las ramas libres siguen  | python3                   | FAILED_TASK    |
| 14 | Error de compilacion en C                                               | cc                        | FAILED_TASK    |
| 15 | Dos timeouts, incluido un proceso hijo que debe morir                   | python3                   | FAILED_TASK    |
| 16 | `pip install` de un paquete inexistente                                 | python3, pip, red         | FAILED_TASK    |
| 17 | La tarea sale con exit 0 pero no crea el output declarado               | nada                      | FAILED_TASK    |
| 18 | Reserva de CPU y memoria compitiendo por los workers                    | python3                   | SUCCEEDED      |
| 19 | 8 MB + 300 ficheros verificados por sha256 en 3 consumidores            | python3 >= 3.9            | SUCCEEDED      |
| 20 | Trabajo identico repetido a proposito (linea base sin cache)            | python3, pip, red         | SUCCEEDED      |
| 21 | Logs en vivo: una linea por segundo, visibles mientras la tarea corre   | python3                   | SUCCEEDED      |

## Como se calcula el estado del job

- Todas las tareas `SUCCEEDED` -> **SUCCEEDED**.
- Alguna tarea `FAILED_INFRA` (el worker o la red fallaron, no el codigo) -> **FAILED_INFRA**.
- Si no, alguna `FAILED_TASK` o `SKIPPED` -> **FAILED_TASK**.
- Una tarea cuyo antecesor fallo queda `SKIPPED` y nunca se ejecuta. Las ramas que no dependen
  de la que fallo **siguen ejecutandose** hasta el final.

## Estado esperado de cada tarea

### Casos que terminan bien (01-09, 11, 12, 18-21)

Todas las tareas terminan `SUCCEEDED` con exit code 0.

| #  | Tareas                                                                                  |
|----|-----------------------------------------------------------------------------------------|
| 01 | write-code -> run-tests -> benchmark                                                    |
| 02 | install-deps, write-code -> run-tests                                                   |
| 03 | install-deps, write-inputs -> render -> verify                                          |
| 04 | install-deps, write-tests -> test-seed-1, test-seed-42, test-seed-2026 (paralelo) -> summary |
| 05 | check-toolchain -> write-source -> build-o0, build-o2 (paralelo) -> run-and-compare     |
| 06 | write-project -> build -> test -> package -> smoke                                      |
| 07 | check-node -> write-code -> lint, run-tests (paralelo)                                  |
| 08 | check-npm -> install-deps, write-app -> run-app -> verify                               |
| 09 | install-deps, write-project -> lint, unit-tests, integration-tests -> package -> smoke  |
| 11 | gen-data, build-stats -> run-stats -> render-json -> verify                             |
| 12 | gen-csv -> by-region, by-product, top-customers (paralelo) -> merge-report              |
| 18 | cpu-heavy-a/b/c, mem-hungry, light -> report                                            |
| 19 | generate -> verify-1, verify-2, verify-3 (paralelo) -> final                            |
| 20 | compute-1/2/3, install-six-1/2 -> compare, check-six                                    |
| 21 | ticker, py-ticker (paralelo); ticker -> after                                           |

Notas:
- **18**: cada `cpu-heavy` pide 2 CPU. Con un solo worker de 2 CPU (como en el README) corren de
  una en una; con mas CPU, en paralelo. El resultado es el mismo, cambia la duracion total.
- **20**: ejecuta tres veces el mismo calculo y dos veces la misma instalacion a proposito. Sirve
  como linea base: cuando exista la cache por contenido, las repeticiones deberian ser "hit".
- **21**: comprueba el streaming. `ticker` dura ~11 s y sus lineas `tick N/10` deben aparecer
  espaciadas ~1 s en el panel de la tarea (o con `--follow`), no todas de golpe al final.
  `py-ticker` mezcla stdout y stderr en orden y su ultima linea no lleva salto: se muestra al
  cerrar la tarea. Si todo aparece junto al acabar, el log en vivo no esta funcionando.

### Casos que fallan (10, 13-17)

#### 10 - worker muerto -> job `FAILED_INFRA`

| Tarea        | Estado         | Tipo de fallo | Exit code | Detalle                                   |
|--------------|----------------|---------------|-----------|-------------------------------------------|
| before       | SUCCEEDED      | NONE          | 0         |                                           |
| crash-worker | **FAILED_INFRA** | INFRA       | (ninguno) | `WorkerCrashedError: The worker died...`  |
| after-crash  | SKIPPED        | NONE          | (ninguno) | skipped: a dependency did not succeed     |
| independent  | SUCCEEDED      | NONE          | 0         |                                           |

Es el unico caso con fallo de **infraestructura**: el comando nunca termina, por eso no hay exit code.

#### 13 - test unitario falla -> job `FAILED_TASK`

| Tarea      | Estado          | Tipo de fallo | Exit code |
|------------|-----------------|---------------|-----------|
| write-code | SUCCEEDED       | NONE          | 0         |
| lint       | SUCCEEDED       | NONE          | 0         |
| unit-tests | **FAILED_TASK** | TASK          | 1         |
| package    | SKIPPED         | NONE          | -         |
| deploy     | SKIPPED         | NONE          | -         |
| docs       | SUCCEEDED       | NONE          | 0         |

#### 14 - error de compilacion en C -> job `FAILED_TASK`

| Tarea        | Estado          | Tipo de fallo | Exit code |
|--------------|-----------------|---------------|-----------|
| write-source | SUCCEEDED       | NONE          | 0         |
| compile      | **FAILED_TASK** | TASK          | 1         |
| test         | SKIPPED         | NONE          | -         |
| package      | SKIPPED         | NONE          | -         |
| docs         | SUCCEEDED       | NONE          | 0         |

El log de `compile` muestra el diagnostico del compilador.

#### 15 - timeouts -> job `FAILED_TASK`

| Tarea      | Estado          | Tipo de fallo | Exit code |
|------------|-----------------|---------------|-----------|
| busy-loop  | **FAILED_TASK** | TIMEOUT       | -9        |
| sleeper    | **FAILED_TASK** | TIMEOUT       | -9        |
| after-loop | SKIPPED         | NONE          | -         |
| healthy    | SUCCEEDED       | NONE          | 0         |

Tras el timeout no debe quedar ningun `sleep 120` vivo en el worker (se mata el grupo de procesos).

#### 16 - paquete pip inexistente -> job `FAILED_TASK`

| Tarea        | Estado          | Tipo de fallo | Exit code |
|--------------|-----------------|---------------|-----------|
| install-deps | **FAILED_TASK** | TASK          | 1         |
| tests        | SKIPPED         | NONE          | -         |
| smoke        | SUCCEEDED       | NONE          | 0         |

#### 17 - output declarado que no existe -> job `FAILED_TASK`

| Tarea       | Estado          | Tipo de fallo | Exit code | Detalle              |
|-------------|-----------------|---------------|-----------|----------------------|
| build       | **FAILED_TASK** | TASK          | **0**     | `missing output: dist` |
| test        | SKIPPED         | NONE          | -         |                      |
| other-build | SUCCEEDED       | NONE          | 0         |                      |
| other-test  | SUCCEEDED       | NONE          | 0         |                      |

Caso limite: el comando salio con exit 0 y aun asi la tarea falla, porque no creo `dist`.

## Si algo no coincide

- `command not found` / exit 127 en los casos 05, 06, 07, 08, 11: falta esa herramienta en el
  worker. Con Docker deben venir en la imagen (ver `Dockerfile`).
- 02, 03, 04, 08, 09, 16, 20 necesitan salida a internet desde el worker (PyPI / registro npm).
- Los artefactos llegan con `mtime = 0` (1970): herramientas que no admiten fechas anteriores a
  1980 (por ejemplo `zipapp`) necesitan un `touch` previo, como hace el caso 09.
