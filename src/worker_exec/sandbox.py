"""Ejecuta un comando en un directorio temporal propio. Python puro, sin Ray.
"""


import os
import shutil
import signal
import codecs
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional, Sequence

from domain.artifact import MAX_ARTIFACT_BYTES, MAX_JOB_ARTIFACT_BYTES, check_rel, pack_output, unpack
from domain.artifact_error import ArtifactError, ArtifactTooLarge


MAX_OUTPUT = 1_000_000  # bytes
TRUNCATED_MARK = f"[log truncated: output exceeded {MAX_OUTPUT} bytes]"


@dataclass
class ExecResult:
    exit_code: int
    output: str
    timed_out: bool
    duration_s: float
    artifacts: Dict[str, bytes] = field(default_factory=dict)  # path -> tar
    error: Optional[str] = None   # fallo de entradas/salidas (cuenta como fallo de tarea)
    truncated: bool = False       # la salida se paso de MAX_OUTPUT y se descarto el resto


class _OutputPump(threading.Thread):
    """Lee la salida del proceso MIENTRAS corre y la reparte en trozos.

    Sigue leyendo (y descartando) pasado el limite: si dejara de leer, la tuberia se
    llenaria y el proceso hijo se bloquearia. Un trozo puede acabar a media linea; quien
    lo recibe junta las lineas.
    """

    def __init__(self, stream, on_output: Optional[Callable[[str], None]]):
        super().__init__(daemon=True)
        self._stream, self._on_output = stream, on_output
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._parts: List[str] = []
        self._kept = 0
        self.truncated = False

    def run(self) -> None:
        while True:
            try:
                raw = self._stream.read1(65536)
            except (OSError, ValueError):   # el stream se cerro desde fuera
                break
            if not raw:
                break
            if self.truncated:
                continue                    # seguir drenando, sin guardar
            room = MAX_OUTPUT - self._kept
            self._emit(self._decoder.decode(raw[:room]))
            self._kept += min(len(raw), room)
            if len(raw) > room:
                self._truncate()
        if not self.truncated:
            self._emit(self._decoder.decode(b"", final=True))

    def _truncate(self) -> None:
        self.truncated = True
        self._emit(self._decoder.decode(b"", final=True))
        sep = "" if not self._parts or self.text.endswith("\n") else "\n"
        self._emit(f"{sep}{TRUNCATED_MARK}\n")

    def _emit(self, text: str) -> None:
        if not text:
            return
        self._parts.append(text)
        if self._on_output is not None:
            try:
                self._on_output(text)
            except Exception:   # noqa: BLE001  un destino de logs roto no debe parar el comando
                self._on_output = None

    @property
    def text(self) -> str:
        return "".join(self._parts)


def run_command(command: str, timeout_s: int, attempt_id: str,
                work_root: Optional[str] = None,
                inputs: Sequence[bytes] = (),
                outputs: Sequence[str] = (),
                env: Optional[Dict[str, str]] = None,
                on_output: Optional[Callable[[str], None]] = None,
                max_artifact_bytes: int = MAX_ARTIFACT_BYTES,
                max_job_bytes: int = MAX_JOB_ARTIFACT_BYTES) -> ExecResult:
    start = time.time()

    # 1. validar outputs antes de gastar tiempo ejecutando
    try:
        out_paths: List[str] = [check_rel(o) for o in outputs]
    except ArtifactError as e:
        return ExecResult(-1, "", False, 0.0, error=f"invalid output declaration: {e}")

    work_root = work_root or os.environ.get("CI_WORK_ROOT", "/tmp/ci-work")
    os.makedirs(work_root, exist_ok=True)
    workdir = tempfile.mkdtemp(prefix=f"attempt-{attempt_id}-", dir=work_root)
    try:
        # 2. materializar entradas
        try:
            for blob in inputs:
                unpack(blob, workdir)
        except ArtifactError as e:
            return ExecResult(-1, "", False, time.time() - start,
                              error=f"invalid input: {e}")

        # 3. ejecutar. Python/C escriben por bloques si stdout es una tuberia: pedimos
        # Python sin buffer por defecto para que las lineas lleguen mientras corre.
        proc = subprocess.Popen(
            command, shell=True, cwd=workdir,
            env={"PYTHONUNBUFFERED": "1", **os.environ, **(env or {})},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            start_new_session=True,  # para matar todo el grupo en timeout
        )
        pump = _OutputPump(proc.stdout, on_output)
        pump.start()
        try:
            proc.wait(timeout=timeout_s)
            timed_out = False
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
            timed_out = True
        pump.join(timeout=2)     # ultimas lineas; no esperar a un nieto que retenga la tuberia
        if pump.is_alive():
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            pump.join(timeout=2)
        proc.stdout.close()
        text = pump.text
        code = proc.returncode if not timed_out else -9
        res = ExecResult(code, text, timed_out, 0.0, truncated=pump.truncated)

        # 4. publicar outputs solo si la tarea tuvo exito
        if code == 0 and out_paths:
            total = 0
            try:
                for rel in out_paths:
                    data = pack_output(workdir, rel, max_artifact_bytes)
                    total += len(data)
                    if total > max_job_bytes:
                        raise ArtifactTooLarge(rel, total, max_job_bytes)
                    res.artifacts[rel] = data
            except ArtifactError as e:
                res.artifacts = {}
                res.error = str(e)
        res.duration_s = time.time() - start
        return res
    finally:
        if os.environ.get("CI_KEEP_WORKDIR") != "1":
            shutil.rmtree(workdir, ignore_errors=True)