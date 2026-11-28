"""Ejecuta un comando en un directorio temporal propio. Python puro, sin Ray.
"""


import os
import shutil
import signal
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence

from domain.artifact import MAX_ARTIFACT_BYTES, MAX_JOB_ARTIFACT_BYTES, check_rel, pack_output, unpack
from domain.artifact_error import ArtifactError, ArtifactTooLarge


MAX_OUTPUT = 1_000_000  # bytes


@dataclass
class ExecResult:
    exit_code: int
    output: str
    timed_out: bool
    duration_s: float
    artifacts: Dict[str, bytes] = field(default_factory=dict)  # path -> tar
    error: Optional[str] = None   # fallo de entradas/salidas (cuenta como fallo de tarea)


def run_command(command: str, timeout_s: int, attempt_id: str,
                work_root: Optional[str] = None,
                inputs: Sequence[bytes] = (),
                outputs: Sequence[str] = (),
                env: Optional[Dict[str, str]] = None,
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

        # 3. ejecutar
        proc = subprocess.Popen(
            command, shell=True, cwd=workdir, env={**os.environ, **(env or {})},
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            start_new_session=True,  # para matar todo el grupo en timeout
        )
        try:
            out, _ = proc.communicate(timeout=timeout_s)
            timed_out = False
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            out, _ = proc.communicate()
            timed_out = True
        text = out[:MAX_OUTPUT].decode("utf-8", errors="replace")
        code = proc.returncode if not timed_out else -9
        res = ExecResult(code, text, timed_out, 0.0)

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