from typing import Dict, List
import ray
import os
import socket

from domain.i_blob_store import BlobCorrupt, BlobNotFound
from domain.i_runtime import ResultAckDroppedError
from ray_runtime.artifact_store import RayBlobStore
from worker_exec.log_sink import BatchedSink
from worker_exec.sandbox import run_command
@ray.remote
def run_attempt(command: str, timeout_s: int, attempt_id: str,
                input_hashes: List[str], outputs: List[str],
                env: Dict[str, str], result_key: str, attempt_no: int,
                drop_ack: bool = False, log_store=None) -> dict:
    store = RayBlobStore()

    prepared = store.prepare_attempt(result_key, attempt_id, attempt_no)
    if "committed" in prepared:
        return _replayed(prepared["committed"])
    if prepared.get("stale"):
        return {"status": "STALE_ATTEMPT", "detail": "attempt epoch has been superseded",
                "node": _node(), "artifacts": {}}

    # Traer las entradas (cada una se verifica contra su hash al recibirla)
    blobs = []
    try:
        for h in input_hashes:
            blobs.append(store.get(h))
    except BlobNotFound as e:
        # Determinista para el usuario (hash inexistente): fallo de tarea.
        return _commit(store, result_key, attempt_id, attempt_no, {
            "status": "TASK_FAILED", "exit_code": None, "output": "", "node": _node(),
            "duration_s": 0.0, "detail": f"input artifact not found: {e.args[0]}",
            "artifacts": {},
        }, drop_ack)
    except BlobCorrupt as e:
        return _commit(store, result_key, attempt_id, attempt_no, {
            "status": "INFRA_FAILED", "exit_code": None, "output": "", "node": _node(),
            "duration_s": 0.0, "detail": f"corrupt input artifact: {e.args[0]}",
            "artifacts": {},
        }, drop_ack)

    # Salida en vivo: el actor recibe trozos mientras el comando corre. Nunca rompe la tarea.
    sink = BatchedSink(lambda text: log_store.append.remote(attempt_id, text)) if log_store else None
    try:
        res = run_command(command, timeout_s, attempt_id, inputs=blobs, outputs=outputs, env=env,
                          on_output=sink.write if sink else None)
    finally:
        if sink:
            sink.close()
            try:   # los envios de un mismo origen llegan en orden: al volver, el log esta completo
                ray.get(log_store.close.remote(attempt_id))
            except Exception:   # noqa: BLE001
                pass

    # Publicar artefactos (el actor hace el ray.put)
    published = {}
    for path, data in res.artifacts.items():
        published[path] = {"sha256": store.put(data), "size": len(data)}

    log_sha = store.put(res.output.encode("utf-8")) if res.output else None   # log final persistido

    if res.timed_out:
        status = "TIMEOUT"
    elif res.exit_code != 0 or res.error:
        status = "TASK_FAILED"
    else:
        status = "OK"
    result = {
        "status": status,
        "exit_code": res.exit_code,
        "output": res.output,
        "node": _node(),
        "duration_s": res.duration_s,
        "detail": res.error or "",
        "artifacts": published,
        "log_sha256": log_sha,
        "log_truncated": res.truncated,
    }
    return _commit(store, result_key, attempt_id, attempt_no, result, drop_ack)


def _commit(store: RayBlobStore, result_key: str, attempt_id: str, attempt_no: int,
            result: dict, drop_ack: bool) -> dict:
    committed = store.commit_result(result_key, attempt_id, attempt_no, result)
    if committed.get("stale"):
        return {"status": "STALE_ATTEMPT", "detail": "attempt epoch has been superseded",
                "node": result.get("node"), "artifacts": {}}
    canonical = committed["committed"]
    if drop_ack or os.environ.get("CI_FAULT_DROP_ACK") == "1":
        raise ResultAckDroppedError(
            f"injected lost acknowledgment after commit for {result_key} "
            f"({canonical['attempt_id']})")
    return canonical["result"]


def _replayed(committed: dict) -> dict:
    result = dict(committed["result"])
    result["replayed"] = True
    result["replayed_from"] = committed["attempt_id"]
    return result


@ray.remote
def whoami(sleep_s: float = 1.0) -> str:
    """Tarea trivial para probar que Ray reparte trabajo entre nodos."""
    import time
    time.sleep(sleep_s)
    return _node()

def _node() -> str:
    return os.environ.get("NODE_NAME", socket.gethostname())
