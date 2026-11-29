"""Clasifica fallos de transporte/ejecucion observados por el driver."""
from domain.i_runtime import AttemptResult
from api.job_status import FailureKind
import ray.exceptions as rx


def _types(*names):
    return tuple(t for name in names if isinstance((t := getattr(rx, name, None)), type))


_WORKER_TYPES = _types("WorkerCrashedError", "NodeDiedError")
_NETWORK_TYPES = _types("RaySystemError", "LocalRayletDiedError", "ObjectLostError")
_DISCONNECT_TYPES = _types("RayActorError")


def map_exception(exc: BaseException) -> AttemptResult:
    """Map Ray wrappers and their underlying causes to retry policy categories."""
    cause = exc
    seen = set()
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if _WORKER_TYPES and isinstance(cause, _WORKER_TYPES):
            kind = FailureKind.WORKER
            break
        if (_NETWORK_TYPES and isinstance(cause, _NETWORK_TYPES)) or (
                _DISCONNECT_TYPES and isinstance(cause, _DISCONNECT_TYPES)):
            kind = FailureKind.NETWORK
            break
        nested = getattr(cause, "cause", None) or getattr(cause, "__cause__", None)
        if nested is None:
            kind = FailureKind.INFRA
            break
        cause = nested
    else:
        kind = FailureKind.INFRA
    status = "WORKER_FAILED" if kind == FailureKind.WORKER else (
        "NETWORK_FAILED" if kind == FailureKind.NETWORK else "INFRA_FAILED")
    return AttemptResult(status=status, detail=f"{type(exc).__name__}: {exc}")
