"""Clasifica fallos de transporte/ejecucion observados por el driver."""
from domain.i_runtime import AttemptResult, ResultAckDroppedError
from api.job_status import FailureKind
import ray.exceptions as rx
import re


def _types(*names):
    return tuple(t for name in names if isinstance((t := getattr(rx, name, None)), type))


_WORKER_TYPES = _types("WorkerCrashedError", "NodeDiedError")
_NETWORK_TYPES = _types("RaySystemError", "LocalRayletDiedError", "ObjectLostError")
_DISCONNECT_TYPES = _types("RayActorError")
_NODE_ID_RE = re.compile(r"node\s*id:\s*([0-9a-f]+)", re.IGNORECASE)
_NODE_IP_RE = re.compile(r"node\s*ip:\s*([^\s,]+)", re.IGNORECASE)


def map_exception(exc: BaseException, node_metadata=None) -> AttemptResult:
    """Map Ray wrappers and their underlying causes to retry policy categories."""
    cause = exc
    seen = set()
    while cause is not None and id(cause) not in seen:
        seen.add(id(cause))
        if _WORKER_TYPES and isinstance(cause, _WORKER_TYPES):
            kind = FailureKind.WORKER
            break
        # Ray versions differ in how they expose a remote custom exception:
        # some keep the original object in ``cause``, others only its text.
        if (isinstance(cause, ResultAckDroppedError) or
                type(cause).__name__ == "ResultAckDroppedError" or
                "ResultAckDroppedError" in str(cause)):
            kind = FailureKind.NETWORK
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
    detail = f"{type(exc).__name__}: {exc}"
    node_id_match = _NODE_ID_RE.search(detail)
    node_ip_match = _NODE_IP_RE.search(detail)
    node_id = node_id_match.group(1) if node_id_match else None
    node_ip = node_ip_match.group(1).rstrip(".") if node_ip_match else None
    metadata = (node_metadata or {}).get(node_id, {})
    # Ray's error keeps IP and node ID after a node disappears. The cached
    # node table supplies its hostname, which can be the configured container name.
    node = metadata.get("NodeManagerHostname") or metadata.get("NodeManagerAddress") or node_ip
    return AttemptResult(status=status, detail=detail, node=node,
                         node_id=node_id, node_ip=node_ip or metadata.get("NodeManagerAddress"))
