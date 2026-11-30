import glob
import hashlib
import os
import socket
from urllib.parse import urlparse

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from ray_runtime.ray_job_manager import JobManagerActor


NAMESPACE = "ci"
ACTOR_NAME = "job_manager"

# Paquetes cuyo codigo se ejecuta DENTRO del actor (el gateway/API no cuenta).
_ACTOR_PACKAGES = ("api", "domain", "ray_runtime", "worker_exec")


def code_version(src_root: str = None) -> str:
    """Huella del codigo que corre en el actor. Cambia al editar cualquiera de esos .py."""
    root = src_root or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    h = hashlib.sha256()
    for pkg in _ACTOR_PACKAGES:
        for path in sorted(glob.glob(os.path.join(root, pkg, "**", "*.py"), recursive=True)):
            h.update(os.path.relpath(path, root).encode())
            with open(path, "rb") as f:
                h.update(f.read())
    return h.hexdigest()[:8]


def connect():
    if ray.is_initialized():
        return
    ray.init(address=os.environ.get("RAY_ADDRESS", "auto"),
             namespace=NAMESPACE, log_to_driver=False, logging_level="WARNING")


def get_manager():
    """Actor del JobManager, uno por version de codigo.

    El actor es `detached` (sobrevive al gateway). Con un nombre fijo, tras editar el
    codigo el gateway nuevo hablaria con un actor VIEJO (otras firmas -> errores 500).
    Con el hash en el nombre, un cambio crea un actor nuevo y se retira el anterior.
    Coste: los jobs en memoria del actor viejo se pierden (igual que al reiniciarlo).
    """
    head_node_id = _head_node_id()
    name = f"{ACTOR_NAME}-{code_version()}"
    handle = JobManagerActor.options(
        name=name, namespace=NAMESPACE,
        get_if_exists=True, lifetime="detached",
        scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=head_node_id, soft=False),
    ).remote()
    _retire_stale(name)
    return handle


def _retire_stale(current: str) -> None:
    for a in ray.util.list_named_actors(all_namespaces=True):
        n = a["name"]
        if a["namespace"] == NAMESPACE and n != current and n.startswith(ACTOR_NAME):
            try:
                ray.kill(ray.get_actor(n, namespace=NAMESPACE))
            except ValueError:   # ya no existe
                pass


def _head_node_id() -> str:
    """Resolve the head using Ray's explicit head resource or cluster address."""
    alive = [node for node in ray.nodes() if node.get("Alive")]
    for node in alive:
        resources = node.get("Resources", {})
        if resources.get("node:__internal_head__"):
            return node["NodeID"]

    address = os.environ.get("RAY_ADDRESS", "auto")
    parsed = urlparse(address if "://" in address else "")
    if parsed.hostname:
        try:
            head_ip = socket.gethostbyname(parsed.hostname)
            for node in alive:
                if node.get("NodeManagerAddress") == head_ip:
                    return node["NodeID"]
        except OSError:
            pass

    # Fallback for the documented --num-cpus=0 head when only one such node exists.
    candidates = [n for n in alive if n.get("Resources", {}).get("CPU") == 0]
    if len(candidates) == 1:
        return candidates[0]["NodeID"]
    raise RuntimeError("cannot identify the Ray head node from cluster metadata")
