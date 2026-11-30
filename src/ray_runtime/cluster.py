

import os
import socket
from urllib.parse import urlparse

import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from ray_runtime.ray_job_manager import JobManagerActor


NAMESPACE = "ci"
ACTOR_NAME = "job_manager"


def connect():
    if ray.is_initialized():
        return
    ray.init(address=os.environ.get("RAY_ADDRESS", "auto"),
             namespace=NAMESPACE, log_to_driver=False, logging_level="WARNING")


def get_manager():
    head_node_id = _head_node_id()
    try:
        actor = ray.get_actor(ACTOR_NAME, namespace=NAMESPACE)
        try:
            current_node_id = ray.get(actor.node_id.remote())
        except (ray.exceptions.ActorDiedError, ray.exceptions.RayActorError,
                ray.exceptions.RayTaskError):
            # Dead actors and pre-upgrade actors without node_id are replaced.
            pass
        else:
            if current_node_id == head_node_id:
                return actor
            # Detached actors survive gateway restarts. Recreate legacy actors
            # placed on workers so worker loss cannot take the scheduler down.
            ray.kill(actor, no_restart=True)
    except ValueError:  # named actor does not exist yet
        pass

    return JobManagerActor.options(
        name=ACTOR_NAME, namespace=NAMESPACE, get_if_exists=True,
        lifetime="detached", scheduling_strategy=NodeAffinitySchedulingStrategy(
            node_id=head_node_id, soft=False)).remote()


def _head_node_id() -> str:
    """Resolve the head from RAY_ADDRESS; fallback to a unique zero-CPU node."""
    address = os.environ.get("RAY_ADDRESS", "auto")
    parsed = urlparse(address if "://" in address else "")
    head_ip = None
    if parsed.hostname:
        try:
            head_ip = socket.gethostbyname(parsed.hostname)
        except OSError:
            pass

    alive = [node for node in ray.nodes() if node.get("Alive")]
    if head_ip:
        for node in alive:
            if node.get("NodeManagerAddress") == head_ip:
                return node["NodeID"]

    # `ray start --head --num-cpus=0` is this project's documented setup.
    candidates = [node for node in alive if node.get("Resources", {}).get("CPU") == 0]
    if len(candidates) == 1:
        return candidates[0]["NodeID"]
    raise RuntimeError(
        "cannot identify the Ray head node; set RAY_ADDRESS to ray://<head-host>:10001 "
        "or run the head with --num-cpus=0")
