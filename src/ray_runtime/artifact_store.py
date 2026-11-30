"""Almacen de artefactos sobre el object store de Ray, indexado por sha256.

Que hace Ray por nosotros: serializar, mover los bytes entre nodos y liberar
memoria. Que hacemos nosotros: el indice hash -> ObjectRef y la verificacion.

Decisiones que conviene recordar:
  * el `ray.put` lo hace el ACTOR (no el executor): si el worker que produjo el
    objeto muere, el objeto no se pierde con el.
  * el actor conserva el ObjectRef en un dict; si no, Ray liberaria el objeto.
  * punto unico de fallo: si muere el actor se pierden los artefactos (pregunta
    para la Fase 2: CAS en disco por worker).
"""
from typing import Dict, List
import ray
from ray.util.scheduling_strategies import NodeAffinitySchedulingStrategy

from domain.artifact import sha256_hex
from domain.i_blob_store import BlobCorrupt, BlobNotFound, BlobStore
from domain.result_ledger import ResultLedger

NAMESPACE = "ci"
# Bump the name when adding actor methods: detached actors keep the old class alive.
STORE_NAME = "artifact_store_v2"





@ray.remote(num_cpus=0)
class ArtifactStoreActor:
    def __init__(self):
        self._refs: Dict[str, "ray.ObjectRef"] = {}
        self._sizes: Dict[str, int] = {}
        self._ledger = ResultLedger()

    def put(self, data: bytes) -> str:
        h = sha256_hex(data)
        if h not in self._refs:             # idempotente por contenido
            self._refs[h] = ray.put(data)
            self._sizes[h] = len(data)
        return h

    def has(self, h: str) -> bool:
        return h in self._refs

    def get_ref(self, h: str) -> List:
        # Se devuelve dentro de una lista para que Ray NO resuelva el objeto aqui:
        # el consumidor hace ray.get() y los bytes viajan del object store a el.
        if h not in self._refs:
            return []
        return [self._refs[h]]

    def stats(self) -> dict:
        return {"blobs": len(self._refs), "bytes": sum(self._sizes.values())}

    def prepare_attempt(self, result_key: str, attempt_id: str, attempt_no: int) -> dict:
        """Atomically return a committed result or register the current attempt epoch."""
        return self._ledger.prepare_attempt(result_key, attempt_id, attempt_no)

    def commit_result(self, result_key: str, attempt_id: str, attempt_no: int,
                      result: dict) -> dict:
        """First valid commit wins; repeated commits return the same canonical result."""
        return self._ledger.commit_result(result_key, attempt_id, attempt_no, result)

    def get_result(self, result_key: str):
        return self._ledger.get_result(result_key)


def get_or_create_store():
    head = next((node for node in ray.nodes() if node.get("Alive") and
                 node.get("Resources", {}).get("node:__internal_head__")), None)
    if head is None:
        raise RuntimeError("cannot place the artifact/result store: Ray head node was not found")
    return ArtifactStoreActor.options(
        name=STORE_NAME, namespace=NAMESPACE,
        get_if_exists=True, lifetime="detached",
        scheduling_strategy=NodeAffinitySchedulingStrategy(node_id=head["NodeID"], soft=False),
    ).remote()


class RayBlobStore(BlobStore):
    

    def __init__(self, handle=None):
        self._h = handle or ray.get_actor(STORE_NAME, namespace=NAMESPACE)

    def put(self, data: bytes) -> str:
        return ray.get(self._h.put.remote(data))

    def has(self, h: str) -> bool:
        return ray.get(self._h.has.remote(h))

    def get(self, h: str) -> bytes:
        box = ray.get(self._h.get_ref.remote(h))
        if not box:
            raise BlobNotFound(h)
        data = ray.get(box[0])
        if sha256_hex(data) != h:
            raise BlobCorrupt(h)
        return data

    def stats(self) -> dict:
        return ray.get(self._h.stats.remote())

    def prepare_attempt(self, result_key: str, attempt_id: str, attempt_no: int) -> dict:
        return ray.get(self._h.prepare_attempt.remote(result_key, attempt_id, attempt_no))

    def commit_result(self, result_key: str, attempt_id: str, attempt_no: int,
                      result: dict) -> dict:
        return ray.get(self._h.commit_result.remote(result_key, attempt_id, attempt_no, result))

    def get_result(self, result_key: str):
        return ray.get(self._h.get_result.remote(result_key))
