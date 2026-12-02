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

from domain.artifact import sha256_hex
from domain.i_blob_store import BlobCorrupt, BlobNotFound, BlobStore

NAMESPACE = "ci"
STORE_NAME = "artifact_store"





@ray.remote(num_cpus=0)
class ArtifactStoreActor:
    def __init__(self):
        self._refs: Dict[str, "ray.ObjectRef"] = {}
        self._sizes: Dict[str, int] = {}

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


def get_or_create_store():
    return ArtifactStoreActor.options(
        name=STORE_NAME, namespace=NAMESPACE,
        get_if_exists=True, lifetime="detached").remote()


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
