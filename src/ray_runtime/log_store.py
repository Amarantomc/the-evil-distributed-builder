"""Actor de Ray que guarda los logs en vivo de los intentos (ver domain.log_store).

Lo crea el RayRuntime (dentro del JobManagerActor) y no es `detached`: vive y muere con el,
igual que los jobs en memoria, asi que no necesita versionarse por hash de codigo.
"""
from typing import List, Tuple
import ray

from domain.log_store import LogStore


@ray.remote(num_cpus=0)
class LogStoreActor:
    def __init__(self):
        self._store = LogStore()

    def append(self, key: str, text: str) -> None:
        self._store.append(key, text)

    def close(self, key: str) -> None:
        self._store.close(key)

    def read(self, key: str, offset: int = 0) -> Tuple[List[str], int, bool]:
        return self._store.read(key, offset)

    def drop(self, key: str) -> None:
        self._store.drop(key)
