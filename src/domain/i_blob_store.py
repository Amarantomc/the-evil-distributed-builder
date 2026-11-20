
from abc import ABC,abstractmethod
class BlobStore(ABC):
    @abstractmethod
    def put(self, data: bytes) -> str:
        """Guarda bytes y devuelve su sha256. Idempotente."""
        pass
    @abstractmethod
    def get(self, sha256: str) -> bytes:
        """Devuelve los bytes (verificando el hash) o lanza BlobNotFound."""
        pass
    @abstractmethod
    def has(self, sha256: str) -> bool:
        pass

class BlobNotFound(KeyError):
    pass
class BlobCorrupt(Exception):
    pass