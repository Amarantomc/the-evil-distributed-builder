"""Agrupa la salida del comando en envios cada pocos cientos de ms. Python puro.

Una llamada remota por linea saturaria al actor con un comando verboso; esperar a tener
mucho retrasaria el log. Un hilo vacia el buffer cada `interval_s` y `write` lo vacia
antes si crece demasiado. `send` se llama siempre en orden y con el lock tomado.
"""
import threading
from typing import Callable, List


class BatchedSink:
    def __init__(self, send: Callable[[str], None], interval_s: float = 0.2,
                 max_chars: int = 64 * 1024):
        self._send, self._interval, self._max = send, interval_s, max_chars
        self._buf: List[str] = []
        self._size = 0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def write(self, text: str) -> None:
        with self._lock:
            self._buf.append(text)
            self._size += len(text)
            if self._size >= self._max:
                self._flush()

    def close(self) -> None:
        """Envia lo pendiente. Tras volver, `send` no se vuelve a llamar."""
        self._stop.set()
        self._thread.join()
        with self._lock:
            self._flush()

    def _loop(self) -> None:
        while not self._stop.wait(self._interval):
            with self._lock:
                self._flush()

    def _flush(self) -> None:
        if not self._buf:
            return
        text, self._buf, self._size = "".join(self._buf), [], 0
        try:
            self._send(text)
        except Exception:   # noqa: BLE001  perder log en vivo no debe romper la tarea
            pass
