"""Logs por intento, en memoria. Python puro, sin Ray (el actor lo envuelve).

Un intento escribe trozos de texto que pueden acabar a media linea. Solo se publican las
lineas COMPLETAS, asi el offset (numero de lineas) nunca cambia de significado: lo que ya
se leyo no se mueve. Al cerrar el intento se publica la ultima linea, aunque no tenga `\n`.
"""
from dataclasses import dataclass, field
from typing import Dict, List, Tuple


def split_lines(text: str) -> List[str]:
    """Misma regla para el log en vivo y el final (`splitlines` partiria tambien en \\r)."""
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    return lines


@dataclass
class _Log:
    lines: List[str] = field(default_factory=list)
    partial: str = ""
    closed: bool = False


class LogStore:
    def __init__(self):
        self._logs: Dict[str, _Log] = {}

    def append(self, key: str, text: str) -> None:
        log = self._logs.setdefault(key, _Log())
        if log.closed:
            return
        *done, log.partial = (log.partial + text).split("\n")
        log.lines.extend(done)

    def close(self, key: str) -> None:
        log = self._logs.setdefault(key, _Log())
        if log.partial:
            log.lines.append(log.partial)
            log.partial = ""
        log.closed = True

    def read(self, key: str, offset: int = 0) -> Tuple[List[str], int, bool]:
        """(lineas desde `offset`, siguiente offset, intento cerrado)."""
        log = self._logs.get(key)
        if log is None:
            return [], offset, False
        return log.lines[offset:], max(len(log.lines), offset), log.closed

    def drop(self, key: str) -> None:
        self._logs.pop(key, None)
