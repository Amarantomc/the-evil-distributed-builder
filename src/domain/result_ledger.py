"""In-memory protocol for first-writer-wins task result commits.

The Ray actor serializes these operations. The ledger only promises exactly-once
commit while that actor's state survives; command execution remains at-least-once.
"""
from copy import deepcopy
from typing import Dict, Optional


class ResultLedger:
    def __init__(self):
        self._results: Dict[str, dict] = {}
        self._active_attempts: Dict[str, tuple] = {}

    def prepare_attempt(self, result_key: str, attempt_id: str, attempt_no: int) -> dict:
        committed = self._results.get(result_key)
        if committed is not None:
            return {"committed": deepcopy(committed)}
        active = self._active_attempts.get(result_key)
        if active is not None:
            active_no, active_id = active
            if attempt_no < active_no or (attempt_no == active_no and attempt_id != active_id):
                return {"stale": True}
        self._active_attempts[result_key] = (attempt_no, attempt_id)
        return {"ready": True}

    def commit_result(self, result_key: str, attempt_id: str, attempt_no: int,
                      result: dict) -> dict:
        committed = self._results.get(result_key)
        if committed is not None:
            return {"committed": deepcopy(committed), "duplicate": True}
        if self._active_attempts.get(result_key) != (attempt_no, attempt_id):
            return {"stale": True}
        committed = {"attempt_id": attempt_id, "attempt_no": attempt_no,
                     "result": deepcopy(result)}
        self._results[result_key] = committed
        return {"committed": deepcopy(committed), "duplicate": False}

    def get_result(self, result_key: str) -> Optional[dict]:
        result = self._results.get(result_key)
        return deepcopy(result) if result is not None else None
