
class ArtifactError(Exception):
    pass


class InvalidPath(ArtifactError):
    pass


class OutputMissing(ArtifactError):
    def __init__(self, path: str):
        super().__init__(f"missing output: {path}")
        self.path = path


class ArtifactTooLarge(ArtifactError):
    def __init__(self, path: str, size: int, limit: int):
        super().__init__(f"artifact too large: {path} is {size} bytes (limit {limit})")