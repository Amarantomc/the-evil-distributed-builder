from typing import List


class InvalidJobSpec(Exception):
    """El JobSpec no es valido. `errors` lista TODOS los problemas encontrados."""

    def __init__(self, errors: List[str]):
        self.errors = list(errors)
        super().__init__("; ".join(self.errors))

    def __reduce__(self):   # Ray la serializa; el __init__ por defecto rompe `errors`
        return (InvalidJobSpec, (self.errors,))


class UnsupportedJobSpec(Exception):
    """El spec es valido pero este runtime aun no sabe ejecutarlo."""
