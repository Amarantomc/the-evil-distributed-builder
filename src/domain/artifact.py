"""Empaquetado/desempaquetado de artefactos..

* Un artefacto = un tar determinista (mismos bytes -> mismo sha256) de UN path.
* Rutas relativas y seguras: sin absolutas, sin '..', sin symlinks.
* tar sin compresion (gzip mete la fecha en la cabecera y rompe el determinismo).
"""
import hashlib
import io
import os
import tarfile
from typing import  Optional

from domain.artifact_error import ArtifactError, ArtifactTooLarge, InvalidPath, OutputMissing

MAX_ARTIFACT_BYTES = int(os.environ.get("CI_MAX_ARTIFACT_BYTES", 50 * 1024 * 1024))
MAX_JOB_ARTIFACT_BYTES = int(os.environ.get("CI_MAX_JOB_ARTIFACT_BYTES", 200 * 1024 * 1024))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def check_rel(path: str) -> str:
    """Normaliza y valida una ruta relativa segura."""
    if not path or path.strip() == "":
        raise InvalidPath("empty path")
    if os.path.isabs(path) or path.startswith("~"):
        raise InvalidPath(f"absolute paths are not allowed: {path}")
    norm = os.path.normpath(path)
    if norm == "." or norm == ".." or norm.startswith(".." + os.sep):
        raise InvalidPath(f"path escapes the workdir: {path}")
    return norm


def _reset(ti: tarfile.TarInfo) -> tarfile.TarInfo:
    if ti.issym() or ti.islnk():
        raise InvalidPath(f"links are not allowed: {ti.name}")
    ti.mtime = 0
    ti.uid = ti.gid = 0
    ti.uname = ti.gname = ""
    return ti


def pack_path(full_path: str, arcname: str, max_bytes: int = MAX_ARTIFACT_BYTES) -> bytes:
    """Empaqueta un fichero o directorio local como tar determinista.

    `arcname` es la ruta con la que quedara dentro del workdir al desempaquetar.
    """
    arcname = check_rel(arcname)
    if not os.path.lexists(full_path):
        raise OutputMissing(arcname)
    if os.path.islink(full_path):
        raise InvalidPath(f"links are not allowed: {arcname}")
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.PAX_FORMAT) as tar:
        # Anadimos en orden estable para que el hash no dependa del sistema de ficheros
        if os.path.isdir(full_path):
            _add_dir(tar, full_path, arcname)
        else:
            tar.add(full_path, arcname=arcname, filter=_reset)
    data = buf.getvalue()
    if len(data) > max_bytes:
        raise ArtifactTooLarge(arcname, len(data), max_bytes)
    return data


def _add_dir(tar: tarfile.TarFile, full: str, arc: str) -> None:
    tar.add(full, arcname=arc, recursive=False, filter=_reset)
    for name in sorted(os.listdir(full)):
        child, child_arc = os.path.join(full, name), f"{arc}/{name}"
        if os.path.isdir(child) and not os.path.islink(child):
            _add_dir(tar, child, child_arc)
        else:
            tar.add(child, arcname=child_arc, filter=_reset)


def pack_output(workdir: str, rel: str, max_bytes: int = MAX_ARTIFACT_BYTES) -> bytes:
    rel = check_rel(rel)
    return pack_path(os.path.join(workdir, rel), rel, max_bytes)


def _safe_filter(member: tarfile.TarInfo, dest: str) -> Optional[tarfile.TarInfo]:
    if member.issym() or member.islnk():
        raise InvalidPath(f"links are not allowed: {member.name}")
    return tarfile.data_filter(member, dest)  # bloquea absolutas, '..', setuid...


def unpack(data: bytes, dest_dir: str) -> None:
    """Materializa un artefacto (tar) dentro de dest_dir."""
    os.makedirs(dest_dir, exist_ok=True)
    try:
        with tarfile.open(fileobj=io.BytesIO(data), mode="r") as tar:
            for m in tar.getmembers():
                check_rel(m.name)
            tar.extractall(dest_dir, filter=_safe_filter)
    except tarfile.TarError as e:
        raise ArtifactError(f"corrupt artifact: {e}") from e
    except tarfile.FilterError as e:
        raise InvalidPath(str(e)) from e


def extract_for_client(data: bytes, dest: str) -> str:
    """Guarda un artefacto en el cliente. Devuelve la ruta escrita.

    * Si es un unico fichero: se escribe en `dest` (o dentro de `dest` si es un directorio).
    * Si es un directorio: se extrae dentro de `dest`.
    """
    with tarfile.open(fileobj=io.BytesIO(data), mode="r") as tar:
        members = tar.getmembers()
        files = [m for m in members if m.isreg()]
        if len(members) == 1 and len(files) == 1:
            m = files[0]
            target = dest
            if os.path.isdir(dest) or dest.endswith(os.sep):
                os.makedirs(dest, exist_ok=True)
                target = os.path.join(dest, os.path.basename(m.name))
            else:
                os.makedirs(os.path.dirname(os.path.abspath(target)), exist_ok=True)
            with open(target, "wb") as f:
                f.write(tar.extractfile(m).read())
            os.chmod(target, m.mode & 0o755 or 0o644)
            return target
    unpack(data, dest)
    return dest