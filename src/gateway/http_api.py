"""API REST del CI. Traduce HTTP <-> `CiService`; no sabe nada de Ray.

    python -m gateway.http_api            # sirve /api y, si existe, el front compilado (web/dist)

Endpoints (todo JSON salvo artefactos):
    GET  /api/health
    POST /api/validate                                  multipart: pipeline
    POST /api/jobs                                      multipart: pipeline, files[]   -> 202
    GET  /api/jobs
    GET  /api/jobs/{id}
    GET  /api/jobs/{id}/logs?offset=N                   (todo el job)
    GET  /api/jobs/{id}/tasks/{task}/logs?offset=N
    GET  /api/jobs/{id}/tasks/{task}/artifacts/{path}   (tar)

Seguridad: una entrada local del pipeline (`inputs: ["./src:src"]`) solo se resuelve
contra los ficheros SUBIDOS en esa peticion, nunca contra el disco del servidor.
"""
import os
import shutil
import tempfile
from typing import List, Optional

from fastapi import FastAPI, File, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from api.ci_service import CiService
from api.job_status import ArtifactNotFound, ArtifactRef, JobNotFound
from domain.artifact import MAX_JOB_ARTIFACT_BYTES, check_rel, pack_path
from domain.artifact_error import ArtifactError
from domain.dag import validate_job
from domain.pipeline import parse_pipeline_text
from domain.spec_error import InvalidJobSpec

MAX_PIPELINE_BYTES = 1024 * 1024
MAX_UPLOAD_BYTES = int(os.environ.get("CI_MAX_UPLOAD_BYTES", MAX_JOB_ARTIFACT_BYTES))


def _read_pipeline(f: UploadFile) -> str:
    raw = f.file.read(MAX_PIPELINE_BYTES + 1)
    if len(raw) > MAX_PIPELINE_BYTES:
        raise HTTPException(413, f"pipeline larger than {MAX_PIPELINE_BYTES} bytes")
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidJobSpec(["pipeline must be UTF-8 text"]) from None


def _stage_uploads(files: List[UploadFile], root: str) -> None:
    """Escribe los ficheros subidos bajo `root` conservando su ruta relativa."""
    total = 0
    for f in files:
        rel = check_rel(f.filename or "")          # sin absolutas ni '..'
        dest = os.path.join(root, rel)
        try:
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            with open(dest, "wb") as out:
                while chunk := f.file.read(1024 * 1024):
                    total += len(chunk)
                    if total > MAX_UPLOAD_BYTES:
                        raise HTTPException(413, f"upload larger than {MAX_UPLOAD_BYTES} bytes")
                    out.write(chunk)
        except (NotADirectoryError, IsADirectoryError, FileExistsError):
            raise ArtifactError(f"conflicting upload paths: {rel}") from None


def _uploader(svc: CiService, root: str):
    def upload(local: str, dest: str) -> ArtifactRef:
        try:
            full = os.path.join(root, check_rel(local))
        except ArtifactError as e:
            raise InvalidJobSpec([f"input '{local}': {e}"]) from None
        if not os.path.lexists(full):
            raise InvalidJobSpec([f"input '{local}' was not uploaded with the pipeline"])
        data = pack_path(full, dest)
        return ArtifactRef(path=dest, sha256=svc.put_blob(data), size=len(data))
    return upload


def create_app(svc: CiService, web_dir: Optional[str] = None) -> FastAPI:
    app = FastAPI(title="Evil Distributed Builder", docs_url="/api/docs", openapi_url="/api/openapi.json")

    @app.exception_handler(InvalidJobSpec)
    def _invalid(_: Request, e: InvalidJobSpec):
        return JSONResponse({"error": "invalid pipeline", "errors": e.errors}, status_code=422)

    @app.exception_handler(JobNotFound)
    @app.exception_handler(ArtifactNotFound)
    def _missing(_: Request, e: KeyError):
        return JSONResponse({"error": f"not found: {e.args[0]}"}, status_code=404)

    @app.exception_handler(ArtifactError)
    def _bad_artifact(_: Request, e: ArtifactError):
        return JSONResponse({"error": str(e)}, status_code=400)

    @app.get("/api/health")
    def health():
        return {"status": "ok"}

    @app.post("/api/validate")
    def validate(pipeline: UploadFile = File(...)):
        placeholder = lambda local, dest: ArtifactRef(path=dest, sha256="0" * 64)  # noqa: E731
        spec = parse_pipeline_text(_read_pipeline(pipeline), placeholder, source=pipeline.filename or "pipeline")
        order = validate_job(spec)
        return {"ok": True, "name": spec.name,
                "order": [t.id for t in order],
                "tasks": [{"id": t.id, "deps": t.deps, "command": t.command} for t in order]}

    @app.post("/api/jobs", status_code=202)
    def submit(response: Response, pipeline: UploadFile = File(...),
               files: List[UploadFile] = File(default=[])):
        text = _read_pipeline(pipeline)
        root = tempfile.mkdtemp(prefix="ci-upload-")
        try:
            _stage_uploads(files, root)
            spec = parse_pipeline_text(text, _uploader(svc, root), source=pipeline.filename or "pipeline")
            job_id = svc.submit_job(spec)
        finally:
            shutil.rmtree(root, ignore_errors=True)
        response.headers["Location"] = f"/api/jobs/{job_id}"
        return {"job_id": job_id}

    # Los handlers son `def` (no `async`): Ray/ray.get bloquea y FastAPI los corre en un
    # pool de hilos en vez de congelar el event loop.
    @app.get("/api/jobs")
    def list_jobs():
        jobs = sorted(svc.list_jobs(), key=lambda j: j.submitted_at, reverse=True)
        return [j.to_dict() for j in jobs]

    @app.get("/api/jobs/{job_id}")
    def get_job(job_id: str):
        return svc.get_job(job_id).to_dict()

    @app.get("/api/jobs/{job_id}/logs")
    def job_logs(job_id: str, offset: int = Query(0, ge=0)):
        return svc.stream_logs(job_id, offset).to_dict()

    @app.get("/api/jobs/{job_id}/tasks/{task_id}/logs")
    def task_logs(job_id: str, task_id: str, offset: int = Query(0, ge=0)):
        return svc.stream_logs(job_id, offset, task_id).to_dict()

    @app.get("/api/jobs/{job_id}/tasks/{task_id}/artifacts/{path:path}")
    def artifact(job_id: str, task_id: str, path: str):
        data = svc.get_artifact(job_id, task_id, path)
        name = os.path.basename(path.rstrip("/")) or "artifact"
        return Response(data, media_type="application/x-tar",
                        headers={"Content-Disposition": f'attachment; filename="{name}.tar"'})

    if web_dir and os.path.isfile(os.path.join(web_dir, "index.html")):
        app.mount("/assets", StaticFiles(directory=os.path.join(web_dir, "assets")), name="assets")
        index = os.path.join(web_dir, "index.html")

        @app.get("/{path:path}", include_in_schema=False)
        def spa(path: str):   # rutas del front (/jobs/ab12): siempre index.html
            if path.startswith("api/"):
                raise HTTPException(404)
            candidate = os.path.realpath(os.path.join(web_dir, path))
            if path and candidate.startswith(os.path.realpath(web_dir) + os.sep) and os.path.isfile(candidate):
                return FileResponse(candidate)
            # sin cache: tras un build, el index nuevo apunta a los assets (con hash) nuevos
            return FileResponse(index, headers={"Cache-Control": "no-cache"})

    return app


def create_default_app() -> FastAPI:
    """Factory de API; CI_RUNTIME=own activa el coordinador y worker pull locales."""
    if os.environ.get("CI_RUNTIME", "ray").lower() == "own":
        from gateway.own_gateway import OwnGateway
        service = OwnGateway()
    else:
        from gateway.ray_gateway import RayGateway
        service = RayGateway()

    web = os.environ.get("CI_WEB_DIR", os.path.join(os.path.dirname(__file__), "..", "..", "web", "dist"))
    return create_app(service, os.path.abspath(web))


def main() -> None:
    """CI_RELOAD=1: reinicia el API solo al editar src/ (desarrollo)."""
    import uvicorn

    host = os.environ.get("CI_HTTP_HOST", "127.0.0.1")
    port = int(os.environ.get("CI_HTTP_PORT", "8000"))
    if os.environ.get("CI_RELOAD") == "1":
        src = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        uvicorn.run("gateway.http_api:create_default_app", factory=True, reload=True,
                    reload_dirs=[src], host=host, port=port)
    else:
        uvicorn.run(create_default_app(), host=host, port=port)


if __name__ == "__main__":
    main()
