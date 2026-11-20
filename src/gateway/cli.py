"""CLI del cliente.  Uso:  python -m ci.gateway.cli <comando> ...

"""

import argparse
import json
import os
import sys
import time

from api.job_status import ArtifactNotFound, ArtifactRef, JobNotFound, JobSpec
from domain.artifact import extract_for_client, pack_path, sha256_hex
from domain.artifact_error import ArtifactError
from gateway.ray_gateway import RayGateway


def _print(obj):
    print(json.dumps(obj, indent=2, ensure_ascii=False))


def _follow(gw, job_id, offset=0, poll_s=0.5):
    while True:
        chunk = gw.stream_logs(job_id, offset)
        for line in chunk.lines:
            print(line)
        offset = chunk.next_offset
        if chunk.finished:
            return
        time.sleep(poll_s)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="ci")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("submit")
    s.add_argument("command")
    s.add_argument("--timeout", type=int, default=60)
    s.add_argument("--request-id", default=None)
    s.add_argument("--wait", action="store_true")
    s.add_argument("--pin", default=None, help="forzar nodo, p.ej. ray-worker-1")
    s.add_argument("--input", action="append", default=[], metavar="LOCAL:DEST",
                   help="subir fichero/directorio del cliente al workdir de la tarea")
    s.add_argument("--input-from", action="append", default=[], metavar="JOB:PATH",
                   help="usar un artefacto publicado por otro job")
    s.add_argument("--output", action="append", default=[], metavar="PATH",
                   help="ruta (relativa al workdir) a publicar como artefacto")

    st = sub.add_parser("status")
    st.add_argument("job_id")
    lg = sub.add_parser("logs")
    lg.add_argument("job_id")
    lg.add_argument("--from", dest="offset", type=int, default=0)
    lg.add_argument("--follow", action="store_true")
    sub.add_parser("list")
    pg = sub.add_parser("ping")
    pg.add_argument("--n", type=int, default=6)

    ar = sub.add_parser("artifacts")
    arsub = ar.add_subparsers(dest="art_cmd", required=True)
    al = arsub.add_parser("list")
    al.add_argument("job_id")
    ag = arsub.add_parser("get")
    ag.add_argument("job_id")
    ag.add_argument("task_id")
    ag.add_argument("path")
    ag.add_argument("-o", "--output", default=None)
    ag.add_argument("--raw", action="store_true", help="guardar el tar sin extraer")
    return p

def _build_spec(a, gw) -> JobSpec:
    inputs = []
    for item in a.input:
        local, _, dest = item.partition(":")
        dest = dest or os.path.basename(os.path.normpath(local))
        if not os.path.lexists(local):
            raise SystemExit(f"--input: no existe {local} (recuerda: bajo /workspace en el gateway)")
        data = pack_path(local, dest)
        inputs.append(ArtifactRef(path=dest, sha256=gw.put_blob(data), size=len(data)))

    from_jobs = []
    for item in a.input_from:
        job, _, path = item.partition(":")
        if not path:
            raise SystemExit(f"--input-from espera JOB:PATH, recibido: {item}")
        ref = gw.get_job(job).artifacts.get(os.path.normpath(path))
        if ref is None:
            raise ArtifactNotFound(f"{job}:{path}")
        from_jobs.append(ArtifactRef(path=path, sha256=ref["sha256"], size=ref["size"]))

    return JobSpec(command=a.command, timeout_s=a.timeout, client_request_id=a.request_id,
                   outputs=a.output, inputs=inputs, input_artifacts=from_jobs, pin=a.pin)


def main(argv=None) -> int:
    a = build_parser().parse_args(argv)

    
    gw = RayGateway()
    try:
        if a.cmd == "submit":
            job_id = gw.submit_job(_build_spec(a, gw))
            print(job_id)
            if a.wait:
                _follow(gw, job_id)
                status = gw.get_job(job_id)
                _print(status.to_dict())
                return 0 if status.state.value == "SUCCEEDED" else 1
        elif a.cmd == "status":
            _print(gw.get_job(a.job_id).to_dict())
        elif a.cmd == "logs":
            if a.follow:
                _follow(gw, a.job_id, a.offset)
            else:
                chunk = gw.stream_logs(a.job_id, a.offset)
                print("\n".join(chunk.lines))
                print(f"-- next_offset={chunk.next_offset} finished={chunk.finished}",
                      file=sys.stderr)
        elif a.cmd == "list":
            _print([j.to_dict() for j in gw.list_jobs()])
        elif a.cmd == "ping":
            _print(gw.ping(a.n))
        elif a.cmd == "artifacts":
            if a.art_cmd == "list":
                _print(gw.get_job(a.job_id).artifacts)
            else:
                data = gw.get_artifact(a.job_id, a.task_id, a.path)
                if a.raw:
                    dest = a.output or (os.path.basename(a.path) + ".tar")
                    with open(dest, "wb") as f:
                        f.write(data)
                else:
                    dest = extract_for_client(data, a.output or os.path.basename(a.path))
                print(f"{dest}  sha256={sha256_hex(data)}  bytes={len(data)}")
    except (JobNotFound, ArtifactNotFound) as e:
        print(f"no encontrado: {e}", file=sys.stderr)
        return 2
    except ArtifactError as e:
        print(f"error: {e}", file=sys.stderr)
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
