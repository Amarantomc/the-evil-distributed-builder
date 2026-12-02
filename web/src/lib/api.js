export class ApiError extends Error {
  constructor(status, body) {
    super(body?.error ?? `HTTP ${status}`);
    this.status = status;
    this.errors = body?.errors ?? [];
  }
}

async function request(path, opts) {
  let res;
  try {
    res = await fetch(`/api${path}`, opts);
  } catch (e) {
    if (e.name === "AbortError") throw e;
    throw new ApiError(0, { error: "Cannot reach the API" });
  }
  if (!res.ok) throw new ApiError(res.status, await res.json().catch(() => null));
  return res.json();
}

const form = (pipeline, files = []) => {
  const fd = new FormData();
  fd.append("pipeline", pipeline);
  // el nombre con ruta ("src/main.c") es lo que el pipeline referencia en `inputs`
  for (const f of files) fd.append("files", f, f.webkitRelativePath || f.name);
  return fd;
};

export const api = {
  health: (signal) => request("/health", { signal }),
  listJobs: (signal) => request("/jobs", { signal }),
  getJob: (id, signal) => request(`/jobs/${encodeURIComponent(id)}`, { signal }),
  taskLogs: (id, task, offset, signal) =>
    request(`/jobs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(task)}/logs?offset=${offset}`, { signal }),
  validate: (pipeline, signal) => request("/validate", { method: "POST", body: form(pipeline), signal }),
  submit: (pipeline, files) => request("/jobs", { method: "POST", body: form(pipeline, files) }),
  artifactUrl: (id, task, path) =>
    `/api/jobs/${encodeURIComponent(id)}/tasks/${encodeURIComponent(task)}/artifacts/${path.split("/").map(encodeURIComponent).join("/")}`,
};
