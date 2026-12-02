import { useState } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";
import { api } from "../lib/api.js";
import { usePoll, useNow } from "../lib/hooks.js";
import { elapsed, fmtBytes, fmtDuration, taskDuration } from "../lib/format.js";
import { FAILURE_KIND_TEXT, isTerminal, statusOf } from "../lib/status.js";
import Graph from "../components/Graph.jsx";
import LogSection from "../components/LogSection.jsx";
import StatusIcon from "../components/StatusIcon.jsx";
import { runTitle } from "./RunsPage.jsx";

export default function RunPage() {
  const { id } = useParams();
  const [params, setParams] = useSearchParams();
  const [collapsed, setCollapsed] = useState(() => new Set()); // ids que el usuario cerro
  const { data: job, error } = usePoll((s) => api.getJob(id, s), [id], {
    every: 1500, stop: (j) => isTerminal(j.state) && !j.retrying,
  });
  const now = useNow(job?.state === "RUNNING");

  if (error?.status === 404) return <p className="empty">Run <code>{id}</code> not found. <Link to="/">Back to runs</Link></p>;
  if (!job) return <p className="muted page">{error ? `${error.message}. Retrying...` : "Loading..."}</p>;

  // por defecto: la primera que fallo, o la que corre; si todo termino bien, la ULTIMA del
  // pipeline (donde esta el resultado final). `tasks` viene en orden topologico.
  const last = job.tasks[job.tasks.length - 1];
  const selectedId = params.get("task")
    ?? (job.tasks.find((t) => t.state.startsWith("FAILED")) ?? job.tasks.find((t) => t.state === "RUNNING")
        ?? (job.state === "RUNNING" ? job.tasks.find((t) => t.state === "PENDING") : last) ?? last).id;
  const task = job.tasks.find((t) => t.id === selectedId) ?? job.tasks[0];
  const select = (tid) => {
    setParams({ task: tid }, { replace: true });
    setCollapsed((c) => { const n = new Set(c); n.delete(tid); return n; });   // abrirla si estaba cerrada
    // tras pintar, llevar la vista a su log
    requestAnimationFrame(() => document.getElementById(`log-${tid}`)?.scrollIntoView({
      behavior: matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth", block: "start" }));
  };
  const toggle = (tid) => setCollapsed((c) => { const n = new Set(c); n.has(tid) ? n.delete(tid) : n.add(tid); return n; });
  const allOpen = collapsed.size === 0;
  const dur = fmtDuration(elapsed(job.submitted_at, job.finished_at, now));
  const ok = job.tasks.filter((t) => t.state === "SUCCEEDED" || t.state === "CACHED").length;

  return (
    <section className="page">
      <p className="crumb"><Link to="/">Runs</Link> / <code>#{job.job_id}</code></p>
      <div className="run-head">
        <StatusIcon state={job.retrying ? "RUNNING" : job.state} size={28} />
        <div>
          <h1>{runTitle(job)}</h1>
          <p className="muted" aria-live="polite">
            {job.retrying ? "Retrying after infrastructure failure" : statusOf(job.state).label}
            {` · ${ok}/${job.tasks.length} tasks succeeded`}{dur && ` · ${dur}`}
          </p>
        </div>
      </div>
      {error && <p className="banner error" role="alert">{error.message}. Retrying...</p>}

      <div className="card graph-card">
        <header className="card-head"><h2>Pipeline</h2></header>
        <Graph tasks={job.tasks} selected={task.id} onSelect={select} now={now} />
      </div>

      <div className="run-grid">
        <aside className="card sidebar" aria-label="Tasks">
          <header className="card-head"><h2>Tasks</h2></header>
          <ul>
            {job.tasks.map((t) => (
              <li key={t.id}>
                <button type="button" className={`side-item ${t.id === task.id ? "on" : ""}`}
                  aria-current={t.id === task.id} onClick={() => select(t.id)}>
                  <StatusIcon state={t.state} />
                  <span className="side-name">{t.id}</span>
                  <span className="muted small">{fmtDuration(taskDuration(t, now))}</span>
                </button>
              </li>
            ))}
          </ul>
        </aside>
        <div className="detail">
          <TaskDetail job={job} task={task} now={now} />
          <section className="card" aria-label="Logs">
            <header className="card-head">
              <h2>Logs</h2>
              <button type="button" className="btn small"
                onClick={() => setCollapsed(allOpen ? new Set(job.tasks.map((t) => t.id)) : new Set())}>
                {allOpen ? "Collapse all" : "Expand all"}
              </button>
            </header>
            {job.tasks.map((t) => (
              <LogSection key={t.id} jobId={job.job_id} task={t} now={now} selected={t.id === task.id}
                open={!collapsed.has(t.id)} onToggle={() => toggle(t.id)} />
            ))}
          </section>
        </div>
      </div>
    </section>
  );
}

function TaskDetail({ job, task, now }) {
  const arts = Object.entries(task.artifacts ?? {});
  const failed = task.state.startsWith("FAILED");
  const dur = fmtDuration(taskDuration(task, now));
  return (
      <div className="card">
        <header className="card-head">
          <h2><StatusIcon state={task.state} /> {task.id}</h2>
          <span className={`badge ${statusOf(task.state).kind}`}>{statusOf(task.state).label}</span>
        </header>
        <div className="card-body">
          <pre className="cmd"><span aria-hidden="true">$ </span>{task.command}</pre>
          {failed && (
            <p className={`banner ${["INFRA", "NETWORK", "WORKER"].includes(task.failure_kind) ? "warn" : "error"}`}>
              <strong>{FAILURE_KIND_TEXT[task.failure_kind] ?? "The task failed."}</strong>
              {task.detail && <> {task.detail}</>}
            </p>
          )}
          {task.state === "SKIPPED" && <p className="muted">{task.detail}</p>}
          <dl className="facts">
            {task.node && (<><dt>Worker</dt><dd>{task.node}</dd></>)}
            {task.exit_code != null && (<><dt>Exit code</dt><dd>{task.exit_code}</dd></>)}
            {dur && (<><dt>Duration</dt><dd>{dur}</dd></>)}
            {task.attempts > 0 && (<><dt>Attempts</dt><dd>{task.attempts}</dd></>)}
            {task.deps.length > 0 && (<><dt>Needs</dt><dd>{task.deps.join(", ")}</dd></>)}
          </dl>
          {(task.attempt_history?.length ?? 0) > 0 && (
            <details className="attempt-history">
              <summary>Attempt history ({task.attempt_history.length})</summary>
              <ol>
                {task.attempt_history.map((attempt) => (
                  <li key={attempt.attempt}>
                    <strong>#{attempt.attempt}</strong> · {attempt.cause}
                    {attempt.node && <> · {attempt.node}</>}
                    {attempt.node_ip && attempt.node_ip !== attempt.node && <> ({attempt.node_ip})</>}
                    {attempt.duration_s != null && <> · {fmtDuration(attempt.duration_s)}</>}
                    {attempt.detail && <p className="muted small">{attempt.detail}</p>}
                  </li>
                ))}
              </ol>
            </details>
          )}
          {arts.length > 0 && (
            <div>
              <h3>Artifacts</h3>
              <ul className="arts">
                {arts.map(([path, a]) => (
                  <li key={path}>
                    <a href={api.artifactUrl(job.job_id, task.id, path)} download>{path}</a>
                    <span className="muted small">{fmtBytes(a.size)} · <code title={a.sha256}>{a.sha256.slice(0, 10)}</code></span>
                  </li>
                ))}
              </ul>
            </div>
          )}
        </div>
      </div>
  );
}
