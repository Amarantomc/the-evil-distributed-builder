import { useState } from "react";
import { Link } from "react-router-dom";
import { api } from "../lib/api.js";
import { usePoll, useNow } from "../lib/hooks.js";
import { elapsed, fmtDuration, relTime } from "../lib/format.js";
import { isFailure } from "../lib/status.js";
import StatusIcon from "../components/StatusIcon.jsx";

const FILTERS = [
  ["all", "All", () => true],
  ["running", "Running", (j) => j.state === "RUNNING"],
  ["success", "Success", (j) => j.state === "SUCCEEDED"],
  ["failed", "Failed", (j) => isFailure(j.state)],
];

export const runTitle = (j) => j.name || (j.tasks.length > 1 ? `${j.tasks.length} tasks` : j.command) || j.job_id;

export default function RunsPage() {
  const { data: jobs, error, loading } = usePoll((s) => api.listJobs(s), [], { every: 3000 });
  const [filter, setFilter] = useState("all");
  const now = useNow(jobs?.some((j) => j.state === "RUNNING"));
  const pred = FILTERS.find((f) => f[0] === filter)[2];
  const shown = (jobs ?? []).filter(pred);

  return (
    <section className="page">
      <div className="page-head">
        <h1>Runs</h1>
        <div className="chips" role="group" aria-label="Filter by status">
          {FILTERS.map(([id, label, p]) => (
            <button key={id} type="button" className={`chip ${filter === id ? "on" : ""}`}
              aria-pressed={filter === id} onClick={() => setFilter(id)}>
              {label} <span className="count">{(jobs ?? []).filter(p).length}</span>
            </button>
          ))}
        </div>
      </div>

      {error && <p className="banner error" role="alert">{error.message}. Retrying...</p>}
      {loading && !jobs && <p className="muted">Loading...</p>}
      {jobs && !jobs.length && (
        <div className="empty">
          <p><strong>No runs yet.</strong></p>
          <p className="muted">Upload a pipeline file to run your first DAG of tasks.</p>
          <Link to="/new" className="btn primary">New run</Link>
        </div>
      )}
      {jobs?.length > 0 && !shown.length && <p className="empty muted">No runs match this filter.</p>}

      {shown.length > 0 && (
        <ul className="card list">
          {shown.map((j) => {
            const dur = fmtDuration(elapsed(j.submitted_at, j.finished_at, now));
            const failed = j.tasks.filter((t) => isFailure(t.state)).length;
            return (
              <li key={j.job_id}>
                <Link to={`/runs/${j.job_id}`} className="row">
                  <StatusIcon state={j.state} size={18} />
                  <span className="row-main">
                    <span className="row-title">{runTitle(j)}</span>
                    <span className="row-sub muted">
                      <code>#{j.job_id}</code> · {j.tasks.length} {j.tasks.length === 1 ? "task" : "tasks"}
                      {failed > 0 && ` · ${failed} failed`}
                    </span>
                  </span>
                  <span className="row-meta muted">
                    <span>{relTime(j.submitted_at)}</span>
                    {dur && <span>{dur}</span>}
                  </span>
                </Link>
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}
