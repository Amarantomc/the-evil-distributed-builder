import { useEffect, useRef, useState } from "react";
import { useNavigate } from "react-router-dom";
import { api } from "../lib/api.js";
import { fmtBytes } from "../lib/format.js";
import Graph from "../components/Graph.jsx";

export default function NewRunPage() {
  const nav = useNavigate();
  const [pipeline, setPipeline] = useState(null);
  const [inputs, setInputs] = useState([]);
  const [check, setCheck] = useState({ status: "idle" }); // idle | checking | ok | invalid
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState(null);
  const [over, setOver] = useState(false);
  const fileRef = useRef(); const dirRef = useRef();

  // Validar al elegir el fichero: errores antes de gastar un run, y vista previa del DAG
  useEffect(() => {
    if (!pipeline) { setCheck({ status: "idle" }); return; }
    const ctrl = new AbortController();
    setCheck({ status: "checking" });
    api.validate(pipeline, ctrl.signal)
      .then((r) => setCheck({ status: "ok", result: r }))
      .catch((e) => e.name !== "AbortError" && setCheck({ status: "invalid", errors: e.errors.length ? e.errors : [e.message] }));
    return () => ctrl.abort();
  }, [pipeline]);

  const pick = (f) => { setPipeline(f ?? null); setError(null); };
  const onDrop = (e) => { e.preventDefault(); setOver(false); pick(e.dataTransfer.files[0]); };
  const addInputs = (list) => setInputs((cur) => {
    const key = (f) => f.webkitRelativePath || f.name;
    const map = new Map(cur.map((f) => [key(f), f]));
    for (const f of list) map.set(key(f), f);
    return [...map.values()];
  });

  const submit = async () => {
    setSubmitting(true); setError(null);
    try { nav(`/runs/${(await api.submit(pipeline, inputs)).job_id}`); }
    catch (e) { setError(e.errors.length ? e.errors : [e.message]); setSubmitting(false); }
  };

  const total = inputs.reduce((n, f) => n + f.size, 0);
  return (
    <section className="page narrow">
      <h1>New run</h1>

      <div className="card">
        <header className="card-head"><h2>1. Pipeline file</h2></header>
        <div className="card-body">
          <div className={`drop ${over ? "over" : ""}`}
            onDragOver={(e) => { e.preventDefault(); setOver(true); }} onDragLeave={() => setOver(false)} onDrop={onDrop}>
            <p>{pipeline ? <strong>{pipeline.name}</strong> : "Drop a .yaml / .json pipeline here"}</p>
            <button type="button" className="btn" onClick={() => fileRef.current.click()}>{pipeline ? "Change file" : "Choose file"}</button>
            <input ref={fileRef} type="file" hidden accept=".yaml,.yml,.json,application/json" aria-label="Pipeline file"
              onChange={(e) => { pick(e.target.files[0]); e.target.value = ""; }} />
          </div>

          <div aria-live="polite">
            {check.status === "checking" && <p className="muted">Validating...</p>}
            {check.status === "invalid" && (
              <div className="banner error"><strong>Invalid pipeline</strong>
                <ul>{check.errors.map((m, i) => <li key={i}>{m}</li>)}</ul></div>
            )}
            {check.status === "ok" && (
              <>
                <p className="banner ok"><strong>Valid.</strong> {check.result.tasks.length} tasks, run order: {check.result.order.join(" → ")}</p>
                <Graph tasks={check.result.tasks} />
              </>
            )}
          </div>
        </div>
      </div>

      <div className="card">
        <header className="card-head"><h2>2. Input files <span className="muted small">(optional)</span></h2></header>
        <div className="card-body">
          <p className="muted small">Files or folders referenced by <code>inputs</code> in your pipeline (e.g. <code>"./src:src"</code>). Only what you upload here is available to the tasks.</p>
          <div className="actions">
            <button type="button" className="btn" onClick={() => document.getElementById("in-files").click()}>Add files</button>
            <button type="button" className="btn" onClick={() => dirRef.current.click()}>Add folder</button>
            {inputs.length > 0 && <button type="button" className="btn link" onClick={() => setInputs([])}>Clear</button>}
          </div>
          <input id="in-files" type="file" multiple hidden aria-label="Input files" onChange={(e) => { addInputs(e.target.files); e.target.value = ""; }} />
          <input ref={dirRef} type="file" hidden webkitdirectory="" directory="" aria-label="Input folder" onChange={(e) => { addInputs(e.target.files); e.target.value = ""; }} />
          {inputs.length > 0 && (
            <>
              <p className="small muted">{inputs.length} files · {fmtBytes(total)}</p>
              <ul className="file-list">
                {inputs.slice(0, 50).map((f) => <li key={f.webkitRelativePath || f.name}><code>{f.webkitRelativePath || f.name}</code></li>)}
                {inputs.length > 50 && <li className="muted">and {inputs.length - 50} more</li>}
              </ul>
            </>
          )}
        </div>
      </div>

      {error && <div className="banner error" role="alert"><strong>Could not start the run</strong>
        <ul>{error.map((m, i) => <li key={i}>{m}</li>)}</ul></div>}
      <div className="actions end">
        <button type="button" className="btn primary" disabled={check.status !== "ok" || submitting} onClick={submit}>
          {submitting ? "Starting..." : "Run pipeline"}
        </button>
      </div>
    </section>
  );
}
