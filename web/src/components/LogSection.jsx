import { useEffect, useRef, useState } from "react";
import { api } from "../lib/api.js";
import { fmtDuration, stripAnsi, taskDuration } from "../lib/format.js";
import { statusOf } from "../lib/status.js";
import StatusIcon from "./StatusIcon.jsx";

const MAX_RENDER = 5000;

// Una seccion de log por tarea (como los "steps" de GitHub Actions). Pide los logs por
// offset (contrato del backend) hasta `finished`, y solo mientras esta desplegada.
export default function LogSection({ jobId, task, open, onToggle, selected, now }) {
  const [lines, setLines] = useState([]);
  const [error, setError] = useState(null);
  const [copied, setCopied] = useState(false);
  const box = useRef(null);
  const stick = useRef(true);
  const noLogs = task.state === "PENDING" || task.state === "SKIPPED";
  const fetching = open && !noLogs;
  const dur = fmtDuration(taskDuration(task, now));

  useEffect(() => {
    setLines([]); setError(null); stick.current = true;
    if (!fetching) return;
    const ctrl = new AbortController();
    let timer, offset = 0, delay = 1000;
    const tick = async () => {
      if (!document.hidden) {
        try {
          const chunk = await api.taskLogs(jobId, task.id, offset, ctrl.signal);
          offset = chunk.next_offset; delay = 1000; setError(null);
          if (chunk.lines.length) setLines((l) => l.concat(chunk.lines.map(stripAnsi)));
          if (chunk.finished) return;
        } catch (e) {
          if (e.name === "AbortError") return;
          setError(e); delay = Math.min(delay * 2, 10000);
          if (e.status === 404) return;
        }
      }
      timer = setTimeout(tick, delay);
    };
    tick();
    return () => { ctrl.abort(); clearTimeout(timer); };
  }, [jobId, task.id, fetching]);

  useEffect(() => {
    const el = box.current;
    if (el && stick.current) el.scrollTop = el.scrollHeight;
  }, [lines]);

  const onScroll = () => {
    const el = box.current;
    stick.current = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
  };
  const copy = async () => {
    try { await navigator.clipboard.writeText(lines.join("\n")); setCopied(true); setTimeout(() => setCopied(false), 1500); }
    catch { /* sin permiso de portapapeles */ }
  };

  const hidden = Math.max(0, lines.length - MAX_RENDER);
  const shown = hidden ? lines.slice(-MAX_RENDER) : lines;
  let body;
  if (!lines.length) body = <p className="log-empty">{task.state === "RUNNING" ? "Running... output appears when the task finishes." : "No output."}</p>;
  else body = (
    <ol className="log-lines" style={{ "--start": hidden + 1 }}>
      {shown.map((l, i) => <li key={hidden + i}><span>{l || " "}</span></li>)}
    </ol>
  );

  return (
    <section id={`log-${task.id}`} className={`log-section ${selected ? "selected" : ""}`} aria-label={`Logs of ${task.id}`}>
      <h3 className="log-title">
        <button type="button" className="log-toggle" aria-expanded={open && !noLogs}
          onClick={onToggle} disabled={noLogs}>
          <span className="chev" aria-hidden="true">{open && !noLogs ? "▾" : "▸"}</span>
          <StatusIcon state={task.state} />
          <span className="log-name">{task.id}</span>
          <span className="muted small">{noLogs ? statusOf(task.state).label : dur}</span>
        </button>
        {open && !noLogs && (
          <>
            {error && <span className="muted small" role="status">reconnecting...</span>}
            <button type="button" className="btn small" onClick={copy} disabled={!lines.length}>{copied ? "Copied" : "Copy"}</button>
          </>
        )}
      </h3>
      {open && !noLogs && (
        <>
          {hidden > 0 && <p className="log-note">{hidden} earlier lines hidden.</p>}
          <div className="log-box" ref={box} onScroll={onScroll} tabIndex={0}>{body}</div>
        </>
      )}
    </section>
  );
}
