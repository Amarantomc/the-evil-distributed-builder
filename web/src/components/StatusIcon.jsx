import { statusOf } from "../lib/status.js";

// Una forma distinta por estado: no se depende solo del color.
export default function StatusIcon({ state, size = 16 }) {
  const { kind, label } = statusOf(state);
  return (
    <svg className={`status-icon ${kind}`} width={size} height={size} viewBox="0 0 16 16" role="img" aria-label={label}>
      <title>{label}</title>
      {kind === "success" && (<><circle cx="8" cy="8" r="7" className="fill" /><path d="M4.8 8.2l2.3 2.3 4.2-4.6" className="mark" /></>)}
      {kind === "failure" && (<><circle cx="8" cy="8" r="7" className="fill" /><path d="M5.5 5.5l5 5M10.5 5.5l-5 5" className="mark" /></>)}
      {kind === "infra" && (<><path d="M8 1.5l7 12.5H1z" className="fill" strokeLinejoin="round" /><path d="M8 6v3.6M8 11.6v.4" className="mark" /></>)}
      {kind === "running" && (<><circle cx="8" cy="8" r="6" className="ring" /><path d="M8 2a6 6 0 016 6" className="arc spin" /></>)}
      {kind === "pending" && <circle cx="8" cy="8" r="6" className="ring" />}
      {kind === "skipped" && (<><circle cx="8" cy="8" r="6" className="ring" /><path d="M4.5 11.5l7-7" className="mark-muted" /></>)}
    </svg>
  );
}
