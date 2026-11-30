import { useMemo } from "react";
import { layoutDag, NODE_H, NODE_W } from "../lib/layout.js";
import { statusOf } from "../lib/status.js";
import { fmtDuration, taskDuration } from "../lib/format.js";
import StatusIcon from "./StatusIcon.jsx";

// Aristas en SVG (fondo) + nodos como <button> HTML (texto con elipsis, foco y
// teclado gratis). `tasks`: [{id, deps, state?, started_at?, finished_at?}]
export default function Graph({ tasks, selected, onSelect, now }) {
  const layout = useMemo(() => layoutDag(tasks), [tasks.map((t) => `${t.id}>${(t.deps ?? []).join(",")}`).join("|")]); // eslint-disable-line
  const byId = new Map(tasks.map((t) => [t.id, t]));
  return (
    <div className="graph-scroll">
      <div className="graph" style={{ width: layout.width, height: layout.height }}>
        <svg width={layout.width} height={layout.height} aria-hidden="true">
          {layout.edges.map((e) => (
            <path key={`${e.from}>${e.to}`} d={e.d}
              className={`edge ${selected && (e.from === selected || e.to === selected) ? "hot" : ""}`} />
          ))}
        </svg>
        {layout.nodes.map((n) => {
          const t = byId.get(n.id);
          const state = t.state ?? "PENDING";
          const dur = fmtDuration(taskDuration(t, now));
          return (
            <button key={n.id} type="button"
              className={`node ${statusOf(state).kind} ${selected === n.id ? "selected" : ""}`}
              style={{ left: n.x, top: n.y, width: NODE_W, height: NODE_H }}
              onClick={() => onSelect?.(n.id)} disabled={!onSelect}
              aria-pressed={selected === n.id}
              aria-label={`${n.id}: ${statusOf(state).label}${dur ? `, ${dur}` : ""}`}>
              <StatusIcon state={state} />
              <span className="node-name">{n.id}</span>
              {dur && <span className="node-time">{dur}</span>}
            </button>
          );
        })}
      </div>
    </div>
  );
}
