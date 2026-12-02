export function fmtDuration(seconds) {
  if (seconds == null || !Number.isFinite(seconds) || seconds < 0) return "";
  const s = Math.round(seconds);
  if (s < 1) return "<1s";
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

// Duracion en segundos; `now` (epoch s) cubre lo que sigue en marcha.
export function elapsed(start, end, now) {
  if (start == null) return null;
  return (end ?? now) - start;
}

// Tarea terminada: lo que midio el worker (duration_s). En marcha: ahora - inicio.
export function taskDuration(t, now) {
  if (t.duration_s != null) return t.duration_s;
  if (t.state === "RUNNING") return elapsed(t.started_at, null, now);
  return elapsed(t.started_at, t.finished_at, now);
}

const rtf = new Intl.RelativeTimeFormat(undefined, { numeric: "auto" });
export function relTime(epochSeconds, nowSeconds = Date.now() / 1000) {
  const d = epochSeconds - nowSeconds;
  const abs = Math.abs(d);
  if (abs < 45) return rtf.format(0, "second");
  if (abs < 3600) return rtf.format(Math.round(d / 60), "minute");
  if (abs < 86400) return rtf.format(Math.round(d / 3600), "hour");
  return rtf.format(Math.round(d / 86400), "day");
}

export function fmtBytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 ** 2) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 ** 2).toFixed(1)} MB`;
}

// eslint-disable-next-line no-control-regex
const ANSI = /\u001b\[[0-9;?]*[ -/]*[@-~]/g;
export const stripAnsi = (s) => s.replace(ANSI, "");
