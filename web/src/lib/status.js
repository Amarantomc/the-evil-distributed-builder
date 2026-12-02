// Vocabulario visual de estados. Cada estado = icono (forma) + color + texto,
// asi no depende solo del color (daltonismo).
export const STATUS = {
  SUCCEEDED:    { label: "Success",                kind: "success" },
  FAILED_TASK:  { label: "Failed",                 kind: "failure" },
  FAILED_INFRA: { label: "Infrastructure failure", kind: "infra" },
  RUNNING:      { label: "Running",                kind: "running" },
  PENDING:      { label: "Waiting",                kind: "pending" },
  CACHED:       { label: "Cached",                 kind: "success" },
  SKIPPED:      { label: "Skipped",                kind: "skipped" },
  CANCELLED:    { label: "Cancelled",              kind: "skipped" },
};
export const statusOf = (s) => STATUS[s] ?? { label: s, kind: "pending" };

export const FAILURE_KIND_TEXT = {
  TASK: "The command exited with an error.",
  WORKER: "The worker hosting this attempt failed.",
  TIMEOUT: "The task exceeded its timeout.",
  INFRA: "The worker or network failed - not caused by your code.",
  NETWORK: "A network failure interrupted the task.",
};

export const isTerminal = (s) => !["RUNNING", "PENDING"].includes(s);
export const isFailure = (s) => s === "FAILED_TASK" || s === "FAILED_INFRA";
