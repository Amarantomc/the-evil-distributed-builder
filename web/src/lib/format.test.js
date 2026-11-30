import test from "node:test";
import assert from "node:assert/strict";
import { fmtDuration, elapsed, stripAnsi, fmtBytes, taskDuration } from "./format.js";

test("fmtDuration", () => {
  assert.equal(fmtDuration(0.2), "<1s");
  assert.equal(fmtDuration(42), "42s");
  assert.equal(fmtDuration(125), "2m 5s");
  assert.equal(fmtDuration(3900), "1h 5m");
  assert.equal(fmtDuration(null), "");
});
test("elapsed usa now si no termino", () => {
  assert.equal(elapsed(10, null, 15), 5);
  assert.equal(elapsed(10, 12, 99), 2);
  assert.equal(elapsed(null, null, 99), null);
});
test("stripAnsi / fmtBytes", () => {
  assert.equal(stripAnsi("\u001b[31mred\u001b[0m ok"), "red ok");
  assert.equal(fmtBytes(2048), "2.0 KB");
});

test("taskDuration prefiere la medida del worker; en marcha usa el reloj", () => {
  assert.equal(taskDuration({ state: "SUCCEEDED", duration_s: 0.2, started_at: 10, finished_at: 12 }, 99), 0.2);
  assert.equal(taskDuration({ state: "RUNNING", started_at: 10, finished_at: null }, 15), 5);
  assert.equal(taskDuration({ state: "FAILED_INFRA", duration_s: null, started_at: 10, finished_at: 13 }, 99), 3);
  assert.equal(taskDuration({ state: "PENDING" }, 99), null);
});
