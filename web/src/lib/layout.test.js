import test from "node:test";
import assert from "node:assert/strict";
import { layoutDag, NODE_W, GAP_X } from "./layout.js";

const T = (id, ...deps) => ({ id, deps });
const x = (l, id) => l.nodes.find((n) => n.id === id).x;
const y = (l, id) => l.nodes.find((n) => n.id === id).y;

test("columna = camino mas largo; las aristas van de izquierda a derecha", () => {
  const l = layoutDag([T("a"), T("b", "a"), T("c", "a"), T("d", "b", "c"), T("e", "a", "d")]);
  assert.ok(x(l, "a") < x(l, "b") && x(l, "b") === x(l, "c") && x(l, "c") < x(l, "d") && x(l, "d") < x(l, "e"));
  assert.equal(l.edges.length, 6);
});

test("tareas independientes comparten columna y no se solapan", () => {
  const l = layoutDag([T("a"), T("b"), T("c")]);
  assert.equal(new Set(l.nodes.map((n) => n.x)).size, 1);
  assert.equal(new Set(l.nodes.map((n) => n.y)).size, 3);
});

test("el orden de filas sigue a los padres (menos cruces)", () => {
  const l = layoutDag([T("a"), T("b"), T("bx", "b"), T("ax", "a")]);
  assert.ok(y(l, "ax") < y(l, "bx"));
});

test("tamano total cubre todos los nodos", () => {
  const l = layoutDag([T("a"), T("b", "a")]);
  assert.ok(l.width >= x(l, "b") + NODE_W && x(l, "b") - x(l, "a") === NODE_W + GAP_X);
});

test("dep inexistente o ciclo no cuelgan el layout", () => {
  assert.doesNotThrow(() => layoutDag([T("a", "zzz")]));
  assert.doesNotThrow(() => layoutDag([T("a", "b"), T("b", "a")]));
});
