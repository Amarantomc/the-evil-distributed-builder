// Layout en capas de un DAG. Puro (sin React) para poder probarlo con `node --test`.
//
// columna = camino mas largo desde una raiz  -> las flechas siempre van hacia la derecha
// fila    = media de las filas de sus deps   -> reduce cruces de flechas sin libreria

export const NODE_W = 200;
export const NODE_H = 56;
export const GAP_X = 72;
export const GAP_Y = 16;
const PAD = 8;

export function layoutDag(tasks) {
  const byId = new Map(tasks.map((t) => [t.id, t]));
  const col = new Map();
  const depth = (id, seen = new Set()) => {
    if (col.has(id)) return col.get(id);
    if (seen.has(id)) return 0; // ciclo: el backend ya lo rechaza, aqui solo no colgarse
    seen.add(id);
    const deps = (byId.get(id)?.deps ?? []).filter((d) => byId.has(d));
    const c = deps.length ? 1 + Math.max(...deps.map((d) => depth(d, seen))) : 0;
    col.set(id, c);
    return c;
  };
  tasks.forEach((t) => depth(t.id));

  const columns = [];
  tasks.forEach((t) => (columns[col.get(t.id)] ??= []).push(t.id));

  const row = new Map();
  columns.forEach((ids, c) => {
    if (c > 0) {
      const score = (id) => {
        const rows = (byId.get(id).deps ?? []).filter((d) => row.has(d)).map((d) => row.get(d));
        return rows.length ? rows.reduce((a, b) => a + b, 0) / rows.length : Infinity;
      };
      // sort estable: a igual score se mantiene el orden de declaracion
      ids.sort((a, b) => score(a) - score(b));
    }
    ids.forEach((id, r) => row.set(id, r));
  });

  const nodes = tasks.map((t) => ({
    id: t.id,
    x: PAD + col.get(t.id) * (NODE_W + GAP_X),
    y: PAD + row.get(t.id) * (NODE_H + GAP_Y),
  }));
  const pos = new Map(nodes.map((n) => [n.id, n]));
  const edges = tasks.flatMap((t) =>
    (t.deps ?? []).filter((d) => pos.has(d)).map((d) => {
      const a = pos.get(d);
      const b = pos.get(t.id);
      const x1 = a.x + NODE_W, y1 = a.y + NODE_H / 2, x2 = b.x, y2 = b.y + NODE_H / 2;
      const mx = (x1 + x2) / 2;
      return { from: d, to: t.id, d: `M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}` };
    }),
  );
  const cols = columns.length || 1;
  const maxRows = Math.max(1, ...columns.map((c) => c.length));
  return {
    nodes, edges,
    width: PAD * 2 + cols * NODE_W + (cols - 1) * GAP_X,
    height: PAD * 2 + maxRows * NODE_H + (maxRows - 1) * GAP_Y,
  };
}
