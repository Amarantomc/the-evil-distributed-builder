import { useEffect, useRef, useState } from "react";

// Polling con: pausa si la pestana esta oculta, backoff si falla, y parada cuando
// `stop(data)` dice que ya no cambiara (job terminado, 404...).
export function usePoll(fetcher, deps, { every = 1500, stop = () => false } = {}) {
  const [state, setState] = useState({ data: null, error: null, loading: true });
  const fetchRef = useRef(fetcher);
  const stopRef = useRef(stop);
  fetchRef.current = fetcher;
  stopRef.current = stop;

  useEffect(() => {
    const ctrl = new AbortController();
    let timer;
    let delay = every;
    setState({ data: null, error: null, loading: true });

    const tick = async () => {
      if (document.hidden) { timer = setTimeout(tick, every); return; }
      try {
        const data = await fetchRef.current(ctrl.signal);
        setState({ data, error: null, loading: false });
        delay = every;
        if (stopRef.current(data)) return;
      } catch (e) {
        if (e.name === "AbortError") return;
        setState((s) => ({ ...s, error: e, loading: false }));
        if (e.status === 404) return;
        delay = Math.min(delay * 2, 10000);
      }
      timer = setTimeout(tick, delay);
    };
    tick();
    return () => { ctrl.abort(); clearTimeout(timer); };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  return state;
}

// Reloj para duraciones en vivo. Solo corre mientras `active`.
export function useNow(active) {
  const [now, setNow] = useState(Date.now() / 1000);
  useEffect(() => {
    if (!active) return;
    setNow(Date.now() / 1000);
    const t = setInterval(() => setNow(Date.now() / 1000), 1000);
    return () => clearInterval(t);
  }, [active]);
  return now;
}
