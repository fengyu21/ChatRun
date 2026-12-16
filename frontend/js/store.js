/** Minimal observable state container: one state object, many subscribers. */
export function createStore(initialState) {
  let state = initialState;
  const listeners = new Set();

  return {
    getState: () => state,
    setState(next) {
      const value = typeof next === "function" ? next(state) : next;
      if (value === state) return state;
      state = value;
      for (const listener of [...listeners]) listener(state);
      return state;
    },
    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
  };
}
