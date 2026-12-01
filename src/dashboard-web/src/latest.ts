// A panel's reads: each numbered, so an answer older than the one already shown is dropped (two
// rings close together put two reads in flight, and they can answer out of order).

export type Load<T> = () => Promise<T | "signed-out">;

export interface Panel<T> {
  show(value: T): void;
  failed(): void;
  signedOut(): void;
}

/** A read function for one panel: call it on every ring; only the newest answer reaches the panel. */
export function latest<T>(load: Load<T>, panel: Panel<T>): () => void {
  let started = 0;
  let shown = 0;
  return () => {
    const n = ++started;
    load().then(
      (value) => {
        if (n < shown) return;
        shown = n;
        if (value === "signed-out") panel.signedOut();
        else panel.show(value);
      },
      () => {
        if (n >= shown) panel.failed();
      },
    );
  };
}
