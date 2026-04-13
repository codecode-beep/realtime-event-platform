import { useCallback, useEffect, useState } from "react";
import { fetchDLQ, retryDLQ, type DLQItem } from "../api/client";

export function DLQViewer({ pollMs = 4000 }: { pollMs?: number }) {
  const [items, setItems] = useState<DLQItem[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState<number | null>(null);

  const load = useCallback(async () => {
    try {
      const data = await fetchDLQ(50);
      setItems(data);
      setError(null);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Failed to load DLQ");
    }
  }, []);

  useEffect(() => {
    load();
    const id = setInterval(load, pollMs);
    return () => clearInterval(id);
  }, [load, pollMs]);

  async function onRetry(index: number) {
    setBusy(index);
    try {
      await retryDLQ(index);
      await load();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Retry failed");
    } finally {
      setBusy(null);
    }
  }

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 shadow-lg shadow-slate-950/40">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-lg font-semibold text-slate-100">Dead letter queue</h2>
        <button
          type="button"
          onClick={() => load()}
          className="rounded-md border border-slate-700 px-3 py-1 text-xs text-slate-300 hover:bg-slate-800"
        >
          Refresh
        </button>
      </div>
      <p className="mt-1 text-sm text-slate-400">
        Mirrored from Kafka topic <code className="text-emerald-300/90">events.dlq</code>. Retry re-publishes to the
        original topic.
      </p>
      {error && <p className="mt-2 text-sm text-rose-400">{error}</p>}
      <ul className="mt-4 space-y-3">
        {items.map((item, index) => (
          <li
            key={`${item.failed_at}-${index}`}
            className="rounded-lg border border-slate-800 bg-slate-950/40 p-3 text-sm"
          >
            <div className="flex flex-wrap items-start justify-between gap-2">
              <div>
                <p className="font-mono text-xs text-slate-400">{item.event_id ?? "—"}</p>
                <p className="text-slate-200">
                  Topic <span className="text-emerald-300/90">{item.original_topic}</span>
                </p>
                <p className="mt-1 text-rose-300/90">{item.error}</p>
                <p className="mt-1 text-xs text-slate-500">{new Date(item.failed_at).toLocaleString()}</p>
              </div>
              <button
                type="button"
                disabled={busy === index}
                onClick={() => onRetry(index)}
                className="shrink-0 rounded-md bg-amber-600/90 px-3 py-1 text-xs font-medium text-white hover:bg-amber-500 disabled:opacity-50"
              >
                {busy === index ? "Retrying…" : "Retry"}
              </button>
            </div>
            <pre className="mt-2 max-h-24 overflow-auto rounded bg-slate-950 p-2 text-[11px] text-slate-400">
              {item.raw_message}
            </pre>
          </li>
        ))}
        {items.length === 0 && !error && (
          <li className="rounded-lg border border-dashed border-slate-800 p-6 text-center text-slate-500">
            DLQ is empty.
          </li>
        )}
      </ul>
    </section>
  );
}
