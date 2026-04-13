import { useEffect, useState } from "react";
import { fetchRecent, type ProcessedItem } from "../api/client";

export function EventStream({ pollMs = 3000 }: { pollMs?: number }) {
  const [items, setItems] = useState<ProcessedItem[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      try {
        const data = await fetchRecent(40);
        if (!cancelled) {
          setItems(data);
          setError(null);
        }
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Failed to load");
      }
    }
    load();
    const id = setInterval(load, pollMs);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, [pollMs]);

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 shadow-lg shadow-slate-950/40">
      <div className="flex items-baseline justify-between gap-2">
        <h2 className="text-lg font-semibold text-slate-100">Event stream</h2>
        <span className="text-xs text-slate-500">GET /events/recent · poll {pollMs / 1000}s</span>
      </div>
      {error && <p className="mt-2 text-sm text-rose-400">{error}</p>}
      <div className="mt-3 max-h-80 overflow-auto rounded-lg border border-slate-800">
        <table className="min-w-full text-left text-sm">
          <thead className="sticky top-0 bg-slate-900/95 text-xs uppercase tracking-wide text-slate-500">
            <tr>
              <th className="px-3 py-2">Event ID</th>
              <th className="px-3 py-2">Type</th>
              <th className="px-3 py-2">Status</th>
              <th className="px-3 py-2">Time</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800">
            {items.map((row) => (
              <tr key={`${row.event_id}-${row.timestamp}`} className="hover:bg-slate-800/40">
                <td className="px-3 py-2 font-mono text-xs text-slate-300">{row.event_id}</td>
                <td className="px-3 py-2 text-slate-200">{row.event_type}</td>
                <td className="px-3 py-2">
                  <span className="rounded-full bg-emerald-500/15 px-2 py-0.5 text-xs text-emerald-300">
                    {row.status}
                  </span>
                </td>
                <td className="px-3 py-2 text-xs text-slate-400">{new Date(row.timestamp).toLocaleString()}</td>
              </tr>
            ))}
            {items.length === 0 && !error && (
              <tr>
                <td colSpan={4} className="px-3 py-6 text-center text-slate-500">
                  No processed events yet.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}
