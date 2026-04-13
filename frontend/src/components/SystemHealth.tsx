import { useEffect, useState } from "react";
import { fetchHealth, type HealthResponse } from "../api/client";

export function SystemHealth({ pollMs = 5000 }: { pollMs?: number }) {
  const [data, setData] = useState<HealthResponse | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    async function load() {
      try {
        const h = await fetchHealth();
        if (!cancelled) {
          setData(h);
          setError(null);
        }
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Health check failed");
      }
    }
    load();
    const id = setInterval(load, pollMs);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, [pollMs]);

  const ok = data?.status === "ok" && data.kafka_producer === "up";

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 shadow-lg shadow-slate-950/40">
      <h2 className="text-lg font-semibold text-slate-100">System health</h2>
      {error && <p className="mt-2 text-sm text-rose-400">{error}</p>}
      {data && !error && (
        <dl className="mt-4 grid gap-3 sm:grid-cols-3">
          <div className="rounded-lg border border-slate-800 bg-slate-950/50 p-3">
            <dt className="text-xs uppercase text-slate-500">API</dt>
            <dd className="mt-1 flex items-center gap-2 text-sm font-medium">
              <span className={`h-2 w-2 rounded-full ${ok ? "bg-emerald-400" : "bg-amber-400"}`} />
              {data.status}
            </dd>
          </div>
          <div className="rounded-lg border border-slate-800 bg-slate-950/50 p-3">
            <dt className="text-xs uppercase text-slate-500">Service</dt>
            <dd className="mt-1 text-sm text-slate-200">{data.service}</dd>
          </div>
          <div className="rounded-lg border border-slate-800 bg-slate-950/50 p-3">
            <dt className="text-xs uppercase text-slate-500">Kafka producer</dt>
            <dd className="mt-1 text-sm text-slate-200">{data.kafka_producer}</dd>
          </div>
        </dl>
      )}
    </section>
  );
}
