import { useEffect, useMemo, useState } from "react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
  BarChart,
  Bar,
} from "recharts";
import { fetchMetricsParsed, type ParsedMetrics } from "../api/client";

type Sample = {
  t: number;
  ingested: number;
  processed: number;
  failed: number;
  eps: number;
  latency: number;
};

export function MetricsDashboard({ pollMs = 2500 }: { pollMs?: number }) {
  const [latest, setLatest] = useState<ParsedMetrics | null>(null);
  const [history, setHistory] = useState<Sample[]>([]);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    let last: ParsedMetrics | null = null;
    let lastTs = performance.now();

    async function tick() {
      try {
        const m = await fetchMetricsParsed();
        if (cancelled) return;
        setLatest(m);
        setError(null);
        const now = performance.now();
        const dt = (now - lastTs) / 1000;
        lastTs = now;
        if (last) {
          const dProc = Math.max(0, m.events_processed_total - last.events_processed_total);
          const eps = dt > 0 ? dProc / dt : 0;
          setHistory((h) => {
            const next: Sample = {
              t: Date.now(),
              ingested: m.events_ingested_total,
              processed: m.events_processed_total,
              failed: m.events_failed_total,
              eps,
              latency: m.processing_latency_ms_avg,
            };
            const merged = [...h, next];
            return merged.slice(-40);
          });
        }
        last = m;
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Metrics failed");
      }
    }

    tick();
    const id = setInterval(tick, pollMs);
    return () => {
      cancelled = true;
      clearInterval(id);
    };
  }, [pollMs]);

  const typeData = useMemo(() => {
    if (!latest) return [];
    return Object.entries(latest.events_by_type)
      .map(([name, value]) => ({ name, value }))
      .sort((a, b) => b.value - a.value)
      .slice(0, 8);
  }, [latest]);

  const chartData = useMemo(
    () =>
      history.map((s, i) => ({
        i,
        time: new Date(s.t).toLocaleTimeString(),
        eps: Number(s.eps.toFixed(2)),
        failures: s.failed,
        latency: Number(s.latency.toFixed(3)),
      })),
    [history],
  );

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 shadow-lg shadow-slate-950/40">
      <div className="flex items-baseline justify-between gap-2">
        <h2 className="text-lg font-semibold text-slate-100">Metrics</h2>
        <span className="text-xs text-slate-500">GET /metrics (Prometheus text)</span>
      </div>
      {error && <p className="mt-2 text-sm text-rose-400">{error}</p>}
      {latest && (
        <div className="mt-4 grid gap-3 sm:grid-cols-3 lg:grid-cols-6">
          {[
            ["Ingested", latest.events_ingested_total],
            ["Processed", latest.events_processed_total],
            ["Failed", latest.events_failed_total],
            ["Latency avg (ms)", latest.processing_latency_ms_avg.toFixed(2)],
            ["p50 (ms)", latest.processing_latency_ms_p50.toFixed(2)],
            ["p95 (ms)", latest.processing_latency_ms_p95.toFixed(2)],
          ].map(([label, val]) => (
            <div key={String(label)} className="rounded-lg border border-slate-800 bg-slate-950/50 p-3">
              <p className="text-xs uppercase text-slate-500">{label}</p>
              <p className="mt-1 text-lg font-semibold text-slate-100">{val}</p>
            </div>
          ))}
        </div>
      )}
      <div className="mt-6 grid gap-6 lg:grid-cols-2">
        <div className="h-64 rounded-lg border border-slate-800 bg-slate-950/30 p-2">
          <p className="mb-2 text-center text-xs text-slate-500">Processing throughput (events / sec, estimated)</p>
          <ResponsiveContainer width="100%" height="90%">
            <LineChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="time" tick={{ fill: "#94a3b8", fontSize: 10 }} />
              <YAxis tick={{ fill: "#94a3b8", fontSize: 10 }} />
              <Tooltip
                contentStyle={{ background: "#0f172a", border: "1px solid #334155", borderRadius: 8 }}
                labelStyle={{ color: "#e2e8f0" }}
              />
              <Line type="monotone" dataKey="eps" stroke="#34d399" strokeWidth={2} dot={false} name="events/s" />
            </LineChart>
          </ResponsiveContainer>
        </div>
        <div className="h-64 rounded-lg border border-slate-800 bg-slate-950/30 p-2">
          <p className="mb-2 text-center text-xs text-slate-500">Failures (cumulative) & latency avg</p>
          <ResponsiveContainer width="100%" height="90%">
            <LineChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="time" tick={{ fill: "#94a3b8", fontSize: 10 }} />
              <YAxis yAxisId="left" tick={{ fill: "#94a3b8", fontSize: 10 }} />
              <YAxis yAxisId="right" orientation="right" tick={{ fill: "#94a3b8", fontSize: 10 }} />
              <Tooltip
                contentStyle={{ background: "#0f172a", border: "1px solid #334155", borderRadius: 8 }}
                labelStyle={{ color: "#e2e8f0" }}
              />
              <Line
                yAxisId="left"
                type="monotone"
                dataKey="failures"
                stroke="#f87171"
                strokeWidth={2}
                dot={false}
                name="failures"
              />
              <Line
                yAxisId="right"
                type="monotone"
                dataKey="latency"
                stroke="#38bdf8"
                strokeWidth={2}
                dot={false}
                name="latency ms"
              />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </div>
      {typeData.length > 0 && (
        <div className="mt-6 h-64 rounded-lg border border-slate-800 bg-slate-950/30 p-2">
          <p className="mb-2 text-center text-xs text-slate-500">Events per type (analytics)</p>
          <ResponsiveContainer width="100%" height="90%">
            <BarChart data={typeData}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="name" tick={{ fill: "#94a3b8", fontSize: 10 }} interval={0} angle={-20} height={60} />
              <YAxis tick={{ fill: "#94a3b8", fontSize: 10 }} />
              <Tooltip
                contentStyle={{ background: "#0f172a", border: "1px solid #334155", borderRadius: 8 }}
                labelStyle={{ color: "#e2e8f0" }}
              />
              <Bar dataKey="value" fill="#a78bfa" radius={[4, 4, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>
      )}
    </section>
  );
}
