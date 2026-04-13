import { DLQViewer } from "../components/DLQViewer";
import { EventForm } from "../components/EventForm";
import { EventStream } from "../components/EventStream";
import { MetricsDashboard } from "../components/MetricsDashboard";
import { SystemHealth } from "../components/SystemHealth";

export function Dashboard() {
  return (
    <div className="min-h-screen bg-gradient-to-b from-slate-950 via-slate-950 to-slate-900">
      <header className="border-b border-slate-800/80 bg-slate-950/80 backdrop-blur">
        <div className="mx-auto flex max-w-6xl flex-col gap-2 px-4 py-6 sm:flex-row sm:items-end sm:justify-between">
          <div>
            <p className="text-xs font-medium uppercase tracking-[0.2em] text-emerald-400/90">Realtime</p>
            <h1 className="text-2xl font-semibold text-white">Event processing dashboard</h1>
            <p className="mt-1 max-w-xl text-sm text-slate-400">
              Kafka-backed pipeline with FastAPI ingress, consumer workers, DLQ, and Prometheus-style metrics.
            </p>
          </div>
        </div>
      </header>
      <main className="mx-auto max-w-6xl space-y-6 px-4 py-8">
        <SystemHealth />
        <div className="grid gap-6 lg:grid-cols-2">
          <EventForm />
          <EventStream />
        </div>
        <MetricsDashboard />
        <DLQViewer />
      </main>
    </div>
  );
}
