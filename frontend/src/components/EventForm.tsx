import { useState, type FormEvent } from "react";
import { postEvent, type IngestBody } from "../api/client";

const EVENT_TYPES = [
  "TASK_CREATED",
  "TASK_UPDATED",
  "TASK_COMPLETED",
  "USER_ACTION",
  "NOTIFICATION_REQUEST",
];

const defaultPayload = `{
  "task_id": "123",
  "priority": "high"
}`;

export function EventForm() {
  const [eventType, setEventType] = useState(EVENT_TYPES[0]);
  const [userId, setUserId] = useState("user_1");
  const [payloadText, setPayloadText] = useState(defaultPayload);
  const [status, setStatus] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  async function onSubmit(e: FormEvent) {
    e.preventDefault();
    setStatus(null);
    let payload: Record<string, unknown>;
    try {
      payload = JSON.parse(payloadText) as Record<string, unknown>;
    } catch {
      setStatus("Payload must be valid JSON.");
      return;
    }
    const body: IngestBody = { event_type: eventType, user_id: userId, payload };
    setLoading(true);
    try {
      const res = await postEvent(body);
      setStatus(`Queued: ${res.event_id}`);
    } catch (err) {
      setStatus(err instanceof Error ? err.message : "Request failed");
    } finally {
      setLoading(false);
    }
  }

  return (
    <form
      onSubmit={onSubmit}
      className="rounded-xl border border-slate-800 bg-slate-900/60 p-5 shadow-lg shadow-slate-950/40"
    >
      <h2 className="text-lg font-semibold text-slate-100">Send event</h2>
      <p className="mt-1 text-sm text-slate-400">POST /events via the API gateway.</p>
      <div className="mt-4 grid gap-4 sm:grid-cols-2">
        <label className="flex flex-col gap-1 text-sm">
          <span className="text-slate-400">Event type</span>
          <select
            value={eventType}
            onChange={(e) => setEventType(e.target.value)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-slate-100 outline-none ring-emerald-500/0 transition focus:ring-2"
          >
            {EVENT_TYPES.map((t) => (
              <option key={t} value={t}>
                {t}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-sm">
          <span className="text-slate-400">User ID</span>
          <input
            value={userId}
            onChange={(e) => setUserId(e.target.value)}
            className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-slate-100 outline-none focus:ring-2 focus:ring-emerald-500/60"
          />
        </label>
      </div>
      <label className="mt-4 flex flex-col gap-1 text-sm">
        <span className="text-slate-400">Payload (JSON)</span>
        <textarea
          value={payloadText}
          onChange={(e) => setPayloadText(e.target.value)}
          rows={6}
          className="font-mono text-xs rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-emerald-100/90 outline-none focus:ring-2 focus:ring-emerald-500/60"
        />
      </label>
      <div className="mt-4 flex items-center gap-3">
        <button
          type="submit"
          disabled={loading}
          className="rounded-lg bg-emerald-600 px-4 py-2 text-sm font-medium text-white shadow hover:bg-emerald-500 disabled:opacity-50"
        >
          {loading ? "Sending…" : "Send event"}
        </button>
        {status && <span className="text-sm text-slate-300">{status}</span>}
      </div>
    </form>
  );
}
