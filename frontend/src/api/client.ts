const base = () => import.meta.env.VITE_API_BASE ?? "";

export type IngestBody = {
  event_type: string;
  user_id: string;
  payload: Record<string, unknown>;
};

export type IngestResponse = {
  event_id: string;
  status: string;
};

export type ProcessedItem = {
  event_id: string;
  event_type: string;
  user_id: string;
  status: string;
  timestamp: string;
  detail?: string | null;
};

export type DLQItem = {
  event_id: string | null;
  original_topic: string;
  error: string;
  raw_message: string;
  failed_at: string;
  retry_count: number;
};

export type HealthResponse = {
  status: string;
  service: string;
  kafka_producer: string;
};

export type ParsedMetrics = {
  events_ingested_total: number;
  events_processed_total: number;
  events_failed_total: number;
  processing_latency_ms_avg: number;
  processing_latency_ms_p50: number;
  processing_latency_ms_p95: number;
  events_by_type: Record<string, number>;
};

function url(path: string) {
  return `${base()}${path}`;
}

export async function postEvent(body: IngestBody): Promise<IngestResponse> {
  const res = await fetch(url("/events"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const t = await res.text();
    throw new Error(t || res.statusText);
  }
  return res.json() as Promise<IngestResponse>;
}

export async function fetchRecent(limit = 50): Promise<ProcessedItem[]> {
  const res = await fetch(url(`/events/recent?limit=${limit}`));
  if (!res.ok) throw new Error(await res.text());
  const data = (await res.json()) as { items: ProcessedItem[] };
  return data.items;
}

export async function fetchDLQ(limit = 50): Promise<DLQItem[]> {
  const res = await fetch(url(`/events/dlq?limit=${limit}`));
  if (!res.ok) throw new Error(await res.text());
  const data = (await res.json()) as { items: DLQItem[] };
  return data.items;
}

export async function retryDLQ(index: number): Promise<void> {
  const res = await fetch(url("/events/dlq/retry"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ index }),
  });
  if (!res.ok) throw new Error(await res.text());
}

export async function fetchHealth(): Promise<HealthResponse> {
  const res = await fetch(url("/health"));
  if (!res.ok) throw new Error(await res.text());
  return res.json() as Promise<HealthResponse>;
}

export function parsePrometheus(text: string): ParsedMetrics {
  const out: ParsedMetrics = {
    events_ingested_total: 0,
    events_processed_total: 0,
    events_failed_total: 0,
    processing_latency_ms_avg: 0,
    processing_latency_ms_p50: 0,
    processing_latency_ms_p95: 0,
    events_by_type: {},
  };
  const simple = /^(?<name>[a-zA-Z_:][a-zA-Z0-9_:]*)\s+(?<val>[-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)\s*$/;
  const labeled =
    /^(?<name>[a-zA-Z_:][a-zA-Z0-9_:]*)\{(?<labels>[^}]*)\}\s+(?<val>[-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)\s*$/;
  for (const line of text.split("\n")) {
    const t = line.trim();
    if (!t || t.startsWith("#")) continue;
    let m = simple.exec(t);
    if (m?.groups?.name && m.groups.val) {
      const name = m.groups.name;
      const val = Number(m.groups.val);
      switch (name) {
        case "events_ingested_total":
          out.events_ingested_total = val;
          break;
        case "events_processed_total":
          out.events_processed_total = val;
          break;
        case "events_failed_total":
          out.events_failed_total = val;
          break;
        case "processing_latency_ms_avg":
          out.processing_latency_ms_avg = val;
          break;
        case "processing_latency_ms_p50":
          out.processing_latency_ms_p50 = val;
          break;
        case "processing_latency_ms_p95":
          out.processing_latency_ms_p95 = val;
          break;
        default:
          break;
      }
      continue;
    }
    m = labeled.exec(t);
    if (m?.groups?.name === "events_by_type_total" && m.groups.labels && m.groups.val) {
      const et = /event_type="((?:\\.|[^"\\])*)"/.exec(m.groups.labels);
      if (et) {
        const raw = et[1].replace(/\\"/g, '"').replace(/\\\\/g, "\\");
        out.events_by_type[raw] = Number(m.groups.val);
      }
    }
  }
  return out;
}

export async function fetchMetricsParsed(): Promise<ParsedMetrics> {
  const res = await fetch(url("/metrics"));
  if (!res.ok) throw new Error(await res.text());
  const text = await res.text();
  return parsePrometheus(text);
}
