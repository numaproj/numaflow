import {
  HealthCard,
  InspectTarget,
  PodFleetItem,
  SignalTone,
  VertexHealth,
} from "../../../../../../../types/declarations/pods";
import { BufferInfo } from "../../../../../../../types/declarations/pipeline";

export const MONO_VERTEX = "monoVertex";

/** SignalQueryKey names every Prometheus series the strip can request; keys stay fixed so hooks run in order. */
export const SIGNAL_QUERY_KEYS = [
  "p99",
  "stageRead",
  "stageTransformer",
  "stageUdf",
  "stageSink",
  "stageWrite",
  "stageAck",
  "drops",
  "nacks",
  "fallback",
  "critical",
] as const;

export type SignalQueryKey = (typeof SIGNAL_QUERY_KEYS)[number];

export interface SignalQuery {
  metric_name: string;
  pattern_name: string;
  dimension: string;
  quantile?: string;
  duration?: string;
  filters: Record<string, string>;
}

export type SignalQueries = Partial<Record<SignalQueryKey, SignalQuery>>;

/** SignalSeries holds one value per step; `null` means the request failed, `[]` means no samples. */
export type SignalSeries = Partial<Record<SignalQueryKey, number[] | null>> & {
  /** Drops labeled reason="duplicate". MonoVertex has no reason label; its drop counter is stored here. */
  duplicateDrops?: number[] | null;
};

/** Pipeline drop counter reason for source messages discarded as duplicates. */
export const DUPLICATE_DROP_REASON = "duplicate";

/** Critical runtime errors are rare, so the card counts them over this trailing window. */
export const CRITICAL_ERROR_WINDOW = "10m";

/** Drops, nacks, and fallback writes are rare events, so the card counts them over this window. */
export const MESSAGE_OUTCOME_WINDOW = "10m";

const STAGE_LABELS: Partial<Record<SignalQueryKey, string>> = {
  stageRead: "read (incl. wait)",
  stageTransformer: "transformer",
  stageUdf: "UDF",
  stageSink: "sink",
  stageWrite: "write",
  stageAck: "ack",
};

interface VertexIds {
  namespaceId: string;
  pipelineId: string;
  vertexId: string;
  type: string;
}

/** DiscoveredMetric is one entry from GET /api/v1/metrics-discovery/object/{vertex|mono-vertex}. */
export interface DiscoveredMetric {
  metric_name: string;
  pattern_name: string;
  /** Health-strip query this metric backs, set by `signal` in the metrics proxy ConfigMap. */
  signal?: string;
}

/** Histogram signals ask for a P99; the outcome and critical counters are counted over a trailing window. */
const SIGNAL_PARAMS: Record<SignalQueryKey, { quantile?: string; duration: string }> = {
  p99: { quantile: "0.99", duration: "5m" },
  stageRead: { quantile: "0.99", duration: "5m" },
  stageTransformer: { quantile: "0.99", duration: "5m" },
  stageUdf: { quantile: "0.99", duration: "5m" },
  stageSink: { quantile: "0.99", duration: "5m" },
  stageWrite: { quantile: "0.99", duration: "5m" },
  stageAck: { quantile: "0.99", duration: "5m" },
  drops: { duration: MESSAGE_OUTCOME_WINDOW },
  nacks: { duration: MESSAGE_OUTCOME_WINDOW },
  fallback: { duration: MESSAGE_OUTCOME_WINDOW },
  critical: { duration: CRITICAL_ERROR_WINDOW },
};

const isSignalQueryKey = (value: string | undefined): value is SignalQueryKey =>
  (SIGNAL_QUERY_KEYS as readonly string[]).includes(value ?? "");

/**
 * signalQueries maps discovered metrics to the strip's requests by their `signal` tag.
 * Metric and pattern names come from the metrics proxy ConfigMap, so renamed metrics keep working.
 * The first metric tagged with a signal wins; a signal with no tagged metric has no query.
 */
export function signalQueries(
  { namespaceId, pipelineId, vertexId, type }: VertexIds,
  discovered: DiscoveredMetric[]
): SignalQueries {
  const isMono = type === MONO_VERTEX;
  const filters: Record<string, string> = isMono
    ? { namespace: namespaceId, mvtx_name: vertexId }
    : { namespace: namespaceId, pipeline: pipelineId, vertex: vertexId };
  const dimension = isMono ? "mono-vertex" : "vertex";
  const queries: SignalQueries = {};
  for (const metric of discovered) {
    const key = metric.signal;
    if (!isSignalQueryKey(key) || queries[key]) continue;
    queries[key] = {
      metric_name: metric.metric_name,
      pattern_name: metric.pattern_name,
      dimension,
      ...SIGNAL_PARAMS[key],
      filters,
    };
  }
  return queries;
}

/**
 * splitDropSeries keeps duplicate drops out of the loss count.
 * MonoVertex dropped_total has no reason label and counts only duplicate source messages.
 * A pipeline query grouped by reason returns one series per reason.
 */
export function splitDropSeries(
  chartData: any[] | null | undefined,
  isMono: boolean
): { loss: number[]; duplicate: number[] } {
  if (isMono) {
    return { loss: [], duplicate: seriesValues(chartData) ?? [] };
  }
  const duplicateSeries: any[] = [];
  const lossSeries: any[] = [];
  (chartData || []).forEach((series) => {
    if (series?.metric?.reason === DUPLICATE_DROP_REASON) duplicateSeries.push(series);
    else lossSeries.push(series);
  });
  return {
    loss: seriesValues(lossSeries) ?? [],
    duplicate: seriesValues(duplicateSeries) ?? [],
  };
}

/** seriesValues sums all returned series per timestamp, so per-partition series collapse to one line. */
export function seriesValues(chartData: any[] | null | undefined): number[] | null {
  if (!chartData) return null;
  const byTimestamp = new Map<number, number>();
  chartData.forEach((series) =>
    (series?.values || []).forEach(([timestamp, value]: [number, string]) => {
      const parsed = Number(value);
      if (!Number.isFinite(parsed) || parsed < 0) return;
      byTimestamp.set(timestamp, (byTimestamp.get(timestamp) || 0) + parsed);
    })
  );
  return Array.from(byTimestamp.entries())
    .sort(([a], [b]) => a - b)
    .map(([, value]) => value);
}

export function latest(values?: number[] | null): number | undefined {
  return values && values.length ? values[values.length - 1] : undefined;
}

/** trendVsAverage compares the latest point with the mean of the earlier window points. */
export function trendVsAverage(values?: number[] | null): number | undefined {
  if (!values || values.length < 2) return undefined;
  const earlier = values.slice(0, -1);
  const average = earlier.reduce((sum, value) => sum + value, 0) / earlier.length;
  if (average <= 0) return undefined;
  return (values[values.length - 1] - average) / average;
}

/** toSparkline resamples a series into equal buckets scaled to the tallest bucket. */
export function toSparkline(values?: number[] | null, bars = 8): number[] | undefined {
  if (!values || values.length === 0) return undefined;
  const buckets = Array.from({ length: bars }, (_, index) => {
    const start = Math.floor((index * values.length) / bars);
    const end = Math.max(start + 1, Math.floor(((index + 1) * values.length) / bars));
    const slice = values.slice(start, Math.min(end, values.length));
    return slice.length ? slice.reduce((sum, value) => sum + value, 0) / slice.length : 0;
  });
  const max = Math.max(...buckets);
  if (max <= 0) return buckets.map(() => 8);
  return buckets.map((value) => Math.max(8, Math.round((value / max) * 100)));
}

export function formatMicros(us: number): string {
  if (us < 1000) return `${Math.round(us)} µs`;
  if (us < 1_000_000) {
    const ms = us / 1000;
    return `${ms < 10 ? ms.toFixed(1) : Math.round(ms)} ms`;
  }
  return `${(us / 1_000_000).toFixed(2)} s`;
}

export function formatCompact(value: number): string {
  if (value >= 1_000_000) return `${(value / 1_000_000).toFixed(1)}M`;
  if (value >= 1000) return `${(value / 1000).toFixed(1)}k`;
  if (value >= 10 || Number.isInteger(value)) return `${Math.round(value)}`;
  return value.toFixed(1);
}

export function formatElapsed(ms: number): string {
  const seconds = Math.max(0, ms / 1000);
  if (seconds < 60) return `${seconds < 10 ? seconds.toFixed(1) : Math.round(seconds)} s`;
  if (seconds < 3600) return `${Math.round(seconds / 60)} min`;
  if (seconds < 86400) return `${Math.round(seconds / 3600)} h`;
  return `${Math.round(seconds / 86400)}d`;
}

export function formatAgo(timestamp: string | undefined, now: number): string | undefined {
  const parsed = timestamp ? Date.parse(timestamp) : NaN;
  if (!Number.isFinite(parsed)) return undefined;
  return `${formatElapsed(now - parsed)} ago`;
}

export function formatDrain(seconds: number): string {
  if (seconds < 60) return "<1 min";
  if (seconds < 3600) return `~${Math.round(seconds / 60)} min`;
  return `~${(seconds / 3600).toFixed(1)} h`;
}

function formatTrend(trend: number | undefined, suffix: string): string | undefined {
  if (trend === undefined || Math.abs(trend) < 0.1) return undefined;
  return `${trend > 0 ? "↑" : "↓"}${Math.round(Math.abs(trend) * 100)}% ${suffix}`;
}

/** drainTime is seconds to clear the backlog at the current read rate; 0 when empty, Infinity when stalled. */
export function drainTime(pending?: number, rate?: number): number | undefined {
  if (pending === undefined) return undefined;
  if (pending === 0) return 0;
  if (!rate || rate <= 0) return Infinity;
  return pending / rate;
}

export interface WatermarkEdge {
  from: string;
  to: string;
  isWatermarkEnabled?: boolean;
  watermarks?: (number | string)[];
}

/** watermarkLag uses outgoing edges, or incoming edges for sinks, and ignores unset (-1) partitions. */
export function watermarkLag(
  edges: WatermarkEdge[] | undefined,
  vertexId: string,
  now: number
): number | undefined {
  if (!edges?.length) return undefined;
  const outgoing = edges.filter((edge) => edge.from === vertexId);
  const relevant = outgoing.length ? outgoing : edges.filter((edge) => edge.to === vertexId);
  const watermarks = relevant
    .filter((edge) => edge.isWatermarkEnabled !== false)
    .flatMap((edge) => edge.watermarks || [])
    .map(Number)
    .filter((watermark) => Number.isFinite(watermark) && watermark > 0);
  if (!watermarks.length) return undefined;
  return Math.max(0, now - Math.min(...watermarks));
}

export function slowestStage(
  stages: { name: string; micros: number }[]
): { name: string; micros: number } | undefined {
  return stages.reduce<{ name: string; micros: number } | undefined>(
    (slowest, stage) => (!slowest || stage.micros > slowest.micros ? stage : slowest),
    undefined
  );
}

const TONE_RANK: Record<SignalTone, number> = { neutral: 0, ok: 1, warn: 2, critical: 3 };

export function worstTone(tones: (SignalTone | undefined)[]): SignalTone {
  return tones.reduce<SignalTone>(
    (worst, tone) => (tone && TONE_RANK[tone] > TONE_RANK[worst] ? tone : worst),
    "neutral"
  );
}

export interface DaemonRates {
  rate1m?: number;
  rate5m?: number;
  rate15m?: number;
  pending?: number;
}

/** One daemon snapshot. Traffic and backlog history are built only from these. */
export interface DaemonSample {
  at: number;
  vertexKey?: string;
  rate1m?: number;
  pending?: number;
}

export const DAEMON_HISTORY_WINDOW_MS = 30 * 60_000;

/** appendDaemonSample keeps at most one snapshot per timestamp inside the trailing window. */
export function appendDaemonSample(
  history: DaemonSample[],
  sample: DaemonSample,
  now: number,
  windowMs = DAEMON_HISTORY_WINDOW_MS
): DaemonSample[] {
  const cutoff = now - windowMs;
  const recent = history.filter((entry) => entry.at >= cutoff && entry.at !== sample.at);
  const next =
    sample.rate1m === undefined && sample.pending === undefined
      ? recent
      : [...recent, sample].sort((left, right) => left.at - right.at);
  if (next.length === history.length && next.every((entry, index) => entry === history[index])) {
    return history;
  }
  return next;
}

/** daemonSeries is the recorded daemon field, with unreported samples left out. */
export function daemonSeries(
  history: DaemonSample[] | undefined,
  field: "rate1m" | "pending"
): number[] {
  return (history || [])
    .map((entry) => entry[field])
    .filter((value): value is number => value !== undefined);
}

function sumDefined(values: (number | undefined)[]): number | undefined {
  const known = values.filter((value): value is number => value !== undefined);
  return known.length ? known.reduce((sum, value) => sum + value, 0) : undefined;
}

function parseDaemonNumber(value: unknown): number | undefined {
  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : undefined;
}

/**
 * pendingCount prefers the newest scrape (`pendings.latest`). Daemons from before that field
 * only publish the lookback average under `pendings.default`, so that average is the fallback.
 * A present `latest` of `-1` stays unreported and does not fall back.
 */
function pendingCount(partition: any): number | undefined {
  const pendings = partition?.pendings;
  if (!pendings || typeof pendings !== "object") return undefined;
  if (Object.prototype.hasOwnProperty.call(pendings, "latest")) {
    return parseDaemonNumber(pendings.latest);
  }
  return parseDaemonNumber(pendings.default);
}

/** readDaemonRates sums daemon rates and pending across partitions. `-1` (not reported) is dropped. */
export function readDaemonRates(vertexMetrics: any, type: string, vertexId: string): DaemonRates {
  const partitions: any[] =
    type === MONO_VERTEX
      ? vertexMetrics
        ? [vertexMetrics]
        : []
      : (vertexMetrics && vertexMetrics[vertexId]) || [];
  const pick = (period: string) =>
    sumDefined(partitions.map((partition) => parseDaemonNumber(partition?.processingRates?.[period])));
  return {
    rate1m: pick("1m"),
    rate5m: pick("5m"),
    rate15m: pick("15m"),
    pending: sumDefined(partitions.map(pendingCount)),
  };
}

export interface DataHealth {
  dataHealthStatus?: string;
  dataHealthCode?: string;
  dataHealthMessage?: string;
}

export interface VertexScaleStatus {
  desiredReplicas?: number;
  readyReplicas?: number;
  lastScaledAt?: string;
}

export interface VertexHealthInput {
  type: string;
  vertexId: string;
  metricsEnabled: boolean;
  now: number;
  daemon: DaemonRates;
  /** Daemon snapshots recorded by the strip. Sparklines and the backlog trend read this, not Prometheus. */
  daemonHistory?: DaemonSample[];
  series: SignalSeries;
  /** Undefined until metrics discovery responds; then a missing key means the signal is not configured. */
  queries?: SignalQueries;
  buffers?: BufferInfo[];
  watermarkEdges?: WatermarkEdge[];
  health?: DataHealth;
  scaleStatus?: VertexScaleStatus;
  scale?: { min?: number; max?: number };
  fleetItems: PodFleetItem[];
  recentErrorCount?: number;
  /** Explicit `limits.readTimeout` from the vertex or MonoVertex spec, if set. */
  readTimeout?: string;
}

const UNAVAILABLE = "Metrics unavailable";
const UNAVAILABLE_DETAIL = "Prometheus is not configured";
const LOADING = "Loading…";
const NOT_CONFIGURED = "Not configured";
const notConfiguredDetail = (key: SignalQueryKey) =>
  `No metric has signal "${key}" in the metrics proxy config`;

/** notConfigured is true only after discovery responded without a metric tagged for this signal. */
function notConfigured(input: VertexHealthInput, key: SignalQueryKey): boolean {
  return input.queries !== undefined && !input.queries[key];
}

function metricsTarget(
  queries: SignalQueries | undefined,
  key: SignalQueryKey,
  presets?: Record<string, string>
): InspectTarget | undefined {
  const metric = queries?.[key]?.metric_name;
  return metric ? { kind: "metrics", metric, presets } : undefined;
}

function latencyCard(input: VertexHealthInput): HealthCard {
  const base = { id: "latency" as const, title: "Latency" };
  if (!input.metricsEnabled) {
    return { ...base, value: UNAVAILABLE, detail: UNAVAILABLE_DETAIL, tone: "neutral" };
  }
  if (notConfigured(input, "p99")) {
    return { ...base, value: NOT_CONFIGURED, detail: notConfiguredDetail("p99"), tone: "neutral" };
  }
  const p99 = input.series.p99;
  const current = latest(p99);
  const inspect = metricsTarget(input.queries, "p99", { quantile: "0.99", duration: "5m" });
  if (current === undefined) {
    return {
      ...base,
      value: p99 === undefined ? LOADING : "No data",
      detail: p99 === undefined ? "Fetching processing time" : "No processing-time samples in 30 min",
      tone: "neutral",
      inspect,
    };
  }
  const stages = (Object.keys(STAGE_LABELS) as SignalQueryKey[])
    .filter((key) => input.queries?.[key])
    .map((key) => ({ name: STAGE_LABELS[key] as string, micros: latest(input.series[key]) }))
    .filter((stage): stage is { name: string; micros: number } => stage.micros !== undefined);
  const readStage = stages.find((stage) => stage.name === STAGE_LABELS.stageRead);
  // Read time includes waiting for a batch to fill, so it is not a processing bottleneck.
  const slowest = slowestStage(stages.filter((stage) => stage !== readStage));
  const trend = trendVsAverage(p99);
  const tone: SignalTone =
    trend !== undefined && trend > 1 ? "critical" : trend !== undefined && trend > 0.25 ? "warn" : "ok";
  // Read and batch timers start at the same instant, so comparing them is valid.
  const readDominates = readStage !== undefined && readStage.micros >= current / 2;
  const readNote = `Read time is most of the batch — this may include waiting up to ${input.readTimeout ?? "the read timeout"} for a batch to fill, or a slow source.`;
  const detail = [
    slowest
      ? `slowest stage: ${slowest.name} P99 ${formatMicros(slowest.micros)}`
      : readDominates
        ? readNote
        : "Processing time per batch",
    formatTrend(trend, "vs 30m avg"),
  ]
    .filter(Boolean)
    .join(" · ");
  return {
    ...base,
    value: `P99 ${formatMicros(current)}`,
    detail,
    tone,
    sparkline: toSparkline(p99),
    stages: stages.map((stage) => ({ name: stage.name, value: formatMicros(stage.micros) })),
    // Stage P99s are not summed: percentiles do not add, and some stages are timed per message,
    // others per batch.
    stagesNote: readDominates ? readNote : undefined,
    inspect,
  };
}

function trafficCard(input: VertexHealthInput): HealthCard {
  const base = { id: "traffic" as const, title: "Traffic" };
  const { rate1m, rate5m, rate15m, pending } = input.daemon;
  const rateHistory = daemonSeries(input.daemonHistory, "rate1m");
  const sparkline = rateHistory.length > 1 ? toSparkline(rateHistory) : undefined;
  const inspect: InspectTarget = { kind: "tab", tab: "processingRates" };
  if (rate1m === undefined) {
    return {
      ...base,
      value: "No data",
      detail: "Daemon has not reported rates yet",
      tone: "neutral",
      sparkline,
      inspect,
    };
  }
  const averages = [
    rate5m !== undefined ? `5m avg ${formatCompact(rate5m)}` : undefined,
    rate15m !== undefined ? `15m avg ${formatCompact(rate15m)}` : undefined,
  ];
  if (rate1m === 0 && pending !== undefined && pending > 0) {
    return {
      ...base,
      value: "Stalled",
      detail: `0 msg/s with ${formatCompact(pending)} pending`,
      tone: "critical",
      sparkline,
      inspect,
    };
  }
  if (rate1m === 0) {
    return {
      ...base,
      value: "Idle",
      detail: averages.filter(Boolean).join(" · ") || "No messages in the last minute",
      tone: "neutral",
      sparkline,
      inspect,
    };
  }
  const dropped = rate15m !== undefined && rate15m > 0 && rate1m < rate15m * 0.5;
  return {
    ...base,
    value: `${formatCompact(rate1m)} msg/s`,
    detail: averages.filter(Boolean).join(" · "),
    tone: dropped ? "warn" : "ok",
    sparkline,
    inspect,
  };
}

/** bufferPercentFull is usage relative to the buffer's usage limit; 100 means writers are blocked. */
export function bufferPercentFull(buffer: BufferInfo): number {
  if (buffer.isFull) return 100;
  const ratio =
    buffer.bufferUsageLimit > 0 ? buffer.bufferUsage / buffer.bufferUsageLimit : buffer.bufferUsage;
  return Math.min(100, Math.round(ratio * 100));
}

function backlogCard(input: VertexHealthInput): HealthCard {
  const base = { id: "backlog" as const, title: "Backlog" };
  const { pending, rate1m } = input.daemon;
  const buffers = input.buffers || [];
  const fullest = buffers.reduce<BufferInfo | undefined>(
    (max, buffer) => (!max || bufferPercentFull(buffer) > bufferPercentFull(max) ? buffer : max),
    undefined
  );
  const percentFull = fullest ? bufferPercentFull(fullest) : undefined;
  const lag = watermarkLag(input.watermarkEdges, input.vertexId, input.now);
  const pendingSeries = daemonSeries(input.daemonHistory, "pending");
  const trend = pendingSeries.length > 1 ? trendVsAverage(pendingSeries) : undefined;
  const drain = drainTime(pending, rate1m);
  const inspect: InspectTarget | undefined = buffers.length ? { kind: "tab", tab: "buffers" } : undefined;

  let value: string;
  if (pending === undefined) {
    value = percentFull !== undefined ? `buffer ${percentFull}% full` : "Pending not reported";
  } else if (drain === 0) {
    value = "No backlog";
  } else if (drain === Infinity) {
    value = "Not draining";
  } else {
    value = `${formatDrain(drain as number)} to drain`;
  }

  const trendLabel = formatTrend(trend, "vs 30m avg");
  const detail = [
    pending !== undefined ? `${formatCompact(pending)} pending` : undefined,
    trendLabel,
    percentFull !== undefined && pending !== undefined ? `buffer ${percentFull}% full` : undefined,
    lag !== undefined ? `watermark lag ${formatElapsed(lag)}` : undefined,
  ]
    .filter(Boolean)
    .join(" · ");
  const breakdownItems = [
    pending !== undefined
      ? {
          name: "Pending messages",
          value: formatCompact(pending),
          description: "Current messages waiting to be processed.",
          available: true,
        }
      : undefined,
    trendLabel
      ? {
          name: "Pending change",
          value: trendLabel,
          description:
            "Latest pending count compared with the average of earlier samples from the last 30 minutes.",
          available: true,
        }
      : undefined,
    percentFull !== undefined && pending !== undefined
      ? {
          name: "Buffer fullness",
          value: `${percentFull}%`,
          description: "How full the busiest buffer is. At 100%, new messages have to wait.",
          available: true,
        }
      : undefined,
    lag !== undefined
      ? {
          name: "Watermark lag",
          value: formatElapsed(lag),
          description: "How far the newest watermark is behind the current time.",
          available: true,
        }
      : undefined,
  ].filter((item): item is NonNullable<typeof item> => item !== undefined);

  const atLimit = !!fullest && (fullest.isFull || fullest.bufferUsage >= fullest.bufferUsageLimit);
  const nearLimit = !!fullest && fullest.bufferUsage >= fullest.bufferUsageLimit * 0.75;
  let tone: SignalTone;
  if (drain === Infinity || atLimit || (lag !== undefined && lag > 5 * 60_000)) {
    tone = "critical";
  } else if (
    (drain !== undefined && drain > 300) ||
    (trend !== undefined && trend > 0.5) ||
    nearLimit ||
    (lag !== undefined && lag > 60_000)
  ) {
    tone = "warn";
  } else if (pending === undefined && !fullest && lag === undefined) {
    tone = "neutral";
  } else {
    tone = "ok";
  }

  return {
    ...base,
    value,
    detail: detail || "Source does not report pending messages",
    breakdown: breakdownItems.length
      ? { title: "Backlog", items: breakdownItems }
      : undefined,
    tone,
    sparkline: pendingSeries.length > 1 ? toSparkline(pendingSeries) : undefined,
    inspect,
  };
}

function lossCard(input: VertexHealthInput): HealthCard {
  const base = { id: "loss" as const, title: "Message outcomes" };
  if (!input.metricsEnabled) {
    return { ...base, value: UNAVAILABLE, detail: UNAVAILABLE_DETAIL, tone: "neutral" };
  }
  const isMono = input.type === MONO_VERTEX;
  const { drops, duplicateDrops, nacks, fallback } = input.series;
  const inspect = metricsTarget(input.queries, "drops", { duration: MESSAGE_OUTCOME_WINDOW });
  const requestedKeys = (
    ["drops", "nacks", ...(isMono ? ["fallback" as const] : [])] as SignalQueryKey[]
  ).filter((key) => !notConfigured(input, key));
  if (!requestedKeys.length) {
    return {
      ...base,
      value: NOT_CONFIGURED,
      detail: "No message outcome metric has a signal in the metrics proxy config",
      tone: "neutral",
    };
  }
  // Duplicate drops are split out of the drops query, so they only exist when drops is configured.
  const dropsConfigured = requestedKeys.includes("drops");
  const requested = requestedKeys.map((key) => input.series[key]);
  if (
    requested.some((series) => series === undefined) ||
    (dropsConfigured && duplicateDrops === undefined)
  ) {
    return { ...base, value: LOADING, detail: "Fetching message outcome counts", tone: "neutral", inspect };
  }
  if (requested.every((series) => series === null) && (!dropsConfigured || duplicateDrops === null)) {
    return {
      ...base,
      value: "No data",
      detail: "Message outcome metrics are not served by the metrics proxy",
      tone: "neutral",
      inspect,
    };
  }
  const count = (series: number[] | null | undefined) =>
    Array.isArray(series) ? Math.round(latest(series) ?? 0) : 0;
  const lossCount = count(drops);
  const duplicateCount = count(duplicateDrops);
  const nackCount = count(nacks);
  const fallbackCount = count(fallback);
  const countLabel = (value: number, noun: string) =>
    `${formatCompact(value)} ${value === 1 ? noun : `${noun}s`} / ${MESSAGE_OUTCOME_WINDOW}`;
  const partiallyUnavailable =
    requestedKeys.length < (isMono ? 3 : 2) ||
    requested.some((series) => series === null) ||
    (dropsConfigured && duplicateDrops === null);
  const outcomeSeries: {
    key: SignalQueryKey;
    name: string;
    description: string;
    series: number[] | null | undefined;
  }[] = [
    {
      key: "drops",
      name: "Duplicate-message drops",
      description: isMono
        ? "Duplicate source messages discarded by MonoVertex. A duplicate drop is not message loss."
        : "Source messages discarded because they were already seen. A duplicate drop is not message loss.",
      series: duplicateDrops,
    },
    ...(!isMono
      ? [
          {
            key: "drops" as const,
            name: "Other runtime drops",
            description:
              "Messages discarded by vertex runtime paths other than duplicates, such as a full buffer, an unmatched forwarding rule, a write failure, or exhausted sink handling.",
            series: drops,
          },
        ]
      : []),
    {
      key: "nacks",
      name: "Nacks / redeliveries",
      description:
        "Messages negatively acknowledged for redelivery. A nack is a retry signal, not a confirmed message drop.",
      series: nacks,
    },
    ...(isMono
      ? [
          {
            key: "fallback" as const,
            name: "Fallback deliveries",
            description:
              "Messages delivered to the configured fallback sink or DLQ instead of the primary sink; this is alternate delivery, not loss.",
            series: fallback,
          },
        ]
      : []),
  ];
  const outcomes = outcomeSeries.map(({ key, name, description, series }) => {
    const configured = requestedKeys.includes(key);
    return {
      name,
      value: !configured
        ? NOT_CONFIGURED
        : series === null
        ? "Unavailable"
        : `${formatCompact(count(series))} / ${MESSAGE_OUTCOME_WINDOW}`,
      description,
      available: configured && series !== null,
    };
  });
  const activeOutcomes = outcomes.filter(
    (outcome) => outcome.available && outcome.value !== `0 / ${MESSAGE_OUTCOME_WINDOW}`
  ).length;
  const unavailableOutcomes = outcomes.filter((outcome) => !outcome.available).length;
  const detail = unavailableOutcomes
    ? `${unavailableOutcomes} outcome metrics unavailable · hover for details`
    : activeOutcomes
    ? `${activeOutcomes} active outcome ${activeOutcomes === 1 ? "type" : "types"} · hover for details`
    : "No active outcomes · hover for details";
  const tone: SignalTone =
    lossCount > 0
      ? "critical"
      : duplicateCount > 0 || nackCount > 0 || fallbackCount > 0
      ? "warn"
      : partiallyUnavailable
      ? "neutral"
      : "ok";
  const headlineSeries = lossCount > 0 ? drops : duplicateCount > 0 ? duplicateDrops : drops;
  return {
    ...base,
    value:
      lossCount > 0
        ? countLabel(lossCount, "drop")
        : duplicateCount > 0
        ? countLabel(duplicateCount, "duplicate drop")
        : partiallyUnavailable
        ? "Outcome metrics unavailable"
        : "No drops",
    detail,
    tone,
    breakdown: { title: "Message outcomes", items: outcomes },
    // Drop counters only appear after the first drop, so no samples mean a flat zero line.
    sparkline: toSparkline(headlineSeries && !headlineSeries.length ? [0] : headlineSeries),
    inspect,
  };
}

/** isUnhealthyPod counts critical pods; crash loops and other non-running states are critical. */
export function isUnhealthyPod(item: PodFleetItem): boolean {
  return item.severity === "critical";
}

function errorsCard(input: VertexHealthInput): HealthCard {
  const base = { id: "errors" as const, title: "Errors" };
  const items = input.fleetItems;
  const unhealthy = items.filter(isUnhealthyPod).length;
  const restarts = items.reduce((sum, item) => sum + item.restartCount, 0);
  const errors = input.recentErrorCount || 0;
  const criticalSeries = input.series.critical;
  const criticalCount = Array.isArray(criticalSeries)
    ? Math.round(latest(criticalSeries) ?? 0)
    : 0;
  const criticalConfigured = !notConfigured(input, "critical");
  const criticalMetricValue = !input.metricsEnabled
    ? UNAVAILABLE
    : !criticalConfigured
    ? NOT_CONFIGURED
    : criticalSeries === undefined
    ? LOADING
    : criticalSeries === null
    ? "Unavailable"
    : `${formatCompact(criticalCount)} / ${CRITICAL_ERROR_WINDOW}`;
  const value = unhealthy
    ? `${unhealthy} unhealthy ${unhealthy === 1 ? "pod" : "pods"}`
    : criticalCount > 0
    ? `${formatCompact(criticalCount)} critical ${
        criticalCount === 1 ? "error" : "errors"
      } / ${CRITICAL_ERROR_WINDOW}`
    : !items.length
    ? "No pods"
    : `All ${items.length} ${items.length === 1 ? "pod" : "pods"} healthy`;
  const detail = `${restarts} ${restarts === 1 ? "restart" : "restarts"} · ${errors} ${
    errors === 1 ? "error" : "errors"
  } (24h)`;
  const inspect = unhealthy
    ? ({ kind: "critical-pods" } as const)
    : criticalCount > 0
    ? metricsTarget(input.queries, "critical", { duration: CRITICAL_ERROR_WINDOW })
    : ({ kind: "tab", tab: "errors" } as const);
  return {
    ...base,
    value,
    detail,
    tone:
      unhealthy || criticalCount > 0
        ? "critical"
        : restarts || errors
        ? "warn"
        : items.length
        ? "ok"
        : "neutral",
    breakdown: {
      title: "Error diagnostics",
      items: [
        {
          name: "Unhealthy pods",
          value: String(unhealthy),
          description: "Pods with a container that is not running or has terminated unexpectedly.",
          available: true,
        },
        {
          name: "Container restarts",
          value: String(restarts),
          description: "Total container restart count across the current pod fleet.",
          available: true,
        },
        {
          name: "Container errors",
          value: `${errors} (24h)`,
          description: "Container errors during the last 24 hours.",
          available: true,
        },
        {
          name: "Critical runtime errors",
          value: criticalMetricValue,
          description: `Critical runtime errors in the last ${CRITICAL_ERROR_WINDOW}, such as a forwarder failure or a UDF failure.`,
          available: input.metricsEnabled && criticalConfigured && criticalSeries !== null,
        },
      ],
    },
    inspect,
  };
}

function verdict(health: DataHealth | undefined, isMono: boolean): VertexHealth["verdict"] {
  const status = health?.dataHealthStatus?.toLowerCase();
  if (!status) return undefined;
  const tone: SignalTone =
    status === "healthy"
      ? "ok"
      : status === "warning"
      ? "warn"
      : status === "critical" || status === "unhealthy"
      ? "critical"
      : "neutral";
  return { label: `${isMono ? "Data flow" : "Pipeline data flow"} ${status}`, tone };
}

/** Unset scale.min is 0 and unset scale.max is the controller default of 50. */
const DEFAULT_MAX_REPLICAS = 50;

function scaleRange(scale?: { min?: number; max?: number }): string | undefined {
  if (!scale || (scale.min === undefined && scale.max === undefined)) return undefined;
  const minReplicas = scale.min ?? 0;
  const maxReplicas = scale.max ?? DEFAULT_MAX_REPLICAS;
  return minReplicas === maxReplicas
    ? `scale ${minReplicas}`
    : `scale ${minReplicas}–${maxReplicas}`;
}

function replicas(input: VertexHealthInput): VertexHealth["replicas"] {
  const { readyReplicas, desiredReplicas, lastScaledAt } = input.scaleStatus || {};
  if (desiredReplicas === undefined) return undefined;
  const ready = readyReplicas || 0;
  const scaled = formatAgo(lastScaledAt, input.now);
  return {
    label: [`${ready}/${desiredReplicas} ready`, scaled ? `scaled ${scaled}` : undefined, scaleRange(input.scale)]
      .filter(Boolean)
      .join(" · "),
    tone: ready < desiredReplicas ? "warn" : "ok",
  };
}

/** buildVertexHealth turns daemon, pod, error, watermark, and Prometheus inputs into the strip model. */
export function buildVertexHealth(input: VertexHealthInput): VertexHealth {
  const cards = [
    latencyCard(input),
    trafficCard(input),
    backlogCard(input),
    lossCard(input),
    errorsCard(input),
  ];
  const headerVerdict = verdict(input.health, input.type === MONO_VERTEX);
  return {
    tone: worstTone([...cards.map((card) => card.tone), headerVerdict?.tone]),
    verdict: headerVerdict,
    replicas: replicas(input),
    cards,
  };
}
