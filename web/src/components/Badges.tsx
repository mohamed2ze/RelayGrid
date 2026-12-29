import type { CircuitState, DeliveryStatus } from '../types';

const statusTone: Record<string, string> = {
  DELIVERED: 'status-ok',
  SUCCEEDED: 'status-ok',
  ACTIVE: 'status-ok',
  PENDING: 'status-muted',
  RETRY_SCHEDULED: 'status-warn',
  RATE_LIMITED: 'status-warn',
  FAILED_RETRYABLE: 'status-warn',
  CIRCUIT_OPEN: 'status-danger',
  DLQ: 'status-danger',
  FAILED_PERMANENT: 'status-danger',
  PAUSED: 'status-muted',
};

const statusLabels: Record<string, string> = {
  DELIVERED: 'Delivered',
  SUCCEEDED: 'Delivered',
  ACTIVE: 'Active',
  PENDING: 'Pending',
  RETRY_SCHEDULED: 'Retrying',
  RATE_LIMITED: 'Rate limited',
  FAILED_RETRYABLE: 'Retryable error',
  CIRCUIT_OPEN: 'Circuit open',
  DLQ: 'DLQ',
  FAILED_PERMANENT: 'Permanent error',
  PAUSED: 'Paused',
};

export function humanStatus(status: DeliveryStatus | string, attempt?: number): string {
  if (status === 'RETRY_SCHEDULED' && attempt && attempt > 0) {
    return `Retry #${attempt}`;
  }
  return statusLabels[status] ?? status;
}

export function StatusBadge({
  status,
  attempt,
  raw,
}: {
  status: DeliveryStatus | string;
  attempt?: number;
  raw?: boolean;
}) {
  const cls = statusTone[status] ?? 'status-muted';
  const label = raw ? status : humanStatus(status, attempt);
  return (
    <span className={`status-ind ${cls}${raw ? ' mono' : ''}`} title={status}>
      <span className="status-sq" aria-hidden="true" />
      <span className="status-text">{label}</span>
    </span>
  );
}

const circuitTone: Record<CircuitState, string> = {
  CLOSED: 'status-muted',
  OPEN: 'status-danger',
  HALF_OPEN: 'status-warn',
};

const circuitLabels: Record<CircuitState, string> = {
  CLOSED: 'Closed',
  OPEN: 'Open',
  HALF_OPEN: 'Half-open',
};

export function CircuitBadge({ state, failures }: { state: CircuitState; failures: number }) {
  return (
    <span
      className={`status-ind ${circuitTone[state]}`}
      title={failures > 0 ? `${state} · ${failures} consecutive failures` : `${state} · healthy`}
    >
      <span className="status-sq" aria-hidden="true" />
      <span className="status-text">{circuitLabels[state]}</span>
      {failures > 0 && <span className="status-count">{failures}</span>}
    </span>
  );
}

export function shortId(id: string): string {
  return id.length > 13 ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
}

export function compactUrl(url: string): string {
  return url.replace(/^https?:\/\//i, '');
}

export function formatNumber(n: number): string {
  return n.toLocaleString('en-US');
}

export function formatTime(iso?: string): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
}
