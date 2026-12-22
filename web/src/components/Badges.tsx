import type { CircuitState, DeliveryStatus } from '../types';

const statusTone: Record<string, string> = {
  DELIVERED: 'badge-success',
  SUCCEEDED: 'badge-success',
  ACTIVE: 'badge-success',
  PENDING: 'badge-info',
  RETRY_SCHEDULED: 'badge-warn',
  RATE_LIMITED: 'badge-warn',
  FAILED_RETRYABLE: 'badge-warn',
  CIRCUIT_OPEN: 'badge-danger',
  DLQ: 'badge-danger',
  FAILED_PERMANENT: 'badge-danger',
  PAUSED: 'badge-neutral',
};

export function StatusBadge({ status }: { status: DeliveryStatus | string }) {
  const cls = statusTone[status] ?? 'badge-neutral';
  return <span className={`badge badge-dot ${cls}`}>{status}</span>;
}

const circuitTone: Record<CircuitState, string> = {
  CLOSED: 'badge-neutral',
  OPEN: 'badge-danger',
  HALF_OPEN: 'badge-warn',
};

export function CircuitBadge({ state, failures }: { state: CircuitState; failures: number }) {
  return (
    <span
      className={`badge badge-dot ${circuitTone[state]}`}
      title={failures > 0 ? `${failures} consecutive failures` : 'Circuit healthy'}
    >
      {state}
      {failures > 0 && <span className="badge-count">{failures}</span>}
    </span>
  );
}

export function shortId(id: string): string {
  return id.length > 13 ? `${id.slice(0, 8)}…${id.slice(-4)}` : id;
}

export function formatTime(iso?: string): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString([], { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
}
