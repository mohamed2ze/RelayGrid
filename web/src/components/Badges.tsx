import type { CircuitState, DeliveryStatus } from '../types';

export function StatusBadge({ status }: { status: DeliveryStatus | string }) {
  const styles: Record<string, string> = {
    DELIVERED: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/30',
    SUCCEEDED: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/30',
    ACTIVE: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/30',
    PENDING: 'bg-sky-500/15 text-sky-300 border-sky-500/30',
    RETRY_SCHEDULED: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
    RATE_LIMITED: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
    CIRCUIT_OPEN: 'bg-orange-500/15 text-orange-300 border-orange-500/30',
    FAILED_RETRYABLE: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
    DLQ: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
    FAILED_PERMANENT: 'bg-rose-500/15 text-rose-300 border-rose-500/30',
    PAUSED: 'bg-slate-700/60 text-slate-300 border-slate-600/60',
  };
  const cls = styles[status] ?? 'bg-slate-800 text-slate-300 border-slate-700';
  return (
    <span className={`inline-flex items-center rounded-md border px-2 py-0.5 text-[11px] font-medium tracking-wide ${cls}`}>
      {status}
    </span>
  );
}

export function CircuitBadge({ state, failures }: { state: CircuitState; failures: number }) {
  const styles: Record<CircuitState, string> = {
    CLOSED: 'bg-emerald-500/10 text-emerald-300 border-emerald-500/30',
    OPEN: 'bg-rose-500/15 text-rose-300 border-rose-500/40 animate-pulse',
    HALF_OPEN: 'bg-amber-500/15 text-amber-300 border-amber-500/40',
  };
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-[11px] font-semibold ${styles[state]}`}
      title={failures > 0 ? `${failures} consecutive failures` : 'Circuit healthy'}
    >
      <span className={`h-1.5 w-1.5 rounded-full ${state === 'CLOSED' ? 'bg-emerald-400' : state === 'OPEN' ? 'bg-rose-400' : 'bg-amber-400'}`} />
      {state}
      {failures > 0 && <span className="font-mono text-[10px] opacity-80">({failures})</span>}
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
