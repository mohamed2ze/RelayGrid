import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  ExternalLink,
  Flame,
  KeyRound,
  Pause,
  Play,
  Plus,
  RefreshCw,
  RotateCcw,
  Send,
  ShieldCheck,
  X,
} from 'lucide-react';
import { ApiError, api, connectDeliveryStream } from './api';
import { CircuitBadge, StatusBadge, formatTime, shortId } from './components/Badges';
import type {
  Delivery,
  DeliveryAttempt,
  DeliveryUpdate,
  Endpoint,
  MockSinkStatus,
  StatsResponse,
  Tenant,
} from './types';

type Tab = 'live' | 'endpoints' | 'dlq' | 'chaos';
const TOKEN_STORAGE_KEY = 'relaygrid_operator_token';
const JAEGER_BASE = 'http://localhost:16686/trace/';

export function App() {
  const [token, setToken] = useState<string>(() => sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? '');
  const [tokenDraft, setTokenDraft] = useState<string>(token);
  const [authed, setAuthed] = useState<boolean>(false);
  const [authError, setAuthError] = useState<string>('');

  const [tab, setTab] = useState<Tab>('live');
  const [sseState, setSseState] = useState<'connected' | 'reconnecting' | 'error'>('reconnecting');
  const [stats, setStats] = useState<StatsResponse>({
    pending: 0,
    retry_scheduled: 0,
    delivered: 0,
    dlq: 0,
    outbox_unpublished: 0,
    redis_degraded: false,
  });
  const [tenants, setTenants] = useState<Tenant[]>([]);
  const [endpoints, setEndpoints] = useState<Endpoint[]>([]);
  const [deliveries, setDeliveries] = useState<Delivery[]>([]);
  const [dlqItems, setDlqItems] = useState<Delivery[]>([]);
  const [liveEvents, setLiveEvents] = useState<DeliveryUpdate[]>([]);
  const [chaos, setChaos] = useState<MockSinkStatus | null>(null);
  const [chaosAvailable, setChaosAvailable] = useState<boolean>(true);
  const [notice, setNotice] = useState<string>('');
  const [errorMsg, setErrorMsg] = useState<string>('');

  const [selectedDelivery, setSelectedDelivery] = useState<{ delivery: Delivery; attempts: DeliveryAttempt[] } | null>(null);
  const [newEndpointSecret, setNewEndpointSecret] = useState<string>('');

  // Create endpoint form state
  const [epTenantId, setEpTenantId] = useState<string>('');
  const [epUrl, setEpUrl] = useState<string>('http://mock-sink:9090/webhook');
  const [epEvents, setEpEvents] = useState<string>('order.paid,order.*');
  const [epRps, setEpRps] = useState<number>(50);
  const [epConc, setEpConc] = useState<number>(10);
  const [epAttempts, setEpAttempts] = useState<number>(5);

  const [dlqFilterEndpoint, setDlqFilterEndpoint] = useState<string>('');
  const [dlqFilterEvent, setDlqFilterEvent] = useState<string>('');

  const liveRefreshTimer = useRef<number | null>(null);

  const flashNotice = useCallback((msg: string) => {
    setNotice(msg);
    setErrorMsg('');
    window.setTimeout(() => setNotice((prev) => (prev === msg ? '' : prev)), 4000);
  }, []);

  const loadAll = useCallback(
    async (activeToken: string) => {
      try {
        const [st, eps, dlvs, dlqs] = await Promise.all([
          api.getStats(activeToken),
          api.listEndpoints(activeToken),
          api.listDeliveries(activeToken, new URLSearchParams({ limit: '50' })),
          api.listDLQ(activeToken, new URLSearchParams({ limit: '100' })),
        ]);
        setStats(st);
        setEndpoints(eps.items);
        setDeliveries(dlvs.items);
        setDlqItems(dlqs.items);
        setAuthed(true);
        setAuthError('');

        // Tenants endpoint is admin-only; ignore 403 for tenant-scoped tokens.
        try {
          const ts = await api.listTenants(activeToken);
          setTenants(ts.items);
          setEpTenantId((prev) => prev || ts.items[0]?.id || '');
        } catch {
          setTenants([]);
        }

        try {
          const cs = await api.getChaosStatus(activeToken);
          setChaos(cs);
          setChaosAvailable(true);
        } catch (err) {
          if (err instanceof ApiError && err.problem.status === 404) {
            setChaosAvailable(false);
          }
        }
      } catch (err) {
        const msg = err instanceof Error ? err.message : 'Unable to connect to RelayGrid API';
        if (err instanceof ApiError && (err.problem.status === 401 || err.problem.status === 403)) {
          setAuthed(false);
          setAuthError('Invalid or unauthorized token. Enter RELAY_ADMIN_TOKEN or a read/manage API key.');
        } else {
          setErrorMsg(msg);
        }
      }
    },
    [],
  );

  useEffect(() => {
    if (!token) return;
    void loadAll(token);
  }, [token, loadAll]);

  useEffect(() => {
    if (!token || !authed) return;
    const stop = connectDeliveryStream(
      token,
      (update) => {
        setLiveEvents((prev) => [update, ...prev].slice(0, 120));
        if (liveRefreshTimer.current === null) {
          liveRefreshTimer.current = window.setTimeout(() => {
            liveRefreshTimer.current = null;
            void loadAll(token);
          }, 400);
        }
      },
      setSseState,
    );
    return () => {
      stop();
      if (liveRefreshTimer.current !== null) {
        window.clearTimeout(liveRefreshTimer.current);
        liveRefreshTimer.current = null;
      }
    };
  }, [token, authed, loadAll]);

  const handleSignIn = (e: React.FormEvent) => {
    e.preventDefault();
    const cleaned = tokenDraft.trim();
    if (!cleaned) {
      setAuthError('Please enter an admin token or API key.');
      return;
    }
    sessionStorage.setItem(TOKEN_STORAGE_KEY, cleaned);
    setToken(cleaned);
  };

  const handleSignOut = () => {
    sessionStorage.removeItem(TOKEN_STORAGE_KEY);
    setToken('');
    setTokenDraft('');
    setAuthed(false);
    setLiveEvents([]);
  };

  const handleCreateEndpoint = async (e: React.FormEvent) => {
    e.preventDefault();
    try {
      const eventTypes = epEvents
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      const created = await api.createEndpoint(token, {
        tenant_id: epTenantId || undefined,
        url: epUrl.trim(),
        event_types: eventTypes,
        max_rps: Number(epRps),
        max_concurrency: Number(epConc),
        max_attempts: Number(epAttempts),
      });
      setNewEndpointSecret(created.signing_secret ?? '');
      flashNotice(`Endpoint registered (${shortId(created.id)}). Save the signing secret now.`);
      await loadAll(token);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to create endpoint');
    }
  };

  const handleToggleEndpoint = async (ep: Endpoint) => {
    const next = ep.status === 'ACTIVE' ? 'PAUSED' : 'ACTIVE';
    try {
      await api.updateEndpoint(token, ep.id, { status: next });
      flashNotice(`Endpoint ${shortId(ep.id)} set to ${next}`);
      await loadAll(token);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to update endpoint');
    }
  };

  const handleReplay = async (payload: { delivery_id?: string; endpoint_id?: string; event_type?: string; limit?: number }) => {
    try {
      const res = await api.replayDLQ(token, payload);
      flashNotice(`Requeued ${res.requeued_count} DLQ deliver${res.requeued_count === 1 ? 'y' : 'ies'} (job ${shortId(res.replay_job_id)})`);
      await loadAll(token);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Replay failed');
    }
  };

  const handleInspectDelivery = async (id: string) => {
    try {
      const detail = await api.getDeliveryAttempts(token, id);
      setSelectedDelivery(detail);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to load attempts');
    }
  };

  const handleSetChaosMode = async (mode: string) => {
    try {
      await api.setChaosMode(token, mode);
      flashNotice(`Mock sink switched to mode ${mode}`);
      const cs = await api.getChaosStatus(token);
      setChaos(cs);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Chaos control failed');
    }
  };

  const handleResetChaos = async () => {
    try {
      await api.resetChaos(token);
      flashNotice('Mock sink reset to 200 healthy');
      const cs = await api.getChaosStatus(token);
      setChaos(cs);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : 'Failed to reset mock sink');
    }
  };

  const filteredDLQ = useMemo(() => {
    return dlqItems.filter((item) => {
      if (dlqFilterEndpoint && item.endpoint_id !== dlqFilterEndpoint) return false;
      if (dlqFilterEvent && !item.event_type.includes(dlqFilterEvent.trim())) return false;
      return true;
    });
  }, [dlqItems, dlqFilterEndpoint, dlqFilterEvent]);

  const openCircuits = useMemo(
    () => endpoints.filter((e) => e.circuit.state !== 'CLOSED').length,
    [endpoints],
  );

  if (!token || !authed) {
    return (
      <main className="mx-auto flex min-h-screen max-w-md flex-col justify-center px-6">
        <div className="rounded-2xl border border-slate-800 bg-slate-900/90 p-8 shadow-2xl shadow-black/50 backdrop-blur">
          <div className="mb-6 flex items-center gap-3">
            <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-emerald-500/15 text-emerald-400 ring-1 ring-emerald-500/30">
              <Activity className="h-5 w-5" />
            </div>
            <div>
              <h1 className="text-xl font-semibold tracking-tight text-white">RelayGrid Console</h1>
              <p className="text-xs text-slate-400">Transactional Outbox & Webhook Control Plane</p>
            </div>
          </div>

          <form onSubmit={handleSignIn} className="space-y-4">
            <label className="block space-y-1.5">
              <span className="text-xs font-medium text-slate-300">Operator Token or API Key</span>
              <div className="relative">
                <KeyRound className="pointer-events-none absolute top-2.5 left-3 h-4 w-4 text-slate-500" />
                <input
                  type="password"
                  value={tokenDraft}
                  onChange={(e) => setTokenDraft(e.target.value)}
                  placeholder="RELAY_ADMIN_TOKEN or rg_live_..."
                  autoComplete="off"
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 py-2 pr-3 pl-9 text-sm text-slate-100 placeholder:text-slate-500 focus:border-emerald-500 focus:ring-2 focus:ring-emerald-500/20 focus:outline-none"
                />
              </div>
            </label>
            {authError && (
              <p role="alert" className="rounded-lg border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-300">
                {authError}
              </p>
            )}
            <button
              type="submit"
              className="w-full rounded-lg bg-emerald-500 px-4 py-2 text-sm font-semibold text-slate-950 transition hover:bg-emerald-400 focus:ring-2 focus:ring-emerald-400/50 focus:outline-none"
            >
              Connect to Console
            </button>
          </form>
          <p className="mt-4 text-[11px] leading-relaxed text-slate-500">
            Stored in <code className="font-mono text-slate-400">sessionStorage</code> only. Sent via{' '}
            <code className="font-mono text-slate-400">Authorization: Bearer</code> headers including SSE streams.
          </p>
        </div>
      </main>
    );
  }

  return (
    <div className="mx-auto max-w-7xl px-4 py-6 sm:px-6 lg:px-8">
      {/* Header */}
      <header className="mb-6 flex flex-wrap items-center justify-between gap-4 border-b border-slate-800/80 pb-5">
        <div className="flex items-center gap-3">
          <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-emerald-500/15 text-emerald-400 ring-1 ring-emerald-500/30">
            <Activity className="h-5 w-5" />
          </div>
          <div>
            <h1 className="text-lg font-semibold tracking-tight text-white">RelayGrid Operator Console</h1>
            <p className="text-xs text-slate-400">
              {tenants.length > 0 ? `${tenants.length} tenant(s)` : 'Tenant-scoped session'} · {endpoints.length} endpoint(s)
            </p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2.5">
          <span
            className={`inline-flex items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium ${
              sseState === 'connected'
                ? 'border-emerald-500/30 bg-emerald-500/10 text-emerald-300'
                : sseState === 'reconnecting'
                  ? 'border-amber-500/30 bg-amber-500/10 text-amber-300'
                  : 'border-rose-500/30 bg-rose-500/10 text-rose-300'
            }`}
          >
            <span className={`h-2 w-2 rounded-full ${sseState === 'connected' ? 'bg-emerald-400' : sseState === 'reconnecting' ? 'bg-amber-400' : 'bg-rose-400'}`} />
            SSE {sseState}
          </span>
          {stats.redis_degraded && (
            <span className="inline-flex items-center gap-1 rounded-full border border-amber-500/40 bg-amber-500/15 px-3 py-1 text-xs font-medium text-amber-300">
              <AlertTriangle className="h-3.5 w-3.5" /> Redis Degraded
            </span>
          )}
          <button
            type="button"
            onClick={() => void loadAll(token)}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs font-medium text-slate-200 transition hover:bg-slate-800"
          >
            <RefreshCw className="h-3.5 w-3.5" /> Refresh
          </button>
          <button
            type="button"
            onClick={handleSignOut}
            className="rounded-lg border border-slate-800 px-3 py-1.5 text-xs text-slate-400 transition hover:border-slate-700 hover:text-slate-200"
          >
            Disconnect
          </button>
        </div>
      </header>

      {/* Banners */}
      {notice && (
        <div role="status" className="mb-4 flex items-center justify-between rounded-lg border border-emerald-500/30 bg-emerald-500/10 px-4 py-2.5 text-xs text-emerald-200">
          <span className="inline-flex items-center gap-2"><CheckCircle2 className="h-4 w-4 text-emerald-400" /> {notice}</span>
          <button type="button" onClick={() => setNotice('')} aria-label="Dismiss notice"><X className="h-3.5 w-3.5" /></button>
        </div>
      )}
      {errorMsg && (
        <div role="alert" className="mb-4 flex items-center justify-between rounded-lg border border-rose-500/30 bg-rose-500/10 px-4 py-2.5 text-xs text-rose-200">
          <span className="inline-flex items-center gap-2"><AlertTriangle className="h-4 w-4 text-rose-400" /> {errorMsg}</span>
          <button type="button" onClick={() => setErrorMsg('')} aria-label="Dismiss error"><X className="h-3.5 w-3.5" /></button>
        </div>
      )}

      {/* KPI Strip */}
      <section aria-label="Key metrics" className="mb-6 grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
        <KpiCard label="Delivered" value={stats.delivered} tone="emerald" />
        <KpiCard label="Pending" value={stats.pending} tone="sky" />
        <KpiCard label="Retrying" value={stats.retry_scheduled} tone="amber" />
        <KpiCard label="DLQ" value={stats.dlq} tone="rose" />
        <KpiCard label="Outbox Lag" value={stats.outbox_unpublished} tone="slate" />
        <KpiCard label="Open Circuits" value={openCircuits} tone={openCircuits > 0 ? 'rose' : 'emerald'} />
      </section>

      {/* Navigation Tabs */}
      <nav aria-label="Console views" className="mb-5 flex flex-wrap gap-2">
        {(
          [
            ['live', 'Live Tail', Activity],
            ['endpoints', 'Endpoints & Circuits', ShieldCheck],
            ['dlq', `DLQ (${stats.dlq})`, RotateCcw],
            ['chaos', 'Chaos Mock Sink', Flame],
          ] as const
        ).map(([id, label, Icon]) => (
          <button
            key={id}
            type="button"
            onClick={() => setTab(id)}
            className={`inline-flex items-center gap-2 rounded-lg border px-3.5 py-2 text-xs font-medium transition ${
              tab === id
                ? 'border-emerald-500/40 bg-emerald-500/15 text-emerald-200'
                : 'border-slate-800 bg-slate-900/70 text-slate-400 hover:border-slate-700 hover:text-slate-200'
            }`}
          >
            <Icon className="h-3.5 w-3.5" />
            {label}
          </button>
        ))}
      </nav>

      {/* Tab Content */}
      {tab === 'live' && (
        <section className="grid gap-5 lg:grid-cols-5">
          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 lg:col-span-2">
            <div className="mb-3 flex items-center justify-between">
              <h2 className="text-sm font-semibold text-white">Real-Time SSE Stream</h2>
              <span className="text-[11px] text-slate-500">{liveEvents.length} events</span>
            </div>
            {liveEvents.length === 0 ? (
              <p className="rounded-lg border border-dashed border-slate-800 px-3 py-8 text-center text-xs text-slate-500">
                Waiting for <code className="font-mono">delivery_update</code> frames over SSE…
              </p>
            ) : (
              <ul className="max-h-[480px] space-y-2 overflow-y-auto pr-1">
                {liveEvents.map((ev, idx) => (
                  <li
                    key={`${ev.delivery_id}-${ev.ts}-${idx}`}
                    className="rounded-lg border border-slate-800/80 bg-slate-950/70 p-2.5 text-xs"
                  >
                    <div className="flex items-center justify-between gap-2">
                      <StatusBadge status={ev.status} />
                      <span className="font-mono text-[10px] text-slate-500">{formatTime(ev.ts)}</span>
                    </div>
                    <div className="mt-1.5 flex items-center justify-between text-[11px] text-slate-300">
                      <span className="font-mono">{ev.event_type}</span>
                      <span className="font-mono text-slate-400">
                        {ev.http_status ? `HTTP ${ev.http_status}` : ev.outcome ?? '—'} · {ev.latency_ms}ms
                      </span>
                    </div>
                    {ev.trace_id && (
                      <a
                        href={`${JAEGER_BASE}${ev.trace_id}`}
                        target="_blank"
                        rel="noreferrer"
                        className="mt-1 inline-flex items-center gap-1 font-mono text-[10px] text-sky-400 hover:underline"
                      >
                        trace {shortId(ev.trace_id)} <ExternalLink className="h-2.5 w-2.5" />
                      </a>
                    )}
                  </li>
                ))}
              </ul>
            )}
          </div>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 lg:col-span-3">
            <h2 className="mb-3 text-sm font-semibold text-white">Recent Deliveries</h2>
            <div className="overflow-x-auto">
              <table className="w-full text-left text-xs">
                <thead className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-500">
                  <tr>
                    <th className="py-2 pr-3">Status</th>
                    <th className="py-2 pr-3">Event Type</th>
                    <th className="py-2 pr-3">Endpoint</th>
                    <th className="py-2 pr-3">Tries</th>
                    <th className="py-2">Updated</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/60">
                  {deliveries.map((d) => (
                    <tr
                      key={d.id}
                      onClick={() => void handleInspectDelivery(d.id)}
                      className="cursor-pointer transition hover:bg-slate-800/40"
                    >
                      <td className="py-2.5 pr-3"><StatusBadge status={d.status} /></td>
                      <td className="py-2.5 pr-3 font-mono text-slate-200">{d.event_type}</td>
                      <td className="max-w-[180px] truncate py-2.5 pr-3 text-slate-400">{d.endpoint_url}</td>
                      <td className="py-2.5 pr-3 font-mono text-slate-300">{d.attempt_count}</td>
                      <td className="py-2.5 font-mono text-slate-500">{formatTime(d.updated_at)}</td>
                    </tr>
                  ))}
                  {deliveries.length === 0 && (
                    <tr>
                      <td colSpan={5} className="py-8 text-center text-slate-500">
                        No deliveries recorded yet.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>
        </section>
      )}

      {tab === 'endpoints' && (
        <section className="grid gap-5 lg:grid-cols-3">
          <form onSubmit={handleCreateEndpoint} className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 space-y-3">
            <h2 className="flex items-center gap-2 text-sm font-semibold text-white">
              <Plus className="h-4 w-4 text-emerald-400" /> Register Endpoint
            </h2>
            {tenants.length > 0 && (
              <label className="block space-y-1 text-xs">
                <span className="text-slate-400">Tenant</span>
                <select
                  value={epTenantId}
                  onChange={(e) => setEpTenantId(e.target.value)}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 text-slate-100"
                >
                  {tenants.map((t) => (
                    <option key={t.id} value={t.id}>{t.name}</option>
                  ))}
                </select>
              </label>
            )}
            <label className="block space-y-1 text-xs">
              <span className="text-slate-400">Webhook URL</span>
              <input
                required
                type="url"
                value={epUrl}
                onChange={(e) => setEpUrl(e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 font-mono text-slate-100"
              />
            </label>
            <label className="block space-y-1 text-xs">
              <span className="text-slate-400">Event Patterns (comma-separated)</span>
              <input
                required
                value={epEvents}
                onChange={(e) => setEpEvents(e.target.value)}
                className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-2 font-mono text-slate-100"
              />
            </label>
            <div className="grid grid-cols-3 gap-2">
              <label className="block space-y-1 text-xs">
                <span className="text-slate-400">Max RPS</span>
                <input
                  type="number"
                  min={1}
                  max={1000}
                  value={epRps}
                  onChange={(e) => setEpRps(Number(e.target.value))}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-slate-100"
                />
              </label>
              <label className="block space-y-1 text-xs">
                <span className="text-slate-400">Conc</span>
                <input
                  type="number"
                  min={1}
                  max={50}
                  value={epConc}
                  onChange={(e) => setEpConc(Number(e.target.value))}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-slate-100"
                />
              </label>
              <label className="block space-y-1 text-xs">
                <span className="text-slate-400">Retries</span>
                <input
                  type="number"
                  min={1}
                  max={10}
                  value={epAttempts}
                  onChange={(e) => setEpAttempts(Number(e.target.value))}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-slate-100"
                />
              </label>
            </div>
            <button
              type="submit"
              className="w-full rounded-lg bg-emerald-500 px-3 py-2 text-xs font-semibold text-slate-950 transition hover:bg-emerald-400"
            >
              Create Endpoint
            </button>
            {newEndpointSecret && (
              <div className="rounded-lg border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-200">
                <p className="font-semibold">One-time signing secret (save now):</p>
                <code className="mt-1 block break-all font-mono text-[11px] text-amber-100">{newEndpointSecret}</code>
              </div>
            )}
          </form>

          <div className="rounded-xl border border-slate-800 bg-slate-900/70 p-4 lg:col-span-2">
            <h2 className="mb-3 text-sm font-semibold text-white">Endpoints & Distributed Circuit State</h2>
            <div className="space-y-3">
              {endpoints.map((ep) => (
                <div
                  key={ep.id}
                  className="flex flex-wrap items-center justify-between gap-3 rounded-lg border border-slate-800 bg-slate-950/70 p-3.5"
                >
                  <div className="min-w-0 flex-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <StatusBadge status={ep.status} />
                      <CircuitBadge state={ep.circuit.state} failures={ep.circuit.failures} />
                      <span className="font-mono text-[11px] text-slate-500">{shortId(ep.id)}</span>
                    </div>
                    <p className="mt-1.5 truncate font-mono text-xs text-slate-100">{ep.url}</p>
                    <p className="mt-1 text-[11px] text-slate-400">
                      Events: <code className="font-mono text-slate-300">{ep.event_types.join(', ')}</code> ·{' '}
                      {ep.max_rps} rps · conc {ep.max_concurrency} · max {ep.max_attempts} attempts
                    </p>
                  </div>
                  <button
                    type="button"
                    onClick={() => void handleToggleEndpoint(ep)}
                    className="inline-flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-200 transition hover:bg-slate-800"
                  >
                    {ep.status === 'ACTIVE' ? (
                      <>
                        <Pause className="h-3.5 w-3.5" /> Pause
                      </>
                    ) : (
                      <>
                        <Play className="h-3.5 w-3.5" /> Resume
                      </>
                    )}
                  </button>
                </div>
              ))}
              {endpoints.length === 0 && (
                <p className="py-10 text-center text-xs text-slate-500">No endpoints registered yet.</p>
              )}
            </div>
          </div>
        </section>
      )}

      {tab === 'dlq' && (
        <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-4">
          <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2">
              <select
                aria-label="Filter DLQ by endpoint"
                value={dlqFilterEndpoint}
                onChange={(e) => setDlqFilterEndpoint(e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200"
              >
                <option value="">All endpoints</option>
                {endpoints.map((ep) => (
                  <option key={ep.id} value={ep.id}>{shortId(ep.id)} · {ep.url}</option>
                ))}
              </select>
              <input
                aria-label="Filter DLQ by event type"
                placeholder="Filter event_type..."
                value={dlqFilterEvent}
                onChange={(e) => setDlqFilterEvent(e.target.value)}
                className="rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 font-mono text-xs text-slate-200"
              />
            </div>
            <button
              type="button"
              disabled={filteredDLQ.length === 0}
              onClick={() =>
                void handleReplay({
                  endpoint_id: dlqFilterEndpoint || undefined,
                  event_type: dlqFilterEvent.trim() || undefined,
                  limit: 100,
                })
              }
              className="inline-flex items-center gap-1.5 rounded-lg bg-rose-500 px-3.5 py-1.5 text-xs font-semibold text-white transition hover:bg-rose-400 disabled:cursor-not-allowed disabled:opacity-40"
            >
              <RotateCcw className="h-3.5 w-3.5" /> Replay DLQ ({filteredDLQ.length})
            </button>
          </div>
          <div className="overflow-x-auto">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-slate-800 text-[11px] uppercase tracking-wider text-slate-500">
                <tr>
                  <th className="py-2 pr-3">Event Type</th>
                  <th className="py-2 pr-3">Endpoint</th>
                  <th className="py-2 pr-3">Last Error</th>
                  <th className="py-2 pr-3">Attempts</th>
                  <th className="py-2 pr-3">Updated</th>
                  <th className="py-2 text-right">Action</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/60">
                {filteredDLQ.map((item) => (
                  <tr key={item.id} className="hover:bg-slate-800/30">
                    <td className="py-2.5 pr-3 font-mono text-slate-100">{item.event_type}</td>
                    <td className="max-w-[200px] truncate py-2.5 pr-3 font-mono text-slate-400">{item.endpoint_url}</td>
                    <td className="max-w-[240px] truncate py-2.5 pr-3 text-rose-300">{item.last_error || '—'}</td>
                    <td className="py-2.5 pr-3 font-mono text-slate-300">{item.attempt_count}</td>
                    <td className="py-2.5 pr-3 font-mono text-slate-500">{formatTime(item.updated_at)}</td>
                    <td className="py-2.5 text-right">
                      <button
                        type="button"
                        onClick={() => void handleReplay({ delivery_id: item.id, limit: 1 })}
                        className="inline-flex items-center gap-1 rounded border border-slate-700 bg-slate-900 px-2.5 py-1 text-[11px] text-slate-200 hover:bg-slate-800"
                      >
                        <Send className="h-3 w-3" /> Replay
                      </button>
                    </td>
                  </tr>
                ))}
                {filteredDLQ.length === 0 && (
                  <tr>
                    <td colSpan={6} className="py-10 text-center text-slate-500">
                      Dead-letter queue is empty.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {tab === 'chaos' && (
        <section className="rounded-xl border border-slate-800 bg-slate-900/70 p-5">
          {!chaosAvailable ? (
            <p className="text-xs text-slate-400">
              Mock sink chaos proxy is disabled in this environment (enabled only when <code className="font-mono">MOCK_SINK_CONTROL_URL</code> is set in development).
            </p>
          ) : (
            <div className="space-y-5">
              <div className="flex flex-wrap items-center justify-between gap-3">
                <div>
                  <h2 className="text-sm font-semibold text-white">Chaos Mock Sink Controls</h2>
                  <p className="text-xs text-slate-400">
                    Active mode: <code className="font-mono font-semibold text-emerald-300">{chaos?.mode ?? '—'}</code> · Total received:{' '}
                    <code className="font-mono text-slate-200">{chaos?.total_counter ?? 0}</code>
                  </p>
                </div>
                <button
                  type="button"
                  onClick={() => void handleResetChaos()}
                  className="rounded-lg border border-slate-700 bg-slate-950 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-800"
                >
                  Reset Receiver
                </button>
              </div>
              <div className="flex flex-wrap gap-2">
                {[
                  ['200', '200 Healthy'],
                  ['503', '503 Failing'],
                  ['429', '429 Rate Limited'],
                  ['410', '410 Permanent (DLQ)'],
                  ['slow', 'Slow Tarpit (3s)'],
                ].map(([mode, label]) => (
                  <button
                    key={mode}
                    type="button"
                    onClick={() => void handleSetChaosMode(mode)}
                    className={`rounded-lg border px-3.5 py-2 text-xs font-medium transition ${
                      chaos?.mode === mode
                        ? 'border-emerald-500/50 bg-emerald-500/20 text-emerald-200'
                        : 'border-slate-700 bg-slate-950 text-slate-300 hover:bg-slate-800'
                    }`}
                  >
                    {label}
                  </button>
                ))}
              </div>
              <div>
                <h3 className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-400">
                  Recent Received Webhooks (HMAC Verification)
                </h3>
                <ul className="max-h-96 space-y-2 overflow-y-auto">
                  {(chaos?.events ?? []).map((ev, i) => (
                    <li key={`${ev.delivery_id}-${i}`} className="rounded-lg border border-slate-800 bg-slate-950/70 p-3 text-xs">
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex items-center gap-2">
                          <span className="font-mono font-semibold text-slate-100">{ev.event_type}</span>
                          <span className="font-mono text-slate-400">HTTP {ev.response_status}</span>
                          {ev.signature_verified === true && (
                            <span className="rounded bg-emerald-500/15 px-1.5 py-0.5 text-[10px] font-semibold text-emerald-300">
                              HMAC VERIFIED
                            </span>
                          )}
                          {ev.signature_verified === false && (
                            <span className="rounded bg-rose-500/15 px-1.5 py-0.5 text-[10px] font-semibold text-rose-300">
                              HMAC INVALID
                            </span>
                          )}
                        </div>
                        <span className="font-mono text-[10px] text-slate-500">{formatTime(ev.received_at)}</span>
                      </div>
                      {ev.trace_id && (
                        <a
                          href={`${JAEGER_BASE}${ev.trace_id}`}
                          target="_blank"
                          rel="noreferrer"
                          className="mt-1 inline-flex items-center gap-1 font-mono text-[10px] text-sky-400 hover:underline"
                        >
                          Jaeger trace {shortId(ev.trace_id)} <ExternalLink className="h-2.5 w-2.5" />
                        </a>
                      )}
                    </li>
                  ))}
                  {(chaos?.events?.length ?? 0) === 0 && (
                    <li className="py-6 text-center text-xs text-slate-500">No webhooks received yet.</li>
                  )}
                </ul>
              </div>
            </div>
          )}
        </section>
      )}

      {/* Delivery Attempt Drawer */}
      {selectedDelivery && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Delivery attempt details"
          className="fixed inset-0 z-50 flex justify-end bg-black/60 backdrop-blur-xs"
          onClick={() => setSelectedDelivery(null)}
        >
          <div
            className="h-full w-full max-w-lg overflow-y-auto border-l border-slate-800 bg-slate-950 p-6 shadow-2xl"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="mb-4 flex items-center justify-between">
              <h2 className="text-base font-semibold text-white">Delivery Inspection</h2>
              <button
                type="button"
                aria-label="Close delivery inspection"
                onClick={() => setSelectedDelivery(null)}
                className="rounded-lg p-1 text-slate-400 hover:bg-slate-800 hover:text-white"
              >
                <X className="h-4 w-4" />
              </button>
            </div>
            <dl className="mb-5 space-y-2 rounded-lg border border-slate-800 bg-slate-900/60 p-3 text-xs">
              <div className="flex justify-between"><dt className="text-slate-400">Status</dt><dd><StatusBadge status={selectedDelivery.delivery.status} /></dd></div>
              <div className="flex justify-between"><dt className="text-slate-400">Event Type</dt><dd className="font-mono text-slate-100">{selectedDelivery.delivery.event_type}</dd></div>
              <div className="flex justify-between"><dt className="text-slate-400">Delivery ID</dt><dd className="font-mono text-slate-300">{selectedDelivery.delivery.id}</dd></div>
              <div className="flex justify-between"><dt className="text-slate-400">Endpoint</dt><dd className="max-w-[260px] truncate font-mono text-slate-300">{selectedDelivery.delivery.endpoint_url}</dd></div>
            </dl>
            <h3 className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-400">Immutable Attempt Log</h3>
            <ul className="space-y-2">
              {selectedDelivery.attempts.map((a) => (
                <li key={a.id} className="rounded-lg border border-slate-800 bg-slate-900/50 p-3 text-xs">
                  <div className="flex items-center justify-between">
                    <span className="font-mono text-slate-200">#{a.attempt_number} · {a.worker_id}</span>
                    <StatusBadge status={a.outcome} />
                  </div>
                  <p className="mt-1 font-mono text-[11px] text-slate-400">
                    HTTP {a.http_status ?? '—'} · {a.latency_ms}ms · {formatTime(a.created_at)}
                  </p>
                  {a.response_snippet && (
                    <pre className="mt-2 max-h-24 overflow-auto rounded bg-slate-950 p-2 font-mono text-[10px] text-slate-300">
                      {a.response_snippet}
                    </pre>
                  )}
                  {a.trace_id && (
                    <a
                      href={`${JAEGER_BASE}${a.trace_id}`}
                      target="_blank"
                      rel="noreferrer"
                      className="mt-1.5 inline-flex items-center gap-1 font-mono text-[10px] text-sky-400 hover:underline"
                    >
                      Open trace {shortId(a.trace_id)} in Jaeger <ExternalLink className="h-2.5 w-2.5" />
                    </a>
                  )}
                </li>
              ))}
              {selectedDelivery.attempts.length === 0 && (
                <li className="py-4 text-center text-xs text-slate-500">No attempts recorded yet.</li>
              )}
            </ul>
          </div>
        </div>
      )}
    </div>
  );
}

function KpiCard({
  label,
  value,
  tone,
}: {
  label: string;
  value: number;
  tone: 'emerald' | 'sky' | 'amber' | 'rose' | 'slate';
}) {
  const colors = {
    emerald: 'text-emerald-300 border-emerald-500/20',
    sky: 'text-sky-300 border-sky-500/20',
    amber: 'text-amber-300 border-amber-500/20',
    rose: 'text-rose-300 border-rose-500/20',
    slate: 'text-slate-200 border-slate-800',
  };
  return (
    <div className={`rounded-xl border bg-slate-900/70 p-3.5 ${colors[tone]}`}>
      <p className="text-[11px] font-medium uppercase tracking-wider text-slate-400">{label}</p>
      <p className="mt-1 font-mono text-2xl font-semibold tabular-nums">{value}</p>
    </div>
  );
}
