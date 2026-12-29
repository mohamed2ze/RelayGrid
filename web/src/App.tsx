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
  MeResponse,
  MockSinkStatus,
  StatsResponse,
  Tenant,
} from './types';

type Tab = 'live' | 'endpoints' | 'dlq' | 'chaos';
const TOKEN_STORAGE_KEY = 'relaygrid_operator_token';
const DEFAULT_JAEGER_BASE = 'http://127.0.0.1:16686';

function traceURL(base: string, traceId: string): string {
  return `${base.replace(/\/+$/, '')}/trace/${traceId}`;
}

const SECTION_META: Record<Tab, { detail: string }> = {
  live: { detail: 'Real-time delivery stream and recent attempts' },
  endpoints: { detail: 'Webhook destinations, rate limits, and breaker state' },
  dlq: { detail: 'Terminal failures available for inspection and replay' },
  chaos: { detail: 'Failure simulation for local and staging receivers' },
};

export function App() {
  const [token, setToken] = useState<string>(() => sessionStorage.getItem(TOKEN_STORAGE_KEY) ?? '');
  const [tokenDraft, setTokenDraft] = useState<string>(token);
  const [authed, setAuthed] = useState<boolean>(false);
  const [authError, setAuthError] = useState<string>('');
  const [me, setMe] = useState<MeResponse | null>(null);
  const [jaegerBase, setJaegerBase] = useState<string>(DEFAULT_JAEGER_BASE);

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
  const [dlqTenantFilter, setDlqTenantFilter] = useState<string>('');

  const liveRefreshTimer = useRef<number | null>(null);

  const flashNotice = useCallback((msg: string) => {
    setNotice(msg);
    setErrorMsg('');
    window.setTimeout(() => setNotice((prev) => (prev === msg ? '' : prev)), 4000);
  }, []);

  const loadAll = useCallback(
    async (activeToken: string) => {
      try {
        const [meResp, configResp, st, eps, dlvs, dlqs] = await Promise.all([
          api.getMe(activeToken),
          api.getConfig(activeToken).catch(() => ({ jaeger_base_url: '' })),
          api.getStats(activeToken),
          api.listEndpoints(activeToken),
          api.listDeliveries(activeToken, new URLSearchParams({ limit: '50' })),
          api.listDLQ(activeToken, new URLSearchParams({ limit: '100' })),
        ]);
        setMe(meResp);
        if (configResp.jaeger_base_url) {
          setJaegerBase(configResp.jaeger_base_url);
        }
        setStats(st);
        setEndpoints(eps.items);
        setDeliveries(dlvs.items);
        setDlqItems(dlqs.items);
        setAuthed(true);
        setAuthError('');

        if (meResp.is_admin) {
          try {
            const ts = await api.listTenants(activeToken);
            setTenants(ts.items);
            setEpTenantId((prev) => prev || ts.items[0]?.id || '');
          } catch {
            setTenants([]);
          }
        } else {
          setTenants([]);
          setEpTenantId('');
        }

        if (meResp.chaos_enabled) {
          try {
            const cs = await api.getChaosStatus(activeToken);
            setChaos(cs);
            setChaosAvailable(true);
          } catch (err) {
            if (err instanceof ApiError && err.problem.status === 404) {
              setChaosAvailable(false);
            }
          }
        } else {
          setChaos(null);
          setChaosAvailable(false);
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
    setMe(null);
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
        tenant_id: me?.is_admin ? epTenantId || undefined : undefined,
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

  const handleReplay = async (payload: {
    tenant_id?: string;
    delivery_id?: string;
    endpoint_id?: string;
    event_type?: string;
    limit?: number;
  }) => {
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

  const dlqTenants = useMemo(() => {
    const byId = new Map<string, string>();
    for (const t of tenants) byId.set(t.id, t.name);
    for (const item of dlqItems) {
      if (!byId.has(item.tenant_id)) byId.set(item.tenant_id, shortId(item.tenant_id));
    }
    return Array.from(byId, ([id, name]) => ({ id, name }));
  }, [tenants, dlqItems]);

  useEffect(() => {
    if (!me?.is_admin || dlqTenants.length === 0) return;
    if (!dlqTenantFilter || !dlqTenants.some((t) => t.id === dlqTenantFilter)) {
      setDlqTenantFilter(dlqTenants[0].id);
    }
  }, [me, dlqTenants, dlqTenantFilter]);

  useEffect(() => {
    if (tab === 'chaos' && !me?.chaos_enabled) {
      setTab('live');
    }
  }, [tab, me]);

  const filteredDLQ = useMemo(() => {
    return dlqItems.filter((item) => {
      if (me?.is_admin && dlqTenantFilter && item.tenant_id !== dlqTenantFilter) return false;
      if (dlqFilterEndpoint && item.endpoint_id !== dlqFilterEndpoint) return false;
      if (dlqFilterEvent && item.event_type !== dlqFilterEvent.trim()) return false;
      return true;
    });
  }, [dlqItems, dlqTenantFilter, dlqFilterEndpoint, dlqFilterEvent, me]);

  const openCircuits = useMemo(
    () => endpoints.filter((e) => e.circuit.state !== 'CLOSED').length,
    [endpoints],
  );

  if (!token || !authed) {
    return (
      <main className="login-page">
        <div className="login-card">
          <div className="login-brand">
            <span className="brand-mark" aria-hidden="true">
              <Activity size={16} strokeWidth={2} />
            </span>
            <div>
              <h1 className="login-title">RelayGrid Console</h1>
              <p className="login-sub">Operator access</p>
            </div>
          </div>

          <form onSubmit={handleSignIn} className="form-stack">
            <label className="field">
              <span className="field-label">Operator token or API key</span>
              <div className="input-with-icon">
                <KeyRound size={14} />
                <input
                  type="password"
                  value={tokenDraft}
                  onChange={(e) => setTokenDraft(e.target.value)}
                  placeholder="RELAY_ADMIN_TOKEN or rg_live_..."
                  autoComplete="off"
                  className="input"
                />
              </div>
            </label>
            {authError && (
              <p role="alert" className="form-error">
                {authError}
              </p>
            )}
            <button type="submit" className="btn btn-primary btn-block">
              Connect to Console
            </button>
          </form>
          <p className="login-foot">
            Stored in <code>sessionStorage</code> for this browser tab only. Sent as{' '}
            <code>Authorization: Bearer</code> headers, including SSE streams.
          </p>
        </div>
      </main>
    );
  }

  const navItems: Array<{ id: Tab; label: string; icon: typeof Activity; group: string }> = [
    { id: 'live', label: 'Live Tail', icon: Activity, group: 'Monitor' },
    { id: 'dlq', label: `DLQ (${stats.dlq})`, icon: RotateCcw, group: 'Monitor' },
    { id: 'endpoints', label: 'Endpoints & Circuits', icon: ShieldCheck, group: 'Configure' },
    ...(me?.chaos_enabled
      ? [{ id: 'chaos' as const, label: 'Chaos Mock Sink', icon: Flame, group: 'Configure' }]
      : []),
  ];

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true">
            <Activity size={16} strokeWidth={2} />
          </span>
          <div>
            <div className="brand-name">RelayGrid</div>
            <div className="brand-sub">Control plane</div>
          </div>
        </div>

        <nav className="side-nav" aria-label="Console views">
          {(['Monitor', 'Configure'] as const).map((group) => (
            <div key={group} style={{ display: 'contents' }}>
              <div className="nav-group-label">{group}</div>
              {navItems
                .filter((item) => item.group === group)
                .map(({ id, label, icon: Icon }) => (
                  <button
                    key={id}
                    type="button"
                    onClick={() => setTab(id)}
                    aria-current={tab === id ? 'page' : undefined}
                    className={`nav-item${tab === id ? ' is-active' : ''}`}
                  >
                    <Icon size={15} strokeWidth={1.8} />
                    {label}
                  </button>
                ))}
            </div>
          ))}
        </nav>

        <div className="sidebar-foot">
          <span>{me?.is_admin ? 'Operator session' : 'Tenant API key'}</span>
          <span className="mono">
            {!me?.is_admin && me?.tenant_id ? `tenant ${shortId(me.tenant_id)} · ` : ''}
            {me?.is_admin && tenants.length > 0
              ? `${tenants.length} tenant${tenants.length === 1 ? '' : 's'} · `
              : ''}
            {endpoints.length} endpoint{endpoints.length === 1 ? '' : 's'}
          </span>
        </div>
      </aside>

      <div className="workspace">
        <header className="topbar">
          <div className="topbar-title">
            <h1>RelayGrid Operator Console</h1>
            <p className="topbar-sub">
              {SECTION_META[tab].detail} · {endpoints.length} endpoint{endpoints.length === 1 ? '' : 's'}
            </p>
          </div>
          <div className="topbar-actions">
            <span className={`conn conn-${sseState}`}>
              <span className="conn-dot" aria-hidden="true" />
              SSE {sseState}
            </span>
            {stats.redis_degraded && (
              <span className="badge badge-warn">
                <AlertTriangle size={11} /> Redis degraded
              </span>
            )}
            <button
              type="button"
              onClick={() => void loadAll(token)}
              className="btn btn-secondary btn-sm"
            >
              <RefreshCw size={13} /> Refresh
            </button>
            <button type="button" onClick={handleSignOut} className="btn btn-ghost btn-sm">
              Disconnect
            </button>
          </div>
        </header>

        <main className="content">
          {notice && (
            <div role="status" className="banner banner-success">
              <span className="banner-main">
                <CheckCircle2 size={14} /> {notice}
              </span>
              <button
                type="button"
                onClick={() => setNotice('')}
                aria-label="Dismiss notice"
                className="banner-close"
              >
                <X size={13} />
              </button>
            </div>
          )}
          {errorMsg && (
            <div role="alert" className="banner banner-error">
              <span className="banner-main">
                <AlertTriangle size={14} /> {errorMsg}
              </span>
              <button
                type="button"
                onClick={() => setErrorMsg('')}
                aria-label="Dismiss error"
                className="banner-close"
              >
                <X size={13} />
              </button>
            </div>
          )}

          <section aria-label="Key metrics" className="metric-bar">
            <Metric label="Delivered" value={stats.delivered} />
            <Metric label="Pending" value={stats.pending} />
            <Metric label="Retrying" value={stats.retry_scheduled} />
            <Metric label="DLQ" value={stats.dlq} tone={stats.dlq > 0 ? 'danger' : undefined} />
            <Metric label="Outbox Lag" value={stats.outbox_unpublished} tone={stats.outbox_unpublished > 0 ? 'warn' : undefined} />
            <Metric label="Open Circuits" value={openCircuits} tone={openCircuits > 0 ? 'warn' : undefined} />
          </section>

          {tab === 'live' && (
            <section className="live-grid">
              <div className="panel">
                <div className="panel-head">
                  <h2 className="panel-title">Real-Time SSE Stream</h2>
                  <span className="panel-meta">{liveEvents.length} events</span>
                </div>
                {liveEvents.length === 0 ? (
                  <p className="empty-state" style={{ margin: 0 }}>
                    Waiting for <code>delivery_update</code> frames over SSE…
                  </p>
                ) : (
                  <ul className="stream-list">
                    {liveEvents.map((ev, idx) => (
                      <li key={`${ev.delivery_id}-${ev.ts}-${idx}`} className="stream-item">
                        <div className="stream-row">
                          <StatusBadge status={ev.status} />
                          <span className="mono stream-time">{formatTime(ev.ts)}</span>
                        </div>
                        <div className="stream-row stream-detail">
                          <span className="mono stream-event">{ev.event_type}</span>
                          <span className="mono stream-meta">
                            {ev.http_status ? `HTTP ${ev.http_status}` : ev.outcome ?? '—'} · {ev.latency_ms}ms
                          </span>
                        </div>
                        {ev.trace_id && (
                          <a
                            href={traceURL(jaegerBase, ev.trace_id)}
                            target="_blank"
                            rel="noreferrer"
                            className="trace-link"
                          >
                            trace {shortId(ev.trace_id)} <ExternalLink size={10} />
                          </a>
                        )}
                      </li>
                    ))}
                  </ul>
                )}
              </div>

              <div className="panel">
                <div className="panel-head">
                  <h2 className="panel-title">Recent Deliveries</h2>
                  <span className="panel-meta">{deliveries.length} shown</span>
                </div>
                <div className="table-wrap">
                  <table className="data-table">
                    <thead>
                      <tr>
                        <th>Status</th>
                        <th>Event Type</th>
                        <th>Endpoint</th>
                        <th>Tries</th>
                        <th>Updated</th>
                        <th />
                      </tr>
                    </thead>
                    <tbody>
                      {deliveries.map((d) => (
                        <tr
                          key={d.id}
                          onClick={() => void handleInspectDelivery(d.id)}
                          className="is-clickable"
                        >
                          <td>
                            <StatusBadge status={d.status} />
                          </td>
                          <td className="mono cell-mono">{d.event_type}</td>
                          <td className="cell-url">{d.endpoint_url}</td>
                          <td className="mono cell-mono">{d.attempt_count}</td>
                          <td className="cell-time">{formatTime(d.updated_at)}</td>
                          <td className="cell-actions">
                            <button
                              type="button"
                              onClick={(e) => {
                                e.stopPropagation();
                                void handleInspectDelivery(d.id);
                              }}
                              className="btn btn-secondary btn-sm"
                              aria-label={`Inspect delivery ${shortId(d.id)}`}
                            >
                              Inspect
                            </button>
                          </td>
                        </tr>
                      ))}
                      {deliveries.length === 0 && (
                        <tr className="empty-row">
                          <td colSpan={6}>No deliveries recorded yet.</td>
                        </tr>
                      )}
                    </tbody>
                  </table>
                </div>
              </div>
            </section>
          )}

          {tab === 'endpoints' && (
            <section className="endpoints-grid">
              <form onSubmit={handleCreateEndpoint} className="panel">
                <div className="panel-head">
                  <h2 className="panel-title">
                    <Plus size={14} /> Register Endpoint
                  </h2>
                </div>
                <div className="panel-body form-stack">
                  {tenants.length > 0 && (
                    <label className="field">
                      <span className="field-label">Tenant</span>
                      <select
                        value={epTenantId}
                        onChange={(e) => setEpTenantId(e.target.value)}
                        className="select"
                      >
                        {tenants.map((t) => (
                          <option key={t.id} value={t.id}>
                            {t.name}
                          </option>
                        ))}
                      </select>
                    </label>
                  )}
                  <label className="field">
                    <span className="field-label">Webhook URL</span>
                    <input
                      required
                      type="url"
                      value={epUrl}
                      onChange={(e) => setEpUrl(e.target.value)}
                      className="input input-mono"
                    />
                  </label>
                  <label className="field">
                    <span className="field-label">Event Patterns (comma-separated)</span>
                    <input
                      required
                      value={epEvents}
                      onChange={(e) => setEpEvents(e.target.value)}
                      className="input input-mono"
                    />
                  </label>
                  <div className="form-grid-3">
                    <label className="field">
                      <span className="field-label">Max RPS</span>
                      <input
                        type="number"
                        min={1}
                        max={1000}
                        value={epRps}
                        onChange={(e) => setEpRps(Number(e.target.value))}
                        className="input input-mono"
                      />
                    </label>
                    <label className="field">
                      <span className="field-label">Conc</span>
                      <input
                        type="number"
                        min={1}
                        max={50}
                        value={epConc}
                        onChange={(e) => setEpConc(Number(e.target.value))}
                        className="input input-mono"
                      />
                    </label>
                    <label className="field">
                      <span className="field-label">Retries</span>
                      <input
                        type="number"
                        min={1}
                        max={10}
                        value={epAttempts}
                        onChange={(e) => setEpAttempts(Number(e.target.value))}
                        className="input input-mono"
                      />
                    </label>
                  </div>
                  <button type="submit" className="btn btn-primary btn-block">
                    Create Endpoint
                  </button>
                  {newEndpointSecret && (
                    <div className="secret-box">
                      <strong>One-time signing secret (save now)</strong>
                      <code>{newEndpointSecret}</code>
                    </div>
                  )}
                </div>
              </form>

              <div className="panel">
                <div className="panel-head">
                  <h2 className="panel-title">Endpoints &amp; Distributed Circuit State</h2>
                  <span className="panel-meta">
                    {endpoints.length} registered
                  </span>
                </div>
                <div className="endpoint-list">
                  {endpoints.map((ep) => (
                    <div key={ep.id} className="endpoint-item">
                      <div className="endpoint-main">
                        <div className="endpoint-badges">
                          <StatusBadge status={ep.status} />
                          <CircuitBadge state={ep.circuit.state} failures={ep.circuit.failures} />
                          <span className="mono id-chip">{shortId(ep.id)}</span>
                        </div>
                        <p className="endpoint-url">{ep.url}</p>
                        <p className="endpoint-meta" style={{ margin: 0 }}>
                          <span>
                            Events <code>{ep.event_types.join(', ')}</code>
                          </span>
                          <span>{ep.max_rps} rps</span>
                          <span>conc {ep.max_concurrency}</span>
                          <span>max {ep.max_attempts} attempts</span>
                        </p>
                      </div>
                      <button
                        type="button"
                        onClick={() => void handleToggleEndpoint(ep)}
                        className="btn btn-secondary btn-sm"
                      >
                        {ep.status === 'ACTIVE' ? (
                          <>
                            <Pause size={12} /> Pause
                          </>
                        ) : (
                          <>
                            <Play size={12} /> Resume
                          </>
                        )}
                      </button>
                    </div>
                  ))}
                  {endpoints.length === 0 && (
                    <p className="empty-state" style={{ margin: 0 }}>
                      No endpoints registered yet.
                    </p>
                  )}
                </div>
              </div>
            </section>
          )}

          {tab === 'dlq' && (
            <section className="panel">
              <div className="panel-head">
                <h2 className="panel-title">Dead-Letter Queue</h2>
                <span className="panel-meta">
                  {filteredDLQ.length} of {dlqItems.length} deliveries
                </span>
              </div>
              <div className="toolbar">
                <div className="toolbar-group">
                  {me?.is_admin && dlqTenants.length > 0 && (
                    <select
                      aria-label="Filter DLQ by tenant"
                      value={dlqTenantFilter}
                      onChange={(e) => setDlqTenantFilter(e.target.value)}
                      className="select"
                    >
                      {dlqTenants.map((t) => (
                        <option key={t.id} value={t.id}>
                          {t.name}
                        </option>
                      ))}
                    </select>
                  )}
                  <select
                    aria-label="Filter DLQ by endpoint"
                    value={dlqFilterEndpoint}
                    onChange={(e) => setDlqFilterEndpoint(e.target.value)}
                    className="select"
                  >
                    <option value="">All endpoints</option>
                    {endpoints.map((ep) => (
                      <option key={ep.id} value={ep.id}>
                        {shortId(ep.id)} · {ep.url}
                      </option>
                    ))}
                  </select>
                  <input
                    aria-label="Filter DLQ by event type"
                    placeholder="Filter event_type..."
                    value={dlqFilterEvent}
                    onChange={(e) => setDlqFilterEvent(e.target.value)}
                    className="input input-mono"
                  />
                </div>
                <button
                  type="button"
                  disabled={filteredDLQ.length === 0 || (!!me?.is_admin && !dlqTenantFilter)}
                  onClick={() =>
                    void handleReplay({
                      tenant_id: me?.is_admin ? dlqTenantFilter : me?.tenant_id || undefined,
                      endpoint_id: dlqFilterEndpoint || undefined,
                      event_type: dlqFilterEvent.trim() || undefined,
                      limit: 100,
                    })
                  }
                  className="btn btn-danger btn-sm"
                >
                  <RotateCcw size={13} /> Replay DLQ ({filteredDLQ.length})
                </button>
              </div>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Event Type</th>
                      <th>Endpoint</th>
                      <th>Last Error</th>
                      <th>Attempts</th>
                      <th>Updated</th>
                      <th className="cell-actions">Action</th>
                    </tr>
                  </thead>
                  <tbody>
                    {filteredDLQ.map((item) => (
                      <tr key={item.id}>
                        <td className="mono cell-mono">{item.event_type}</td>
                        <td className="cell-url">{item.endpoint_url}</td>
                        <td className="cell-error">{item.last_error || '—'}</td>
                        <td className="mono cell-mono">{item.attempt_count}</td>
                        <td className="cell-time">{formatTime(item.updated_at)}</td>
                        <td className="cell-actions">
                          <button
                            type="button"
                            onClick={() => void handleReplay({ delivery_id: item.id, limit: 1 })}
                            className="btn btn-secondary btn-sm"
                          >
                            <Send size={12} /> Replay
                          </button>
                        </td>
                      </tr>
                    ))}
                    {filteredDLQ.length === 0 && (
                      <tr className="empty-row">
                        <td colSpan={6}>Dead-letter queue is empty.</td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>
            </section>
          )}

          {tab === 'chaos' && (
            <section className="panel">
              <div className="panel-head">
                <h2 className="panel-title">Chaos Mock Sink Controls</h2>
                {chaosAvailable && (
                  <span className="panel-meta">
                    Active mode <code>{chaos?.mode ?? '—'}</code>
                  </span>
                )}
              </div>
              {!chaosAvailable ? (
                <div className="panel-body">
                  <p style={{ margin: 0, fontSize: 12, color: 'var(--text-2)' }}>
                    Mock sink chaos proxy is disabled in this environment (enabled only when{' '}
                    <code className="mono">MOCK_SINK_CONTROL_URL</code> is set in development).
                  </p>
                </div>
              ) : (
                <div className="chaos-body">
                  <div className="chaos-summary">
                    <p className="chaos-readout" style={{ margin: 0 }}>
                      Active mode: <code>{chaos?.mode ?? '—'}</code> · Total received:{' '}
                      <code>{chaos?.total_counter ?? 0}</code>
                    </p>
                    <button
                      type="button"
                      onClick={() => void handleResetChaos()}
                      className="btn btn-secondary btn-sm"
                    >
                      Reset Receiver
                    </button>
                  </div>
                  <div className="mode-row">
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
                        className={`mode-btn${chaos?.mode === mode ? ' is-active' : ''}`}
                      >
                        {label}
                      </button>
                    ))}
                  </div>
                  <div>
                    <h3 className="section-label">Recent Received Webhooks (HMAC Verification)</h3>
                    <ul className="webhook-list">
                      {(chaos?.events ?? []).map((ev, i) => (
                        <li key={`${ev.delivery_id}-${i}`} className="webhook-item">
                          <div className="webhook-row">
                            <div className="webhook-left">
                              <span className="mono webhook-event">{ev.event_type}</span>
                              <span className="mono webhook-status">HTTP {ev.response_status}</span>
                              {ev.signature_verified === true && (
                                <span className="badge badge-success badge-dot">HMAC verified</span>
                              )}
                              {ev.signature_verified === false && (
                                <span className="badge badge-danger badge-dot">HMAC invalid</span>
                              )}
                            </div>
                            <span className="mono stream-time">{formatTime(ev.received_at)}</span>
                          </div>
                          {ev.trace_id && (
                            <a
                              href={traceURL(jaegerBase, ev.trace_id)}
                              target="_blank"
                              rel="noreferrer"
                              className="trace-link"
                            >
                              Jaeger trace {shortId(ev.trace_id)} <ExternalLink size={10} />
                            </a>
                          )}
                        </li>
                      ))}
                      {(chaos?.events?.length ?? 0) === 0 && (
                        <li className="empty-state">No webhooks received yet.</li>
                      )}
                    </ul>
                  </div>
                </div>
              )}
            </section>
          )}
        </main>
      </div>

      {selectedDelivery && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Delivery attempt details"
          className="drawer-backdrop"
          onClick={() => setSelectedDelivery(null)}
        >
          <aside className="drawer" onClick={(e) => e.stopPropagation()}>
            <div className="drawer-head">
              <div>
                <p className="eyebrow">Delivery</p>
                <h2 className="drawer-title">Delivery Inspection</h2>
              </div>
              <button
                type="button"
                aria-label="Close delivery inspection"
                onClick={() => setSelectedDelivery(null)}
                className="icon-btn"
              >
                <X size={15} />
              </button>
            </div>
            <div className="drawer-body">
              <dl className="kv">
                <div>
                  <dt>Status</dt>
                  <dd>
                    <StatusBadge status={selectedDelivery.delivery.status} />
                  </dd>
                </div>
                <div>
                  <dt>Event Type</dt>
                  <dd>{selectedDelivery.delivery.event_type}</dd>
                </div>
                <div>
                  <dt>Delivery ID</dt>
                  <dd>{selectedDelivery.delivery.id}</dd>
                </div>
                <div>
                  <dt>Endpoint</dt>
                  <dd className="cell-url" style={{ maxWidth: 300 }}>
                    {selectedDelivery.delivery.endpoint_url}
                  </dd>
                </div>
              </dl>
              <div>
                <h3 className="section-label">Immutable Attempt Log</h3>
                <ul className="attempt-list">
                  {selectedDelivery.attempts.map((a) => (
                    <li key={a.id} className="attempt-item">
                      <div className="attempt-head">
                        <span className="attempt-id">
                          #{a.attempt_number} · {a.worker_id}
                        </span>
                        <StatusBadge status={a.outcome} />
                      </div>
                      <p className="attempt-meta">
                        HTTP {a.http_status ?? '—'} · {a.latency_ms}ms · {formatTime(a.created_at)}
                      </p>
                      {a.response_snippet && (
                        <pre className="response-snippet">{a.response_snippet}</pre>
                      )}
                      {a.trace_id && (
                        <a
                          href={traceURL(jaegerBase, a.trace_id)}
                          target="_blank"
                          rel="noreferrer"
                          className="trace-link"
                        >
                          Open trace {shortId(a.trace_id)} in Jaeger <ExternalLink size={10} />
                        </a>
                      )}
                    </li>
                  ))}
                  {selectedDelivery.attempts.length === 0 && (
                    <li className="empty-state" style={{ padding: '14px 0' }}>
                      No attempts recorded yet.
                    </li>
                  )}
                </ul>
              </div>
            </div>
          </aside>
        </div>
      )}
    </div>
  );
}

function Metric({
  label,
  value,
  tone,
}: {
  label: string;
  value: number;
  tone?: 'warn' | 'danger';
}) {
  return (
    <div className="metric">
      <p className="metric-label">{label}</p>
      <p className={`metric-value${tone ? ` is-${tone}` : ''}`}>{value}</p>
    </div>
  );
}
