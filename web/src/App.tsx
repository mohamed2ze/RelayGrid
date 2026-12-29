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
import {
  CircuitBadge,
  StatusBadge,
  compactUrl,
  formatNumber,
  formatTime,
  shortId,
} from './components/Badges';
import { ThroughputSparkline, type SparkBucket } from './components/ThroughputSparkline';
import type {
  Delivery,
  DeliveryAttempt,
  DeliveryStatus,
  DeliveryUpdate,
  Endpoint,
  MeResponse,
  MockSinkStatus,
  StatsResponse,
  Tenant,
} from './types';

type Tab = 'live' | 'endpoints' | 'dlq' | 'chaos';
type StatusFilter = 'ALL' | DeliveryStatus;

interface LiveTailRow {
  id: string;
  event_type: string;
  endpoint_id: string;
  endpoint_url: string;
  status: DeliveryStatus;
  attempt: number;
  http_status?: number;
  latency_ms?: number;
  outcome?: string;
  trace_id?: string;
  last_error?: string;
  updated_at: string;
  source: 'sse' | 'poll';
  fresh_at?: number;
}

const TOKEN_STORAGE_KEY = 'relaygrid_operator_token';
const DEFAULT_JAEGER_BASE = 'http://127.0.0.1:16686';
const MAX_TAIL_ROWS = 120;
const SPARK_WINDOW_SEC = 30;

function traceURL(base: string, traceId: string): string {
  return `${base.replace(/\/+$/, '')}/trace/${traceId}`;
}

function httpToneClass(code?: number): string {
  if (!code) return 'cell-dim';
  if (code >= 200 && code < 300) return 'cell-http-ok';
  if (code === 429 || (code >= 500 && code < 600)) return 'cell-http-warn';
  if (code >= 400) return 'cell-http-err';
  return 'cell-mono';
}

function waterfallBarClass(outcome: string, httpStatus?: number): string {
  if (outcome === 'SUCCEEDED' || outcome === 'DELIVERED' || (httpStatus && httpStatus >= 200 && httpStatus < 300)) {
    return 'waterfall-bar waterfall-bar-ok';
  }
  if (outcome === 'FAILED_PERMANENT' || outcome === 'DLQ' || outcome === 'CIRCUIT_OPEN') {
    return 'waterfall-bar waterfall-bar-err';
  }
  return 'waterfall-bar waterfall-bar-warn';
}

const SECTION_META: Record<Tab, { detail: string }> = {
  live: { detail: 'Unified delivery tail & telemetry' },
  endpoints: { detail: 'Webhook destinations, rate limits, and breaker state' },
  dlq: { detail: 'Terminal failures for inspection and replay' },
  chaos: { detail: 'Failure injection for local and staging receivers' },
};

const STATUS_FILTER_OPTIONS: Array<{ value: StatusFilter; label: string }> = [
  { value: 'ALL', label: 'All' },
  { value: 'DELIVERED', label: 'Delivered' },
  { value: 'RETRY_SCHEDULED', label: 'Retrying' },
  { value: 'PENDING', label: 'Pending' },
  { value: 'DLQ', label: 'DLQ' },
];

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
  const [sparkBuckets, setSparkBuckets] = useState<SparkBucket[]>([]);
  const [nowSec, setNowSec] = useState<number>(() => Math.floor(Date.now() / 1000));
  const [streamPaused, setStreamPaused] = useState<boolean>(false);
  const [bufferedCount, setBufferedCount] = useState<number>(0);
  const [tailStatusFilter, setTailStatusFilter] = useState<StatusFilter>('ALL');
  const [tailTextFilter, setTailTextFilter] = useState<string>('');
  const [freshMarks, setFreshMarks] = useState<Record<string, number>>({});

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
  const streamPausedRef = useRef<boolean>(false);
  const bufferedEventsRef = useRef<DeliveryUpdate[]>([]);

  useEffect(() => {
    streamPausedRef.current = streamPaused;
  }, [streamPaused]);

  const recordSparkBucket = useCallback((update: DeliveryUpdate) => {
    const parsed = Date.parse(update.ts);
    const sec = Number.isNaN(parsed) ? Math.floor(Date.now() / 1000) : Math.floor(parsed / 1000);
    const cutoff = Math.floor(Date.now() / 1000) - (SPARK_WINDOW_SEC + 10);
    const isDelivered = update.status === 'DELIVERED';
    const isRetriedOrDlq = update.status === 'RETRY_SCHEDULED' || update.status === 'DLQ';
    if (!isDelivered && !isRetriedOrDlq) return;

    setSparkBuckets((prev) => {
      const next = prev.filter((b) => b.sec >= cutoff);
      const idx = next.findIndex((b) => b.sec === sec);
      if (idx >= 0) {
        const cur = next[idx];
        next[idx] = {
          sec,
          delivered: cur.delivered + (isDelivered ? 1 : 0),
          retried: cur.retried + (isRetriedOrDlq ? 1 : 0),
        };
        return next;
      }
      return [
        ...next,
        {
          sec,
          delivered: isDelivered ? 1 : 0,
          retried: isRetriedOrDlq ? 1 : 0,
        },
      ];
    });
    setNowSec((cur) => Math.max(cur, sec));
  }, []);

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

  // Tick rolling sparkline window every second while authenticated and unpaused.
  useEffect(() => {
    if (!authed || streamPaused) return;
    const id = window.setInterval(() => {
      setNowSec(Math.floor(Date.now() / 1000));
    }, 1000);
    return () => window.clearInterval(id);
  }, [authed, streamPaused]);

  // Close drawer with Escape.
  useEffect(() => {
    if (!selectedDelivery) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') setSelectedDelivery(null);
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [selectedDelivery]);

  useEffect(() => {
    if (!token || !authed) return;
    const stop = connectDeliveryStream(
      token,
      (update) => {
        recordSparkBucket(update);
        if (streamPausedRef.current) {
          bufferedEventsRef.current = [update, ...bufferedEventsRef.current].slice(0, MAX_TAIL_ROWS);
          setBufferedCount(bufferedEventsRef.current.length);
          return;
        }
        setLiveEvents((prev) => [update, ...prev].slice(0, MAX_TAIL_ROWS));
        setFreshMarks((prev) => ({ ...prev, [update.delivery_id]: Date.now() }));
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
  }, [token, authed, loadAll, recordSparkBucket]);

  const handleTogglePause = () => {
    if (streamPaused) {
      const pending = bufferedEventsRef.current;
      bufferedEventsRef.current = [];
      setBufferedCount(0);
      setStreamPaused(false);
      if (pending.length > 0) {
        const now = Date.now();
        setLiveEvents((prev) => [...pending, ...prev].slice(0, MAX_TAIL_ROWS));
        setFreshMarks((prev) => {
          const next = { ...prev };
          for (const ev of pending) next[ev.delivery_id] = now;
          return next;
        });
        void loadAll(token);
      }
    } else {
      setStreamPaused(true);
    }
  };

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
    setSparkBuckets([]);
    setFreshMarks({});
    bufferedEventsRef.current = [];
    setBufferedCount(0);
    setStreamPaused(false);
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
      if (payload.delivery_id && selectedDelivery?.delivery.id === payload.delivery_id) {
        setSelectedDelivery(null);
      }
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

  const endpointUrlById = useMemo(() => {
    const map = new Map<string, string>();
    for (const ep of endpoints) {
      map.set(ep.id, ep.url);
    }
    return map;
  }, [endpoints]);

  // Unified Live Tail rows: merge SSE updates with polled recent deliveries, deduped by delivery_id.
  const unifiedTailRows = useMemo<LiveTailRow[]>(() => {
    const byId = new Map<string, LiveTailRow>();

    for (const d of deliveries) {
      byId.set(d.id, {
        id: d.id,
        event_type: d.event_type,
        endpoint_id: d.endpoint_id,
        endpoint_url: d.endpoint_url || endpointUrlById.get(d.endpoint_id) || d.endpoint_id,
        status: d.status,
        attempt: d.attempt_count,
        last_error: d.last_error,
        updated_at: d.updated_at,
        source: 'poll',
      });
    }

    // Apply SSE frames oldest-to-newest so latest frame wins for each delivery_id.
    for (let i = liveEvents.length - 1; i >= 0; i--) {
      const ev = liveEvents[i];
      const existing = byId.get(ev.delivery_id);
      const evMs = Date.parse(ev.ts);
      const exMs = existing ? Date.parse(existing.updated_at) : 0;
      const isNewerOrEqual = !existing || Number.isNaN(evMs) || Number.isNaN(exMs) || evMs >= exMs;

      if (isNewerOrEqual) {
        byId.set(ev.delivery_id, {
          id: ev.delivery_id,
          event_type: ev.event_type,
          endpoint_id: ev.endpoint_id,
          endpoint_url: existing?.endpoint_url || endpointUrlById.get(ev.endpoint_id) || ev.endpoint_id,
          status: ev.status,
          attempt: ev.attempt,
          http_status: ev.http_status ?? existing?.http_status,
          latency_ms: ev.latency_ms,
          outcome: ev.outcome ?? existing?.outcome,
          trace_id: ev.trace_id ?? existing?.trace_id,
          last_error: existing?.last_error,
          updated_at: ev.ts,
          source: 'sse',
          fresh_at: freshMarks[ev.delivery_id],
        });
      } else if (existing) {
        // Still enrich existing row with latency/http/trace if missing.
        byId.set(ev.delivery_id, {
          ...existing,
          http_status: existing.http_status ?? ev.http_status,
          latency_ms: existing.latency_ms ?? ev.latency_ms,
          outcome: existing.outcome ?? ev.outcome,
          trace_id: existing.trace_id ?? ev.trace_id,
          fresh_at: freshMarks[ev.delivery_id],
        });
      }
    }

    return Array.from(byId.values())
      .sort((a, b) => {
        const ta = Date.parse(a.updated_at) || 0;
        const tb = Date.parse(b.updated_at) || 0;
        return tb - ta;
      })
      .slice(0, MAX_TAIL_ROWS);
  }, [deliveries, liveEvents, endpointUrlById, freshMarks]);

  const filteredTailRows = useMemo(() => {
    const query = tailTextFilter.trim().toLowerCase();
    return unifiedTailRows.filter((row) => {
      if (tailStatusFilter !== 'ALL' && row.status !== tailStatusFilter) return false;
      if (query) {
        const haystack = `${row.event_type} ${row.id} ${row.endpoint_url} ${row.last_error ?? ''} ${row.outcome ?? ''}`.toLowerCase();
        if (!haystack.includes(query)) return false;
      }
      return true;
    });
  }, [unifiedTailRows, tailStatusFilter, tailTextFilter]);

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

  const maxAttemptLatency = useMemo(() => {
    if (!selectedDelivery || selectedDelivery.attempts.length === 0) return 1;
    return Math.max(1, ...selectedDelivery.attempts.map((a) => a.latency_ms || 0));
  }, [selectedDelivery]);

  if (!token || !authed) {
    return (
      <main className="login-page">
        <div className="login-card">
          <div className="login-brand">
            <span className="brand-mark" aria-hidden="true">
              <img src="/logo-mark.jpeg" alt="" className="brand-logo" />
            </span>
            <div>
              <h1 className="login-title">RelayGrid Console</h1>
              <p className="login-sub">Operator telemetry access</p>
            </div>
          </div>

          <form onSubmit={handleSignIn} className="form-stack">
            <label className="field">
              <span className="field-label">Operator token or API key</span>
              <div className="input-with-icon">
                <KeyRound size={13} />
                <input
                  type="password"
                  value={tokenDraft}
                  onChange={(e) => setTokenDraft(e.target.value)}
                  placeholder="RELAY_ADMIN_TOKEN or rg_live_..."
                  autoComplete="off"
                  className="input input-mono"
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
            <img src="/logo-mark.jpeg" alt="" className="brand-logo" />
          </span>
          <div>
            <div className="brand-name">RelayGrid</div>
            <div className="brand-sub">NOC Console</div>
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
                    <Icon size={14} strokeWidth={1.8} />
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
              <span className="conn-sq" aria-hidden="true" />
              SSE {sseState}
            </span>
            {stats.redis_degraded && (
              <span className="status-ind status-warn">
                <AlertTriangle size={12} /> Redis degraded
              </span>
            )}
            <button
              type="button"
              onClick={() => void loadAll(token)}
              className="btn btn-secondary btn-sm"
            >
              <RefreshCw size={12} /> Refresh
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
                <CheckCircle2 size={13} /> {notice}
              </span>
              <button
                type="button"
                onClick={() => setNotice('')}
                aria-label="Dismiss notice"
                className="banner-close"
              >
                <X size={12} />
              </button>
            </div>
          )}
          {errorMsg && (
            <div role="alert" className="banner banner-error">
              <span className="banner-main">
                <AlertTriangle size={13} /> {errorMsg}
              </span>
              <button
                type="button"
                onClick={() => setErrorMsg('')}
                aria-label="Dismiss error"
                className="banner-close"
              >
                <X size={12} />
              </button>
            </div>
          )}

          <section aria-label="Key metrics" className="telemetry-strip">
            <div className="telemetry-primary">
              <div className="telemetry-delivered">
                <p className="telemetry-label">Delivered</p>
                <p className="telemetry-delivered-val">{formatNumber(stats.delivered)}</p>
              </div>
              <ThroughputSparkline buckets={sparkBuckets} nowSec={nowSec} windowSeconds={SPARK_WINDOW_SEC} />
            </div>
            <div className="telemetry-secondary">
              <div className="telemetry-cell">
                <p className="telemetry-label">Pending</p>
                <p className={`telemetry-cell-val${stats.pending === 0 ? ' is-calm' : ''}`}>
                  {formatNumber(stats.pending)}
                </p>
              </div>
              <div className="telemetry-cell">
                <p className="telemetry-label">Retrying</p>
                <p className={`telemetry-cell-val${stats.retry_scheduled > 0 ? ' is-warn' : ' is-calm'}`}>
                  {formatNumber(stats.retry_scheduled)}
                </p>
              </div>
              <div className="telemetry-cell">
                <p className="telemetry-label">Outbox Lag</p>
                <p className={`telemetry-cell-val${stats.outbox_unpublished > 0 ? ' is-warn' : ' is-calm'}`}>
                  {formatNumber(stats.outbox_unpublished)}
                </p>
              </div>
              <div className="telemetry-cell">
                <p className="telemetry-label">DLQ</p>
                <p className={`telemetry-cell-val${stats.dlq > 0 ? ' is-danger' : ' is-calm'}`}>
                  {formatNumber(stats.dlq)}
                </p>
              </div>
              <div className="telemetry-cell">
                <p className="telemetry-label">Open Circuits</p>
                <p className={`telemetry-cell-val${openCircuits > 0 ? ' is-danger' : ' is-calm'}`}>
                  {formatNumber(openCircuits)}
                </p>
              </div>
            </div>
          </section>

          {tab === 'live' && (
            <section className="panel">
              <div className="panel-head">
                <h2 className="panel-title">
                  <Activity size={13} /> Live Tail
                </h2>
                <span className="panel-meta">
                  {filteredTailRows.length} of {unifiedTailRows.length} deliveries · click row to inspect
                </span>
              </div>
              <div className="toolbar">
                <div className="toolbar-group">
                  <button
                    type="button"
                    onClick={handleTogglePause}
                    className={`btn btn-sm${streamPaused ? ' btn-toggle-active' : ' btn-secondary'}`}
                    aria-pressed={streamPaused}
                  >
                    {streamPaused ? (
                      <>
                        <Play size={11} /> Resume{bufferedCount > 0 ? ` (${bufferedCount})` : ''}
                      </>
                    ) : (
                      <>
                        <Pause size={11} /> Pause stream
                      </>
                    )}
                  </button>
                  <div className="filter-tabs" role="group" aria-label="Filter deliveries by status">
                    {STATUS_FILTER_OPTIONS.map((opt) => (
                      <button
                        key={opt.value}
                        type="button"
                        onClick={() => setTailStatusFilter(opt.value)}
                        aria-pressed={tailStatusFilter === opt.value}
                        className={`filter-tab${tailStatusFilter === opt.value ? ' is-active' : ''}`}
                      >
                        {opt.label}
                      </button>
                    ))}
                  </div>
                </div>
                <div className="toolbar-group">
                  <input
                    aria-label="Filter deliveries by event type or text"
                    placeholder="Filter event / ID / endpoint..."
                    value={tailTextFilter}
                    onChange={(e) => setTailTextFilter(e.target.value)}
                    className="input input-mono"
                    style={{ minWidth: 220 }}
                  />
                </div>
              </div>
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th>Time</th>
                      <th>Status</th>
                      <th>Event Type</th>
                      <th>Endpoint</th>
                      <th>HTTP</th>
                      <th>Latency</th>
                      <th>Attempt</th>
                      <th>Trace</th>
                    </tr>
                  </thead>
                  <tbody>
                    {filteredTailRows.map((row) => {
                      const isFresh = row.fresh_at !== undefined && Date.now() - row.fresh_at < 2000;
                      return (
                        <tr
                          key={row.id}
                          onClick={() => void handleInspectDelivery(row.id)}
                          onKeyDown={(e) => {
                            if (e.key === 'Enter' || e.key === ' ') {
                              e.preventDefault();
                              void handleInspectDelivery(row.id);
                            }
                          }}
                          tabIndex={0}
                          aria-label={`Inspect delivery ${shortId(row.id)} (${row.event_type})`}
                          className={`is-clickable${isFresh ? ' is-fresh' : ''}`}
                        >
                          <td className="cell-time">{formatTime(row.updated_at)}</td>
                          <td>
                            <StatusBadge status={row.status} attempt={row.attempt} />
                          </td>
                          <td className="cell-mono">{row.event_type}</td>
                          <td className="cell-url" title={row.endpoint_url}>
                            {compactUrl(row.endpoint_url)}
                          </td>
                          <td className={`cell-mono ${httpToneClass(row.http_status)}`}>
                            {row.http_status ?? '—'}
                          </td>
                          <td className="cell-mono">
                            {row.latency_ms !== undefined ? `${row.latency_ms}ms` : '—'}
                          </td>
                          <td className="cell-dim">#{row.attempt}</td>
                          <td onClick={(e) => e.stopPropagation()}>
                            {row.trace_id ? (
                              <a
                                href={traceURL(jaegerBase, row.trace_id)}
                                target="_blank"
                                rel="noreferrer"
                                className="trace-link"
                              >
                                {shortId(row.trace_id)} <ExternalLink size={10} />
                              </a>
                            ) : (
                              <span className="cell-dim">—</span>
                            )}
                          </td>
                        </tr>
                      );
                    })}
                    {filteredTailRows.length === 0 && (
                      <tr className="empty-row">
                        <td colSpan={8}>
                          {unifiedTailRows.length === 0 ? (
                            <>
                              Waiting for <code>delivery_update</code> frames over SSE…
                            </>
                          ) : (
                            'No deliveries match the active filter.'
                          )}
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>
            </section>
          )}

          {tab === 'endpoints' && (
            <section className="endpoints-grid">
              <form onSubmit={handleCreateEndpoint} className="panel">
                <div className="panel-head">
                  <h2 className="panel-title">
                    <Plus size={13} /> Register Endpoint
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
                  <span className="panel-meta">{endpoints.length} registered</span>
                </div>
                <div className="endpoint-list">
                  {endpoints.map((ep) => (
                    <div key={ep.id} className="endpoint-item">
                      <div className="endpoint-main">
                        <div className="endpoint-badges">
                          <StatusBadge status={ep.status} />
                          <CircuitBadge state={ep.circuit.state} failures={ep.circuit.failures} />
                          <span className="id-chip">{shortId(ep.id)}</span>
                        </div>
                        <p className="endpoint-url" title={ep.url}>
                          {compactUrl(ep.url)}
                        </p>
                        <p className="endpoint-meta" style={{ margin: 0 }}>
                          <span>
                            events <code>{ep.event_types.join(', ')}</code>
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
                            <Pause size={11} /> Pause
                          </>
                        ) : (
                          <>
                            <Play size={11} /> Resume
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
                <h2 className="panel-title">
                  <RotateCcw size={13} /> Dead-Letter Queue
                </h2>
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
                        {shortId(ep.id)} · {compactUrl(ep.url)}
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
                  <RotateCcw size={12} /> Replay DLQ ({filteredDLQ.length})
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
                      <tr
                        key={item.id}
                        className="is-clickable"
                        onClick={() => void handleInspectDelivery(item.id)}
                      >
                        <td className="cell-mono">{item.event_type}</td>
                        <td className="cell-url" title={item.endpoint_url}>
                          {compactUrl(item.endpoint_url)}
                        </td>
                        <td className="cell-error">{item.last_error || '—'}</td>
                        <td className="cell-mono">{item.attempt_count}</td>
                        <td className="cell-time">{formatTime(item.updated_at)}</td>
                        <td className="cell-actions" onClick={(e) => e.stopPropagation()}>
                          <button
                            type="button"
                            onClick={() => void handleReplay({ delivery_id: item.id, limit: 1 })}
                            className="btn btn-secondary btn-sm"
                          >
                            <Send size={11} /> Replay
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
                <h2 className="panel-title">
                  <Flame size={13} /> Chaos Mock Sink Controls
                </h2>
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
                    <p className="chaos-readout">
                      Active mode: <code>{chaos?.mode ?? '—'}</code> · Total received:{' '}
                      <code className="tabular">{formatNumber(chaos?.total_counter ?? 0)}</code>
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
                              <span className={`mono webhook-status ${httpToneClass(ev.response_status)}`}>
                                HTTP {ev.response_status}
                              </span>
                              {ev.signature_verified === true && (
                                <span className="status-ind status-ok">
                                  <span className="status-sq" aria-hidden="true" />
                                  HMAC verified
                                </span>
                              )}
                              {ev.signature_verified === false && (
                                <span className="status-ind status-danger">
                                  <span className="status-sq" aria-hidden="true" />
                                  HMAC invalid
                                </span>
                              )}
                            </div>
                            <span className="cell-time">{formatTime(ev.received_at)}</span>
                          </div>
                          {ev.trace_id && (
                            <a
                              href={traceURL(jaegerBase, ev.trace_id)}
                              target="_blank"
                              rel="noreferrer"
                              className="trace-link"
                              style={{ marginTop: 4 }}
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
                <p className="eyebrow">Delivery Inspector</p>
                <h2 className="drawer-title mono">{shortId(selectedDelivery.delivery.id)}</h2>
              </div>
              <div className="drawer-actions">
                {selectedDelivery.delivery.status === 'DLQ' && (
                  <button
                    type="button"
                    onClick={() =>
                      void handleReplay({ delivery_id: selectedDelivery.delivery.id, limit: 1 })
                    }
                    className="btn btn-danger btn-sm"
                  >
                    <Send size={11} /> Replay
                  </button>
                )}
                <button
                  type="button"
                  aria-label="Close delivery inspection"
                  onClick={() => setSelectedDelivery(null)}
                  className="icon-btn"
                >
                  <X size={14} />
                </button>
              </div>
            </div>
            <div className="drawer-body">
              <dl className="kv">
                <div>
                  <dt>Status</dt>
                  <dd>
                    <StatusBadge
                      status={selectedDelivery.delivery.status}
                      attempt={selectedDelivery.delivery.attempt_count}
                    />
                    <span className="raw-enum">{selectedDelivery.delivery.status}</span>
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
                  <dd title={selectedDelivery.delivery.endpoint_url}>
                    {selectedDelivery.delivery.endpoint_url}
                  </dd>
                </div>
                <div>
                  <dt>Attempts</dt>
                  <dd className="tabular">{selectedDelivery.delivery.attempt_count}</dd>
                </div>
                <div>
                  <dt>Updated</dt>
                  <dd className="tabular">{formatTime(selectedDelivery.delivery.updated_at)}</dd>
                </div>
              </dl>

              {selectedDelivery.delivery.last_error && (
                <div>
                  <h3 className="section-label">Last Error</h3>
                  <div className="drawer-error-box">{selectedDelivery.delivery.last_error}</div>
                </div>
              )}

              <div>
                <h3 className="section-label">Attempt Waterfall ({selectedDelivery.attempts.length})</h3>
                <ul className="attempt-list">
                  {selectedDelivery.attempts.map((a) => {
                    const pct = Math.min(100, Math.max(2, Math.round(((a.latency_ms || 0) / maxAttemptLatency) * 100)));
                    return (
                      <li key={a.id} className="attempt-item">
                        <div className="attempt-head">
                          <span className="attempt-id">
                            #{a.attempt_number} · {a.worker_id}
                          </span>
                          <span>
                            <StatusBadge status={a.outcome} />
                            <span className="raw-enum">{a.outcome}</span>
                          </span>
                        </div>
                        <div className="waterfall-row">
                          <div className="waterfall-track" aria-hidden="true">
                            <div
                              className={waterfallBarClass(a.outcome, a.http_status)}
                              style={{ width: `${pct}%` }}
                            />
                          </div>
                          <span className="waterfall-ms">{a.latency_ms}ms</span>
                        </div>
                        <p className="attempt-meta">
                          <span>
                            HTTP {a.http_status ?? '—'} · {formatTime(a.created_at)}
                          </span>
                          {a.trace_id && (
                            <a
                              href={traceURL(jaegerBase, a.trace_id)}
                              target="_blank"
                              rel="noreferrer"
                              className="trace-link"
                            >
                              trace {shortId(a.trace_id)} <ExternalLink size={10} />
                            </a>
                          )}
                        </p>
                        {a.response_snippet && (
                          <pre className="response-snippet">{a.response_snippet}</pre>
                        )}
                      </li>
                    );
                  })}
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
