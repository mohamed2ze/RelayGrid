package circuit

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	StateClosed   = "CLOSED"
	StateOpen     = "OPEN"
	StateHalfOpen = "HALF_OPEN"

	tokenBucketPrefix = "rate:ep:"
	circuitPrefix     = "cb:ep:"
)

// Token bucket Lua script: refills based on elapsed milliseconds; burst = max_rps.
// KEYS[1] = rate:ep:<endpoint_id>
// ARGV[1] = max_rps, ARGV[2] = now_ms
// Returns {allowed (0|1), retry_after_ms}
var tokenBucketScript = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local now_ms = tonumber(ARGV[2])
local capacity = rate

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil or last_ts == nil then
  tokens = capacity
  last_ts = now_ms
else
  local elapsed_ms = math.max(0, now_ms - last_ts)
  local refill = (elapsed_ms * rate) / 1000.0
  tokens = math.min(capacity, tokens + refill)
  last_ts = now_ms
end

local allowed = 0
local retry_after_ms = 0
if tokens >= 1.0 then
  tokens = tokens - 1.0
  allowed = 1
else
  retry_after_ms = math.ceil(((1.0 - tokens) * 1000.0) / rate)
  if retry_after_ms < 50 then
    retry_after_ms = 50
  end
end

redis.call('HMSET', key, 'tokens', tostring(tokens), 'ts', tostring(last_ts))
redis.call('PEXPIRE', key, 120000)
return {allowed, retry_after_ms}
`)

// Circuit Allow Lua script:
// KEYS[1] = cb:ep:<endpoint_id>
// ARGV[1] = now_ms, ARGV[2] = probe_lease_ms
// Returns {allowed (0|1), state, retry_after_ms, is_probe (0|1)}
var cbAllowScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local probe_lease_ms = tonumber(ARGV[2])

local state = redis.call('HGET', key, 'state')
if not state then
  return {1, 'CLOSED', 0, 0}
end

if state == 'CLOSED' then
  return {1, 'CLOSED', 0, 0}
end

if state == 'OPEN' then
  local open_until = tonumber(redis.call('HGET', key, 'open_until_ms')) or 0
  if now_ms >= open_until then
    redis.call('HMSET', key, 'state', 'HALF_OPEN', 'probe_in_flight', '1', 'probe_until_ms', tostring(now_ms + probe_lease_ms))
    redis.call('PEXPIRE', key, 300000)
    return {1, 'HALF_OPEN', 0, 1}
  end
  return {0, 'OPEN', math.max(100, open_until - now_ms), 0}
end

if state == 'HALF_OPEN' then
  local in_flight = redis.call('HGET', key, 'probe_in_flight')
  local probe_until = tonumber(redis.call('HGET', key, 'probe_until_ms')) or 0
  if in_flight == '1' and now_ms < probe_until then
    return {0, 'HALF_OPEN', math.max(100, probe_until - now_ms), 0}
  end
  redis.call('HMSET', key, 'probe_in_flight', '1', 'probe_until_ms', tostring(now_ms + probe_lease_ms))
  redis.call('PEXPIRE', key, 300000)
  return {1, 'HALF_OPEN', 0, 1}
end

return {1, 'CLOSED', 0, 0}
`)

// Circuit RecordSuccess Lua script: resets failures and closes circuit.
// Returns {new_state, transitioned (0|1)}
var cbSuccessScript = redis.NewScript(`
local key = KEYS[1]
local prev = redis.call('HGET', key, 'state') or 'CLOSED'
local transitioned = 0
if prev ~= 'CLOSED' then
  transitioned = 1
end
redis.call('HMSET', key, 'state', 'CLOSED', 'failures', '0', 'window_start_ms', '0', 'open_until_ms', '0', 'probe_in_flight', '0', 'probe_until_ms', '0')
redis.call('PEXPIRE', key, 300000)
return {'CLOSED', transitioned}
`)

// Circuit RecordFailure Lua script:
// ARGV[1] = now_ms, ARGV[2] = threshold, ARGV[3] = window_ms, ARGV[4] = cooldown_ms
// Returns {new_state, transitioned (0|1), open_until_ms}
var cbFailureScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local threshold = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
local cooldown_ms = tonumber(ARGV[4])

local data = redis.call('HMGET', key, 'state', 'failures', 'window_start_ms')
local state = data[1] or 'CLOSED'
local failures = tonumber(data[2]) or 0
local window_start = tonumber(data[3]) or 0

if state == 'HALF_OPEN' then
  local open_until = now_ms + cooldown_ms
  redis.call('HMSET', key, 'state', 'OPEN', 'failures', tostring(threshold), 'window_start_ms', tostring(now_ms), 'open_until_ms', tostring(open_until), 'probe_in_flight', '0', 'probe_until_ms', '0')
  redis.call('PEXPIRE', key, math.max(300000, cooldown_ms * 4))
  return {'OPEN', 1, open_until}
end

if state == 'OPEN' then
  local open_until = tonumber(redis.call('HGET', key, 'open_until_ms')) or (now_ms + cooldown_ms)
  return {'OPEN', 0, open_until}
end

if window_start == 0 or (now_ms - window_start) > window_ms then
  failures = 1
  window_start = now_ms
else
  failures = failures + 1
end

if failures >= threshold then
  local open_until = now_ms + cooldown_ms
  redis.call('HMSET', key, 'state', 'OPEN', 'failures', tostring(failures), 'window_start_ms', tostring(window_start), 'open_until_ms', tostring(open_until), 'probe_in_flight', '0', 'probe_until_ms', '0')
  redis.call('PEXPIRE', key, math.max(300000, cooldown_ms * 4))
  return {'OPEN', 1, open_until}
end

redis.call('HMSET', key, 'state', 'CLOSED', 'failures', tostring(failures), 'window_start_ms', tostring(window_start), 'open_until_ms', '0', 'probe_in_flight', '0', 'probe_until_ms', '0')
redis.call('PEXPIRE', key, math.max(300000, window_ms * 2))
return {'CLOSED', 0, 0}
`)

// Config tunes circuit breaker thresholds and Redis-unavailable fallback caps.
type Config struct {
	FailureThreshold int
	FailureWindow    time.Duration
	Cooldown         time.Duration
	ExpectedWorkers  int
	ProbeLease       time.Duration
	OnDegraded       func(degraded bool)
	OnTransition     func(toState string)
	Now              func() time.Time
}

// AllowResult describes a token-bucket or circuit check outcome.
type AllowResult struct {
	Allowed    bool
	State      string
	RetryAfter time.Duration
	IsProbe    bool
	Degraded   bool
}

// StatusSnapshot is a read-only view of an endpoint's circuit breaker state.
type StatusSnapshot struct {
	State       string     `json:"state"`
	Failures    int        `json:"failures"`
	OpenUntil   *time.Time `json:"open_until,omitempty"`
	Degraded    bool       `json:"degraded,omitempty"`
}

// Coordinator enforces distributed token buckets and circuit breakers via Redis Lua scripts,
// falling back to conservative in-process caps if Redis is unreachable.
type Coordinator struct {
	redis *redis.Client
	cfg   Config

	mu           sync.Mutex
	localBuckets map[uuid.UUID]*localBucket
	localCB      map[uuid.UUID]*localCircuit
	degraded     bool
}

type localBucket struct {
	tokens float64
	last   time.Time
}

type localCircuit struct {
	state         string
	failures      int
	windowStart   time.Time
	openUntil     time.Time
	probeInFlight bool
	probeUntil    time.Time
}

// NewCoordinator constructs a Coordinator. rdb may be nil (runs in degraded local mode).
func NewCoordinator(rdb *redis.Client, cfg Config) *Coordinator {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.FailureWindow <= 0 {
		cfg.FailureWindow = 60 * time.Second
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 30 * time.Second
	}
	if cfg.ExpectedWorkers <= 0 {
		cfg.ExpectedWorkers = 2
	}
	if cfg.ProbeLease <= 0 {
		cfg.ProbeLease = 15 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Coordinator{
		redis:        rdb,
		cfg:          cfg,
		localBuckets: make(map[uuid.UUID]*localBucket),
		localCB:      make(map[uuid.UUID]*localCircuit),
	}
}

// Degraded returns true when the last Redis operation failed and local fallback is active.
func (c *Coordinator) Degraded() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.degraded
}

func (c *Coordinator) setDegraded(d bool) {
	c.mu.Lock()
	changed := c.degraded != d
	c.degraded = d
	c.mu.Unlock()
	if changed && c.cfg.OnDegraded != nil {
		c.cfg.OnDegraded(d)
	}
}

// AllowRate consumes one token from the endpoint's token bucket.
func (c *Coordinator) AllowRate(ctx context.Context, endpointID uuid.UUID, maxRPS int) AllowResult {
	if maxRPS < 1 {
		maxRPS = 1
	}
	now := c.cfg.Now()
	if c.redis != nil {
		res, err := tokenBucketScript.Run(ctx, c.redis, []string{tokenBucketPrefix + endpointID.String()}, maxRPS, now.UnixMilli()).Int64Slice()
		if err == nil && len(res) == 2 {
			c.setDegraded(false)
			return AllowResult{
				Allowed:    res[0] == 1,
				RetryAfter: time.Duration(res[1]) * time.Millisecond,
			}
		}
	}
	c.setDegraded(true)
	return c.allowLocalRate(endpointID, maxRPS, now)
}

func (c *Coordinator) allowLocalRate(endpointID uuid.UUID, maxRPS int, now time.Time) AllowResult {
	// Per spec: max(1, max_rps / expected_workers), capped at 5 rps.
	fallbackRPS := maxRPS / c.cfg.ExpectedWorkers
	if fallbackRPS < 1 {
		fallbackRPS = 1
	}
	if fallbackRPS > 5 {
		fallbackRPS = 5
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.localBuckets[endpointID]
	if !ok {
		b = &localBucket{tokens: float64(fallbackRPS), last: now}
		c.localBuckets[endpointID] = b
	} else {
		elapsed := now.Sub(b.last).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(float64(fallbackRPS), b.tokens+elapsed*float64(fallbackRPS))
			b.last = now
		}
	}
	if b.tokens >= 1 {
		b.tokens -= 1
		return AllowResult{Allowed: true, Degraded: true}
	}
	wait := time.Duration(math.Ceil(((1 - b.tokens) * 1000) / float64(fallbackRPS))) * time.Millisecond
	if wait < 50*time.Millisecond {
		wait = 50 * time.Millisecond
	}
	return AllowResult{Allowed: false, RetryAfter: wait, Degraded: true}
}

// AllowCircuit checks whether the endpoint circuit allows dispatch (or a single HALF_OPEN probe).
func (c *Coordinator) AllowCircuit(ctx context.Context, endpointID uuid.UUID) AllowResult {
	now := c.cfg.Now()
	if c.redis != nil {
		res, err := cbAllowScript.Run(ctx, c.redis, []string{circuitPrefix + endpointID.String()}, now.UnixMilli(), c.cfg.ProbeLease.Milliseconds()).Slice()
		if err == nil && len(res) == 4 {
			c.setDegraded(false)
			allowed, _ := res[0].(int64)
			state, _ := res[1].(string)
			retryMs, _ := res[2].(int64)
			isProbe, _ := res[3].(int64)
			if state == StateHalfOpen && isProbe == 1 && c.cfg.OnTransition != nil {
				c.cfg.OnTransition(StateHalfOpen)
			}
			return AllowResult{
				Allowed:    allowed == 1,
				State:      state,
				RetryAfter: time.Duration(retryMs) * time.Millisecond,
				IsProbe:    isProbe == 1,
			}
		}
	}
	c.setDegraded(true)
	return c.allowLocalCircuit(endpointID, now)
}

func (c *Coordinator) allowLocalCircuit(endpointID uuid.UUID, now time.Time) AllowResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok || cb.state == StateClosed {
		return AllowResult{Allowed: true, State: StateClosed, Degraded: true}
	}
	if cb.state == StateOpen {
		if !now.Before(cb.openUntil) {
			cb.state = StateHalfOpen
			cb.probeInFlight = true
			cb.probeUntil = now.Add(c.cfg.ProbeLease)
			if c.cfg.OnTransition != nil {
				c.cfg.OnTransition(StateHalfOpen)
			}
			return AllowResult{Allowed: true, State: StateHalfOpen, IsProbe: true, Degraded: true}
		}
		wait := cb.openUntil.Sub(now)
		if wait < 100*time.Millisecond {
			wait = 100 * time.Millisecond
		}
		return AllowResult{Allowed: false, State: StateOpen, RetryAfter: wait, Degraded: true}
	}
	if cb.probeInFlight && now.Before(cb.probeUntil) {
		wait := cb.probeUntil.Sub(now)
		if wait < 100*time.Millisecond {
			wait = 100 * time.Millisecond
		}
		return AllowResult{Allowed: false, State: StateHalfOpen, RetryAfter: wait, Degraded: true}
	}
	cb.probeInFlight = true
	cb.probeUntil = now.Add(c.cfg.ProbeLease)
	return AllowResult{Allowed: true, State: StateHalfOpen, IsProbe: true, Degraded: true}
}

// RecordSuccess resets consecutive failures and closes the circuit.
func (c *Coordinator) RecordSuccess(ctx context.Context, endpointID uuid.UUID) {
	if c.redis != nil {
		res, err := cbSuccessScript.Run(ctx, c.redis, []string{circuitPrefix + endpointID.String()}).Slice()
		if err == nil && len(res) == 2 {
			c.setDegraded(false)
			if transitioned, _ := res[1].(int64); transitioned == 1 && c.cfg.OnTransition != nil {
				c.cfg.OnTransition(StateClosed)
			}
			return
		}
	}
	c.setDegraded(true)
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	prev := StateClosed
	if ok {
		prev = cb.state
	}
	c.localCB[endpointID] = &localCircuit{state: StateClosed}
	if prev != StateClosed && c.cfg.OnTransition != nil {
		c.cfg.OnTransition(StateClosed)
	}
}

// RecordFailure records a 5xx/timeout/network failure and trips the circuit when threshold is reached.
func (c *Coordinator) RecordFailure(ctx context.Context, endpointID uuid.UUID) (newState string) {
	now := c.cfg.Now()
	if c.redis != nil {
		res, err := cbFailureScript.Run(
			ctx,
			c.redis,
			[]string{circuitPrefix + endpointID.String()},
			now.UnixMilli(),
			c.cfg.FailureThreshold,
			c.cfg.FailureWindow.Milliseconds(),
			c.cfg.Cooldown.Milliseconds(),
		).Slice()
		if err == nil && len(res) == 3 {
			c.setDegraded(false)
			state, _ := res[0].(string)
			transitioned, _ := res[1].(int64)
			if transitioned == 1 && c.cfg.OnTransition != nil {
				c.cfg.OnTransition(state)
			}
			return state
		}
	}
	c.setDegraded(true)
	return c.recordLocalFailure(endpointID, now)
}

func (c *Coordinator) recordLocalFailure(endpointID uuid.UUID, now time.Time) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok {
		cb = &localCircuit{state: StateClosed}
		c.localCB[endpointID] = cb
	}
	if cb.state == StateHalfOpen {
		cb.state = StateOpen
		cb.failures = c.cfg.FailureThreshold
		cb.openUntil = now.Add(c.cfg.Cooldown)
		cb.probeInFlight = false
		if c.cfg.OnTransition != nil {
			c.cfg.OnTransition(StateOpen)
		}
		return StateOpen
	}
	if cb.state == StateOpen {
		return StateOpen
	}
	if cb.windowStart.IsZero() || now.Sub(cb.windowStart) > c.cfg.FailureWindow {
		cb.failures = 1
		cb.windowStart = now
	} else {
		cb.failures++
	}
	if cb.failures >= c.cfg.FailureThreshold {
		cb.state = StateOpen
		cb.openUntil = now.Add(c.cfg.Cooldown)
		cb.probeInFlight = false
		if c.cfg.OnTransition != nil {
			c.cfg.OnTransition(StateOpen)
		}
		return StateOpen
	}
	return StateClosed
}

// GetStatus returns a read-only circuit snapshot for console/API display.
func (c *Coordinator) GetStatus(ctx context.Context, endpointID uuid.UUID) StatusSnapshot {
	if c.redis != nil {
		vals, err := c.redis.HMGet(ctx, circuitPrefix+endpointID.String(), "state", "failures", "open_until_ms").Result()
		if err == nil {
			c.setDegraded(false)
			snap := StatusSnapshot{State: StateClosed}
			if s, ok := vals[0].(string); ok && s != "" {
				snap.State = s
			}
			if fStr, ok := vals[1].(string); ok && fStr != "" {
				if n, err := strconv.Atoi(fStr); err == nil {
					snap.Failures = n
				}
			}
			if msStr, ok := vals[2].(string); ok && msStr != "" {
				if ms, err := strconv.ParseInt(msStr, 10, 64); err == nil && ms > 0 {
					t := time.UnixMilli(ms).UTC()
					snap.OpenUntil = &t
				}
			}
			return snap
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok {
		return StatusSnapshot{State: StateClosed, Degraded: c.degraded}
	}
	snap := StatusSnapshot{State: cb.state, Failures: cb.failures, Degraded: c.degraded}
	if !cb.openUntil.IsZero() {
		t := cb.openUntil.UTC()
		snap.OpenUntil = &t
	}
	return snap
}

// RedisHealth reports whether Redis responds to PING.
func (c *Coordinator) RedisHealth(ctx context.Context) error {
	if c.redis == nil {
		return fmt.Errorf("redis client not configured")
	}
	return c.redis.Ping(ctx).Err()
}
