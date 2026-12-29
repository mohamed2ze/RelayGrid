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

// Circuit Allow Lua script: enforces OPEN cooldown and single HALF_OPEN probe with generation fencing.
// KEYS[1] = cb:ep:<endpoint_id>
// ARGV[1] = now_ms, ARGV[2] = probe_lease_ms
// Returns {allowed (0|1), state, retry_after_ms, is_probe (0|1), generation}
var cbAllowScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local probe_lease_ms = tonumber(ARGV[2])

local state = redis.call('HGET', key, 'state')
if not state then
  return {1, 'CLOSED', 0, 0, 0}
end
local gen = tonumber(redis.call('HGET', key, 'generation')) or 0

if state == 'CLOSED' then
  return {1, 'CLOSED', 0, 0, gen}
end

if state == 'OPEN' then
  local open_until = tonumber(redis.call('HGET', key, 'open_until_ms')) or 0
  if now_ms >= open_until then
    gen = gen + 1
    redis.call('HMSET', key, 'state', 'HALF_OPEN', 'probe_in_flight', '1',
      'probe_until_ms', tostring(now_ms + probe_lease_ms),
      'probe_generation', tostring(gen), 'generation', tostring(gen))
    redis.call('PEXPIRE', key, 300000)
    return {1, 'HALF_OPEN', 0, 1, gen}
  end
  return {0, 'OPEN', math.max(100, open_until - now_ms), 0, gen}
end

if state == 'HALF_OPEN' then
  local in_flight = redis.call('HGET', key, 'probe_in_flight')
  local probe_until = tonumber(redis.call('HGET', key, 'probe_until_ms')) or 0
  if in_flight == '1' and now_ms < probe_until then
    return {0, 'HALF_OPEN', math.max(100, probe_until - now_ms), 0, gen}
  end
  gen = gen + 1
  redis.call('HMSET', key, 'probe_in_flight', '1', 'probe_until_ms', tostring(now_ms + probe_lease_ms),
    'probe_generation', tostring(gen), 'generation', tostring(gen))
  redis.call('PEXPIRE', key, 300000)
  return {1, 'HALF_OPEN', 0, 1, gen}
end

return {1, 'CLOSED', 0, 0, gen}
`)

// Circuit RecordSuccess Lua script: only a CLOSED admission of the current generation
// or the active HALF_OPEN probe generation may reset/close the circuit.
// ARGV[1] = admission_generation (-1 means legacy wildcard for the current state).
// Returns {state, transitioned (0|1), applied (0|1), generation}
var cbSuccessScript = redis.NewScript(`
local key = KEYS[1]
local token = tonumber(ARGV[1])
local state = redis.call('HGET', key, 'state') or 'CLOSED'
local gen = tonumber(redis.call('HGET', key, 'generation')) or 0
local probe_gen = tonumber(redis.call('HGET', key, 'probe_generation')) or 0

if state == 'CLOSED' then
  if token >= 0 and token ~= gen then
    return {'CLOSED', 0, 0, gen}
  end
  redis.call('HSET', key, 'failures', '0', 'window_start_ms', '0', 'open_until_ms', '0',
    'probe_in_flight', '0', 'probe_until_ms', '0', 'probe_generation', '0')
  redis.call('PEXPIRE', key, 300000)
  return {'CLOSED', 0, 1, gen}
end

if state == 'HALF_OPEN' then
  local in_flight = redis.call('HGET', key, 'probe_in_flight') or '0'
  if token < 0 then token = probe_gen end
  if in_flight == '1' and probe_gen > 0 and token == probe_gen then
    gen = gen + 1
    redis.call('HMSET', key, 'state', 'CLOSED', 'failures', '0', 'window_start_ms', '0',
      'open_until_ms', '0', 'probe_in_flight', '0', 'probe_until_ms', '0',
      'probe_generation', '0', 'generation', tostring(gen))
    redis.call('PEXPIRE', key, 300000)
    return {'CLOSED', 1, 1, gen}
  end
  return {'HALF_OPEN', 0, 0, gen}
end

return {'OPEN', 0, 0, gen}
`)

// Circuit RecordFailure Lua script: counts failures in CLOSED, and only the active
// HALF_OPEN probe generation may reopen the circuit; OPEN failures never extend cooldown.
// ARGV[1] = now_ms, ARGV[2] = threshold, ARGV[3] = window_ms, ARGV[4] = cooldown_ms,
// ARGV[5] = admission_generation (-1 legacy wildcard)
// Returns {state, transitioned (0|1), applied (0|1), generation, open_until_ms}
var cbFailureScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local threshold = tonumber(ARGV[2])
local window_ms = tonumber(ARGV[3])
local cooldown_ms = tonumber(ARGV[4])
local token = tonumber(ARGV[5])

local data = redis.call('HMGET', key, 'state', 'failures', 'window_start_ms', 'generation', 'probe_generation', 'probe_in_flight')
local state = data[1] or 'CLOSED'
local failures = tonumber(data[2]) or 0
local window_start = tonumber(data[3]) or 0
local gen = tonumber(data[4]) or 0
local probe_gen = tonumber(data[5]) or 0
local in_flight = data[6] or '0'

if state == 'HALF_OPEN' then
  if token < 0 then token = probe_gen end
  if in_flight == '1' and probe_gen > 0 and token == probe_gen then
    gen = gen + 1
    local open_until = now_ms + cooldown_ms
    redis.call('HMSET', key, 'state', 'OPEN', 'failures', tostring(threshold),
      'window_start_ms', tostring(now_ms), 'open_until_ms', tostring(open_until),
      'probe_in_flight', '0', 'probe_until_ms', '0', 'probe_generation', '0',
      'generation', tostring(gen))
    redis.call('PEXPIRE', key, math.max(300000, cooldown_ms * 4))
    return {'OPEN', 1, 1, gen, open_until}
  end
  return {'HALF_OPEN', 0, 0, gen, 0}
end

if state == 'OPEN' then
  local open_until = tonumber(redis.call('HGET', key, 'open_until_ms')) or (now_ms + cooldown_ms)
  return {'OPEN', 0, 0, gen, open_until}
end

if token >= 0 and token ~= gen then
  return {'CLOSED', 0, 0, gen, 0}
end

if window_start == 0 or (now_ms - window_start) > window_ms then
  failures = 1
  window_start = now_ms
else
  failures = failures + 1
end

if failures >= threshold then
  gen = gen + 1
  local open_until = now_ms + cooldown_ms
  redis.call('HMSET', key, 'state', 'OPEN', 'failures', tostring(failures),
    'window_start_ms', tostring(window_start), 'open_until_ms', tostring(open_until),
    'probe_in_flight', '0', 'probe_until_ms', '0', 'probe_generation', '0',
    'generation', tostring(gen))
  redis.call('PEXPIRE', key, math.max(300000, cooldown_ms * 4))
  return {'OPEN', 1, 1, gen, open_until}
end

redis.call('HMSET', key, 'state', 'CLOSED', 'failures', tostring(failures),
  'window_start_ms', tostring(window_start), 'open_until_ms', '0',
  'probe_in_flight', '0', 'probe_until_ms', '0', 'probe_generation', '0',
  'generation', tostring(gen))
redis.call('PEXPIRE', key, math.max(300000, window_ms * 2))
return {'CLOSED', 0, 1, gen, 0}
`)

// Circuit RecordNeutral Lua script: reachable non-failure outcomes (e.g. non-retryable
// 4xx/429) settle an active HALF_OPEN probe by closing the circuit.
// Returns {state, transitioned (0|1), applied (0|1), generation}
var cbNeutralScript = redis.NewScript(`
local key = KEYS[1]
local token = tonumber(ARGV[1])
local state = redis.call('HGET', key, 'state') or 'CLOSED'
local gen = tonumber(redis.call('HGET', key, 'generation')) or 0
local probe_gen = tonumber(redis.call('HGET', key, 'probe_generation')) or 0
local in_flight = redis.call('HGET', key, 'probe_in_flight') or '0'

if state == 'HALF_OPEN' then
  if token < 0 then token = probe_gen end
  if in_flight == '1' and probe_gen > 0 and token == probe_gen then
    gen = gen + 1
    redis.call('HMSET', key, 'state', 'CLOSED', 'failures', '0', 'window_start_ms', '0',
      'open_until_ms', '0', 'probe_in_flight', '0', 'probe_until_ms', '0',
      'probe_generation', '0', 'generation', tostring(gen))
    redis.call('PEXPIRE', key, 300000)
    return {'CLOSED', 1, 1, gen}
  end
  return {'HALF_OPEN', 0, 0, gen}
end
return {state, 0, 0, gen}
`)

// Circuit Release Lua script: releases an unsettled active HALF_OPEN probe slot
// (for example on worker shutdown cancellation) without closing or reopening.
// Returns {state, transitioned (0|1), applied (0|1), generation}
var cbReleaseScript = redis.NewScript(`
local key = KEYS[1]
local token = tonumber(ARGV[1])
local state = redis.call('HGET', key, 'state') or 'CLOSED'
local gen = tonumber(redis.call('HGET', key, 'generation')) or 0
local probe_gen = tonumber(redis.call('HGET', key, 'probe_generation')) or 0
local in_flight = redis.call('HGET', key, 'probe_in_flight') or '0'

if state == 'HALF_OPEN' then
  if token < 0 then token = probe_gen end
  if in_flight == '1' and probe_gen > 0 and token == probe_gen then
    redis.call('HMSET', key, 'probe_in_flight', '0', 'probe_until_ms', '0', 'probe_generation', '0')
    redis.call('PEXPIRE', key, 300000)
    return {'HALF_OPEN', 0, 1, gen}
  end
  return {'HALF_OPEN', 0, 0, gen}
end
return {state, 0, 0, gen}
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

// AllowResult describes a token-bucket, circuit, or concurrency admission outcome.
type AllowResult struct {
	Allowed    bool
	State      string
	RetryAfter time.Duration
	IsProbe    bool
	Degraded   bool
	Generation int64
}

// StatusSnapshot is a read-only view of an endpoint's circuit breaker state.
type StatusSnapshot struct {
	State     string     `json:"state"`
	Failures  int        `json:"failures"`
	OpenUntil *time.Time `json:"open_until,omitempty"`
	Degraded  bool       `json:"degraded,omitempty"`
}

// Coordinator enforces distributed token buckets, circuit breakers, and concurrency
// leases via Redis Lua scripts, falling back to conservative in-process state if Redis
// is unreachable.
type Coordinator struct {
	redis *redis.Client
	cfg   Config

	mu           sync.Mutex
	localBuckets map[uuid.UUID]*localBucket
	localCB      map[uuid.UUID]*localCircuit
	localConc    map[uuid.UUID]*localSemaphore
	degraded     bool
}

type localBucket struct {
	tokens float64
	last   time.Time
}

type localCircuit struct {
	state           string
	failures        int
	windowStart     time.Time
	openUntil       time.Time
	probeInFlight   bool
	probeUntil      time.Time
	generation      int64
	probeGeneration int64
}

type localSemaphore struct {
	limit    int
	active   int
	owners   map[string]struct{}
	lastUsed time.Time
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
		localConc:    make(map[uuid.UUID]*localSemaphore),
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

func (c *Coordinator) transition(state string) {
	if state != "" && c.cfg.OnTransition != nil {
		c.cfg.OnTransition(state)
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
	wait := time.Duration(math.Ceil(((1-b.tokens)*1000)/float64(fallbackRPS))) * time.Millisecond
	if wait < 50*time.Millisecond {
		wait = 50 * time.Millisecond
	}
	return AllowResult{Allowed: false, RetryAfter: wait, Degraded: true}
}

// AllowCircuit checks whether the endpoint circuit allows dispatch (or a single HALF_OPEN probe).
// The returned Generation must be passed to RecordSuccess/RecordFailure/RecordNeutral/ReleaseAdmission.
func (c *Coordinator) AllowCircuit(ctx context.Context, endpointID uuid.UUID) AllowResult {
	now := c.cfg.Now()
	if c.redis != nil {
		res, err := cbAllowScript.Run(ctx, c.redis, []string{circuitPrefix + endpointID.String()}, now.UnixMilli(), c.cfg.ProbeLease.Milliseconds()).Slice()
		if err == nil && len(res) == 5 {
			c.setDegraded(false)
			state := asString(res[1])
			isProbe := asInt64(res[3]) == 1
			if state == StateHalfOpen && isProbe {
				c.transition(StateHalfOpen)
			}
			return AllowResult{
				Allowed:    asInt64(res[0]) == 1,
				State:      state,
				RetryAfter: time.Duration(asInt64(res[2])) * time.Millisecond,
				IsProbe:    isProbe,
				Generation: asInt64(res[4]),
			}
		}
	}
	c.setDegraded(true)
	return c.allowLocalCircuit(endpointID, now)
}

func (c *Coordinator) allowLocalCircuit(endpointID uuid.UUID, now time.Time) AllowResult {
	c.mu.Lock()
	cb, ok := c.localCB[endpointID]
	if !ok {
		cb = &localCircuit{state: StateClosed}
		c.localCB[endpointID] = cb
	}
	if cb.state == "" {
		cb.state = StateClosed
	}
	var (
		res        AllowResult
		transition string
	)
	res.Degraded = true
	switch cb.state {
	case StateClosed:
		res.Allowed = true
		res.State = StateClosed
		res.Generation = cb.generation
	case StateOpen:
		if !now.Before(cb.openUntil) {
			cb.generation++
			cb.state = StateHalfOpen
			cb.probeInFlight = true
			cb.probeUntil = now.Add(c.cfg.ProbeLease)
			cb.probeGeneration = cb.generation
			transition = StateHalfOpen
			res = AllowResult{Allowed: true, State: StateHalfOpen, IsProbe: true, Degraded: true, Generation: cb.generation}
		} else {
			wait := cb.openUntil.Sub(now)
			if wait < 100*time.Millisecond {
				wait = 100 * time.Millisecond
			}
			res = AllowResult{Allowed: false, State: StateOpen, RetryAfter: wait, Degraded: true, Generation: cb.generation}
		}
	case StateHalfOpen:
		if cb.probeInFlight && now.Before(cb.probeUntil) {
			wait := cb.probeUntil.Sub(now)
			if wait < 100*time.Millisecond {
				wait = 100 * time.Millisecond
			}
			res = AllowResult{Allowed: false, State: StateHalfOpen, RetryAfter: wait, Degraded: true, Generation: cb.generation}
		} else {
			cb.generation++
			cb.probeInFlight = true
			cb.probeUntil = now.Add(c.cfg.ProbeLease)
			cb.probeGeneration = cb.generation
			res = AllowResult{Allowed: true, State: StateHalfOpen, IsProbe: true, Degraded: true, Generation: cb.generation}
		}
	default:
		cb.state = StateClosed
		res = AllowResult{Allowed: true, State: StateClosed, Degraded: true, Generation: cb.generation}
	}
	c.mu.Unlock()
	c.transition(transition)
	return res
}

func admissionGeneration(admission []AllowResult) int64 {
	if len(admission) == 0 {
		return -1
	}
	return admission[0].Generation
}

// RecordSuccess resets consecutive failures/closes the circuit only for a success
// admitted while CLOSED in the current generation or the active HALF_OPEN probe.
func (c *Coordinator) RecordSuccess(ctx context.Context, endpointID uuid.UUID, admission ...AllowResult) {
	token := admissionGeneration(admission)
	if c.redis != nil {
		res, err := cbSuccessScript.Run(ctx, c.redis, []string{circuitPrefix + endpointID.String()}, token).Slice()
		if err == nil && len(res) == 4 {
			c.setDegraded(false)
			if asInt64(res[1]) == 1 {
				c.transition(asString(res[0]))
			}
			return
		}
	}
	c.setDegraded(true)
	if c.recordLocalSuccess(endpointID, token) {
		c.transition(StateClosed)
	}
}

func (c *Coordinator) recordLocalSuccess(endpointID uuid.UUID, token int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok {
		if token >= 0 && token != 0 {
			return false
		}
		c.localCB[endpointID] = &localCircuit{state: StateClosed}
		return false
	}
	switch cb.state {
	case StateClosed:
		if token >= 0 && token != cb.generation {
			return false
		}
		cb.failures = 0
		cb.windowStart = time.Time{}
		cb.probeInFlight = false
		cb.probeUntil = time.Time{}
		cb.probeGeneration = 0
		return false
	case StateHalfOpen:
		if token < 0 {
			token = cb.probeGeneration
		}
		if !cb.probeInFlight || cb.probeGeneration == 0 || token != cb.probeGeneration {
			return false
		}
		cb.generation++
		cb.state = StateClosed
		cb.failures = 0
		cb.windowStart = time.Time{}
		cb.openUntil = time.Time{}
		cb.probeInFlight = false
		cb.probeUntil = time.Time{}
		cb.probeGeneration = 0
		return true
	default:
		return false
	}
}

// RecordFailure records a 5xx/timeout/network failure and trips the circuit when the threshold is reached.
func (c *Coordinator) RecordFailure(ctx context.Context, endpointID uuid.UUID, admission ...AllowResult) (newState string) {
	now := c.cfg.Now()
	token := admissionGeneration(admission)
	if c.redis != nil {
		res, err := cbFailureScript.Run(
			ctx,
			c.redis,
			[]string{circuitPrefix + endpointID.String()},
			now.UnixMilli(),
			c.cfg.FailureThreshold,
			c.cfg.FailureWindow.Milliseconds(),
			c.cfg.Cooldown.Milliseconds(),
			token,
		).Slice()
		if err == nil && len(res) == 5 {
			c.setDegraded(false)
			state := asString(res[0])
			if asInt64(res[1]) == 1 {
				c.transition(state)
			}
			return state
		}
	}
	c.setDegraded(true)
	state, transitioned := c.recordLocalFailure(endpointID, token, now)
	if transitioned {
		c.transition(state)
	}
	return state
}

func (c *Coordinator) recordLocalFailure(endpointID uuid.UUID, token int64, now time.Time) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok {
		cb = &localCircuit{state: StateClosed}
		c.localCB[endpointID] = cb
	}
	switch cb.state {
	case StateHalfOpen:
		if token < 0 {
			token = cb.probeGeneration
		}
		if !cb.probeInFlight || cb.probeGeneration == 0 || token != cb.probeGeneration {
			return StateHalfOpen, false
		}
		cb.generation++
		cb.state = StateOpen
		cb.failures = c.cfg.FailureThreshold
		cb.windowStart = now
		cb.openUntil = now.Add(c.cfg.Cooldown)
		cb.probeInFlight = false
		cb.probeUntil = time.Time{}
		cb.probeGeneration = 0
		return StateOpen, true
	case StateOpen:
		return StateOpen, false
	default:
		if token >= 0 && token != cb.generation {
			return StateClosed, false
		}
		if cb.windowStart.IsZero() || now.Sub(cb.windowStart) > c.cfg.FailureWindow {
			cb.failures = 1
			cb.windowStart = now
		} else {
			cb.failures++
		}
		if cb.failures >= c.cfg.FailureThreshold {
			cb.generation++
			cb.state = StateOpen
			cb.openUntil = now.Add(c.cfg.Cooldown)
			cb.probeInFlight = false
			cb.probeUntil = time.Time{}
			cb.probeGeneration = 0
			return StateOpen, true
		}
		return StateClosed, false
	}
}

// RecordNeutral settles an active HALF_OPEN probe for reachable non-failure outcomes
// (for example non-retryable 4xx or 429) by closing the circuit. CLOSED/OPEN are unchanged.
func (c *Coordinator) RecordNeutral(ctx context.Context, endpointID uuid.UUID, admission ...AllowResult) {
	token := admissionGeneration(admission)
	if c.redis != nil {
		res, err := cbNeutralScript.Run(ctx, c.redis, []string{circuitPrefix + endpointID.String()}, token).Slice()
		if err == nil && len(res) == 4 {
			c.setDegraded(false)
			if asInt64(res[1]) == 1 {
				c.transition(asString(res[0]))
			}
			return
		}
	}
	c.setDegraded(true)
	if c.recordLocalNeutral(endpointID, token) {
		c.transition(StateClosed)
	}
}

func (c *Coordinator) recordLocalNeutral(endpointID uuid.UUID, token int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok || cb.state != StateHalfOpen {
		return false
	}
	if token < 0 {
		token = cb.probeGeneration
	}
	if !cb.probeInFlight || cb.probeGeneration == 0 || token != cb.probeGeneration {
		return false
	}
	cb.generation++
	cb.state = StateClosed
	cb.failures = 0
	cb.windowStart = time.Time{}
	cb.openUntil = time.Time{}
	cb.probeInFlight = false
	cb.probeUntil = time.Time{}
	cb.probeGeneration = 0
	return true
}

// ReleaseAdmission releases an unsettled active HALF_OPEN probe slot (for example on
// worker shutdown cancellation) without closing or reopening the circuit.
func (c *Coordinator) ReleaseAdmission(ctx context.Context, endpointID uuid.UUID, admission ...AllowResult) {
	token := admissionGeneration(admission)
	if c.redis != nil {
		_, err := cbReleaseScript.Run(ctx, c.redis, []string{circuitPrefix + endpointID.String()}, token).Slice()
		if err == nil {
			c.setDegraded(false)
			return
		}
	}
	c.setDegraded(true)
	c.releaseLocalAdmission(endpointID, token)
}

func (c *Coordinator) releaseLocalAdmission(endpointID uuid.UUID, token int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cb, ok := c.localCB[endpointID]
	if !ok || cb.state != StateHalfOpen {
		return
	}
	if token < 0 {
		token = cb.probeGeneration
	}
	if !cb.probeInFlight || cb.probeGeneration == 0 || token != cb.probeGeneration {
		return
	}
	cb.probeInFlight = false
	cb.probeUntil = time.Time{}
	cb.probeGeneration = 0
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
	state := cb.state
	if state == "" {
		state = StateClosed
	}
	snap := StatusSnapshot{State: state, Failures: cb.failures, Degraded: c.degraded}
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

func asInt64(v interface{}) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case string:
		i, _ := strconv.ParseInt(n, 10, 64)
		return i
	case []byte:
		i, _ := strconv.ParseInt(string(n), 10, 64)
		return i
	default:
		return 0
	}
}

func asString(v interface{}) string {
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	default:
		return ""
	}
}
