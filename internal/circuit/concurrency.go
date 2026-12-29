package circuit

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	concurrencyPrefix      = "conc:ep:"
	defaultConcLeaseTTL    = 30 * time.Second
	maxLocalConcEntries    = 4096
	localConcIdleEviction  = 5 * time.Minute
	concurrencyReleaseWait = 2 * time.Second
)

// Cluster-wide per-endpoint concurrency semaphore backed by a Redis sorted set:
// each owner is a unique token scored by lease expiry; expired entries are pruned
// atomically on acquisition so crashed workers auto-release capacity.
// KEYS[1] = conc:ep:<endpoint_id>
// ARGV[1] = now_ms, ARGV[2] = max_concurrency, ARGV[3] = owner token, ARGV[4] = ttl_ms
// Returns 1 if acquired, else 0.
var concAcquireScript = redis.NewScript(`
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local max_conc = tonumber(ARGV[2])
local token = ARGV[3]
local ttl_ms = tonumber(ARGV[4])

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms)
local count = redis.call('ZCARD', key)
if count < max_conc then
  redis.call('ZADD', key, now_ms + ttl_ms, token)
  redis.call('PEXPIRE', key, ttl_ms + 5000)
  return 1
end
redis.call('PEXPIRE', key, ttl_ms + 5000)
return 0
`)

// Release only removes the matching owner token.
var concReleaseScript = redis.NewScript(`
return redis.call('ZREM', KEYS[1], ARGV[1])
`)

// ConcurrencyLease identifies a held per-endpoint concurrency slot.
type ConcurrencyLease struct {
	EndpointID uuid.UUID
	Token      string
	Local      bool
}

// TryAcquireConcurrency attempts to reserve one of maxConc slots for the endpoint.
// It uses Redis when available (cluster-wide) and falls back to a resizable local
// semaphore when Redis is unavailable. It never blocks; callers retry with delay.
func (c *Coordinator) TryAcquireConcurrency(ctx context.Context, endpointID uuid.UUID, maxConc int, token string, ttl time.Duration) (ConcurrencyLease, bool) {
	if maxConc < 1 {
		maxConc = 1
	}
	if ttl <= 0 {
		ttl = defaultConcLeaseTTL
	}
	if token == "" {
		return ConcurrencyLease{}, false
	}
	now := c.cfg.Now()
	if c.redis != nil {
		n, err := concAcquireScript.Run(ctx, c.redis, []string{concurrencyPrefix + endpointID.String()},
			now.UnixMilli(), maxConc, token, ttl.Milliseconds()).Int()
		if err == nil {
			c.setDegraded(false)
			if n == 1 {
				return ConcurrencyLease{EndpointID: endpointID, Token: token}, true
			}
			return ConcurrencyLease{}, false
		}
	}
	c.setDegraded(true)
	if c.tryAcquireLocalConcurrency(endpointID, maxConc, token, now) {
		return ConcurrencyLease{EndpointID: endpointID, Token: token, Local: true}, true
	}
	return ConcurrencyLease{}, false
}

// ReleaseConcurrency releases a previously acquired slot. Redis release is owner-checked
// by unique token and uses a detached bounded timeout so shutdown context cancellation
// does not leak capacity until TTL expiry.
func (c *Coordinator) ReleaseConcurrency(ctx context.Context, lease ConcurrencyLease) {
	if lease.Token == "" {
		return
	}
	if lease.Local {
		c.releaseLocalConcurrency(lease.EndpointID, lease.Token)
		return
	}
	if c.redis == nil {
		return
	}
	relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), concurrencyReleaseWait)
	defer cancel()
	if _, err := concReleaseScript.Run(relCtx, c.redis, []string{concurrencyPrefix + lease.EndpointID.String()}, lease.Token).Result(); err != nil {
		c.setDegraded(true)
	}
}

func (c *Coordinator) tryAcquireLocalConcurrency(endpointID uuid.UUID, maxConc int, token string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.localConc) >= maxLocalConcEntries {
		for id, sem := range c.localConc {
			if sem.active == 0 && now.Sub(sem.lastUsed) > localConcIdleEviction {
				delete(c.localConc, id)
			}
		}
	}
	sem, ok := c.localConc[endpointID]
	if !ok {
		sem = &localSemaphore{limit: maxConc, owners: make(map[string]struct{})}
		c.localConc[endpointID] = sem
	}
	if sem.owners == nil {
		sem.owners = make(map[string]struct{})
	}
	sem.limit = maxConc
	sem.lastUsed = now
	if _, duplicate := sem.owners[token]; duplicate {
		return false
	}
	if sem.active >= sem.limit {
		return false
	}
	sem.owners[token] = struct{}{}
	sem.active++
	return true
}

func (c *Coordinator) releaseLocalConcurrency(endpointID uuid.UUID, token string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sem, ok := c.localConc[endpointID]
	if !ok {
		return
	}
	if _, owned := sem.owners[token]; !owned {
		return
	}
	delete(sem.owners, token)
	if sem.active > 0 {
		sem.active--
	}
	sem.lastUsed = c.cfg.Now()
}
