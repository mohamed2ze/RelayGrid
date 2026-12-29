package stream

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	ChannelDeliveries                  = "relaygrid:stream:deliveries"
	HeartbeatInterval                  = 15 * time.Second
	DefaultMaxSubscribers              = 256
	DefaultMaxSubscribersPerCredential = 8
	subscriberBuffer                   = 128
)

var (
	ErrHubClosed       = errors.New("stream hub is closed")
	ErrSubscriberLimit = errors.New("global SSE subscriber limit reached")
	ErrCredentialLimit = errors.New("credential SSE subscriber limit reached")
)

// DeliveryUpdate is emitted by workers on every delivery state transition.
type DeliveryUpdate struct {
	DeliveryID string    `json:"delivery_id"`
	EventID    string    `json:"event_id"`
	EndpointID string    `json:"endpoint_id"`
	TenantID   string    `json:"tenant_id"`
	EventType  string    `json:"event_type"`
	Status     string    `json:"status"`
	Attempt    int       `json:"attempt"`
	HTTPStatus *int      `json:"http_status,omitempty"`
	LatencyMs  int       `json:"latency_ms"`
	Outcome    string    `json:"outcome,omitempty"`
	TraceID    string    `json:"trace_id,omitempty"`
	TS         time.Time `json:"ts"`
}

// Filter scopes an SSE subscription by tenant and optional endpoint.
type Filter struct {
	TenantID   *uuid.UUID
	EndpointID *uuid.UUID
}

// Matches reports whether update satisfies the subscriber filter.
func (f Filter) Matches(u DeliveryUpdate) bool {
	if f.TenantID != nil && u.TenantID != f.TenantID.String() {
		return false
	}
	if f.EndpointID != nil && u.EndpointID != f.EndpointID.String() {
		return false
	}
	return true
}

// Publisher publishes delivery transition frames to Redis Pub/Sub.
type Publisher struct {
	redis *redis.Client
}

// NewPublisher creates a Redis-backed delivery stream publisher.
func NewPublisher(rdb *redis.Client) *Publisher {
	return &Publisher{redis: rdb}
}

// Publish serializes and publishes a delivery update; returns error without panicking if Redis is down.
func (p *Publisher) Publish(ctx context.Context, update DeliveryUpdate) error {
	if p == nil || p.redis == nil {
		return nil
	}
	payload, err := json.Marshal(update)
	if err != nil {
		return err
	}
	return p.redis.Publish(ctx, ChannelDeliveries, payload).Err()
}

type subscriber struct {
	filter Filter
	ch     chan DeliveryUpdate
}

// Hub fans out Redis Pub/Sub delivery updates to connected SSE HTTP clients.
type Hub struct {
	mu               sync.RWMutex
	subs             map[*subscriber]struct{}
	perCredential    map[string]int
	maxSubscribers   int
	maxPerCredential int
	closed           bool
	onCount          func(int)
}

// NewHub constructs an SSE fan-out Hub. onCount (optional) tracks active subscriber count.
func NewHub(onCount func(int)) *Hub {
	return newHub(onCount, DefaultMaxSubscribers, DefaultMaxSubscribersPerCredential)
}

func newHub(onCount func(int), maxSubscribers, maxPerCredential int) *Hub {
	if maxSubscribers <= 0 {
		maxSubscribers = DefaultMaxSubscribers
	}
	if maxPerCredential <= 0 {
		maxPerCredential = DefaultMaxSubscribersPerCredential
	}
	return &Hub{
		subs:             make(map[*subscriber]struct{}),
		perCredential:    make(map[string]int),
		maxSubscribers:   maxSubscribers,
		maxPerCredential: maxPerCredential,
		onCount:          onCount,
	}
}

// Subscribe registers a subscriber without a credential bucket (used by tests and
// trusted internal callers). Global subscriber limits and shutdown still apply.
func (h *Hub) Subscribe(filter Filter) (<-chan DeliveryUpdate, func()) {
	ch, cancel, err := h.subscribe(filter, "")
	if err != nil {
		closed := make(chan DeliveryUpdate)
		close(closed)
		return closed, func() {}
	}
	return ch, cancel
}

// SubscribeForCredential registers a bounded subscriber and enforces both global
// and per-credential caps.
func (h *Hub) SubscribeForCredential(filter Filter, credentialKey string) (<-chan DeliveryUpdate, func(), error) {
	return h.subscribe(filter, credentialKey)
}

func (h *Hub) subscribe(filter Filter, credentialKey string) (<-chan DeliveryUpdate, func(), error) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil, nil, ErrHubClosed
	}
	if len(h.subs) >= h.maxSubscribers {
		h.mu.Unlock()
		return nil, nil, ErrSubscriberLimit
	}
	if credentialKey != "" && h.perCredential[credentialKey] >= h.maxPerCredential {
		h.mu.Unlock()
		return nil, nil, ErrCredentialLimit
	}

	sub := &subscriber{
		filter: filter,
		ch:     make(chan DeliveryUpdate, subscriberBuffer),
	}
	h.subs[sub] = struct{}{}
	if credentialKey != "" {
		h.perCredential[credentialKey]++
	}
	count := len(h.subs)
	h.mu.Unlock()
	h.notify(count)

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			removed := false
			count := 0
			h.mu.Lock()
			if _, ok := h.subs[sub]; ok {
				delete(h.subs, sub)
				if credentialKey != "" {
					h.perCredential[credentialKey]--
					if h.perCredential[credentialKey] <= 0 {
						delete(h.perCredential, credentialKey)
					}
				}
				close(sub.ch)
				removed = true
				count = len(h.subs)
			}
			h.mu.Unlock()
			if removed {
				h.notify(count)
			}
		})
	}
	return sub.ch, cancel, nil
}

// Close terminates all active subscriptions and rejects new subscribers. It is
// safe to call multiple times and is intended for graceful server shutdown.
func (h *Hub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	for sub := range h.subs {
		delete(h.subs, sub)
		close(sub.ch)
	}
	h.perCredential = make(map[string]int)
	h.mu.Unlock()
	h.notify(0)
}

func (h *Hub) notify(count int) {
	if h.onCount != nil {
		h.onCount(count)
	}
}

// Broadcast delivers an update to all matching subscribers, dropping frames for slow consumers.
func (h *Hub) Broadcast(update DeliveryUpdate) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return
	}
	for sub := range h.subs {
		if !sub.filter.Matches(update) {
			continue
		}
		select {
		case sub.ch <- update:
		default:
			// Slow browser client must never block Redis listener or worker fan-out.
		}
	}
}

// RunRedisListener subscribes to Redis Pub/Sub and forwards messages into the Hub until ctx cancels.
// Automatically reconnects with bounded backoff if Redis temporarily disconnects.
func (h *Hub) RunRedisListener(ctx context.Context, rdb *redis.Client) {
	if rdb == nil {
		<-ctx.Done()
		return
	}
	backoff := 250 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		pubsub := rdb.Subscribe(ctx, ChannelDeliveries)
		ch := pubsub.Channel()
		connected := true
		for connected {
			select {
			case <-ctx.Done():
				_ = pubsub.Close()
				return
			case msg, ok := <-ch:
				if !ok {
					connected = false
					break
				}
				backoff = 250 * time.Millisecond
				var update DeliveryUpdate
				if err := json.Unmarshal([]byte(msg.Payload), &update); err == nil {
					h.Broadcast(update)
				}
			}
		}
		_ = pubsub.Close()
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 5*time.Second {
				backoff *= 2
			}
		}
	}
}
