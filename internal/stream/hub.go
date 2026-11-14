package stream

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	ChannelDeliveries = "relaygrid:stream:deliveries"
	HeartbeatInterval = 15 * time.Second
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
	mu      sync.RWMutex
	subs    map[*subscriber]struct{}
	onCount func(int)
}

// NewHub constructs an SSE fan-out Hub. onCount (optional) tracks active subscriber count.
func NewHub(onCount func(int)) *Hub {
	return &Hub{
		subs:    make(map[*subscriber]struct{}),
		onCount: onCount,
	}
}

// Subscribe registers a bounded subscriber channel and returns an unsubscribe cleanup func.
func (h *Hub) Subscribe(filter Filter) (<-chan DeliveryUpdate, func()) {
	sub := &subscriber{
		filter: filter,
		ch:     make(chan DeliveryUpdate, 128),
	}
	h.mu.Lock()
	h.subs[sub] = struct{}{}
	count := len(h.subs)
	h.mu.Unlock()
	if h.onCount != nil {
		h.onCount(count)
	}

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subs, sub)
			count := len(h.subs)
			h.mu.Unlock()
			close(sub.ch)
			if h.onCount != nil {
				h.onCount(count)
			}
		})
	}
	return sub.ch, cancel
}

// Broadcast delivers an update to all matching subscribers, dropping frames for slow consumers.
func (h *Hub) Broadcast(update DeliveryUpdate) {
	h.mu.RLock()
	defer h.mu.RUnlock()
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
