package broker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

var tracer = otel.Tracer("relaygrid/broker")

const (
	DefaultStreamName   = "RELAY_EVENTS"
	DefaultConsumerName = "relay-workers"
	SubjectPrefix       = "events."
	DefaultAckWait      = 15 * time.Second
	DefaultDupWindow    = 2 * time.Minute

	HeaderOutboxID       = "X-Relay-Outbox-Id"
	HeaderEventID        = "X-Relay-Event-Id"
	HeaderTenantID       = "X-Relay-Tenant-Id"
	HeaderEventType      = "X-Relay-Event-Type"
	HeaderTargetEndpoint = "X-Relay-Target-Endpoint"
	HeaderTraceparent    = "traceparent"
)

// Envelope describes the message published from the outbox relay to JetStream.
type Envelope struct {
	OutboxID         uuid.UUID
	EventID          uuid.UUID
	TenantID         uuid.UUID
	EventType        string
	TargetEndpointID *uuid.UUID
	Traceparent      string
}

// Publisher abstracts JetStream publishing so outbox relay stays decoupled from NATS internals.
type Publisher interface {
	PublishOutbox(ctx context.Context, env Envelope) error
}

// Client wraps a NATS connection and JetStream context for RelayGrid.
type Client struct {
	Conn         *nats.Conn
	JS           nats.JetStreamContext
	StreamName   string
	ConsumerName string
}

// Connect establishes a NATS connection with JetStream enabled and ensures the stream and consumer exist.
func Connect(url, streamName, consumerName string, ackWait time.Duration) (*Client, error) {
	if streamName == "" {
		streamName = DefaultStreamName
	}
	if consumerName == "" {
		consumerName = DefaultConsumerName
	}
	if ackWait <= 0 {
		ackWait = DefaultAckWait
	}
	nc, err := nats.Connect(url,
		nats.Name("relaygrid"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(500*time.Millisecond),
		nats.Timeout(5*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("connect nats: %w", err)
	}
	js, err := nc.JetStream(nats.PublishAsyncMaxPending(256))
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("init jetstream: %w", err)
	}
	c := &Client{
		Conn:         nc,
		JS:           js,
		StreamName:   streamName,
		ConsumerName: consumerName,
	}
	if err := c.EnsureTopology(ackWait); err != nil {
		nc.Close()
		return nil, err
	}
	return c, nil
}

// EnsureTopology creates the durable stream and pull consumer if they do not exist.
func (c *Client) EnsureTopology(ackWait time.Duration) error {
	if ackWait <= 0 {
		ackWait = DefaultAckWait
	}
	if _, err := c.JS.StreamInfo(c.StreamName); err != nil {
		_, err = c.JS.AddStream(&nats.StreamConfig{
			Name:       c.StreamName,
			Subjects:   []string{SubjectPrefix + ">"},
			Retention:  nats.LimitsPolicy,
			Storage:    nats.FileStorage,
			Duplicates: DefaultDupWindow,
			MaxAge:     7 * 24 * time.Hour,
		})
		if err != nil && !strings.Contains(err.Error(), "stream name already in use") {
			return fmt.Errorf("ensure jetstream stream %s: %w", c.StreamName, err)
		}
	}

	if _, err := c.JS.ConsumerInfo(c.StreamName, c.ConsumerName); err != nil {
		_, err = c.JS.AddConsumer(c.StreamName, &nats.ConsumerConfig{
			Durable:       c.ConsumerName,
			AckPolicy:     nats.AckExplicitPolicy,
			AckWait:       ackWait,
			MaxDeliver:    -1, // Retry budget is enforced authoritatively in PostgreSQL deliveries.
			MaxAckPending: 1024,
			FilterSubject: SubjectPrefix + ">",
			DeliverPolicy: nats.DeliverAllPolicy,
		})
		if err != nil && !strings.Contains(err.Error(), "consumer name already in use") {
			return fmt.Errorf("ensure jetstream consumer %s: %w", c.ConsumerName, err)
		}
	}
	return nil
}

// SubjectFor builds the JetStream subject for an event envelope.
func SubjectFor(tenantID uuid.UUID, eventType string) string {
	return SubjectPrefix + tenantID.String() + "." + eventType
}

// PublishOutbox publishes an outbox envelope with Nats-Msg-Id deduplication and W3C traceparent.
// A broker publish span is created so ingest -> outbox -> broker -> worker -> HTTP forms one trace.
func (c *Client) PublishOutbox(ctx context.Context, env Envelope) error {
	// Honor an explicitly captured producer traceparent when the caller did not
	// already restore it into ctx, then let the broker span extend that trace.
	if env.Traceparent != "" && !trace.SpanContextFromContext(ctx).IsValid() {
		carrier := propagation.MapCarrier{HeaderTraceparent: env.Traceparent}
		ctx = otel.GetTextMapPropagator().Extract(ctx, carrier)
	}
	ctx, span := tracer.Start(ctx, "broker.PublishOutbox",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination.name", SubjectFor(env.TenantID, env.EventType)),
			attribute.String("messaging.message.id", env.OutboxID.String()),
			attribute.String("relaygrid.outbox_id", env.OutboxID.String()),
			attribute.String("relaygrid.event_id", env.EventID.String()),
			attribute.String("relaygrid.event_type", env.EventType),
		),
	)
	defer span.End()

	msg := nats.NewMsg(SubjectFor(env.TenantID, env.EventType))
	msg.Header.Set(nats.MsgIdHdr, env.OutboxID.String())
	msg.Header.Set(HeaderOutboxID, env.OutboxID.String())
	msg.Header.Set(HeaderEventID, env.EventID.String())
	msg.Header.Set(HeaderTenantID, env.TenantID.String())
	msg.Header.Set(HeaderEventType, env.EventType)
	if env.TargetEndpointID != nil {
		msg.Header.Set(HeaderTargetEndpoint, env.TargetEndpointID.String())
	}

	carrier := propagation.MapCarrier{}
	if env.Traceparent != "" {
		carrier.Set(HeaderTraceparent, env.Traceparent)
	}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if tp := carrier.Get(HeaderTraceparent); tp != "" {
		msg.Header.Set(HeaderTraceparent, tp)
	}
	span.SetAttributes(attribute.String("messaging.message.traceparent", carrier.Get(HeaderTraceparent)))

	_, err := c.JS.PublishMsg(msg, nats.Context(ctx))
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("jetstream publish outbox %s: %w", env.OutboxID, err)
	}
	return nil
}

// ParseEnvelope reconstructs an Envelope from JetStream message headers.
func ParseEnvelope(msg *nats.Msg) (Envelope, error) {
	outboxID, err := uuid.Parse(msg.Header.Get(HeaderOutboxID))
	if err != nil {
		return Envelope{}, fmt.Errorf("parse %s: %w", HeaderOutboxID, err)
	}
	eventID, err := uuid.Parse(msg.Header.Get(HeaderEventID))
	if err != nil {
		return Envelope{}, fmt.Errorf("parse %s: %w", HeaderEventID, err)
	}
	tenantID, err := uuid.Parse(msg.Header.Get(HeaderTenantID))
	if err != nil {
		return Envelope{}, fmt.Errorf("parse %s: %w", HeaderTenantID, err)
	}
	eventType := msg.Header.Get(HeaderEventType)
	if eventType == "" {
		return Envelope{}, fmt.Errorf("missing %s header", HeaderEventType)
	}
	var target *uuid.UUID
	if rawTarget := msg.Header.Get(HeaderTargetEndpoint); rawTarget != "" {
		id, err := uuid.Parse(rawTarget)
		if err != nil {
			return Envelope{}, fmt.Errorf("parse %s: %w", HeaderTargetEndpoint, err)
		}
		target = &id
	}
	return Envelope{
		OutboxID:         outboxID,
		EventID:          eventID,
		TenantID:         tenantID,
		EventType:        eventType,
		TargetEndpointID: target,
		Traceparent:      msg.Header.Get(HeaderTraceparent),
	}, nil
}

// PullSubscribe binds a pull subscription to the durable consumer.
func (c *Client) PullSubscribe() (*nats.Subscription, error) {
	return c.JS.PullSubscribe(SubjectPrefix+">", c.ConsumerName, nats.Bind(c.StreamName, c.ConsumerName))
}

// Ping checks connectivity to NATS.
func (c *Client) Ping() error {
	if c == nil || c.Conn == nil {
		return fmt.Errorf("nats client not initialized")
	}
	if !c.Conn.IsConnected() {
		return fmt.Errorf("nats connection status: %s", c.Conn.Status())
	}
	return nil
}

// Close closes the underlying NATS connection.
func (c *Client) Close() {
	if c != nil && c.Conn != nil {
		c.Conn.Close()
	}
}
