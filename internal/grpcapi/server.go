package grpcapi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/mohamed2ze/RelayGrid/internal/auth"
	relayv1 "github.com/mohamed2ze/RelayGrid/internal/gen/relay/v1"
	"github.com/mohamed2ze/RelayGrid/internal/ingest"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Server implements relay.v1.IngestService.
type Server struct {
	relayv1.UnimplementedIngestServiceServer
	auth   *auth.Authenticator
	ingest *ingest.Service
}

// NewGRPCServer constructs a gRPC server instrumented with OpenTelemetry stats handling.
func NewGRPCServer(authenticator *auth.Authenticator, ingestSvc *ingest.Service) *grpc.Server {
	gs := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.MaxRecvMsgSize(512*1024),
	)
	relayv1.RegisterIngestServiceServer(gs, &Server{
		auth:   authenticator,
		ingest: ingestSvc,
	})
	return gs
}

// PublishEvent authenticates via authorization bearer metadata and persists atomically to Postgres.
func (s *Server) PublishEvent(ctx context.Context, req *relayv1.PublishEventRequest) (*relayv1.PublishEventResponse, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing metadata")
	}
	authVals := md.Get("authorization")
	if len(authVals) == 0 {
		return nil, status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	rawToken, err := auth.ExtractBearer(authVals[0])
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "invalid authorization header")
	}
	principal, err := s.auth.Authenticate(ctx, rawToken)
	if err != nil {
		if errors.Is(err, auth.ErrTenantSuspended) {
			return nil, status.Error(codes.PermissionDenied, "tenant suspended")
		}
		return nil, status.Error(codes.Unauthenticated, "invalid credentials")
	}
	if !auth.Authorize(principal, false, auth.ScopeIngest) {
		return nil, status.Error(codes.PermissionDenied, "ingest scope required")
	}

	var tp string
	if vals := md.Get("traceparent"); len(vals) > 0 {
		tp = vals[0]
	}

	res, err := s.ingest.Publish(ctx, ingest.Request{
		TenantID:       principal.TenantID,
		IdempotencyKey: strings.TrimSpace(req.GetIdempotencyKey()),
		EventType:      strings.TrimSpace(req.GetEventType()),
		Payload:        json.RawMessage(req.GetPayloadJson()),
		Traceparent:    tp,
	}, "grpc")
	if err != nil {
		switch {
		case errors.Is(err, ingest.ErrPayloadTooLarge):
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		case errors.Is(err, ingest.ErrInvalidEventType), errors.Is(err, ingest.ErrInvalidIdempotency), errors.Is(err, ingest.ErrInvalidPayload):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		default:
			return nil, status.Error(codes.Unavailable, "event persistence temporarily unavailable")
		}
	}

	return &relayv1.PublishEventResponse{
		EventId:        res.EventID.String(),
		IdempotencyKey: res.IdempotencyKey,
		Status:         res.Status,
		Deduplicated:   res.Deduplicated,
		CreatedAt:      res.CreatedAt.Format("2006-01-02T15:04:05.999999999Z07:00"),
	}, nil
}
