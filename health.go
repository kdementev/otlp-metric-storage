package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

const healthCheckTimeout = 3 * time.Second

// healthServer reports whether the process accepts calls. It does not check
// ClickHouse: taking every instance out of service during an outage would only
// replace a retryable status with failed connections.
type healthServer struct{ *health.Server }

func newHealthServer() healthServer {
	server := health.NewServer()
	server.SetServingStatus(colmetricspb.MetricsService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	return healthServer{server}
}

// Watch is unsupported because open streams would delay every shutdown until
// the timeout. gRPC clients treat Unimplemented as healthy.
func (healthServer) Watch(*healthpb.HealthCheckRequest, healthpb.Health_WatchServer) error {
	return status.Error(codes.Unimplemented, "watching health is not supported")
}

// checkHealth returns an error unless the server at addr accepts exports. It
// lets the container image, which has no shell or other tools, probe itself.
func checkHealth(ctx context.Context, addr string) (err error) {
	ctx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
	defer cancel()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("checking health: %w", err)
	}
	defer func() { err = errors.Join(err, conn.Close()) }()

	response, err := healthpb.NewHealthClient(conn).Check(ctx,
		&healthpb.HealthCheckRequest{Service: colmetricspb.MetricsService_ServiceDesc.ServiceName})
	if err != nil {
		return fmt.Errorf("checking health: %w", err)
	}
	if got := response.GetStatus(); got != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("server is %s", got)
	}
	return nil
}
