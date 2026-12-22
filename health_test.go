package main

import (
	"net"
	"testing"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestCheckHealth(t *testing.T) {
	notServing := grpc.NewServer()
	status := health.NewServer()
	status.SetServingStatus(colmetricspb.MetricsService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_NOT_SERVING)
	healthpb.RegisterHealthServer(notServing, status)

	tests := map[string]struct {
		server  *grpc.Server // nil: nothing listens
		healthy bool
	}{
		"serving":      {newGRPCServer(1), true},
		"not serving":  {notServing, false},
		"not started":  {nil, false},
		"other server": {grpc.NewServer(), false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listening: %v", err)
			}
			if tt.server == nil {
				_ = listener.Close()
			} else {
				go func() { _ = tt.server.Serve(listener) }()
				defer tt.server.Stop()
			}
			if err := checkHealth(t.Context(), listener.Addr().String()); (err == nil) != tt.healthy {
				t.Errorf("checkHealth error = %v, want healthy = %v", err, tt.healthy)
			}
		})
	}
}
