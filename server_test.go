package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type blockingStore struct {
	recordingStore
	started chan struct{}
	release chan struct{}
}

func newBlockingStore() *blockingStore {
	return &blockingStore{started: make(chan struct{}, 10), release: make(chan struct{})}
}

func (s *blockingStore) InsertGauge(ctx context.Context, rows []NumberPointRow) error {
	s.started <- struct{}{}
	select {
	case <-s.release:
		return s.recordingStore.InsertGauge(ctx, rows)
	case <-ctx.Done():
		return ctx.Err()
	}
}

var errListener = errors.New("listener failed")

// Use a stable error to verify that draining preserves the listener failure.
type failingListener struct{ *bufconn.Listener }

func (l failingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, errListener
	}
	return conn, nil
}

type runningServer struct {
	listener *bufconn.Listener
	shutdown context.CancelFunc
	done     chan error
}

func startServer(t *testing.T, store MetricsStore, maxConcurrentExports int, timeout time.Duration) *runningServer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &runningServer{listener: bufconn.Listen(1 << 20), shutdown: cancel, done: make(chan error, 1)}
	grpcServer := newGRPCServer(maxConcurrentExports)
	colmetricspb.RegisterMetricsServiceServer(grpcServer, newServer(store, 10))
	go func() { s.done <- serve(ctx, grpcServer, failingListener{s.listener}, timeout) }()
	t.Cleanup(func() {
		cancel()
		grpcServer.Stop()
	})
	return s
}

// Each client gets a separate connection to exercise the process-wide limit.
func (s *runningServer) client(t *testing.T) colmetricspb.MetricsServiceClient {
	t.Helper()
	return colmetricspb.NewMetricsServiceClient(s.connect(t))
}

func (s *runningServer) connect(t *testing.T) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return s.listener.DialContext(ctx)
		}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("creating client: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func exportGauge(ctx context.Context, client colmetricspb.MetricsServiceClient) chan error {
	result := make(chan error, 1)
	go func() {
		_, err := client.Export(ctx, exportRequest(gaugeMetric("g", numberPoint(exportTime, 1))))
		result <- err
	}()
	return result
}

func receive[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func TestServeDrainsExportsOnShutdown(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 10, time.Minute)
	result := exportGauge(t.Context(), server.client(t))
	receive(t, "insert to start", store.started)

	server.shutdown()
	select {
	case err := <-server.done:
		t.Fatalf("serve returned %v with an export in progress", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(store.release)

	if err := receive(t, "export", result); err != nil {
		t.Errorf("export in progress during shutdown: %v", err)
	}
	if err := receive(t, "serve", server.done); err != nil {
		t.Errorf("serve: %v", err)
	}
	if len(store.gauge) != 1 {
		t.Errorf("stored %d gauge points, want 1", len(store.gauge))
	}
}

func TestServeCancelsExportsAfterShutdownTimeout(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 10, 50*time.Millisecond)
	result := exportGauge(t.Context(), server.client(t))
	receive(t, "insert to start", store.started)

	server.shutdown()
	if err := receive(t, "serve", server.done); err != nil {
		t.Errorf("serve: %v", err)
	}
	if err := receive(t, "export", result); status.Code(err) != codes.Unavailable {
		t.Errorf("canceled export: error = %v, want code Unavailable", err)
	}
}

func TestServeDrainsExportsWhenListenerFails(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 10, time.Minute)
	result := exportGauge(t.Context(), server.client(t))
	receive(t, "insert to start", store.started)

	_ = server.listener.Close()
	select {
	case err := <-server.done:
		t.Fatalf("serve returned %v with an export in progress", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(store.release)

	if err := receive(t, "export", result); err != nil {
		t.Errorf("export in progress when the listener failed: %v", err)
	}
	if err := receive(t, "serve", server.done); !errors.Is(err, errListener) {
		t.Errorf("serve: error = %v, want %v", err, errListener)
	}
}

func TestServeCancelsExportsAfterListenerFailureTimeout(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 10, 50*time.Millisecond)
	result := exportGauge(t.Context(), server.client(t))
	receive(t, "insert to start", store.started)

	_ = server.listener.Close()
	if err := receive(t, "serve", server.done); !errors.Is(err, errListener) {
		t.Errorf("serve: error = %v, want %v", err, errListener)
	}
	if err := receive(t, "export", result); status.Code(err) != codes.Unavailable {
		t.Errorf("canceled export: error = %v, want code Unavailable", err)
	}
}

// slowCloseListener delays Close. gRPC closes the listener before it reports
// that the server was already stopped.
type slowCloseListener struct{ *bufconn.Listener }

func (l slowCloseListener) Close() error {
	time.Sleep(time.Second)
	return l.Listener.Close()
}

func TestServeStopsWhenCanceledBeforeStart(t *testing.T) {
	// Fake time delays the gRPC error until serve has handled the cancellation.
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		grpcServer := newGRPCServer(1)
		grpcServer.Stop() // as if shutdown won the race against Serve
		if err := serve(ctx, grpcServer, slowCloseListener{bufconn.Listen(1)}, time.Minute); err != nil {
			t.Errorf("serve: %v", err)
		}
	})
}

func TestExportEmptyResource(t *testing.T) {
	store := &recordingStore{}
	client := startServer(t, store, 1, time.Minute).client(t)
	response, err := client.Export(t.Context(), &colmetricspb.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricspb.ResourceMetrics{{}},
	})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	// OTLP requires the field to be unset when everything was accepted.
	if response.PartialSuccess != nil {
		t.Errorf("partial success = %v, want it unset", response.PartialSuccess)
	}
	if len(store.calls) != 0 {
		t.Errorf("insert calls = %v, want none", store.calls)
	}
}

func TestExportLimitSpansConnections(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 1, time.Minute)
	first := exportGauge(t.Context(), server.client(t))
	receive(t, "insert to start", store.started)

	other := server.client(t)
	if err := receive(t, "second export", exportGauge(t.Context(), other)); status.Code(err) != codes.Unavailable {
		t.Errorf("export over the limit: error = %v, want code Unavailable", err)
	}

	close(store.release)
	if err := receive(t, "first export", first); err != nil {
		t.Errorf("first export: %v", err)
	}
	if err := receive(t, "third export", exportGauge(t.Context(), other)); err != nil {
		t.Errorf("export after the slot was released: %v", err)
	}
}

func TestExportLimitQueuesOnOneConnection(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 1, time.Minute)
	client := server.client(t)
	first := exportGauge(t.Context(), client)
	receive(t, "insert to start", store.started)
	second := exportGauge(t.Context(), client)
	select {
	case err := <-second:
		t.Fatalf("second export returned %v while the first was in progress", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(store.release)
	for _, result := range []chan error{first, second} {
		if err := receive(t, "export", result); err != nil {
			t.Errorf("export: %v", err)
		}
	}
}

// A busy server is healthy: restarting it would only lose capacity.
func TestHealthCheckIgnoresExportLimit(t *testing.T) {
	store := newBlockingStore()
	server := startServer(t, store, 1, time.Minute)
	export := exportGauge(t.Context(), server.client(t))
	receive(t, "insert to start", store.started)

	client := healthpb.NewHealthClient(server.connect(t))
	for _, service := range []string{"", "opentelemetry.proto.collector.metrics.v1.MetricsService"} {
		response, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{Service: service})
		if err != nil || response.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Errorf("health of %q = %v, %v; want SERVING", service, response.GetStatus(), err)
		}
	}
	close(store.release)
	if err := receive(t, "export", export); err != nil {
		t.Errorf("export: %v", err)
	}
}

func TestHealthWatchDoesNotDelayShutdown(t *testing.T) {
	server := startServer(t, &recordingStore{}, 1, time.Minute)
	stream, err := healthpb.NewHealthClient(server.connect(t)).Watch(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatalf("starting watch: %v", err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Unimplemented {
		t.Errorf("watch: error = %v, want code Unimplemented", err)
	}
	server.shutdown()
	if err := receive(t, "serve", server.done); err != nil {
		t.Errorf("serve: %v", err)
	}
}

var exportInfo = &grpc.UnaryServerInfo{FullMethod: colmetricspb.MetricsService_Export_FullMethodName}

func TestLimitConcurrencyReleasesSlotOnPanic(t *testing.T) {
	limit := limitConcurrency(1, defaultInstruments)
	func() {
		defer func() { _ = recover() }()
		_, _ = limit(t.Context(), nil, exportInfo, func(context.Context, any) (any, error) { panic("handler") })
	}()
	_, err := limit(t.Context(), nil, exportInfo, func(context.Context, any) (any, error) { return nil, nil })
	if err != nil {
		t.Errorf("call after a panic: %v", err)
	}
}
