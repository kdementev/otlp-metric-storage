package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc/filters"
	"go.opentelemetry.io/contrib/processors/minsev"
	colmetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

var (
	listenAddr            = flag.String("listenAddr", "localhost:4317", "The listen address")
	maxReceiveMessageSize = flag.Int("maxReceiveMessageSize", 16777216, "The max message size in bytes the server can receive")
	maxConcurrentExports  = flag.Int("maxConcurrentExports", 128, "The max number of exports processed at once; ClickHouse connections are limited to twice this number")
	seriesCacheSize       = flag.Int("seriesCacheSize", defaultSeriesCacheSize, "The number of series per cache generation; two generations are kept, at about 80 bytes per series")
	shutdownTimeout       = flag.Duration("shutdownTimeout", 20*time.Second, "How long to wait for exports in progress on shutdown before canceling them")
	clickhouseAddr        = flag.String("clickhouseAddr", "localhost:9000", "The ClickHouse native protocol address")
	clickhouseDatabase    = flag.String("clickhouseDatabase", "default", "The ClickHouse database, which must exist")
	clickhouseUser        = flag.String("clickhouseUser", "default", "The ClickHouse user; set the password in CLICKHOUSE_PASSWORD")
	healthCheck           = flag.Bool("healthCheck", false, "Check the health of the server running at -listenAddr, then exit")
)

const name = "dash0.com/otlp-log-processor-backend"

const (
	// Gauge and sum inserts can each hold a connection during the same export.
	connsPerExport      = 2
	otelShutdownTimeout = 5 * time.Second
)

var logger = otelslog.NewLogger(name)

var logLevel minsev.Severity

func init() {
	flag.TextVar(&logLevel, "logLevel", minsev.SeverityInfo, "The lowest severity to log: DEBUG, INFO, WARN or ERROR")
}

func main() {
	if err := run(); err != nil {
		// The OpenTelemetry logger may already be shut down.
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() (err error) {
	flag.Parse()
	if *healthCheck {
		return checkHealth(context.Background(), *listenAddr)
	}
	if *maxConcurrentExports < 1 {
		return fmt.Errorf("-maxConcurrentExports must be at least 1, got %d", *maxConcurrentExports)
	}
	if *seriesCacheSize < 1 {
		return fmt.Errorf("-seriesCacheSize must be at least 1, got %d", *seriesCacheSize)
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	// A second signal should terminate the process immediately.
	context.AfterFunc(ctx, stopSignals)

	otelShutdown, err := setupOTelSDK(ctx, logLevel)
	if err != nil {
		return err
	}
	defer func() {
		// A shutdown signal cancels ctx before telemetry can flush.
		flushCtx, cancel := context.WithTimeout(context.Background(), otelShutdownTimeout)
		defer cancel()
		err = errors.Join(err, otelShutdown(flushCtx))
	}()

	// Records logged before the SDK is set up are dropped.
	slog.SetDefault(logger)
	slog.Info("Starting application",
		slog.String("listenAddr", *listenAddr),
		slog.String("clickhouseAddr", *clickhouseAddr),
		slog.String("clickhouseDatabase", *clickhouseDatabase),
		slog.Int("maxConcurrentExports", *maxConcurrentExports),
		slog.Int("seriesCacheSize", *seriesCacheSize))

	store, err := openMetricsStore(ctx, ClickHouseConfig{
		Addr:     *clickhouseAddr,
		Database: *clickhouseDatabase,
		Username: *clickhouseUser,
		Password: os.Getenv("CLICKHOUSE_PASSWORD"),
		MaxConns: connsPerExport * *maxConcurrentExports,
	})
	if err != nil {
		slog.Error("Opening metrics store failed", slog.Any("error", err))
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()

	slog.Debug("Starting listener", slog.String("listenAddr", *listenAddr))
	listener, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		return err
	}

	grpcServer := newGRPCServer(*maxConcurrentExports,
		grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(filters.Not(filters.HealthCheck())))),
		grpc.MaxRecvMsgSize(*maxReceiveMessageSize),
		grpc.Creds(insecure.NewCredentials()),
	)
	colmetricspb.RegisterMetricsServiceServer(grpcServer, newServer(*listenAddr, store, *seriesCacheSize))

	return serve(ctx, grpcServer, listener, *shutdownTimeout)
}

func openMetricsStore(ctx context.Context, cfg ClickHouseConfig) (*ClickHouseMetricsStore, error) {
	store, err := NewClickHouseMetricsStore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := store.CreateTables(ctx); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	if err := store.CheckSchema(ctx); err != nil {
		return nil, errors.Join(err, store.Close())
	}
	return store, nil
}

// newGRPCServer limits concurrent exports across all connections and answers
// health checks. MaxConcurrentStreams alone applies per connection.
func newGRPCServer(maxConcurrentExports int, opts ...grpc.ServerOption) *grpc.Server {
	server := grpc.NewServer(append(opts,
		grpc.MaxConcurrentStreams(uint32(maxConcurrentExports)),
		grpc.ChainUnaryInterceptor(limitConcurrency(maxConcurrentExports, defaultInstruments)),
	)...)
	healthpb.RegisterHealthServer(server, newHealthServer())
	return server
}

// limitConcurrency rejects excess exports with a retryable status. Queuing them
// would retain each decoded request in memory. Other calls are not limited, so
// a busy server still answers health checks.
func limitConcurrency(limit int, instruments *instruments) grpc.UnaryServerInterceptor {
	slots := make(chan struct{}, limit)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != colmetricspb.MetricsService_Export_FullMethodName {
			return handler(ctx, req)
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			return handler(ctx, req)
		default:
			instruments.exportsRefused.Add(ctx, 1)
			return nil, status.Error(codes.Unavailable, "too many concurrent exports")
		}
	}
}

// serve runs until ctx is canceled or the listener fails, then drains exports,
// canceling them after timeout. No handler is running when it returns, so the
// caller can close the store.
func serve(ctx context.Context, grpcServer *grpc.Server, listener net.Listener, timeout time.Duration) error {
	serveErr := make(chan error, 1)
	go func() { serveErr <- grpcServer.Serve(listener) }()
	slog.Info("Accepting exports", slog.String("addr", listener.Addr().String()))

	select {
	case err := <-serveErr:
		// Open connections can outlive the listener, with exports in progress.
		slog.Error("Accepting connections failed", slog.Any("error", err))
		drain(grpcServer, timeout)
		return err
	case <-ctx.Done():
	}

	drain(grpcServer, timeout)
	// Serve reports ErrServerStopped if the signal came before it started.
	if err := <-serveErr; !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

func drain(grpcServer *grpc.Server, timeout time.Duration) {
	slog.Info("Shutting down, waiting for exports in progress", slog.Duration("timeout", timeout))
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		grpcServer.GracefulStop()
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-drained:
		slog.Info("All exports finished")
	case <-timer.C:
		slog.Warn("Shutdown timeout reached, canceling exports in progress")
		grpcServer.Stop()
		// Stop cancels RPCs. GracefulStop still waits for handlers to return.
		<-drained
	}
}
