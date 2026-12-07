package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/envconfig"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcserver"
	"github.com/quyenhl16/cap-mesh/internal/adapter/kubernetes"
	"github.com/quyenhl16/cap-mesh/internal/adapter/logrecording"
	"github.com/quyenhl16/cap-mesh/internal/adapter/memory"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/adapter/observability"
	"github.com/quyenhl16/cap-mesh/internal/adapter/recording"
	"github.com/quyenhl16/cap-mesh/internal/adapter/storageio"
	appcontinuous "github.com/quyenhl16/cap-mesh/internal/application/continuous"
	applogcapture "github.com/quyenhl16/cap-mesh/internal/application/logcapture"
	appsession "github.com/quyenhl16/cap-mesh/internal/application/session"
	appstream "github.com/quyenhl16/cap-mesh/internal/application/stream"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

func main() {
	listenAddress := flag.String("listen", ":18443", "gRPC listen address")
	metricsAddress := flag.String("metrics-listen", ":19090", "Prometheus metrics listen address")
	pprofAddress := flag.String("pprof-listen", "", "pprof listen address; empty disables pprof")
	metricsSampleEvery := flag.Uint64("metrics-sample-every", 1024, "sample one in every N packets for per-packet latency metrics")
	rebatchMaxPackets := flag.Int("rebatch-max-packets", 256, "maximum packets per batch emitted after reorder")
	rebatchMaxBytes := flag.Int("rebatch-max-bytes", 1024*1024, "maximum captured bytes per batch emitted after reorder")
	rebatchMaxDelay := flag.Duration("rebatch-max-delay", 10*time.Millisecond, "maximum additional delay used to coalesce reordered packets")
	packedTransportEnabled := flag.Bool("packed-transport", true, "enable packed transport protocol v2 for compatible agents")
	splitStreamEnabled := flag.Bool("split-stream", false, "enable Phase 4B split control/data stream negotiation (Connect + ConnectData; requires replicas=1)")
	token := flag.String("token", os.Getenv("CAPMESH_TOKEN"), "shared bearer token")
	adminToken := flag.String("admin-token", os.Getenv("CAPMESH_ADMIN_TOKEN"), "bearer token allowed to create, view, and stop sessions")
	viewerToken := flag.String("viewer-token", os.Getenv("CAPMESH_VIEWER_TOKEN"), "bearer token allowed to view sessions and packets")
	agentToken := flag.String("agent-token", os.Getenv("CAPMESH_AGENT_TOKEN"), "bearer token allowed to connect agents")
	tlsCert := flag.String("tls-cert", "", "TLS certificate file")
	tlsKey := flag.String("tls-key", "", "TLS private key file")
	subscriberQueue := flag.Int("subscriber-queue-size", 256, "per-subscriber immutable batch queue size")
	recordDirectory := flag.String("record-dir", "", "directory for server-side PCAPNG recordings; empty disables recording")
	recordSegmentSize := flag.String("record-segment-size", "10MiB", "maximum size of each PCAPNG segment; 0 disables rotation")
	recordMaxSessionSize := flag.String("record-max-session-size", "10GiB", "maximum total recording size per session; 0 means unlimited")
	recordMaxNormalTotal := flag.String("record-max-normal-total-size", "50GiB", "maximum total size of normal session recording directories; 0 disables the limit")
	recordQueueSize := flag.Int("record-queue-size", 256, "batch queue size for each session recorder and workload log pipeline")
	recordWriteBufferSize := flag.String("record-write-buffer-size", "256KiB", "PCAPNG writer bufio size for server-side capture recordings")
	recordFlushMaxPackets := flag.Int("record-flush-max-packets", 4096, "maximum packets written before flushing PCAPNG writer buffers")
	recordFlushInterval := flag.Duration("record-flush-interval", time.Second, "maximum interval before flushing PCAPNG writer buffers")
	recordSyncInterval := flag.Duration("record-sync-interval", 10*time.Second, "periodic fsync interval for active recording segments")
	recordDropPageCache := flag.Bool("record-drop-page-cache", false, "call posix_fadvise(FADV_DONTNEED) on Linux after fsync during segment finalize")
	recordMaxActiveSessions := flag.Int("record-max-active-sessions", 8, "maximum concurrent active capture recordings; 0 disables the limit")
	recordMaxMemory := flag.String("record-max-memory-bytes", "128MiB", "conservative memory admission budget across active recordings; 0 disables the limit")
	recordQueueMaxBytes := flag.String("record-queue-max-bytes", "64MiB", "maximum retained backing bytes per recording queue; 0 disables byte capping")
	recordMaxSegments := flag.Int("record-max-segments", 4096, "maximum finalized segments tracked per recording manifest; 0 disables the cap")
	recordMinFreeBytes := flag.String("record-min-free-bytes", "1GiB", "minimum available filesystem bytes required by the cached statfs guard; 0 disables")
	recordMinFreeInodes := flag.Uint64("record-min-free-inodes", 10000, "minimum available filesystem inodes required by the cached statfs guard (Linux); 0 disables")
	recordMaxSpoolSize := flag.String("record-max-spool-size", "0", "best-effort total spool usage stop threshold across the record root; 0 disables")
	recordGuardInterval := flag.Duration("record-guard-interval", 2*time.Second, "refresh interval for cached statfs guard (max staleness = 3x interval)")
	recordAccountingInterval := flag.Duration("record-accounting-interval", 30*time.Second, "refresh interval for background root spool accounting")
	workloadReconcileInterval := flag.Duration("workload-reconcile-interval", 5*time.Second, "interval for reconciling workload pods and Calico endpoints")
	agentHeartbeatTimeout := flag.Duration("agent-heartbeat-timeout", 30*time.Second, "expire idle agent connections after this duration without activity")
	stopDrainTimeout := flag.Duration("stop-drain-timeout", 5*time.Second, "maximum parallel drain wait across agents during StopSession")
	if err := envconfig.Apply(flag.CommandLine, map[string]string{
		"CAPMESH_SERVER_LISTEN":                   "listen",
		"CAPMESH_SERVER_METRICS_LISTEN":           "metrics-listen",
		"CAPMESH_SERVER_PPROF_LISTEN":             "pprof-listen",
		"CAPMESH_METRICS_SAMPLE_EVERY":            "metrics-sample-every",
		"CAPMESH_SERVER_REBATCH_MAX_PACKETS":      "rebatch-max-packets",
		"CAPMESH_SERVER_REBATCH_MAX_BYTES":        "rebatch-max-bytes",
		"CAPMESH_SERVER_REBATCH_MAX_DELAY":        "rebatch-max-delay",
		"CAPMESH_SERVER_PACKED_TRANSPORT_ENABLED": "packed-transport",
		"CAPMESH_SERVER_SPLIT_STREAM_ENABLED":     "split-stream",
		"CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT":  "agent-heartbeat-timeout",
		"CAPMESH_SERVER_STOP_DRAIN_TIMEOUT":       "stop-drain-timeout",
		"CAPMESH_TLS_CERT":                        "tls-cert",
		"CAPMESH_TLS_KEY":                         "tls-key",
		"CAPMESH_SUBSCRIBER_QUEUE_SIZE":           "subscriber-queue-size",
		"CAPMESH_RECORD_DIR":                      "record-dir",
		"CAPMESH_RECORD_SEGMENT_SIZE":             "record-segment-size",
		"CAPMESH_RECORD_MAX_SESSION_SIZE":         "record-max-session-size",
		"CAPMESH_RECORD_MAX_NORMAL_TOTAL_SIZE":    "record-max-normal-total-size",
		"CAPMESH_RECORD_QUEUE_SIZE":               "record-queue-size",
		"CAPMESH_RECORD_WRITE_BUFFER_SIZE":        "record-write-buffer-size",
		"CAPMESH_RECORD_FLUSH_MAX_PACKETS":        "record-flush-max-packets",
		"CAPMESH_RECORD_FLUSH_INTERVAL":           "record-flush-interval",
		"CAPMESH_RECORD_SYNC_INTERVAL":            "record-sync-interval",
		"CAPMESH_RECORD_DROP_PAGE_CACHE":          "record-drop-page-cache",
		"CAPMESH_RECORD_MAX_ACTIVE_SESSIONS":      "record-max-active-sessions",
		"CAPMESH_RECORD_MAX_MEMORY_BYTES":         "record-max-memory-bytes",
		"CAPMESH_RECORD_QUEUE_MAX_BYTES":          "record-queue-max-bytes",
		"CAPMESH_RECORD_MAX_SEGMENTS":             "record-max-segments",
		"CAPMESH_RECORD_MIN_FREE_BYTES":           "record-min-free-bytes",
		"CAPMESH_RECORD_MIN_FREE_INODES":          "record-min-free-inodes",
		"CAPMESH_RECORD_MAX_SPOOL_SIZE":           "record-max-spool-size",
		"CAPMESH_RECORD_GUARD_INTERVAL":           "record-guard-interval",
		"CAPMESH_RECORD_ACCOUNTING_INTERVAL":      "record-accounting-interval",
		"CAPMESH_WORKLOAD_RECONCILE_INTERVAL":     "workload-reconcile-interval",
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if *metricsSampleEvery < 1 {
		logger.Error("--metrics-sample-every must be positive")
		os.Exit(2)
	}
	if *rebatchMaxPackets < 1 || *rebatchMaxBytes < 1 || *rebatchMaxDelay < 0 {
		logger.Error("server rebatch limits must be positive and delay must not be negative")
		os.Exit(2)
	}
	if *subscriberQueue < 1 {
		logger.Error("--subscriber-queue-size must be positive")
		os.Exit(2)
	}
	var segmentSize, maxSessionSize, maxNormalTotal int64
	var writeBufferSize, maxRecordMemory, queueMaxBytes, minFreeBytes, maxSpoolSize int64
	var err error
	if *recordDirectory != "" {
		segmentSize, err = recording.ParseSize(*recordSegmentSize)
		if err != nil {
			logger.Error("invalid --record-segment-size", "error", err)
			os.Exit(2)
		}
		maxSessionSize, err = recording.ParseSize(*recordMaxSessionSize)
		if err != nil {
			logger.Error("invalid --record-max-session-size", "error", err)
			os.Exit(2)
		}
		maxNormalTotal, err = recording.ParseSize(*recordMaxNormalTotal)
		if err != nil {
			logger.Error("invalid --record-max-normal-total-size", "error", err)
			os.Exit(2)
		}
		writeBufferSize, err = recording.ParseSize(*recordWriteBufferSize)
		if err != nil || writeBufferSize < 1 {
			logger.Error("invalid --record-write-buffer-size", "error", err)
			os.Exit(2)
		}
		maxRecordMemory, err = recording.ParseSize(*recordMaxMemory)
		if err != nil {
			logger.Error("invalid --record-max-memory-bytes", "error", err)
			os.Exit(2)
		}
		queueMaxBytes, err = recording.ParseSize(*recordQueueMaxBytes)
		if err != nil {
			logger.Error("invalid --record-queue-max-bytes", "error", err)
			os.Exit(2)
		}
		minFreeBytes, err = recording.ParseSize(*recordMinFreeBytes)
		if err != nil {
			logger.Error("invalid --record-min-free-bytes", "error", err)
			os.Exit(2)
		}
		maxSpoolSize, err = recording.ParseSize(*recordMaxSpoolSize)
		if err != nil {
			logger.Error("invalid --record-max-spool-size", "error", err)
			os.Exit(2)
		}
		if *recordQueueSize < 1 || *recordFlushMaxPackets < 1 || *recordFlushInterval <= 0 || *recordSyncInterval <= 0 {
			logger.Error("record queue size, flush packet count, flush interval, and sync interval must be positive")
			os.Exit(2)
		}
		if *recordMaxActiveSessions < 0 || *recordMaxSegments < 0 || *recordGuardInterval <= 0 || *recordAccountingInterval <= 0 {
			logger.Error("invalid recording admission or guard settings")
			os.Exit(2)
		}
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	listener, err := net.Listen("tcp", *listenAddress)
	if err != nil {
		logger.Error("listen failed", "error", err)
		os.Exit(1)
	}

	registry := prometheus.NewRegistry()
	observability.RegisterRuntimeCollectors(registry)
	serverMetrics := metricadapter.NewServerWithSampling(registry, *metricsSampleEvery)
	packetService := appstream.NewServiceWithRebatch(serverMetrics, appstream.RebatchConfig{MaxPackets: *rebatchMaxPackets, MaxBytes: *rebatchMaxBytes, MaxDelay: *rebatchMaxDelay})
	if *agentHeartbeatTimeout <= 0 || *stopDrainTimeout <= 0 {
		logger.Error("--agent-heartbeat-timeout and --stop-drain-timeout must be positive")
		os.Exit(2)
	}
	agents := grpcserver.NewAgentRegistry()
	agents.SetMetrics(serverMetrics)
	agents.StartWatchdog(ctx, *agentHeartbeatTimeout)
	var spoolLock *storageio.SpoolLock
	var captureRecorder ports.CaptureRecorder
	var recorderManager *recording.Manager
	if *recordDirectory != "" {
		if !storageio.PlatformDurabilitySupported() {
			logger.Warn("platform storage durability is limited", "detail", storageio.PlatformDurabilityNote())
		}
		spoolLock, err = storageio.AcquireSpoolLock(*recordDirectory)
		if err != nil {
			logger.Error("acquire spool root lock failed", "directory", *recordDirectory, "error", err)
			os.Exit(1)
		}
		defer func() {
			if closeErr := spoolLock.Close(); closeErr != nil {
				logger.Error("release spool root lock failed", "path", spoolLock.Path(), "error", closeErr)
			}
		}()
		logger.Info("acquired exclusive spool root lock", "path", spoolLock.Path())
		recordingMetrics := recording.NewMetrics(registry)
		packetService.SetOnArenaDetach(recordingMetrics.ObserveArenaDetach)
		recorderManager, err = recording.NewManager(recording.Config{
			Directory:          *recordDirectory,
			SegmentSize:        segmentSize,
			MaxSessionSize:     maxSessionSize,
			MaxNormalTotal:     maxNormalTotal,
			QueueSize:          *recordQueueSize,
			WriteBufferSize:    int(writeBufferSize),
			FlushMaxPackets:    *recordFlushMaxPackets,
			FlushInterval:      *recordFlushInterval,
			SyncInterval:       *recordSyncInterval,
			DropPageCache:      *recordDropPageCache,
			MaxActiveSessions:  *recordMaxActiveSessions,
			MaxMemoryBytes:     maxRecordMemory,
			QueueMaxBytes:      queueMaxBytes,
			MaxSegments:        *recordMaxSegments,
			MinFreeBytes:       minFreeBytes,
			MinFreeInodes:      *recordMinFreeInodes,
			MaxSpoolSize:       maxSpoolSize,
			GuardInterval:      *recordGuardInterval,
			AccountingInterval: *recordAccountingInterval,
		}, packetService, logger, recordingMetrics)
		if err != nil {
			logger.Error("initialize capture recording failed", "error", err)
			os.Exit(1)
		}
		if reconcileErr := recorderManager.ReconcileStartup(context.Background()); reconcileErr != nil {
			logger.Warn("reconcile prior storage delete intents encountered errors", "error", reconcileErr)
		}
		captureRecorder = recorderManager
		logger.Info("server-side capture recording enabled", "directory", *recordDirectory, "segment_size", segmentSize, "max_session_size", maxSessionSize, "max_normal_total_size", maxNormalTotal, "queue_size", *recordQueueSize, "write_buffer_size", writeBufferSize, "flush_max_packets", *recordFlushMaxPackets, "flush_interval", *recordFlushInterval, "sync_interval", *recordSyncInterval, "drop_page_cache", *recordDropPageCache, "max_active_sessions", *recordMaxActiveSessions, "max_memory_bytes", maxRecordMemory, "queue_max_bytes", queueMaxBytes, "max_segments", *recordMaxSegments, "min_free_bytes", minFreeBytes, "min_free_inodes", *recordMinFreeInodes, "max_spool_size", maxSpoolSize)
	}
	sessions := appsession.NewService(memory.NewSessionRepository(), agents, packetService, captureRecorder, *subscriberQueue)
	sessions.SetStopDrainTimeout(*stopDrainTimeout)
	sessions.SetPhase4Metrics(serverMetrics)
	if *workloadReconcileInterval <= 0 {
		logger.Error("--workload-reconcile-interval must be positive")
		os.Exit(2)
	}
	workloadResolver := kubernetes.NewWorkloadResolver()
	sessions.SetWorkloadResolver(workloadResolver, *workloadReconcileInterval)
	continuousCapture := appcontinuous.NewService(sessions, recorderManager, recorderManager != nil)
	if recorderManager != nil {
		recorderManager.OnComplete(continuousCapture.RecordingCompleted)
	}
	var workloadLogCapture *applogcapture.Service
	var logFactory *logrecording.Factory
	if *recordDirectory != "" {
		logMetrics := logrecording.NewMetrics(registry)
		var factoryErr error
		logFactory, factoryErr = logrecording.NewFactory(logrecording.Config{Directory: *recordDirectory, SegmentSize: segmentSize, MaxRetainedSize: maxSessionSize, SyncInterval: 10 * time.Second}, logger, logMetrics)
		if factoryErr != nil {
			logger.Error("initialize workload log recording failed", "error", factoryErr)
			os.Exit(1)
		}
		workloadLogCapture = applogcapture.NewService(workloadResolver, logFactory, applogcapture.Config{ReconcileInterval: *workloadReconcileInterval, QueueSize: *recordQueueSize, SegmentSize: segmentSize, MaxRetainedSize: maxSessionSize}, logger, logMetrics)
	}
	if recorderManager != nil {
		recoverable, recoveryErr := recorderManager.RecoverableSessions()
		if recoveryErr != nil {
			logger.Error("scan capture recovery metadata failed", "error", recoveryErr)
		}
		for _, persisted := range recoverable {
			restored, restoreErr := sessions.Restore(context.Background(), persisted)
			if restoreErr != nil {
				logger.Error("restore capture session failed", "session_id", persisted.ID, "error", restoreErr)
				continue
			}
			if restored.Mode == domain.SessionModeContinuous {
				if restoreErr := continuousCapture.Restore(restored); restoreErr != nil {
					logger.Error("restore continuous capture state failed", "session_id", restored.ID, "error", restoreErr)
					continue
				}
			}
			logger.Info("capture session restored", "session_id", restored.ID, "mode", restored.Mode)
		}
	}
	if logFactory != nil && workloadLogCapture != nil {
		runs, recoveryErr := logFactory.RecoverableRuns()
		if recoveryErr != nil {
			logger.Error("scan workload log recovery metadata failed", "error", recoveryErr)
		}
		if len(runs) > 0 {
			if restored, restoreErr := workloadLogCapture.Restore(context.Background(), runs[0]); restoreErr != nil {
				logger.Error("restore workload log capture failed", "run_id", runs[0].RunID, "error", restoreErr)
			} else {
				logger.Info("workload log capture restored", "run_id", restored.RunID)
			}
			for _, stale := range runs[1:] {
				if err := logFactory.SetRunDesiredState(stale.RunID, "STOPPED"); err != nil {
					logger.Error("disable stale workload log recovery state failed", "run_id", stale.RunID, "error", err)
				}
			}
		}
	}
	agents.OnConnect(func(node string) {
		logger.Info("reconciling sessions after agent connect", "node", node)
		sessions.AgentConnected(context.Background(), node)
	})
	agents.OnDisconnect(func(node string) {
		if ctx.Err() != nil {
			logger.Info("ignoring agent disconnect during server shutdown", "node", node)
			return
		}
		logger.Warn("marking sessions after agent disconnect", "node", node)
		sessions.AgentDisconnected(context.Background(), node)
	})
	agents.OnDataDown(func(node string) {
		if ctx.Err() != nil {
			return
		}
		logger.Warn("agent data stream dropped into DATA_DOWN", "node", node)
		sessions.AgentDataDown(context.Background(), node)
	})
	agents.OnDataRecovered(func(node string) {
		if ctx.Err() != nil {
			return
		}
		logger.Info("agent data stream recovered from CONTROL_ONLY_DEGRADED", "node", node)
		sessions.AgentDataRecovered(context.Background(), node)
	})

	auth := grpcserver.AuthConfig{SharedToken: *token, AdminToken: *adminToken, ViewerToken: *viewerToken, AgentToken: *agentToken}
	if *token == "" && *adminToken == "" && *viewerToken == "" && *agentToken == "" {
		logger.Warn("authentication is disabled; use only for local development")
	}
	serverTransportLimits := grpcapi.DefaultTransportLimits()
	options := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(int(serverTransportLimits.MaxEncodedBytes)),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			Time:    30 * time.Second,
			Timeout: 10 * time.Second,
		}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.UnaryInterceptor(grpcserver.UnaryAuth(auth)),
		grpc.StreamInterceptor(grpcserver.StreamAuth(auth)),
	}
	if (*tlsCert == "") != (*tlsKey == "") {
		logger.Error("both --tls-cert and --tls-key are required")
		os.Exit(2)
	}
	if *tlsCert != "" {
		certificate, err := tls.LoadX509KeyPair(*tlsCert, *tlsKey)
		if err != nil {
			logger.Error("load TLS certificate failed", "error", err)
			os.Exit(1)
		}
		options = append(options, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{certificate}, MinVersion: tls.VersionTLS12})))
	} else {
		logger.Warn("gRPC is running without TLS; use only for local development")
	}
	grpcServer := grpc.NewServer(options...)
	agentServer := grpcserver.NewAgentServer(agents, packetService, logger)
	agentServer.SetPackedTransportEnabled(*packedTransportEnabled)
	agentServer.SetSplitStreamEnabled(*splitStreamEnabled)
	agentServer.SetTransportLimits(serverTransportLimits)
	agentServer.SetMetrics(serverMetrics)
	agentServer.OnCaptureStatus(sessions.CaptureStatus)
	agentServer.OnSourceBarrier(sessions.SourceBarrier)
	capmeshv1.RegisterAgentServiceServer(grpcServer, agentServer)
	captureServer := grpcserver.NewCaptureServer(sessions, packetService, logger)
	captureServer.SetContinuousCapture(continuousCapture)
	captureServer.SetAgentRegistry(agents)
	captureServer.SetWorkloadLogCapture(workloadLogCapture)
	if recorderManager != nil {
		captureServer.SetSessionRecordingCatalog(recorderManager)
	}
	capmeshv1.RegisterCaptureServiceServer(grpcServer, captureServer)

	metricsServer := &http.Server{Addr: *metricsAddress, Handler: promhttp.HandlerFor(registry, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("metrics server listening", "address", *metricsAddress)
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("metrics server failed", "error", err)
			cancel()
		}
	}()
	var pprofServer *http.Server
	if *pprofAddress != "" {
		pprofServer = observability.NewPprofServer(*pprofAddress)
		go func() {
			logger.Info("pprof server listening", "address", *pprofAddress)
			if err := pprofServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("pprof server failed", "error", err)
				cancel()
			}
		}()
	}
	go func() {
		logger.Info("gRPC server listening", "address", *listenAddress)
		if err := grpcServer.Serve(listener); err != nil {
			logger.Error("gRPC server failed", "error", err)
			cancel()
		}
	}()
	<-ctx.Done()
	logger.Info("server shutting down")
	graceful := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(graceful)
	}()
	select {
	case <-graceful:
	case <-time.After(5 * time.Second):
		logger.Warn("forcing gRPC shutdown after grace period")
		grpcServer.Stop()
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = metricsServer.Shutdown(shutdownCtx)
	if pprofServer != nil {
		_ = pprofServer.Shutdown(shutdownCtx)
	}
	var logStop, recStop func(context.Context) error
	if workloadLogCapture != nil {
		logStop = workloadLogCapture.Shutdown
	}
	if recorderManager != nil {
		recStop = recorderManager.Shutdown
	}
	// Run storage shutdowns concurrently so worst-case total drain (5s gRPC +
	// 5s HTTP + 15s storage = 25s) stays well within terminationGracePeriodSeconds (45s).
	shutdownStorageParallel(15*time.Second, logStop, recStop, logger)
}

func shutdownStorageParallel(timeout time.Duration, logStop, recStop func(context.Context) error, logger *slog.Logger) {
	var wg sync.WaitGroup
	run := func(name string, fn func(context.Context) error) {
		if fn == nil {
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			if err := fn(ctx); err != nil && logger != nil {
				logger.Error(name+" shutdown failed", "error", err)
			}
		}()
	}
	run("workload log capture", logStop)
	run("capture recording", recStop)
	wg.Wait()
}
