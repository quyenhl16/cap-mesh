package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	capmeshv1 "github.com/quyenhl16/cap-mesh/api/capmesh/v1"
	"github.com/quyenhl16/cap-mesh/internal/adapter/capture"
	"github.com/quyenhl16/cap-mesh/internal/adapter/envconfig"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcapi"
	"github.com/quyenhl16/cap-mesh/internal/adapter/grpcclient"
	"github.com/quyenhl16/cap-mesh/internal/adapter/kubernetes"
	logadapter "github.com/quyenhl16/cap-mesh/internal/adapter/logging"
	metricadapter "github.com/quyenhl16/cap-mesh/internal/adapter/metrics"
	"github.com/quyenhl16/cap-mesh/internal/adapter/observability"
	appagent "github.com/quyenhl16/cap-mesh/internal/application/agent"
	"github.com/quyenhl16/cap-mesh/internal/core/interfacealias"
	"google.golang.org/grpc"
)

type interfaceMappings map[string]string

func (m *interfaceMappings) String() string {
	if m == nil || len(*m) == 0 {
		return ""
	}
	values := make([]string, 0, len(*m))
	for logical, physical := range *m {
		values = append(values, logical+"="+physical)
	}
	sort.Strings(values)
	return strings.Join(values, ",")
}

func (m *interfaceMappings) Set(value string) error {
	logical, physical, ok := strings.Cut(value, "=")
	if !ok {
		return fmt.Errorf("interface mapping %q must use alias=physical format", value)
	}
	logical, err := interfacealias.Normalize(logical)
	if err != nil {
		return err
	}
	physical = strings.TrimSpace(physical)
	if physical == "" {
		return fmt.Errorf("physical interface for alias %q is empty", logical)
	}
	if *m == nil {
		*m = make(interfaceMappings)
	}
	if _, exists := (*m)[logical]; !exists && len(*m) >= interfacealias.MaxMappings {
		return fmt.Errorf("too many interface mappings: maximum is %d", interfacealias.MaxMappings)
	}
	(*m)[logical] = physical
	return nil
}

func main() {
	customInterfaces := make(interfaceMappings)
	server := flag.String("server", "127.0.0.1:18443", "capmesh-server address")
	node := flag.String("node", defaultNodeName(), "Kubernetes node name")
	flag.Var(&customInterfaces, "interface", "interface mapping alias=physical; repeat for up to 10 interfaces")
	interfaceA := flag.String("interface-a", "", "physical interface mapped to A")
	interfaceB := flag.String("interface-b", "", "physical interface mapped to B")
	interfaceC := flag.String("interface-c", "", "physical interface mapped to C")
	dumpcap := flag.String("dumpcap", "dumpcap", "dumpcap executable path")
	captureEngineMode := flag.String("capture-engine", capture.EngineAuto, "capture engine: auto, afpacket, or dumpcap")
	captureRingSize := flag.String("capture-ring-size", "64MiB", "AF_PACKET mmap ring size per capture")
	captureBlockSize := flag.String("capture-block-size", "1MiB", "AF_PACKET TPACKET_V3 block size")
	captureRingBudget := flag.String("capture-ring-budget", "512MiB", "maximum combined AF_PACKET ring memory")
	captureBlockTimeout := flag.Duration("capture-block-timeout", 10*time.Millisecond, "AF_PACKET TPACKET_V3 block retirement timeout")
	capturePollTimeout := flag.Duration("capture-poll-timeout", 10*time.Millisecond, "AF_PACKET poll timeout")
	token := flag.String("token", os.Getenv("CAPMESH_TOKEN"), "shared bearer token")
	insecureTransport := flag.Bool("insecure", false, "disable TLS (local development only)")
	caFile := flag.String("tls-ca", "", "server CA certificate")
	serverName := flag.String("tls-server-name", "", "TLS server name override")
	metricsAddress := flag.String("metrics-listen", ":19091", "Prometheus metrics listen address")
	pprofAddress := flag.String("pprof-listen", "", "pprof listen address; empty disables pprof")
	batchMaxPackets := flag.Int("batch-max-packets", 256, "maximum packets per capture batch")
	batchMaxBytes := flag.Int("batch-max-bytes", 1024*1024, "maximum captured bytes per capture batch")
	batchMaxDelay := flag.Duration("batch-max-delay", 10*time.Millisecond, "maximum time to build a capture batch")
	transportProtocol := flag.String("transport-protocol", grpcapi.ProtocolAuto, "agent transport protocol: auto or v1")
	streamMode := flag.String("stream-mode", grpcapi.StreamModeCombined, "agent stream mode: combined (default), auto, or split")
	dataSeparateConn := flag.Bool("data-separate-conn", true, "dial a separate TCP/gRPC ClientConn for ConnectData in split mode (default true per Step 3 C1b gate; requires server replicas=1 in Phase 4)")
	streamHandshakeTimeout := flag.Duration("stream-handshake-timeout", 5*time.Second, "maximum duration for AttachData -> DataAccepted handshake on ConnectData")
	dataStallTimeout := flag.Duration("data-stall-timeout", 5*time.Second, "watchdog duration with zero Send progress before entering DATA_DOWN")
	dataRecoveryTimeout := flag.Duration("data-recovery-timeout", 30*time.Second, "maximum cumulative duration in DATA_DOWN before failing active captures")
	outboundQueueSize := flag.Int("outbound-queue-size", 256, "bounded outbound data batch queue size")
	maxActiveCaptures := flag.Int("max-active-captures", grpcapi.DefaultMaxActiveCaptures, "maximum concurrent active captures across all sessions on this agent")
	commandQueueSize := flag.Int("command-queue-size", 128, "asynchronous agent control command queue size")
	controlStatusQueueSize := flag.Int("control-status-queue-size", 256, "agent control status queue size")
	controlSendTimeout := flag.Duration("control-send-timeout", 2*time.Second, "maximum caller wait on SendStatus before coalescing")
	stopFlushTimeout := flag.Duration("stop-flush-timeout", 3*time.Second, "maximum duration to flush buffered engine packets on graceful Stop")
	heartbeatInterval := flag.Duration("heartbeat-interval", 10*time.Second, "interval between agent heartbeats on Connect")
	senderStallTimeout := flag.Duration("sender-stall-timeout", 30*time.Second, "control sender non-progress timeout before reconnecting")
	captureLogInterval := flag.Duration("capture-log-interval", 10*time.Second, "interval for per-interface packet count logs; 0 disables periodic logs")
	interfacesFromKubernetes := flag.Bool("interfaces-from-kubernetes", false, "read interface mappings from Node annotations")
	if err := envconfig.Apply(flag.CommandLine, map[string]string{
		"CAPMESH_SERVER":                          "server",
		"CAPMESH_INTERFACE_A":                     "interface-a",
		"CAPMESH_INTERFACE_B":                     "interface-b",
		"CAPMESH_INTERFACE_C":                     "interface-c",
		"CAPMESH_DUMPCAP":                         "dumpcap",
		"CAPMESH_CAPTURE_ENGINE":                  "capture-engine",
		"CAPMESH_CAPTURE_RING_SIZE":               "capture-ring-size",
		"CAPMESH_CAPTURE_BLOCK_SIZE":              "capture-block-size",
		"CAPMESH_CAPTURE_RING_BUDGET":             "capture-ring-budget",
		"CAPMESH_CAPTURE_BLOCK_TIMEOUT":           "capture-block-timeout",
		"CAPMESH_CAPTURE_POLL_TIMEOUT":            "capture-poll-timeout",
		"CAPMESH_INSECURE":                        "insecure",
		"CAPMESH_TLS_CA":                          "tls-ca",
		"CAPMESH_TLS_SERVER_NAME":                 "tls-server-name",
		"CAPMESH_AGENT_METRICS_LISTEN":            "metrics-listen",
		"CAPMESH_AGENT_PPROF_LISTEN":              "pprof-listen",
		"CAPMESH_AGENT_BATCH_MAX_PACKETS":         "batch-max-packets",
		"CAPMESH_AGENT_BATCH_MAX_BYTES":           "batch-max-bytes",
		"CAPMESH_AGENT_BATCH_MAX_DELAY":           "batch-max-delay",
		"CAPMESH_AGENT_TRANSPORT_PROTOCOL":        "transport-protocol",
		"CAPMESH_AGENT_STREAM_MODE":               "stream-mode",
		"CAPMESH_AGENT_DATA_SEPARATE_CONN":        "data-separate-conn",
		"CAPMESH_AGENT_STREAM_HANDSHAKE_TIMEOUT":  "stream-handshake-timeout",
		"CAPMESH_AGENT_DATA_STALL_TIMEOUT":        "data-stall-timeout",
		"CAPMESH_AGENT_DATA_RECOVERY_TIMEOUT":     "data-recovery-timeout",
		"CAPMESH_AGENT_OUTBOUND_QUEUE_SIZE":       "outbound-queue-size",
		"CAPMESH_AGENT_MAX_ACTIVE_CAPTURES":       "max-active-captures",
		"CAPMESH_AGENT_COMMAND_QUEUE_SIZE":        "command-queue-size",
		"CAPMESH_AGENT_CONTROL_STATUS_QUEUE_SIZE": "control-status-queue-size",
		"CAPMESH_AGENT_CONTROL_SEND_TIMEOUT":      "control-send-timeout",
		"CAPMESH_AGENT_STOP_FLUSH_TIMEOUT":        "stop-flush-timeout",
		"CAPMESH_AGENT_HEARTBEAT_INTERVAL":        "heartbeat-interval",
		"CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT":  "sender-stall-timeout",
		"CAPMESH_CAPTURE_LOG_INTERVAL":            "capture-log-interval",
		"CAPMESH_INTERFACES_FROM_KUBERNETES":      "interfaces-from-kubernetes",
	}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if err := envconfig.ApplyList(flag.CommandLine, "CAPMESH_INTERFACES", "interface"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	interfaces, err := cleanInterfaces(map[string]string{"A": *interfaceA, "B": *interfaceB, "C": *interfaceC})
	if err != nil {
		logger.Error("invalid interface mapping", "error", err)
		os.Exit(2)
	}
	for logical, physical := range customInterfaces {
		interfaces[logical] = physical
	}
	if *interfacesFromKubernetes {
		annotated, err := kubernetes.InterfaceAnnotations(ctx, *node)
		if err != nil {
			logger.Error("load node interface annotations failed", "error", err)
			os.Exit(1)
		}
		for logical, physical := range annotated {
			if interfaces[logical] == "" {
				interfaces[logical] = physical
			}
		}
	}
	if len(interfaces) > interfacealias.MaxMappings {
		logger.Error("too many interface mappings", "count", len(interfaces), "maximum", interfacealias.MaxMappings)
		os.Exit(2)
	}
	if *captureLogInterval < 0 {
		logger.Error("--capture-log-interval must not be negative")
		os.Exit(2)
	}
	if *batchMaxPackets < 1 || *batchMaxBytes < 1 || *batchMaxDelay <= 0 {
		logger.Error("capture batch limits must be positive")
		os.Exit(2)
	}
	parsedTransportProtocol, err := grpcapi.ParseAgentTransportProtocol(*transportProtocol)
	if err != nil {
		logger.Error("invalid agent transport protocol", "error", err)
		os.Exit(2)
	}
	parsedStreamMode, err := grpcapi.ParseAgentStreamMode(*streamMode)
	if err != nil {
		logger.Error("invalid agent stream mode", "error", err)
		os.Exit(2)
	}
	if *streamHandshakeTimeout <= 0 || *dataStallTimeout <= 0 || *dataRecoveryTimeout <= 0 {
		logger.Error("split stream timeout flags must be positive")
		os.Exit(2)
	}
	if parsedStreamMode != grpcapi.StreamModeCombined && *dataSeparateConn {
		logger.Info("split data stream configured with separate ClientConn (Phase 4 requires capmesh-server replicas=1 when data_endpoint is empty)", "stream_mode", parsedStreamMode)
	}
	if *outboundQueueSize < 1 || *maxActiveCaptures < 1 || *commandQueueSize < 1 || *controlStatusQueueSize < 1 {
		logger.Error("agent queue and capture limit flags must be positive")
		os.Exit(2)
	}
	if *heartbeatInterval <= 0 || *controlSendTimeout <= 0 || *stopFlushTimeout <= 0 || *senderStallTimeout <= 0 {
		logger.Error("agent timeout and heartbeat interval flags must be positive")
		os.Exit(2)
	}
	transportLimits := grpcapi.DefaultTransportLimits()
	transportLimits.MaxActiveCaptures = uint32(*maxActiveCaptures)
	if err := grpcapi.ValidateBatchConfigAgainstLimits(*batchMaxPackets, *batchMaxBytes, transportLimits); err != nil {
		logger.Error("capture batch limits exceed transport bounds", "error", err)
		os.Exit(2)
	}
	ringSize, err := capture.ParseByteSize(*captureRingSize)
	if err != nil {
		logger.Error("invalid capture ring size", "error", err)
		os.Exit(2)
	}
	blockSize, err := capture.ParseByteSize(*captureBlockSize)
	if err != nil {
		logger.Error("invalid capture block size", "error", err)
		os.Exit(2)
	}
	ringBudgetSize, err := capture.ParseByteSize(*captureRingBudget)
	if err != nil {
		logger.Error("invalid capture ring budget", "error", err)
		os.Exit(2)
	}
	maximumInt := int64(^uint(0) >> 1)
	if ringSize > maximumInt || blockSize > maximumInt {
		logger.Error("capture ring configuration exceeds platform integer size")
		os.Exit(2)
	}
	afpacketConfig := capture.DefaultAFPacketConfig()
	afpacketConfig.RingSize = int(ringSize)
	afpacketConfig.BlockSize = int(blockSize)
	afpacketConfig.BlockTimeout = *captureBlockTimeout
	afpacketConfig.PollTimeout = *capturePollTimeout
	if err := afpacketConfig.Validate(); err != nil {
		logger.Error("invalid AF_PACKET configuration", "error", err)
		os.Exit(2)
	}
	ringBudget, err := capture.NewRingBudget(ringBudgetSize)
	if err != nil {
		logger.Error("invalid AF_PACKET ring budget", "error", err)
		os.Exit(2)
	}

	reporter := grpcclient.NewReporterWithConfig(grpcclient.ReporterConfig{
		OutboundQueueSize:  *outboundQueueSize,
		MaxActiveCaptures:  *maxActiveCaptures,
		StatusQueueSize:    *controlStatusQueueSize,
		ControlSendTimeout: *controlSendTimeout,
	})
	registry := prometheus.NewRegistry()
	observability.RegisterRuntimeCollectors(registry)
	agentMetrics := metricadapter.NewAgent(registry, reporter)
	reporter.SetMetrics(agentMetrics)
	afpacketEngine, err := capture.NewAFPacket(afpacketConfig, capture.NewDumpcapFilterCompiler(*dumpcap), ringBudget, agentMetrics)
	if err != nil {
		logger.Error("create AF_PACKET capture engine failed", "error", err)
		os.Exit(2)
	}
	selectedEngine, err := capture.SelectEngine(*captureEngineMode, afpacketEngine, capture.Dumpcap{Binary: *dumpcap, Logger: logger, Metrics: agentMetrics}, agentMetrics)
	if err != nil {
		logger.Error("select capture engine failed", "error", err)
		os.Exit(2)
	}
	engine := metricadapter.NewCaptureEngine(selectedEngine, agentMetrics)
	progressLogger := logadapter.NewCaptureProgress(logger)
	service := appagent.NewService(*node, interfaces, engine, agentMetrics, progressLogger, *batchMaxPackets, *batchMaxDelay, *captureLogInterval)
	service.SetBatchMaxBytes(*batchMaxBytes)
	service.SetStopFlushTimeout(*stopFlushTimeout)
	service.SetMetrics(agentMetrics)
	service.SetPodInterfaceResolver(capture.IPRouteResolver{Binary: "ip"})
	executor := appagent.NewCommandExecutor(service, *commandQueueSize, agentMetrics)
	defer executor.Close()
	metricsServer := &http.Server{Addr: *metricsAddress, Handler: promhttp.HandlerFor(registry, promhttp.HandlerOpts{}), ReadHeaderTimeout: 5 * time.Second}
	go func() {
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

	config := grpcclient.DialConfig{
		Address:          *server,
		Insecure:         *insecureTransport,
		CAFile:           *caFile,
		ServerName:       *serverName,
		Token:            *token,
		KeepaliveTime:    30 * time.Second,
		KeepaliveTimeout: 10 * time.Second,
	}
	for ctx.Err() == nil {
		controlGenCtx, controlGenCancel := context.WithCancel(context.Background())
		stopWatch := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				// On SIGTERM, hold ConnectData open up to min(shutdownTimeout, STOP_DRAIN_TIMEOUT=5s)
				// until in-flight SourceBarriers receive SourceBarrierAck (Rv3-19a).
				if reporter.InflightBarriers() > 0 {
					waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
					_ = reporter.WaitInflightBarriers(waitCtx)
					waitCancel()
				}
				controlGenCancel()
			case <-stopWatch:
			}
		}()
		connection, err := grpcclient.Dial(config)
		if err == nil {
			transport := grpcclient.NewAgentTransport(connection, reporter, *token)
			_ = transport.SetProtocolMode(parsedTransportProtocol)
			_ = transport.SetStreamMode(parsedStreamMode)
			transport.SetLimits(transportLimits)
			transport.SetHeartbeatInterval(*heartbeatInterval)
			transport.SetSenderStallTimeout(*senderStallTimeout)
			transport.SetHandshakeTimeout(*streamHandshakeTimeout)
			transport.SetDataStallTimeout(*dataStallTimeout)
			transport.SetDataRecoveryTimeout(*dataRecoveryTimeout)
			transport.OnDataRecoveryTimeout(func() {
				logger.Warn("ConnectData recovery deadline expired; failing active captures while keeping Connect alive", "timeout", *dataRecoveryTimeout)
				service.FailAllWithReason("data_recovery_timeout")
			})
			if *dataSeparateConn {
				transport.SetDataDialer(func(_ context.Context, endpoint string) (*grpc.ClientConn, error) {
					dataCfg := config
					if endpoint != "" {
						dataCfg.Address = endpoint
					}
					return grpcclient.Dial(dataCfg)
				})
			}
			transport.SetMetrics(agentMetrics)
			err = transport.Connect(controlGenCtx, *node, interfaces, func(command *capmeshv1.AgentCommand) error {
				if start := command.GetStart(); start != nil {
					return executor.EnqueueStart(controlGenCtx, appagent.StartRequest{
						SessionID:         start.GetSessionId(),
						LogicalInterface:  start.GetLogicalInterface(),
						Filter:            start.GetFilter(),
						Snaplen:           start.GetSnaplen(),
						Source:            grpcapi.CaptureSourceFromProto(start.GetSource()),
						CommandID:         start.GetCommandId(),
						CaptureGeneration: start.GetCaptureGeneration(),
					})
				}
				if stop := command.GetStop(); stop != nil {
					return executor.EnqueueStop(controlGenCtx, stop.GetSessionId(), stop.GetSourceId(), stop.GetCommandId(), stop.GetCaptureGeneration())
				}
				return nil
			})
			_ = connection.Close()
		}
		close(stopWatch)
		controlGenCancel()
		service.StopAll()
		executor.Reset()
		if ctx.Err() != nil {
			break
		}
		agentMetrics.StreamReconnect()
		logger.Warn("agent connection lost; retrying", "error", err)
		select {
		case <-time.After(2 * time.Second):
		case <-ctx.Done():
		}
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if reporter.InflightBarriers() > 0 {
		_ = reporter.WaitInflightBarriers(shutdownCtx)
	}
	_ = metricsServer.Shutdown(shutdownCtx)
	if pprofServer != nil {
		_ = pprofServer.Shutdown(shutdownCtx)
	}
}

func defaultNodeName() string {
	if value := os.Getenv("NODE_NAME"); value != "" {
		return value
	}
	value, _ := os.Hostname()
	return value
}

func cleanInterfaces(input map[string]string) (map[string]string, error) {
	out := make(map[string]string)
	for logical, physical := range input {
		if value := strings.TrimSpace(physical); value != "" {
			canonical, err := interfacealias.Normalize(logical)
			if err != nil {
				return nil, err
			}
			out[canonical] = value
		}
	}
	if len(out) > interfacealias.MaxMappings {
		return nil, fmt.Errorf("too many interface mappings: got %d, maximum is %d", len(out), interfacealias.MaxMappings)
	}
	return out, nil
}
