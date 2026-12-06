package metrics

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/quyenhl16/cap-mesh/internal/core/domain"
	"github.com/quyenhl16/cap-mesh/internal/core/ports"
)

type Agent struct {
	inner               ports.AgentReporter
	captured            prometheus.Counter
	dropped             prometheus.Counter
	captureErrors       prometheus.Counter
	captureQueueDepth   prometheus.Gauge
	captureQueueCap     prometheus.Gauge
	sent                prometheus.Counter
	batches             prometheus.Counter
	batchPackets        prometheus.Histogram
	batchBytes          prometheus.Histogram
	batchAge            prometheus.Histogram
	batchFlushes        *prometheus.CounterVec
	streamErrors        prometheus.Counter
	streamReconnects    prometheus.Counter
	transportDuration   *prometheus.HistogramVec
	transportMessages   *prometheus.CounterVec
	capturedBytes       prometheus.Counter
	outboundQueueDepth  prometheus.Gauge
	outboundQueueCap    prometheus.Gauge
	outboundOverflows   prometheus.Counter
	outboundDropped     prometheus.Counter
	outboundDisconnects prometheus.Counter
	captureEngines      *prometheus.CounterVec
	captureFallbacks    *prometheus.CounterVec
	afpacketPackets     prometheus.Counter
	afpacketDrops       prometheus.Counter
	afpacketFreezes     prometheus.Counter
	afpacketPolls       prometheus.Counter
	afpacketRingBytes       prometheus.Gauge
	afpacketActiveRings     prometheus.Gauge
	dumpcapChildCPU         prometheus.Counter
	dumpcapActive           prometheus.Gauge
	transportProtocol       *prometheus.GaugeVec
	transportSelections     *prometheus.CounterVec
	transportBatches        *prometheus.CounterVec
	transportPackets        *prometheus.CounterVec
	transportPackDuration   *prometheus.HistogramVec
	transportEncodedBytes   *prometheus.HistogramVec
	transportErrors         *prometheus.CounterVec
	transportDroppedBatches *prometheus.CounterVec
	transportDroppedPackets *prometheus.CounterVec
	transportSourceFailures prometheus.Counter
	streamState             *prometheus.GaugeVec
	heartbeatRTT            *prometheus.HistogramVec
	activeCaptures          prometheus.Gauge
	commandQueueDepth       prometheus.Gauge
	commandExecDuration     *prometheus.HistogramVec
	controlStatusCoalesced  prometheus.Counter
	outboundDropsByReason   *prometheus.CounterVec
	dataAttachDuration      prometheus.Histogram
	dataDownTransitions     *prometheus.CounterVec
	dataRecoveryDuration    prometheus.Histogram
}

func NewAgent(registerer prometheus.Registerer, inner ports.AgentReporter) *Agent {
	a := &Agent{
		inner:               inner,
		captured:            prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_packets_captured_total", Help: "Packets read from the capture engine."}),
		dropped:             prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_packets_dropped_total", Help: "Packets reported dropped by the capture engine when statistics are available."}),
		captureErrors:       prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_capture_errors_total", Help: "Errors reported by the capture engine."}),
		captureQueueDepth:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_capture_queue_depth", Help: "Immutable batches waiting between the capture engine and agent pipeline."}),
		captureQueueCap:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_capture_queue_capacity", Help: "Capacity of the bounded queue between the capture engine and agent pipeline."}),
		sent:                prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_packets_sent_total", Help: "Packets accepted by the outbound agent reporter."}),
		batches:             prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_batches_sent_total", Help: "Packet batches accepted by the outbound agent reporter."}),
		batchPackets:        prometheus.NewHistogram(prometheus.HistogramOpts{Name: "capmesh_agent_batch_packets", Help: "Packets per agent batch.", Buckets: prometheus.ExponentialBuckets(1, 2, 11)}),
		batchBytes:          prometheus.NewHistogram(prometheus.HistogramOpts{Name: "capmesh_agent_batch_bytes", Help: "Captured bytes per agent batch.", Buckets: prometheus.ExponentialBuckets(1024, 2, 13)}),
		batchAge:            prometheus.NewHistogram(prometheus.HistogramOpts{Name: "capmesh_agent_batch_age_seconds", Help: "Time from the first packet entering a batch until the batch is flushed.", Buckets: prometheus.ExponentialBuckets(10e-6, 2, 18)}),
		batchFlushes:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_batch_flush_total", Help: "Agent batches flushed by reason."}, []string{"reason"}),
		streamErrors:        prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_stream_errors_total", Help: "Errors queueing or sending agent stream messages."}),
		streamReconnects:    prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_stream_reconnects_total", Help: "Agent stream connections that ended and required reconnecting."}),
		transportDuration:   prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "capmesh_agent_grpc_send_duration_seconds", Help: "Time spent sending messages on the agent gRPC stream.", Buckets: prometheus.ExponentialBuckets(10e-6, 2, 18)}, []string{"type"}),
		transportMessages:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_grpc_messages_total", Help: "Messages sent on the agent gRPC stream."}, []string{"type", "result"}),
		capturedBytes:       prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_capture_bytes_total", Help: "Captured packet bytes."}),
		outboundQueueDepth:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_outbound_queue_depth", Help: "Batches and status messages waiting for the gRPC stream."}),
		outboundQueueCap:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_outbound_queue_capacity", Help: "Capacity of the bounded gRPC outbound queue."}),
		outboundOverflows:   prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_outbound_queue_overflows_total", Help: "Capture batches dropped because the bounded gRPC outbound queue was full."}),
		outboundDropped:     prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_outbound_dropped_packets_total", Help: "Packets dropped because the bounded gRPC outbound queue was full."}),
		outboundDisconnects: prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_outbound_disconnect_dropped_batches_total", Help: "Queued capture batches discarded when the gRPC stream disconnected."}),
		captureEngines:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_capture_engine_selections_total", Help: "Capture sessions started by backend."}, []string{"engine"}),
		captureFallbacks:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_capture_engine_fallbacks_total", Help: "Automatic fallbacks from AF_PACKET to dumpcap."}, []string{"reason"}),
		afpacketPackets:     prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_afpacket_socket_packets_total", Help: "Packets reported by AF_PACKET socket statistics."}),
		afpacketDrops:       prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_afpacket_socket_drops_total", Help: "Packets dropped by AF_PACKET sockets."}),
		afpacketFreezes:     prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_afpacket_queue_freezes_total", Help: "TPACKET_V3 queue freeze events."}),
		afpacketPolls:       prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_afpacket_polls_total", Help: "Blocking poll calls made by AF_PACKET readers."}),
		afpacketRingBytes:       prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_afpacket_ring_bytes", Help: "Total mmap ring bytes held by active AF_PACKET captures."}),
		afpacketActiveRings:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_afpacket_active_rings", Help: "Number of active AF_PACKET mmap rings."}),
		dumpcapChildCPU:         prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_dumpcap_child_cpu_seconds_total", Help: "Cumulative user and system CPU seconds consumed by reaped dumpcap child processes."}),
		dumpcapActive:           prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_dumpcap_active", Help: "Number of running dumpcap child processes awaiting reap and CPU accounting."}),
		transportProtocol:       prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "capmesh_agent_transport_protocol", Help: "Active agent transport protocol (1 when active, 0 otherwise)."}, []string{"protocol"}),
		transportSelections:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_transport_selections_total", Help: "Agent transport protocol selections by protocol."}, []string{"protocol"}),
		transportBatches:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_transport_batches_sent_total", Help: "Packet batches sent on the agent gRPC stream by transport protocol."}, []string{"protocol"}),
		transportPackets:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_transport_packets_sent_total", Help: "Packets sent on the agent gRPC stream by transport protocol."}, []string{"protocol"}),
		transportPackDuration:   prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "capmesh_agent_transport_pack_duration_seconds", Help: "Sampled time spent encoding packet batches by transport protocol.", Buckets: prometheus.ExponentialBuckets(1e-6, 2, 18)}, []string{"protocol"}),
		transportEncodedBytes:   prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "capmesh_agent_transport_encoded_bytes", Help: "Sampled encoded AgentMessage byte size by transport protocol.", Buckets: prometheus.ExponentialBuckets(256, 2, 16)}, []string{"protocol"}),
		transportErrors:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_transport_errors_total", Help: "Agent transport encoding, validation, or status errors by stage and reason."}, []string{"stage", "reason"}),
		transportDroppedBatches: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_transport_dropped_batches_total", Help: "Agent packet batches dropped or uncertain due to transport errors by reason."}, []string{"reason"}),
		transportDroppedPackets: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_transport_dropped_packets_total", Help: "Agent packets dropped or uncertain due to transport errors by reason."}, []string{"reason"}),
		transportSourceFailures: prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_transport_source_failures_total", Help: "Capture sources failed due to local sender encoding or limit errors."}),
		streamState:             prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "capmesh_agent_stream_state", Help: "Active agent gRPC stream state (1=up, 0=down)."}, []string{"stream", "mode"}),
		heartbeatRTT:            prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "capmesh_agent_heartbeat_rtt_seconds", Help: "Monotonic agent heartbeat round-trip latency measured via HeartbeatAck.", Buckets: prometheus.ExponentialBuckets(100e-6, 2, 18)}, []string{"mode"}),
		activeCaptures:          prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_active_captures", Help: "Current number of active captures holding marker slots on this agent."}),
		commandQueueDepth:       prometheus.NewGauge(prometheus.GaugeOpts{Name: "capmesh_agent_command_queue_depth", Help: "Pending control commands queued in the asynchronous agent executor."}),
		commandExecDuration:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "capmesh_agent_command_exec_duration_seconds", Help: "Duration of asynchronous Start/Stop command execution on the agent.", Buckets: prometheus.ExponentialBuckets(100e-6, 2, 18)}, []string{"kind"}),
		controlStatusCoalesced:  prometheus.NewCounter(prometheus.CounterOpts{Name: "capmesh_agent_control_status_coalesced_total", Help: "Control status messages coalesced via statusWake while r.statuses was full."}),
		outboundDropsByReason:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_outbound_drops_by_reason_total", Help: "Outbound packets dropped on the agent by low-cardinality reason."}, []string{"reason"}),
		dataAttachDuration:      prometheus.NewHistogram(prometheus.HistogramOpts{Name: "capmesh_agent_data_attach_duration_seconds", Help: "Monotonic duration from opening ConnectData (including separate dial) to receiving DataAccepted.", Buckets: prometheus.ExponentialBuckets(100e-6, 2, 18)}),
		dataDownTransitions:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "capmesh_agent_data_down_transitions_total", Help: "Transitions from READY_SPLIT to DATA_DOWN by low-cardinality reason."}, []string{"reason"}),
		dataRecoveryDuration:    prometheus.NewHistogram(prometheus.HistogramOpts{Name: "capmesh_agent_data_recovery_duration_seconds", Help: "Monotonic duration spent in DATA_DOWN until ConnectData reattach succeeded.", Buckets: prometheus.ExponentialBuckets(1e-3, 2, 18)}),
	}
	registerer.MustRegister(a.captured, a.dropped, a.captureErrors, a.captureQueueDepth, a.captureQueueCap, a.sent, a.batches, a.batchPackets, a.batchBytes, a.batchAge, a.batchFlushes, a.streamErrors, a.streamReconnects, a.transportDuration, a.transportMessages, a.capturedBytes, a.outboundQueueDepth, a.outboundQueueCap, a.outboundOverflows, a.outboundDropped, a.outboundDisconnects, a.captureEngines, a.captureFallbacks, a.afpacketPackets, a.afpacketDrops, a.afpacketFreezes, a.afpacketPolls, a.afpacketRingBytes, a.afpacketActiveRings, a.dumpcapChildCPU, a.dumpcapActive, a.transportProtocol, a.transportSelections, a.transportBatches, a.transportPackets, a.transportPackDuration, a.transportEncodedBytes, a.transportErrors, a.transportDroppedBatches, a.transportDroppedPackets, a.transportSourceFailures, a.streamState, a.heartbeatRTT, a.activeCaptures, a.commandQueueDepth, a.commandExecDuration, a.controlStatusCoalesced, a.outboundDropsByReason, a.dataAttachDuration, a.dataDownTransitions, a.dataRecoveryDuration)
	return a
}

func (a *Agent) ObserveCaptured(packet domain.Packet) {
	a.captured.Inc()
	a.capturedBytes.Add(float64(packet.CapturedLength))
}

func (a *Agent) ObserveBatch(packets, bytes int, age time.Duration, reason string) {
	a.batchPackets.Observe(float64(packets))
	a.batchBytes.Observe(float64(bytes))
	a.batchAge.Observe(age.Seconds())
	a.batchFlushes.WithLabelValues(reason).Inc()
}

func (a *Agent) SendBatch(ctx context.Context, batch domain.PacketBatch) error {
	err := a.inner.SendBatch(ctx, batch)
	if errors.Is(err, ports.ErrBatchDropped) {
		a.outboundOverflows.Inc()
		a.outboundDropped.Add(float64(len(batch.Packets)))
		return err
	}
	if errors.Is(err, ports.ErrQueueFull) {
		a.outboundOverflows.Inc()
		a.outboundDropped.Add(float64(len(batch.Packets)))
		return nil
	}
	if err != nil {
		a.streamErrors.Inc()
		return err
	}
	a.batches.Inc()
	a.sent.Add(float64(len(batch.Packets)))
	return nil
}

func (a *Agent) SendStatus(ctx context.Context, sessionID, sourceID, state, message string) error {
	err := a.inner.SendStatus(ctx, sessionID, sourceID, state, message)
	if err != nil {
		a.streamErrors.Inc()
		a.transportErrors.WithLabelValues("status_send", "send_failed").Inc()
	}
	return err
}

func (a *Agent) AcquireMarkerSlot() bool {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.AcquireMarkerSlot()
	}
	return true
}

func (a *Agent) ReleaseMarkerSlot() {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		lc.ReleaseMarkerSlot()
	}
}

func (a *Agent) WatchSourceGeneration(sessionID, sourceID string, captureGen uint64) (uint64, <-chan error, func()) {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.WatchSourceGeneration(sessionID, sourceID, captureGen)
	}
	return a.WatchSourceErrors(sessionID, sourceID)
}

func (a *Agent) SendStatusEvent(ctx context.Context, event ports.CaptureStatusEvent) error {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		err := lc.SendStatusEvent(ctx, event)
		if err != nil {
			a.streamErrors.Inc()
			a.transportErrors.WithLabelValues("status_send", "send_failed").Inc()
		}
		return err
	}
	return a.SendStatus(ctx, event.SessionID, event.SourceID, event.State, event.Error)
}

func (a *Agent) EnqueueDrainMarker(event ports.CaptureStatusEvent) bool {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.EnqueueDrainMarker(event)
	}
	_ = a.SendStatus(context.Background(), event.SessionID, event.SourceID, event.State, event.Error)
	return true
}

func (a *Agent) SourceDroppedPackets(sessionID, sourceID string, captureGen uint64) uint64 {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.SourceDroppedPackets(sessionID, sourceID, captureGen)
	}
	return 0
}

func (a *Agent) ClearSourceState(sessionID, sourceID string, captureGen uint64) {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		lc.ClearSourceState(sessionID, sourceID, captureGen)
	}
}

func (a *Agent) StreamMode() string {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.StreamMode()
	}
	return "combined"
}

func (a *Agent) IsDataDown() bool {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.IsDataDown()
	}
	return false
}

func (a *Agent) IsControlOnlyDegraded() bool {
	if lc, ok := a.inner.(ports.AgentLifecycleReporter); ok {
		return lc.IsControlOnlyDegraded()
	}
	return false
}

func (a *Agent) ObserveDataAttachDuration(d time.Duration) {
	a.dataAttachDuration.Observe(d.Seconds())
}

func (a *Agent) ObserveDataDownTransition(reason string) {
	a.dataDownTransitions.WithLabelValues(reason).Inc()
}

func (a *Agent) ObserveDataRecoveryDuration(d time.Duration) {
	a.dataRecoveryDuration.Observe(d.Seconds())
}

func (a *Agent) ObserveStreamState(stream, mode string, up bool) {
	val := 0.0
	if up {
		val = 1.0
	}
	a.streamState.WithLabelValues(stream, mode).Set(val)
}

func (a *Agent) ObserveHeartbeatRTT(mode string, rtt time.Duration) {
	a.heartbeatRTT.WithLabelValues(mode).Observe(rtt.Seconds())
}

func (a *Agent) ObserveActiveCaptures(count int) {
	a.activeCaptures.Set(float64(count))
}

func (a *Agent) ObserveCommandQueueDepth(depth int) {
	a.commandQueueDepth.Set(float64(depth))
}

func (a *Agent) ObserveCommandExecDuration(kind string, duration time.Duration) {
	a.commandExecDuration.WithLabelValues(kind).Observe(duration.Seconds())
}

func (a *Agent) ObserveControlStatusCoalesced() {
	a.controlStatusCoalesced.Inc()
}

func (a *Agent) ObserveOutboundDropByReason(reason string, packets int) {
	if packets > 0 {
		a.outboundDropsByReason.WithLabelValues(reason).Add(float64(packets))
	}
}

func (a *Agent) WatchSourceErrors(sessionID, sourceID string) (uint64, <-chan error, func()) {
	if observer, ok := a.inner.(ports.SourceErrorObserver); ok {
		return observer.WatchSourceErrors(sessionID, sourceID)
	}
	return 0, nil, func() {}
}

func (a *Agent) ValidateSourceLimits(maxPackets, maxBytes int, source domain.CaptureSource) error {
	if observer, ok := a.inner.(ports.SourceErrorObserver); ok {
		return observer.ValidateSourceLimits(maxPackets, maxBytes, source)
	}
	return nil
}

func (a *Agent) ObserveTransportProtocol(protocol string) {
	a.transportProtocol.WithLabelValues("v1").Set(0)
	a.transportProtocol.WithLabelValues("v2").Set(0)
	a.transportProtocol.WithLabelValues(protocol).Set(1)
	a.transportSelections.WithLabelValues(protocol).Inc()
}

func (a *Agent) ResetTransportProtocol() {
	a.transportProtocol.WithLabelValues("v1").Set(0)
	a.transportProtocol.WithLabelValues("v2").Set(0)
}

func (a *Agent) ObserveTransportBatchSent(protocol string, packets int, encodedBytes int, packDuration time.Duration, sampled bool) {
	a.transportBatches.WithLabelValues(protocol).Inc()
	a.transportPackets.WithLabelValues(protocol).Add(float64(packets))
	if sampled {
		a.transportPackDuration.WithLabelValues(protocol).Observe(packDuration.Seconds())
		if encodedBytes > 0 {
			a.transportEncodedBytes.WithLabelValues(protocol).Observe(float64(encodedBytes))
		}
	}
}

func (a *Agent) ObserveTransportError(stage, reason string) {
	a.transportErrors.WithLabelValues(stage, reason).Inc()
}

func (a *Agent) ObserveTransportDrop(reason string, packets int) {
	a.transportDroppedBatches.WithLabelValues(reason).Inc()
	a.transportDroppedPackets.WithLabelValues(reason).Add(float64(packets))
}

func (a *Agent) ObserveTransportSourceFailure() {
	a.transportSourceFailures.Inc()
}

func (a *Agent) ObserveTransportSend(messageType string, duration time.Duration, err error) {
	result := "success"
	if err != nil {
		result = "error"
		a.streamErrors.Inc()
	}
	a.transportDuration.WithLabelValues(messageType).Observe(duration.Seconds())
	a.transportMessages.WithLabelValues(messageType, result).Inc()
}

func (a *Agent) StreamReconnect() { a.streamReconnects.Inc() }

func (a *Agent) ObserveOutboundQueue(depth, capacity int) {
	a.outboundQueueDepth.Set(float64(depth))
	a.outboundQueueCap.Set(float64(capacity))
}

func (a *Agent) ObserveOutboundDiscard(packets int) {
	a.outboundDisconnects.Inc()
	a.outboundDropped.Add(float64(packets))
}

func (a *Agent) CaptureEngineSelected(engine string) {
	a.captureEngines.WithLabelValues(engine).Inc()
}

func (a *Agent) CaptureEngineFallback(reason string) {
	a.captureFallbacks.WithLabelValues(reason).Inc()
}

func (a *Agent) AFPacketRingOpened(bytes int) {
	a.afpacketActiveRings.Inc()
	a.afpacketRingBytes.Add(float64(bytes))
}

func (a *Agent) AFPacketRingClosed(bytes int) {
	a.afpacketActiveRings.Dec()
	a.afpacketRingBytes.Sub(float64(bytes))
}

func (a *Agent) ObserveAFPacketStats(packets, drops, freezes, polls uint64) {
	a.afpacketPackets.Add(float64(packets))
	a.afpacketDrops.Add(float64(drops))
	a.dropped.Add(float64(drops))
	a.afpacketFreezes.Add(float64(freezes))
	a.afpacketPolls.Add(float64(polls))
}

func (a *Agent) DumpcapStarted() {
	a.dumpcapActive.Inc()
}

// DumpcapExited records child CPU time BEFORE decrementing dumpcapActive so
// any scraper observing capmesh_agent_dumpcap_active == 0 is guaranteed to see
// the reaped process CPU already accounted in dumpcap_child_cpu_seconds_total.
func (a *Agent) DumpcapExited(cpuSeconds float64) {
	if cpuSeconds > 0 {
		a.dumpcapChildCPU.Add(cpuSeconds)
	}
	a.dumpcapActive.Dec()
}

type CaptureEngine struct {
	inner   ports.CaptureEngine
	metrics *Agent
}

func NewCaptureEngine(inner ports.CaptureEngine, metrics *Agent) *CaptureEngine {
	return &CaptureEngine{inner: inner, metrics: metrics}
}

func (e *CaptureEngine) Capture(ctx context.Context, request ports.CaptureRequest) (<-chan domain.CapturedBatch, <-chan error, error) {
	in, captureErrors, err := e.inner.Capture(ctx, request)
	if err != nil {
		e.metrics.captureErrors.Inc()
		return nil, nil, err
	}
	out := make(chan domain.CapturedBatch, 16)
	errorsOut := make(chan error, 1)
	e.metrics.captureQueueCap.Set(float64(cap(out)))
	go func() {
		defer close(out)
		defer close(errorsOut)
		defer e.metrics.captureQueueDepth.Set(0)
		batches := in
		errorsChannel := captureErrors
		for batches != nil || errorsChannel != nil {
			select {
			case batch, ok := <-batches:
				if !ok {
					batches = nil
					continue
				}
				for _, packet := range batch.Packets {
					e.metrics.ObserveCaptured(packet)
				}
				select {
				case out <- batch:
					e.metrics.captureQueueDepth.Set(float64(len(out)))
				case <-ctx.Done():
					return
				}
			case captureError, ok := <-errorsChannel:
				if !ok {
					errorsChannel = nil
					continue
				}
				if captureError != nil {
					e.metrics.captureErrors.Inc()
				}
				select {
				case errorsOut <- captureError:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, errorsOut, nil
}
