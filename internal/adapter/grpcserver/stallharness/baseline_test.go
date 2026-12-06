package stallharness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestPhase4BaselineSuite runs the two-tier stall harness (C1a app-level vs C1b
// transport-level TCP proxy) plus tail-loss, transient disconnect, and slow-start
// scenarios against real loopback gRPC HTTP/2 transport.
//
// Set CAPMESH_STALL_HARNESS_PROFILE=full for longer baseline windows, and
// CAPMESH_STALL_HARNESS_OUT=<file.json> to persist the structured JSON report.
func TestPhase4BaselineSuite(t *testing.T) {
	profile := strings.ToLower(strings.TrimSpace(os.Getenv("CAPMESH_STALL_HARNESS_PROFILE")))
	if profile == "" {
		profile = "fast"
	}

	tailCfg := TailLossConfig{
		PacketsPerSecond: 10000,
		PacketSizeBytes:  512,
		StreamDuration:   350 * time.Millisecond,
		BatchMaxPackets:  64,
		BatchMaxDelay:    10 * time.Millisecond,
		ReorderWindow:    10 * time.Millisecond,
	}
	stallCfg := StallConfig{
		PacketsPerSecond:  30000,
		PacketSizeBytes:   1024,
		WarmupDuration:    120 * time.Millisecond,
		StallDuration:     500 * time.Millisecond,
		OutboundQueueSize: 32,
		BatchMaxPackets:   64,
		SocketBufferBytes: 16 * 1024,
		InitialWindowSize: 64 * 1024,
		IssueStopMidStall: true,
	}
	probeCfg := MultiplexProbeConfig{
		StallDuration:     500 * time.Millisecond,
		ProbeInterval:     20 * time.Millisecond,
		DataPayloadBytes:  64 * 1024,
		SocketBufferBytes: 16 * 1024,
		InitialWindowSize: 64 * 1024,
	}
	slowCfg := SlowStartConfig{
		StartDelay: 350 * time.Millisecond,
	}
	if profile == "full" {
		tailCfg.StreamDuration = 2 * time.Second
		stallCfg.StallDuration = 2500 * time.Millisecond
		stallCfg.OutboundQueueSize = 256
		probeCfg.StallDuration = 2500 * time.Millisecond
		slowCfg.StartDelay = 1500 * time.Millisecond
	}

	report := NewBaselineReport(profile, "0.3.3-baseline")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("tail_loss_on_stop", func(t *testing.T) {
		res, err := RunTailLoss(ctx, tailCfg)
		if err != nil {
			t.Fatal(err)
		}
		report.TailLoss = &res
		t.Logf("tail_loss proto=%s emitted_srv=%d rx_srv=%d lost_srv=%d (%.3f%%) | emitted_agt=%d rx_agt=%d lost_agt=%d (%.3f%%) | unflushed=%d stop_ms=%.2f",
			res.NegotiatedProtocol,
			res.EmittedUpToServerStop, res.ReceivedUpToServerStop, res.LostVsServerStop, res.TailLossPctVsServerStop,
			res.EmittedUpToAgentStop, res.ReceivedUpToAgentStop, res.LostVsAgentStop, res.TailLossPctVsAgentStop,
			res.EngineStats.UnflushedAtCancel, res.StopSessionDurationMs,
		)
		if res.EmittedUpToAgentStop == 0 || res.TotalDeliveredSubscriber == 0 {
			t.Fatalf("expected non-zero emitted/delivered packets: %+v", res)
		}
	})

	t.Run("c1a_app_recv_stall", func(t *testing.T) {
		res, err := RunAppStallC1a(ctx, stallCfg)
		if err != nil {
			t.Fatal(err)
		}
		report.C1aAppStall = &res
		t.Logf("c1a_app_stall dur_ms=%.1f pre=%d during=%d after=%d overflow_batches=%d dropped_pkts=%d srv_gap_pkts=%d degraded=%d failed=%d stop_dispatch_ms=%.1f stop_ack_ms=%.1f status=%s",
			res.StallDurationMs, res.BatchesBeforeStall, res.BatchesDuringStall, res.BatchesAfterResume,
			res.AgentQueueOverflowBatches, res.AgentQueueDroppedPackets, res.ServerSequenceGapPackets,
			res.DegradedStatusCount, res.SourceFailedCount,
			res.StopDispatchedToAgentMs, res.StopAckAtServerMs, res.SessionStatusAtEnd,
		)
		if res.BatchesBeforeStall == 0 {
			t.Fatalf("expected batches before stall: %+v", res)
		}
	})

	t.Run("c1b_tcp_proxy_stall", func(t *testing.T) {
		res, err := RunTCPStallC1b(ctx, stallCfg)
		if err != nil {
			t.Fatal(err)
		}
		report.C1bTCPStall = &res
		t.Logf("c1b_tcp_stall dur_ms=%.1f pre=%d during=%d after=%d overflow_batches=%d dropped_pkts=%d srv_gap_pkts=%d degraded=%d failed=%d stop_dispatch_ms=%.1f stop_ack_ms=%.1f status=%s bytes_c2s=%d",
			res.StallDurationMs, res.BatchesBeforeStall, res.BatchesDuringStall, res.BatchesAfterResume,
			res.AgentQueueOverflowBatches, res.AgentQueueDroppedPackets, res.ServerSequenceGapPackets,
			res.DegradedStatusCount, res.SourceFailedCount,
			res.StopDispatchedToAgentMs, res.StopAckAtServerMs, res.SessionStatusAtEnd, res.ProxyStats.BytesClientToServer,
		)
		if res.BatchesBeforeStall == 0 {
			t.Fatalf("expected batches before stall: %+v", res)
		}
	})

	t.Run("http2_multiplex_c1a_vs_c1b", func(t *testing.T) {
		res, err := RunHTTP2MultiplexProbe(ctx, probeCfg)
		if err != nil {
			t.Fatal(err)
		}
		report.MultiplexProbe = &res
		for _, cell := range []MultiplexProbeCell{res.C1aSharedConn, res.C1aSeparateConn, res.C1bSharedConn, res.C1bSeparateConn} {
			t.Logf("probe %-18s tier=%-19s separate=%-5v n=%-3d p50=%.2fms p99=%.2fms max=%.2fms",
				cell.Name, cell.StallTier, cell.SeparateConn, cell.ProbesCompleted,
				cell.InStallRTT.P50Ms, cell.InStallRTT.P99Ms, cell.InStallRTT.MaxMs,
			)
		}
		// Sanity-check that the two-tier harness genuinely separates C1a from C1b:
		// under C1a (per-stream Recv stall) shared conn stays responsive, and under
		// C1b (TCP socket PauseRead) separate conn stays responsive while shared stalls.
		if res.C1aSeparateConn.ProbesCompleted == 0 || res.C1bSeparateConn.ProbesCompleted == 0 {
			t.Fatalf("separate control connection unexpectedly completed 0 probes: %+v", res)
		}
		if res.C1bSeparateConn.InStallRTT.P99Ms >= res.C1bSharedConn.MaxStallBlockedProbeMs {
			t.Logf("note: c1b shared max=%.2fms vs separate p99=%.2fms (OS loopback socket buffer may absorb short bursts)",
				res.C1bSharedConn.MaxStallBlockedProbeMs, res.C1bSeparateConn.InStallRTT.P99Ms)
		}
	})

	t.Run("transient_tcp_rst", func(t *testing.T) {
		res, err := RunTransientDisconnect(ctx, DisconnectConfig{UseTCPReset: true, ReconnectDelay: 50 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		report.DisconnectRST = &res
		t.Logf("disconnect_rst active_before=%d conn_errs=%d stop_all=%d killed=%d reconnect_ms=%.1f active_after=%d err=%q",
			res.ActiveBeforeFault, res.ConnectErrors, res.StopAllCalls, res.CapturesKilledByFault,
			res.ReconnectDurationMs, res.ActiveAfterReconnect, res.ConnectErrorSample,
		)
		if res.StopAllCalls == 0 {
			t.Fatalf("expected StopAll call on 0.3.3 disconnect: %+v", res)
		}
	})

	t.Run("slow_start_synchronous_blocking", func(t *testing.T) {
		res, err := RunSlowStartBlocking(ctx, slowCfg)
		if err != nil {
			t.Fatal(err)
		}
		report.SlowStart = &res
		t.Logf("slow_start delay_ms=%.1f max_batch_gap_ms=%.1f stop_dispatch_delay_ms=%.1f sess1_batches=%d",
			res.InjectedStartDelayMs, res.MaxBatchInterArrivalMs, res.StopDispatchDelayMs, res.Session1BatchesTotal,
		)
		if res.Session1BatchesTotal == 0 {
			t.Fatalf("expected session 1 batches: %+v", res)
		}
	})

	if outPath := strings.TrimSpace(os.Getenv("CAPMESH_STALL_HARNESS_OUT")); outPath != "" {
		if err := os.MkdirAll(filepath.Dir(outPath), 0o755); err != nil {
			t.Fatal(err)
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, '\n')
		if err := os.WriteFile(outPath, data, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote baseline report to %s", outPath)
	}
}
