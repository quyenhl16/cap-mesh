package benchmark

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"time"
)

const ResultSchemaVersion = 2

type Environment struct {
	Hostname     string   `json:"hostname"`
	RunnerNode   string   `json:"runnerNode,omitempty"`
	CaptureNodes []string `json:"captureNodes,omitempty"`
	GOOS         string   `json:"goos"`
	GOARCH       string   `json:"goarch"`
	GoVersion    string   `json:"goVersion"`
	CPUs         int      `json:"cpus"`
	GOMAXPROCS   int      `json:"gomaxprocs"`
}

type ResultConfig struct {
	CaptureDisabled        bool          `json:"captureDisabled,omitempty"`
	ReceiverControl        string        `json:"receiverControl,omitempty"`
	StreamWait             time.Duration `json:"streamWait,omitempty"`
	RPCTimeout             time.Duration `json:"rpcTimeout,omitempty"`
	Scenario               string        `json:"scenario"`
	Server                 string        `json:"server"`
	Receiver               string        `json:"receiver"`
	TargetNamespace        string        `json:"targetNamespace"`
	TargetKind             string        `json:"targetKind"`
	TargetName             string        `json:"targetName"`
	PacketSize             int           `json:"packetSizeBytes"`
	PacketRate             int           `json:"requestedPacketsPerSecond"`
	Duration               time.Duration `json:"duration"`
	Warmup                 time.Duration `json:"warmup"`
	Settle                 time.Duration `json:"settle"`
	Drain                  time.Duration `json:"drain"`
	Subscribers            int           `json:"subscribers"`
	SlowSubscriber         int           `json:"slowSubscriber,omitempty"`
	SubscriberReadDelay    time.Duration `json:"subscriberReadDelay,omitempty"`
	IndependentSubscribers bool          `json:"independentSubscribers,omitempty"`
	RequireIsolatedServer  bool          `json:"requireIsolatedServer,omitempty"`
	SubscriberPCAPNGDir    string        `json:"subscriberPcapngDir,omitempty"`
	Snaplen                uint32        `json:"snaplen"`
	ReorderWindow          time.Duration `json:"reorderWindow"`
	MaxLossPercent         float64       `json:"maxLossPercent"`
	MaxP99Latency          time.Duration `json:"maxP99Latency"`
}

type ResultMetrics struct {
	ReceiverDelivery       *DeliveryMetrics `json:"receiverDelivery,omitempty"`
	PacketsSent            uint64           `json:"packetsSent"`
	PacketsCaptured        uint64           `json:"packetsCaptured"`
	PacketsLost            uint64           `json:"packetsLost"`
	LossPercent            float64          `json:"lossPercent"`
	SubscriberPackets      []uint64         `json:"subscriberPackets"`
	WorstSubscriberLoss    float64          `json:"worstSubscriberLossPercent"`
	Duplicates             uint64           `json:"duplicates"`
	OutOfOrder             uint64           `json:"outOfOrder"`
	ActualPacketsPerSecond float64          `json:"actualPacketsPerSecond"`
	CapturedPacketsPerSec  float64          `json:"capturedPacketsPerSecond"`
	DataRateBitsPerSecond  float64          `json:"dataRateBitsPerSecond"`
	LatencySamples         uint64           `json:"latencySamples"`
	LatencyP50             time.Duration    `json:"latencyP50"`
	LatencyP95             time.Duration    `json:"latencyP95"`
	LatencyP99             time.Duration    `json:"latencyP99"`
	LatencyMax             time.Duration    `json:"latencyMax"`
	GeneratorSaturated     bool             `json:"generatorSaturated"`
}

type DeliveryMetrics struct {
	Received    uint64  `json:"received"`
	Missing     uint64  `json:"missing"`
	LossPercent float64 `json:"lossPercent"`
}

type Result struct {
	ArtifactRun                bool               `json:"artifactRun,omitempty"`
	Validity                   string             `json:"validity,omitempty"`
	Issues                     []string           `json:"issues,omitempty"`
	SessionID                  string             `json:"sessionId,omitempty"`
	ReceiverSnapshot           *ReceiverSnapshot  `json:"receiverSnapshot,omitempty"`
	Subscribers                []SubscriberResult `json:"subscribers,omitempty"`
	StopStatus                 string             `json:"stopStatus,omitempty"`
	StreamWaitElapsed          time.Duration      `json:"streamWaitElapsed,omitempty"`
	SubscriberPacingStartedAt  string             `json:"subscriberPacingStartedAt,omitempty"`
	SubscriberPacingReleasedAt string             `json:"subscriberPacingReleasedAt,omitempty"`
	SchemaVersion              int                `json:"schemaVersion"`
	RunID                      string             `json:"runId"`
	Version                    string             `json:"version"`
	GitCommit                  string             `json:"gitCommit"`
	StartedAt                  time.Time          `json:"startedAt"`
	FinishedAt                 time.Time          `json:"finishedAt"`
	Environment                Environment        `json:"environment"`
	Config                     ResultConfig       `json:"config"`
	Metrics                    ResultMetrics      `json:"metrics"`
	Verdict                    string             `json:"verdict"`
	FailureReason              string             `json:"failureReason,omitempty"`
}

func CurrentEnvironment() Environment {
	hostname, _ := os.Hostname()
	return Environment{
		Hostname:   hostname,
		GOOS:       runtime.GOOS,
		GOARCH:     runtime.GOARCH,
		GoVersion:  runtime.Version(),
		CPUs:       runtime.NumCPU(),
		GOMAXPROCS: runtime.GOMAXPROCS(0),
	}
}

func WriteResult(path string, result Result) error {
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return fmt.Errorf("encode result: %w", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write result: %w", err)
	}
	return nil
}

func ReadResult(path string) (Result, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Result{}, fmt.Errorf("read result: %w", err)
	}
	var result Result
	if err := json.Unmarshal(data, &result); err != nil {
		return Result{}, fmt.Errorf("decode result: %w", err)
	}
	if result.SchemaVersion != 1 && result.SchemaVersion != ResultSchemaVersion {
		return Result{}, fmt.Errorf("unsupported result schema version %d", result.SchemaVersion)
	}
	if result.SchemaVersion == 2 {
		if (result.Validity != "complete" && result.Validity != "partial" && result.Validity != "unknown") ||
			(result.Verdict != "PASS" && result.Verdict != "FAIL" && result.Verdict != "UNKNOWN") {
			return Result{}, errors.New("v2 result is missing validity or verdict")
		}
		if result.Validity == "complete" && result.ReceiverSnapshot == nil {
			return Result{}, errors.New("complete v2 result is missing receiver snapshot")
		}
		if snapshot := result.ReceiverSnapshot; snapshot != nil {
			id, err := strconv.ParseUint(result.RunID, 16, 32)
			if err != nil || uint32(id) != snapshot.RunID {
				return Result{}, errors.New("result and snapshot run IDs differ")
			}
			if err := validateSnapshot(*snapshot, snapshot.Registration, snapshot.InstanceID); err != nil {
				return Result{}, err
			}
		}
		if result.Validity == "complete" {
			if result.Metrics.ReceiverDelivery == nil {
				return Result{}, errors.New("complete v2 result is missing receiver delivery")
			}
			if len(result.Subscribers) != result.Config.Subscribers {
				return Result{}, errors.New("complete v2 result is missing subscriber observations")
			}
			for _, subscriber := range result.Subscribers {
				if subscriber.Status != "eof" || subscriber.EarlyEOF || subscriber.Evidence == nil || subscriber.Evidence.Validity != "complete" {
					return Result{}, errors.New("complete v2 result has incomplete subscriber evidence")
				}
			}
		}
	}
	return result, nil
}

func PrintResult(output io.Writer, result Result) {
	fmt.Fprintln(output, "CapMesh Benchmark Result")
	fmt.Fprintln(output, "------------------------------------------------------------")
	printRow(output, "Version", result.Version)
	printRow(output, "Git commit", result.GitCommit)
	printRow(output, "Run ID", result.RunID)
	printRow(output, "Scenario", result.Config.Scenario)
	if result.Environment.RunnerNode != "" {
		printRow(output, "Runner node", result.Environment.RunnerNode)
	}
	if len(result.Environment.CaptureNodes) > 0 {
		printRow(output, "Capture nodes", fmt.Sprint(result.Environment.CaptureNodes))
	}
	printRow(output, "Duration", result.Config.Duration.String())
	printRow(output, "Packet size", fmt.Sprintf("%d bytes", result.Config.PacketSize))
	printRow(output, "Requested rate", formatRate(float64(result.Config.PacketRate)))
	printRow(output, "Actual send rate", formatRate(result.Metrics.ActualPacketsPerSecond))
	printRow(output, "Measurement validity", evidenceValidity(result))
	if result.Config.SubscriberReadDelay > 0 {
		printRow(output, "Slow subscriber (index)", strconv.Itoa(result.Config.SlowSubscriber))
		printRow(output, "Delay per gRPC batch", result.Config.SubscriberReadDelay.String())
		printRow(output, "Pacing released at", result.SubscriberPacingReleasedAt)
	}
	if snapshot := result.ReceiverSnapshot; snapshot != nil && snapshot.Telemetry != nil {
		telemetry := snapshot.Telemetry
		printRow(output, "Receiver read delay", telemetry.ReadDelay.String())
		printRow(output, "Requested SO_RCVBUF", strconv.Itoa(telemetry.RequestedReadBuffer))
		if telemetry.After != nil && telemetry.After.ReadBufferBytes > 0 {
			printRow(output, "Actual SO_RCVBUF", strconv.Itoa(telemetry.After.ReadBufferBytes))
		}
		for _, row := range []struct {
			name  string
			delta CounterDelta
		}{{"Socket drop delta", telemetry.SocketDrops}, {"UDP RcvbufErrors delta", telemetry.UdpRcvbufErrors}} {
			value := "N/A (" + row.delta.Reason + ")"
			if row.delta.Status == "known" {
				value = formatUint(row.delta.Value)
			}
			printRow(output, row.name, value)
		}
		if telemetry.After != nil && telemetry.After.SocketStatus == "known" {
			printRow(output, "Receiver queued bytes", formatUint(telemetry.After.ReceiveQueueBytes))
		}
	}
	if result.Metrics.ReceiverDelivery != nil {
		printRow(output, "Receiver unique", formatUint(result.Metrics.ReceiverDelivery.Received))
		printRow(output, "Receiver missing", fmt.Sprintf("%d (%.4f%% of sent)", result.Metrics.ReceiverDelivery.Missing, result.Metrics.ReceiverDelivery.LossPercent))
	} else {
		printRow(output, "Receiver unique", "N/A")
	}
	fmt.Fprintln(output)
	printRow(output, "Packets sent", formatUint(result.Metrics.PacketsSent))
	printRow(output, "Packets captured", formatUint(result.Metrics.PacketsCaptured))
	if !result.Config.CaptureDisabled {
		printRow(output, "Subscriber 0 missing", fmt.Sprintf("%s (%.4f%% of sent)", formatUint(result.Metrics.PacketsLost), result.Metrics.LossPercent))
	} else {
		printRow(output, "Subscriber missing", "N/A (capture disabled)")
	}
	if !result.Config.CaptureDisabled {
		printRow(output, "Worst subscriber missing", fmt.Sprintf("%.4f%%", result.Metrics.WorstSubscriberLoss))
	}
	printRow(output, "Duplicates", formatUint(result.Metrics.Duplicates))
	printRow(output, "Out of order", formatUint(result.Metrics.OutOfOrder))
	fmt.Fprintln(output)
	if !result.Config.CaptureDisabled {
		printRow(output, "Captured throughput", formatRate(result.Metrics.CapturedPacketsPerSec))
		printRow(output, "Captured data rate", formatBitRate(result.Metrics.DataRateBitsPerSecond))
		printRow(output, "Latency p50", result.Metrics.LatencyP50.String())
		printRow(output, "Latency p95", result.Metrics.LatencyP95.String())
		printRow(output, "Latency p99", result.Metrics.LatencyP99.String())
		printRow(output, "Latency max", result.Metrics.LatencyMax.String())
	} else {
		printRow(output, "Capture latency / rate", "N/A (capture disabled)")
	}
	if result.Metrics.GeneratorSaturated {
		printRow(output, "Generator", "SATURATED")
	}
	fmt.Fprintln(output)
	printRow(output, "Result", result.Verdict)
	for _, subscriber := range result.Subscribers {
		fmt.Fprintf(output, "Subscriber %d: status=%s early_eof=%t\n", subscriber.Index, subscriber.Status, subscriber.EarlyEOF)
		fmt.Fprintf(output, "Read delay=%s delayed reads=%d batches received=%d\n", subscriber.ReadDelay, subscriber.DelayedReads, subscriber.BatchesReceived)
		if e := subscriber.Evidence; e != nil {
			fmt.Fprintln(output, "| Receiver / Subscriber | Count | Sequence examples |")
			fmt.Fprintln(output, "| --- | ---: | --- |")
			for _, row := range []struct {
				name string
				cell SequenceCell
			}{{"Both", e.Both}, {"Receiver only", e.ReceiverOnly}, {"Subscriber only", e.SubscriberOnly}, {"Neither", e.Neither}} {
				fmt.Fprintf(output, "| %s | %d | %v |\n", row.name, row.cell.Count, row.cell.Examples)
			}
			fmt.Fprintf(output, "Evidence validity: %s\n", e.Validity)
		} else {
			fmt.Fprintln(output, "2x2 evidence: N/A")
		}
	}
	if result.FailureReason != "" {
		printRow(output, "Reason", result.FailureReason)
	}
	fmt.Fprintln(output, "------------------------------------------------------------")
}

func PrintComparison(output io.Writer, base, candidate Result) {
	fmt.Fprintf(output, "CapMesh Benchmark Comparison: %s -> %s\n", label(base), label(candidate))
	fmt.Fprintln(output, "--------------------------------------------------------------------------------")
	fmt.Fprintf(output, "%-24s %16s %16s %16s\n", "Metric", "Baseline", "Candidate", "Improvement")
	fmt.Fprintln(output, "--------------------------------------------------------------------------------")
	comparisonRow(output, "Captured throughput", base.Metrics.CapturedPacketsPerSec, candidate.Metrics.CapturedPacketsPerSec, formatRate, true)
	comparisonRow(output, "Subscriber 0 missing", base.Metrics.LossPercent, candidate.Metrics.LossPercent, func(value float64) string { return fmt.Sprintf("%.4f%%", value) }, false)
	comparisonRow(output, "Worst subscriber loss", base.Metrics.WorstSubscriberLoss, candidate.Metrics.WorstSubscriberLoss, func(value float64) string { return fmt.Sprintf("%.4f%%", value) }, false)
	comparisonRow(output, "Latency p50", float64(base.Metrics.LatencyP50), float64(candidate.Metrics.LatencyP50), formatDurationFloat, false)
	comparisonRow(output, "Latency p95", float64(base.Metrics.LatencyP95), float64(candidate.Metrics.LatencyP95), formatDurationFloat, false)
	comparisonRow(output, "Latency p99", float64(base.Metrics.LatencyP99), float64(candidate.Metrics.LatencyP99), formatDurationFloat, false)
	fmt.Fprintln(output, "--------------------------------------------------------------------------------")
	if base.Metrics.ReceiverDelivery != nil && candidate.Metrics.ReceiverDelivery != nil {
		comparisonRow(output, "Receiver missing", base.Metrics.ReceiverDelivery.LossPercent, candidate.Metrics.ReceiverDelivery.LossPercent, func(value float64) string { return fmt.Sprintf("%.4f%%", value) }, false)
	} else {
		printRow(output, "Receiver comparison", "N/A (receiver evidence missing)")
	}
}

func ValidateComparable(base, candidate Result) error {
	if base.ReceiverSnapshot != nil && candidate.ReceiverSnapshot != nil && base.ReceiverSnapshot.Telemetry != nil && candidate.ReceiverSnapshot.Telemetry != nil {
		a, b := base.ReceiverSnapshot.Telemetry, candidate.ReceiverSnapshot.Telemetry
		if a.RequestedReadBuffer != b.RequestedReadBuffer || a.ReadDelay != b.ReadDelay {
			return errors.New("results use different receiver buffer or pacing configurations")
		}
	}
	if base.ArtifactRun || candidate.ArtifactRun {
		return errors.New("artifact runs with subscriber PCAPNG recording cannot be used for performance comparison")
	}
	if base.Config.CaptureDisabled || candidate.Config.CaptureDisabled {
		return errors.New("capture-disabled results cannot use the legacy subscriber comparison")
	}
	if (base.SchemaVersion == 2 && base.Validity != "complete") || (candidate.SchemaVersion == 2 && candidate.Validity != "complete") {
		return errors.New("incomplete observations cannot be used for performance comparison")
	}
	a, b := base.Config, candidate.Config
	if a.SubscriberReadDelay != b.SubscriberReadDelay ||
		(a.SubscriberReadDelay > 0 && a.SlowSubscriber != b.SlowSubscriber) ||
		a.IndependentSubscribers != b.IndependentSubscribers || a.RequireIsolatedServer != b.RequireIsolatedServer {
		return errors.New("results use different subscriber pacing, connection or isolation settings")
	}
	normalizeWait := func(value time.Duration) time.Duration {
		if value == 0 {
			return 10 * time.Second
		}
		return value
	}
	if normalizeWait(a.StreamWait) != normalizeWait(b.StreamWait) || a.Receiver != b.Receiver {
		return errors.New("results use different receiver or post-stop stream wait settings")
	}
	if a.PacketSize != b.PacketSize || a.PacketRate != b.PacketRate || a.Duration != b.Duration ||
		a.Warmup != b.Warmup || a.Settle != b.Settle || a.Drain != b.Drain ||
		a.Subscribers != b.Subscribers || a.Snaplen != b.Snaplen || a.ReorderWindow != b.ReorderWindow ||
		a.TargetNamespace != b.TargetNamespace || a.TargetKind != b.TargetKind || a.TargetName != b.TargetName {
		return errors.New("results use different benchmark settings")
	}
	return nil
}

func evidenceValidity(result Result) string {
	if result.Validity == "" {
		return "N/A (legacy v1)"
	}
	return result.Validity
}

// Summary is intentionally independent of subscriber detail and bitset size.
func WriteSummary(path, artifact string, result Result) error {
	missing := max(0, result.Config.Subscribers-len(result.Subscribers))
	for _, subscriber := range result.Subscribers {
		if subscriber.Evidence == nil || subscriber.Evidence.Validity != "complete" {
			missing++
		}
	}
	truncate := func(value string) string {
		runes := []rune(value)
		if len(runes) > 128 {
			return string(runes[:128])
		}
		return value
	}
	data, err := json.Marshal(struct {
		Schema                int    `json:"summaryVersion"`
		RunID                 string `json:"runId"`
		Validity              string `json:"validity"`
		Verdict               string `json:"verdict"`
		IncompleteSubscribers int    `json:"incompleteSubscribers"`
		Artifact              string `json:"artifact"`
		Reason                string `json:"reason,omitempty"`
	}{1, truncate(result.RunID), truncate(evidenceValidity(result)), truncate(result.Verdict), missing, truncate(artifact), truncate(result.FailureReason)})
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > 4096 {
		return errors.New("termination summary exceeds 4096 bytes")
	}
	return os.WriteFile(path, data, 0o644)
}

func comparisonRow(output io.Writer, name string, base, candidate float64, format func(float64) string, higherIsBetter bool) {
	difference := 0.0
	if base != 0 {
		difference = (candidate - base) / base * 100
	}
	if !higherIsBetter {
		difference = -difference
	}
	fmt.Fprintf(output, "%-24s %16s %16s %+15.2f%%\n", name, format(base), format(candidate), difference)
}

func label(result Result) string {
	if result.Version != "" && result.Version != "dev" {
		return result.Version
	}
	return result.GitCommit

}

func printRow(output io.Writer, name, value string) {
	fmt.Fprintf(output, "%-24s %s\n", name, value)
}

func formatRate(value float64) string {
	return fmt.Sprintf("%.0f pps", value)
}

func formatBitRate(value float64) string {
	units := []string{"bit/s", "Kbit/s", "Mbit/s", "Gbit/s"}
	unit := 0
	for value >= 1000 && unit < len(units)-1 {
		value /= 1000
		unit++
	}
	return fmt.Sprintf("%.2f %s", value, units[unit])
}

func formatDurationFloat(value float64) string {
	return time.Duration(value).String()
}

func formatUint(value uint64) string {
	return fmt.Sprintf("%d", value)
}
