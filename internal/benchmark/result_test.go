package benchmark

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTerminationMessageResultFitsKubernetesLimit(t *testing.T) {
	result := Result{
		SchemaVersion: ResultSchemaVersion,
		RunID:         "12345678",
		Version:       "0.1.0",
		GitCommit:     "0123456789abcdef",
		Environment: Environment{
			Hostname: "capmesh-benchmark-runner-example", RunnerNode: "worker-example",
			CaptureNodes: []string{"worker-capture"}, GOOS: "linux", GOARCH: "amd64",
			GoVersion: "go1.24.0", CPUs: 8, GOMAXPROCS: 8,
		},
		Config: ResultConfig{
			Scenario: "baseline", Server: "capmesh-server:18443", Receiver: "capmesh-benchmark-receiver:9000",
			TargetNamespace: "capmesh", TargetKind: "deployment", TargetName: "capmesh-benchmark-receiver",
			PacketSize: 512, PacketRate: 10000, Duration: time.Minute, Warmup: 10 * time.Second,
			Subscribers: 10, Snaplen: 65535, ReorderWindow: 300 * time.Millisecond,
		},
		Metrics: ResultMetrics{SubscriberPackets: make([]uint64, 50)},
		Verdict: "PASS",
	}
	result.FailureReason = strings.Repeat("\x00", 10000)
	result.Subscribers = make([]SubscriberResult, 50)
	path := filepath.Join(t.TempDir(), "summary.json")
	err := WriteSummary(path, strings.Repeat("a", 10000), result)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !json.Valid(data) {
		t.Fatal(err, string(data))
	}
	if len(data) > 4096 {
		t.Fatalf("result is %d bytes; Kubernetes termination message limit is 4096", len(data))
	}
}

func TestResultV1V2AndComparisonSemantics(t *testing.T) {
	dir := t.TempDir()
	legacy := Result{SchemaVersion: 1, Config: ResultConfig{PacketSize: 64, PacketRate: 1000, Duration: time.Second}, Metrics: ResultMetrics{PacketsSent: 1000, PacketsLost: 1, LossPercent: 0.1}, Verdict: "PASS"}
	path := filepath.Join(dir, "v1.json")
	if err := WriteResult(path, legacy); err != nil {
		t.Fatal(err)
	}
	base, err := ReadResult(path)
	if err != nil || base.ReceiverSnapshot != nil {
		t.Fatal(err)
	}
	candidate := base
	candidate.SchemaVersion = 2
	candidate.Validity = "complete"
	candidate.RunID = "00000001"
	candidate.ReceiverSnapshot = &ReceiverSnapshot{SchemaVersion: 1, InstanceID: "instance", Registration: Registration{RunID: 1, WarmupID: 1 ^ 0xffffffff, Expected: 1000}, Frozen: true, Seen: make([]uint64, 16)}
	candidate.Metrics.ReceiverDelivery = &DeliveryMetrics{Missing: 1000, LossPercent: 100}
	if err := ValidateComparable(base, candidate); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"capture-off", "partial"} {
		bad := candidate
		if mode == "capture-off" {
			bad.Config.CaptureDisabled = true
		} else {
			bad.Validity = "partial"
		}
		if err := ValidateComparable(base, bad); err == nil {
			t.Fatal(mode, "accepted")
		}
	}
	if err := WriteResult(path, candidate); err != nil {
		t.Fatal(err)
	}
	if restored, err := ReadResult(path); err != nil || restored.SchemaVersion != 2 || restored.Metrics.LossPercent != 0.1 {
		t.Fatal(restored, err)
	}
}

func TestReadResultRejectsMissingV2Evidence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.json")
	for _, data := range []string{`{"schemaVersion":2}`, `{"schemaVersion":2,"validity":"complete","verdict":"PASS"}`} {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadResult(path); err == nil {
			t.Fatal("missing evidence accepted")
		}
	}
}

func TestValidateComparableRejectsDifferentScenarios(t *testing.T) {
	base := Result{Config: ResultConfig{PacketSize: 512, PacketRate: 10000, Duration: time.Minute}}
	candidate := base
	candidate.Config.PacketRate = 20000
	if err := ValidateComparable(base, candidate); err == nil {
		t.Fatal("different packet rates were accepted")
	}
}
