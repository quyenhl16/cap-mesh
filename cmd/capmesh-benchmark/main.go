package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/quyenhl16/cap-mesh/internal/benchmark"
)

var (
	version   = "dev"
	gitCommit = "unknown"
)

type exitError struct {
	code int
	err  error
}

func (e exitError) Error() string { return e.err.Error() }
func (e exitError) Unwrap() error { return e.err }

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := execute(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		var coded exitError
		if errors.As(err, &coded) {
			os.Exit(coded.code)
		}
		os.Exit(1)
	}
}

func execute(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		printUsage(stdout)
		return nil
	}
	switch args[0] {
	case "receiver":
		return runReceiver(ctx, args[1:], stderr)
	case "run":
		return runBenchmark(ctx, args[1:], stdout, stderr)
	case "compare":
		return runCompare(args[1:], stdout, stderr)
	case "verify-pcap":
		return runVerifyPCAP(args[1:], stdout, stderr)
	case "redact-pcap":
		return runRedactPCAP(args[1:], stdout, stderr)
	case "version":
		fmt.Fprintf(stdout, "capmesh-benchmark %s (%s)\n", version, gitCommit)
		return nil
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runReceiver(ctx context.Context, args []string, stderr io.Writer) error {
	flags := flag.NewFlagSet("receiver", flag.ContinueOnError)
	flags.SetOutput(stderr)
	listen := flags.String("listen", env("CAPMESH_BENCHMARK_LISTEN", ":9000"), "UDP listen address")
	readBuffer := flags.Int("read-buffer", envInt("CAPMESH_BENCHMARK_READ_BUFFER", 4*1024*1024), "UDP socket read buffer")
	readDelay := flags.Duration("read-delay", 0, "lab receive pacing per UDP datagram; zero reads as fast as possible")
	controlListen := flags.String("control-listen", ":9001", "receiver HTTP control listen address")
	budget := flags.Uint64("run-budget-bytes", 32<<20, "total live and frozen bitset memory budget")
	maxRuns := flags.Int("max-runs", 32, "maximum retained receiver runs")
	runTTL := flags.Duration("run-ttl", 15*time.Minute, "receiver run retention including frozen snapshots")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected receiver arguments: %s", strings.Join(flags.Args(), " "))
	}
	fmt.Fprintf(stderr, "benchmark receiver listening on %s\n", *listen)
	return benchmark.ServeReceiver(ctx, benchmark.ReceiverConfig{Listen: *listen, ControlListen: *controlListen,
		ReadBuffer: *readBuffer, ReadDelay: *readDelay, BudgetBytes: *budget, MaxRuns: *maxRuns, RunTTL: *runTTL})
}

func runBenchmark(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(stderr)
	scenarioPath := flags.String("scenario", "", "YAML scenario file")
	server := flags.String("server", env("CAPMESH_SERVER", "capmesh-server:18443"), "CapMesh server address")
	receiver := flags.String("receiver", env("CAPMESH_BENCHMARK_RECEIVER", "capmesh-benchmark-receiver:9000"), "UDP receiver address")
	receiverControl := flags.String("receiver-control", "", "receiver HTTP URL; defaults to receiver host port 9001")
	captureDisabled := flags.Bool("capture-disabled", false, "measure receiver delivery without connecting to CapMesh")
	rpcTimeout := flags.Duration("rpc-timeout", 10*time.Second, "capture control and header timeout")
	streamWait := flags.Duration("stream-wait", 10*time.Second, "maximum wait for subscriber EOF after stop")
	targetNamespace := flags.String("target-namespace", env("CAPMESH_BENCHMARK_NAMESPACE", "capmesh"), "receiver workload namespace")
	targetKind := flags.String("target-kind", env("CAPMESH_BENCHMARK_TARGET_KIND", "deployment"), "receiver workload kind")
	targetName := flags.String("target-name", env("CAPMESH_BENCHMARK_TARGET_NAME", "capmesh-benchmark-receiver"), "receiver workload name")
	packetSize := flags.Int("packet-size", 512, "Ethernet packet size in bytes, excluding FCS")
	packetRate := flags.Int("packet-rate", 10000, "requested packets per second")
	duration := flags.Duration("duration", time.Minute, "measurement duration")
	warmup := flags.Duration("warmup", 10*time.Second, "warmup duration")
	settle := flags.Duration("settle", 2*time.Second, "delay after subscribers become ready")
	drain := flags.Duration("drain", 2*time.Second, "delay for in-flight packets")
	subscribers := flags.Int("subscribers", 1, "number of packet stream subscribers")
	slowSubscriber := flags.Int("slow-subscriber", 1, "zero-based subscriber index to pace during measured traffic")
	subscriberReadDelay := flags.Duration("subscriber-read-delay", 0, "lab delay before each gRPC Recv during measured traffic; released before drain")
	independentSubscribers := flags.Bool("independent-subscribers", false, "use a separate gRPC connection per subscriber")
	requireIsolatedServer := flags.Bool("require-isolated-server", false, "reject other active sessions before capture, before measurement and after drain")
	disableRecording := flags.Bool("disable-recording", false, "skip server-side PCAPNG recording for this benchmark session")
	subscriberPCAPNGDir := flags.String("subscriber-pcapng-dir", "", "optional directory to write per-subscriber PCAPNG artifacts (marks result as artifactRun=true)")
	snaplen := flags.Uint("snaplen", 65535, "capture snapshot length")
	reorderWindow := flags.Duration("reorder-window", 300*time.Millisecond, "server reorder window")
	maxLossPercent := flags.Float64("max-loss-percent", 0.1, "maximum allowed packet loss percentage")
	maxP99Latency := flags.Duration("max-p99-latency", 0, "maximum allowed p99 latency; zero disables the check")
	output := flags.String("output", "", "JSON result path")
	summary := flags.String("summary-output", "", "bounded Kubernetes termination summary path")
	jsonLog := flags.Bool("json-log", false, "write full result as CAPMESH_RESULT_JSON in stdout")
	token := flags.String("token", env("CAPMESH_TOKEN", ""), "bearer token")
	tokenFile := flags.String("token-file", env("CAPMESH_TOKEN_FILE", ""), "file containing bearer token")
	insecure := flags.Bool("insecure", envBool("CAPMESH_INSECURE", false), "disable TLS")
	caFile := flags.String("tls-ca", env("CAPMESH_TLS_CA", ""), "server CA certificate")
	tlsServerName := flags.String("tls-server-name", env("CAPMESH_TLS_SERVER_NAME", ""), "TLS server name")
	versionLabel := flags.String("version-label", version, "version recorded in the result")
	commitLabel := flags.String("git-commit", gitCommit, "Git commit recorded in the result")
	runnerNode := flags.String("runner-node", env("CAPMESH_BENCHMARK_NODE_NAME", ""), "Kubernetes node running the benchmark")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected run arguments: %s", strings.Join(flags.Args(), " "))
	}
	if *output != "" && *output == *summary {
		return errors.New("--output and --summary-output must use different paths")
	}
	visited := make(map[string]bool)
	flags.Visit(func(item *flag.Flag) { visited[item.Name] = true })
	scenarioName := "command-line"
	if *scenarioPath != "" {
		scenario, err := benchmark.LoadScenario(*scenarioPath)
		if err != nil {
			return err
		}
		scenarioName = scenario.Name
		applyScenario(scenario, visited, receiver, targetNamespace, targetKind, targetName, packetSize, packetRate, duration, warmup, settle, drain, subscribers, snaplen, reorderWindow, maxLossPercent, maxP99Latency)
		if !visited["receiver-control"] && scenario.ReceiverControl != "" {
			*receiverControl = scenario.ReceiverControl
		}
		if !visited["capture-disabled"] && scenario.CaptureDisabled != nil {
			*captureDisabled = *scenario.CaptureDisabled
		}
		if !visited["rpc-timeout"] && scenario.RPCTimeout != nil {
			*rpcTimeout = time.Duration(*scenario.RPCTimeout)
		}
		if !visited["stream-wait"] && scenario.StreamWait != nil {
			*streamWait = time.Duration(*scenario.StreamWait)
		}
		if !visited["slow-subscriber"] && scenario.SlowSubscriber != nil {
			*slowSubscriber = *scenario.SlowSubscriber
		}
		if !visited["subscriber-read-delay"] && scenario.SubscriberReadDelay != nil {
			*subscriberReadDelay = time.Duration(*scenario.SubscriberReadDelay)
		}
		if !visited["independent-subscribers"] && scenario.IndependentSubscribers != nil {
			*independentSubscribers = *scenario.IndependentSubscribers
		}
		if !visited["require-isolated-server"] && scenario.RequireIsolatedServer != nil {
			*requireIsolatedServer = *scenario.RequireIsolatedServer
		}
	}
	if !*captureDisabled && *token == "" && *tokenFile != "" {
		data, err := os.ReadFile(*tokenFile)
		if err != nil {
			return fmt.Errorf("read token file: %w", err)
		}
		*token = strings.TrimSpace(string(data))
	}
	result, err := benchmark.Run(ctx, benchmark.RunConfig{
		Server: *server, Receiver: *receiver, TargetNamespace: *targetNamespace,
		ReceiverControl: *receiverControl, CaptureDisabled: *captureDisabled, RPCTimeout: *rpcTimeout, StreamWait: *streamWait, Progress: stderr,
		TargetKind: strings.ToLower(*targetKind), TargetName: *targetName,
		PacketSize: *packetSize, PacketRate: *packetRate, Duration: *duration,
		Warmup: *warmup, Settle: *settle, Drain: *drain, Subscribers: *subscribers,
		SlowSubscriber: *slowSubscriber, SubscriberReadDelay: *subscriberReadDelay, IndependentSubscribers: *independentSubscribers, RequireIsolatedServer: *requireIsolatedServer,
		DisableRecording: *disableRecording, SubscriberPCAPNGDir: *subscriberPCAPNGDir,
		Snaplen: uint32(*snaplen), ReorderWindow: *reorderWindow,
		MaxLossPercent: *maxLossPercent, MaxP99Latency: *maxP99Latency,
		Insecure: *insecure, CAFile: *caFile, TLSServerName: *tlsServerName, Token: *token,
		Version: *versionLabel, GitCommit: *commitLabel, RunnerNode: *runnerNode, Scenario: scenarioName,
	})
	if err != nil && result.SchemaVersion == 0 {
		return err
	}
	benchmark.PrintResult(stdout, result)
	var outputErrors []error
	if *jsonLog {
		data, jsonErr := json.Marshal(result)
		if jsonErr != nil {
			outputErrors = append(outputErrors, jsonErr)
		} else {
			if _, writeErr := fmt.Fprintf(stdout, "CAPMESH_RESULT_JSON %s\n", data); writeErr != nil {
				outputErrors = append(outputErrors, writeErr)
			}
		}
	}
	if *output != "" {
		if err := benchmark.WriteResult(*output, result); err != nil {
			outputErrors = append(outputErrors, err)
		} else {
			fmt.Fprintf(stderr, "result written to %s\n", *output)
		}
	}
	if *summary != "" {
		artifact := *output
		if *jsonLog {
			artifact = "stdout:CAPMESH_RESULT_JSON"
		}
		if len(outputErrors) > 0 {
			artifact = "unavailable (full result write failed)"
		}
		if writeErr := benchmark.WriteSummary(*summary, artifact, result); writeErr != nil {
			outputErrors = append(outputErrors, writeErr)
		}
	}
	if err != nil {
		outputErrors = append(outputErrors, err)
	}
	if result.Verdict != "PASS" && err == nil {
		outputErrors = append(outputErrors, errors.New(result.FailureReason))
	}
	return errors.Join(outputErrors...)
}

func applyScenario(s benchmark.Scenario, visited map[string]bool, receiver, namespace, kind, name *string, packetSize, packetRate *int, duration, warmup, settle, drain *time.Duration, subscribers *int, snaplen *uint, reorder *time.Duration, maxLoss *float64, maxP99 *time.Duration) {
	if !visited["receiver"] && s.Receiver != "" {
		*receiver = s.Receiver
	}
	if !visited["target-namespace"] && s.TargetNamespace != "" {
		*namespace = s.TargetNamespace
	}
	if !visited["target-kind"] && s.TargetKind != "" {
		*kind = s.TargetKind
	}
	if !visited["target-name"] && s.TargetName != "" {
		*name = s.TargetName
	}
	if !visited["packet-size"] && s.PacketSize != nil {
		*packetSize = *s.PacketSize
	}
	if !visited["packet-rate"] && s.PacketRate != nil {
		*packetRate = *s.PacketRate
	}
	if !visited["duration"] && s.Duration != nil {
		*duration = time.Duration(*s.Duration)
	}
	if !visited["warmup"] && s.Warmup != nil {
		*warmup = time.Duration(*s.Warmup)
	}
	if !visited["settle"] && s.Settle != nil {
		*settle = time.Duration(*s.Settle)
	}
	if !visited["drain"] && s.Drain != nil {
		*drain = time.Duration(*s.Drain)
	}
	if !visited["subscribers"] && s.Subscribers != nil {
		*subscribers = *s.Subscribers
	}
	if !visited["snaplen"] && s.Snaplen != nil {
		*snaplen = uint(*s.Snaplen)
	}
	if !visited["reorder-window"] && s.ReorderWindow != nil {
		*reorder = time.Duration(*s.ReorderWindow)
	}
	if !visited["max-loss-percent"] && s.MaxLossPercent != nil {
		*maxLoss = *s.MaxLossPercent
	}
	if !visited["max-p99-latency"] && s.MaxP99Latency != nil {
		*maxP99 = time.Duration(*s.MaxP99Latency)
	}
}

func runCompare(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("compare", flag.ContinueOnError)
	flags.SetOutput(stderr)
	basePath := flags.String("base", "", "baseline JSON result")
	candidatePath := flags.String("candidate", "", "candidate JSON result")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *basePath == "" || *candidatePath == "" {
		return errors.New("--base and --candidate are required")
	}
	base, err := benchmark.ReadResult(*basePath)
	if err != nil {
		return err
	}
	candidate, err := benchmark.ReadResult(*candidatePath)
	if err != nil {
		return err
	}
	if err := benchmark.ValidateComparable(base, candidate); err != nil {
		return err
	}
	benchmark.PrintComparison(stdout, base, candidate)
	return nil
}

func runVerifyPCAP(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("verify-pcap", flag.ContinueOnError)
	flags.SetOutput(stderr)
	filePath := flags.String("file", "", "PCAP or PCAPNG capture file")
	receiverPath := flags.String("receiver", "", "receiver snapshot JSON or benchmark result JSON")
	livePath := flags.String("live", "", "optional live benchmark result JSON for 1:1 subscriber cross-check")
	subscriberIndex := flags.Int("subscriber-index", 0, "subscriber index in --live result")
	sent := flags.Uint64("sent", 0, "sent packet count (defaults to receiver registration.expected)")
	runIDHex := flags.String("run-id", "", "optional expected run ID in hex")
	ifaceFilter := flags.String("interface", "", "optional PCAPNG interface name or substring filter")
	matchMode := flags.String("match", benchmark.MatchStrict, "packet matching mode: strict or scan")
	failOnRuleMismatch := flags.Bool("fail-on-rule-mismatch", false, "exit 1 if scanOnly > 0 or strictOnly > 0")
	outputPath := flags.String("output", "", "optional JSON output path")
	if err := flags.Parse(args); err != nil {
		return exitError{code: 2, err: err}
	}
	if flags.NArg() != 0 {
		return exitError{code: 2, err: fmt.Errorf("unexpected verify-pcap arguments: %s", strings.Join(flags.Args(), " "))}
	}
	res, err := benchmark.VerifyPCAP(benchmark.VerifyPCAPConfig{
		File:            *filePath,
		ReceiverPath:    *receiverPath,
		LivePath:        *livePath,
		SubscriberIndex: *subscriberIndex,
		Sent:            *sent,
		RunIDHex:        *runIDHex,
		InterfaceFilter: *ifaceFilter,
		MatchMode:       *matchMode,
	})
	encoded, marshalErr := json.MarshalIndent(res, "", "  ")
	if marshalErr == nil {
		encoded = append(encoded, '\n')
		if *outputPath != "" {
			if wErr := os.WriteFile(*outputPath, encoded, 0o644); wErr != nil {
				return exitError{code: 2, err: fmt.Errorf("write verify output: %w", wErr)}
			}
		} else {
			_, _ = stdout.Write(encoded)
		}
	}
	if err != nil || res.Validity != "complete" {
		if err == nil {
			err = errors.New("verification incomplete")
		}
		return exitError{code: 2, err: err}
	}
	if res.ScanOnly > 0 || res.StrictOnly > 0 {
		fmt.Fprintf(stderr, "warning: rule mismatch detected (scanOnly=%d strictOnly=%d)\n", res.ScanOnly, res.StrictOnly)
		if *failOnRuleMismatch {
			return exitError{code: 1, err: fmt.Errorf("rule mismatch: scanOnly=%d strictOnly=%d", res.ScanOnly, res.StrictOnly)}
		}
	}
	if res.LiveComparison != nil && !res.LiveComparison.Match {
		return exitError{code: 1, err: fmt.Errorf("live subscriber %d mismatch: onlyInLive=%d onlyInPcap=%d evidenceMatch=%t",
			res.LiveComparison.SubscriberIndex, res.LiveComparison.OnlyInLive, res.LiveComparison.OnlyInPCAP, res.LiveComparison.EvidenceMatch)}
	}
	return nil
}

func runRedactPCAP(args []string, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("redact-pcap", flag.ContinueOnError)
	flags.SetOutput(stderr)
	inputPath := flags.String("input", "", "input PCAP/PCAPNG file (or file/directory for --audit)")
	outputPath := flags.String("output", "", "output redacted PCAP/PCAPNG file")
	mapPath := flags.String("redact-map", "", "JSON redaction map file")
	dropUnknown := flags.Bool("drop-unknown", false, "drop unhandled packets and strip unsafe PCAPNG blocks/options instead of failing closed")
	auditMode := flags.Bool("audit", false, "audit raw bytes and headers of --input for any leaked map values (exits 0 only on 0 hits)")
	if err := flags.Parse(args); err != nil {
		return exitError{code: 2, err: err}
	}
	if flags.NArg() != 0 {
		return exitError{code: 2, err: fmt.Errorf("unexpected redact-pcap arguments: %s", strings.Join(flags.Args(), " "))}
	}
	if *auditMode {
		if *inputPath == "" || *mapPath == "" {
			return exitError{code: 2, err: errors.New("--audit requires --input and --redact-map")}
		}
		res, err := benchmark.AuditPath(*mapPath, *inputPath)
		if err != nil {
			return exitError{code: 2, err: err}
		}
		encoded, _ := json.MarshalIndent(res, "", "  ")
		_, _ = stdout.Write(append(encoded, '\n'))
		if len(res.Hits) > 0 {
			return exitError{code: 1, err: fmt.Errorf("redaction audit found %d leaked pattern(s)", len(res.Hits))}
		}
		return nil
	}
	report, err := benchmark.RedactPCAP(benchmark.RedactPCAPConfig{
		InputPath:   *inputPath,
		OutputPath:  *outputPath,
		MapPath:     *mapPath,
		DropUnknown: *dropUnknown,
	})
	if err != nil {
		return exitError{code: 2, err: err}
	}
	encoded, _ := json.MarshalIndent(report, "", "  ")
	_, _ = stdout.Write(append(encoded, '\n'))
	return nil
}

func printUsage(output io.Writer) {
	fmt.Fprintln(output, `Usage:
  capmesh-benchmark receiver [flags]
  capmesh-benchmark run [flags]
  capmesh-benchmark compare --base FILE --candidate FILE
  capmesh-benchmark verify-pcap --file CAPTURE --receiver SNAPSHOT_OR_RESULT [flags]
  capmesh-benchmark redact-pcap --input IN --output OUT --redact-map MAP [--drop-unknown]
  capmesh-benchmark redact-pcap --audit --input PATH --redact-map MAP
  capmesh-benchmark version`)
}

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func envBool(name string, fallback bool) bool {
	value, ok := os.LookupEnv(name)
	if !ok {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}
