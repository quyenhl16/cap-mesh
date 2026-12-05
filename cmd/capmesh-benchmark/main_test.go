package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gopacket/gopacket"
	"github.com/gopacket/gopacket/layers"
	"github.com/gopacket/gopacket/pcapgo"
	"github.com/quyenhl16/cap-mesh/internal/benchmark"
)

func TestCLIExportsIncompleteResultBeforeReturningError(t *testing.T) {
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/runs" {
			http.Error(w, "receiver restarted", 409)
			return
		}
		var registration benchmark.Registration
		if err := json.NewDecoder(r.Body).Decode(&registration); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		_ = json.NewEncoder(w).Encode(benchmark.ReceiverSnapshot{SchemaVersion: 1, InstanceID: "test-instance", Registration: registration})
	}))
	defer server.Close()
	dir := t.TempDir()
	full := filepath.Join(dir, "result.json")
	summary := filepath.Join(dir, "summary.json")
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = execute(ctx, []string{"run", "--capture-disabled", "--receiver=" + udp.LocalAddr().String(), "--receiver-control=" + server.URL,
		"--server=unreachable.invalid:1", "--token-file=does-not-exist", "--duration=10ms", "--warmup=0s", "--settle=0s", "--drain=0s",
		"--packet-rate=1000", "--output=" + full, "--summary-output=" + summary, "--json-log"}, &stdout, &stderr)
	if err == nil {
		t.Fatal("snapshot failure did not return error")
	}
	result, readErr := benchmark.ReadResult(full)
	if readErr != nil || result.Validity != "unknown" || result.Metrics.PacketsSent != 10 {
		t.Fatal(result, readErr)
	}
	data, readErr := os.ReadFile(summary)
	if readErr != nil || len(data) > 4096 || !json.Valid(data) {
		t.Fatal(readErr, string(data))
	}
	if !strings.Contains(stdout.String(), "CAPMESH_RESULT_JSON ") || !strings.Contains(stderr.String(), "registering receiver") {
		t.Fatal(stdout.String(), stderr.String())
	}
}

func TestCLIRejectsFullAndSummarySamePath(t *testing.T) {
	err := execute(context.Background(), []string{"run", "--output=same.json", "--summary-output=same.json"}, &bytes.Buffer{}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "different paths") {
		t.Fatal(err)
	}
}

func TestB1ScenarioAndFlagOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "b1.yaml")
	if err := os.WriteFile(path, []byte("subscribers: 2\nslowSubscriber: 1\nsubscriberReadDelay: 1s\nindependentSubscribers: true\nrequireIsolatedServer: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, override := range []string{"--independent-subscribers=false", "--subscribers=1", "--slow-subscriber=2"} {
		err := execute(context.Background(), []string{"run", "--scenario=" + path, override}, &bytes.Buffer{}, &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), "subscriber pacing requires") {
			t.Fatal(override, err)
		}
	}
}

func TestVerifyAndRedactPCAPCLIExitCodes(t *testing.T) {
	dir := t.TempDir()
	const runID uint32 = 0x11223344
	// Build a minimal 1-packet Ethernet+IPv4+UDP+CMB1 PCAP
	payload := make([]byte, benchmark.HeaderSize+16)
	copy(payload[:4], []byte("CMB1"))
	binary.BigEndian.PutUint32(payload[4:8], runID)
	binary.BigEndian.PutUint32(payload[8:12], 0)
	udp := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint16(udp[0:2], 40000)
	binary.BigEndian.PutUint16(udp[2:4], 9000)
	binary.BigEndian.PutUint16(udp[4:6], uint16(len(udp)))
	copy(udp[8:], payload)
	ip := make([]byte, 20+len(udp))
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:4], uint16(len(ip)))
	ip[8] = 64
	ip[9] = 17
	copy(ip[12:16], net.ParseIP("172.16.1.1").To4())
	copy(ip[16:20], net.ParseIP("172.16.1.2").To4())
	copy(ip[20:], udp)
	frame := make([]byte, 14+len(ip))
	copy(frame[0:6], []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x04})
	copy(frame[6:12], []byte{0x00, 0x11, 0x22, 0x33, 0x44, 0x03})
	binary.BigEndian.PutUint16(frame[12:14], 0x0800)
	copy(frame[14:], ip)

	var pcapBuf bytes.Buffer
	w := pcapgo.NewWriter(&pcapBuf)
	_ = w.WriteFileHeader(65535, layers.LinkTypeEthernet)
	_ = w.WritePacket(gopacket.CaptureInfo{Timestamp: time.Unix(1700000000, 0), CaptureLength: len(frame), Length: len(frame)}, frame)
	pcapPath := filepath.Join(dir, "sample.pcap")
	_ = os.WriteFile(pcapPath, pcapBuf.Bytes(), 0o644)

	snap := benchmark.ReceiverSnapshot{
		SchemaVersion: 1,
		InstanceID:    "inst-cli",
		Registration:  benchmark.Registration{RunID: runID, WarmupID: runID ^ 0xffffffff, Expected: 1},
		Frozen:        true,
		Seen:          []uint64{1},
		Received:      1,
	}
	snapPath := filepath.Join(dir, "snap.json")
	snapBytes, _ := json.Marshal(snap)
	_ = os.WriteFile(snapPath, snapBytes, 0o644)

	// 1. verify-pcap exit 0 on complete match
	var out, errBuf bytes.Buffer
	if err := execute(context.Background(), []string{"verify-pcap", "--file=" + pcapPath, "--receiver=" + snapPath}, &out, &errBuf); err != nil {
		t.Fatalf("expected exit 0, got err=%v", err)
	}

	// 2. verify-pcap exit 2 on truncated file
	truncPath := filepath.Join(dir, "trunc.pcap")
	_ = os.WriteFile(truncPath, pcapBuf.Bytes()[:len(pcapBuf.Bytes())-5], 0o644)
	err := execute(context.Background(), []string{"verify-pcap", "--file=" + truncPath, "--receiver=" + snapPath}, &bytes.Buffer{}, &bytes.Buffer{})
	var coded exitError
	if !errors.As(err, &coded) || coded.code != 2 {
		t.Fatalf("expected exit code 2 on truncated file, got err=%v", err)
	}

	// 3. redact-pcap --audit exit 1 on raw file, exit 0 after redact-pcap!
	mapPath := filepath.Join("..", "..", "benchmarks", "redact-map.example.json")
	err = execute(context.Background(), []string{"redact-pcap", "--audit", "--input=" + pcapPath, "--redact-map=" + mapPath}, &bytes.Buffer{}, &bytes.Buffer{})
	if !errors.As(err, &coded) || coded.code != 1 {
		t.Fatalf("expected audit exit code 1 on raw file, got err=%v", err)
	}
	redactedPath := filepath.Join(dir, "redacted.pcap")
	if err := execute(context.Background(), []string{"redact-pcap", "--input=" + pcapPath, "--output=" + redactedPath, "--redact-map=" + mapPath}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatalf("redact-pcap failed: %v", err)
	}
	if err := execute(context.Background(), []string{"redact-pcap", "--audit", "--input=" + redactedPath, "--redact-map=" + mapPath}, &bytes.Buffer{}, &bytes.Buffer{}); err != nil {
		t.Fatalf("expected audit exit 0 on redacted file, got err=%v", err)
	}
}
