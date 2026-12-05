package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
