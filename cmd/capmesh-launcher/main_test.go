package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testConfig(t *testing.T) config {
	t.Helper()
	dir := t.TempDir()
	embedded := filepath.Join(dir, "embedded")
	if err := os.WriteFile(embedded, []byte("embedded binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	return config{embedded: embedded, dir: filepath.Join(dir, "downloads"), connect: time.Second, download: time.Second}
}

func TestDownloadedBinaryAndArguments(t *testing.T) {
	payload := []byte("downloaded binary")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	cfg := testConfig(t)
	cfg.url = server.URL
	var log bytes.Buffer
	err := launch(cfg, []string{"receiver", "--listen=:9000", "two words"}, &log, func(path string, args []string) error {
		data, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(data, payload) {
			t.Fatalf("download = %q, error = %v", data, err)
		}
		want := []string{path, "receiver", "--listen=:9000", "two words"}
		if !reflect.DeepEqual(args, want) {
			t.Fatalf("arguments = %q, want %q", args, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(payload))
	if !strings.Contains(log.String(), "source=downloaded") || !strings.Contains(log.String(), digest) {
		t.Fatalf("log = %s", log.String())
	}
	data, _ := os.ReadFile(cfg.embedded)
	if string(data) != "embedded binary" {
		t.Fatal("embedded binary was overwritten")
	}
}

func TestDownloadFailuresUseEmbedded(t *testing.T) {
	cases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{"not-found", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }},
		{"server-error", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }},
		{"empty", func(w http.ResponseWriter, r *http.Request) {}},
		{"truncated", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte("short"))
		}},
		{"too-large", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", fmt.Sprint(maxBinaryBytes+1))
		}},
		{"timeout", func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(tc.handler)
			defer server.Close()
			cfg := testConfig(t)
			cfg.url = server.URL
			cfg.download = 100 * time.Millisecond
			// A stale successful download must never be used after a failed fetch.
			if err := os.MkdirAll(cfg.dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(cfg.dir, "capmesh"), []byte("stale"), 0o755); err != nil {
				t.Fatal(err)
			}
			assertEmbedded(t, cfg)
			files, _ := filepath.Glob(filepath.Join(cfg.dir, ".download-*"))
			if len(files) != 0 {
				t.Fatalf("partial files retained: %v", files)
			}
		})
	}
}

func assertEmbedded(t *testing.T, cfg config) {
	t.Helper()
	var log bytes.Buffer
	calls := 0
	err := launch(cfg, []string{"--example"}, &log, func(path string, args []string) error {
		calls++
		if path != cfg.embedded || !reflect.DeepEqual(args, []string{cfg.embedded, "--example"}) {
			t.Fatalf("unexpected execution %q %q", path, args)
		}
		return nil
	})
	if err != nil || calls != 1 || !strings.Contains(log.String(), "source=embedded") {
		t.Fatalf("calls=%d, error=%v, log=%s", calls, err, log.String())
	}
}

func TestEmptyURLAndBadDirectory(t *testing.T) {
	cfg := testConfig(t)
	assertEmbedded(t, cfg)
	cfg.url = "file:///binary"
	assertEmbedded(t, cfg)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("new"))
	}))
	defer server.Close()
	cfg.url = server.URL
	cfg.dir = cfg.embedded // A regular file cannot be a download directory.
	assertEmbedded(t, cfg)
}

func TestExecFailureFallsBack(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("wrong architecture or invalid executable"))
	}))
	defer server.Close()
	cfg := testConfig(t)
	cfg.url = server.URL
	var calls []string
	var log bytes.Buffer
	err := launch(cfg, nil, &log, func(path string, args []string) error {
		calls = append(calls, path)
		if path != cfg.embedded {
			return errors.New("exec format error")
		}
		return nil
	})
	if err != nil || !reflect.DeepEqual(calls, []string{filepath.Join(cfg.dir, "capmesh"), cfg.embedded}) {
		t.Fatalf("calls=%v, error=%v", calls, err)
	}
	if !strings.Contains(log.String(), "exec format error") {
		t.Fatal(log.String())
	}
}

func TestTimeoutConfiguration(t *testing.T) {
	for _, value := range []string{"bad", "0s", "-1s"} {
		t.Setenv("LAUNCHER_TEST_TIMEOUT", value)
		if _, err := timeout("LAUNCHER_TEST_TIMEOUT", time.Second); err == nil {
			t.Fatalf("accepted %q", value)
		}
	}
	t.Setenv("LAUNCHER_TEST_TIMEOUT", "3s")
	if got, err := timeout("LAUNCHER_TEST_TIMEOUT", time.Second); err != nil || got != 3*time.Second {
		t.Fatalf("timeout=%v, error=%v", got, err)
	}
}
