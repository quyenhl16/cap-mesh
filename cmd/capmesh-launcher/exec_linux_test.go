package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// This helper becomes the application process so SIGTERM tests real exec semantics.
func TestLinuxExecHelper(t *testing.T) {
	if os.Getenv("CAPMESH_TEST_EXEC_HELPER") != "1" {
		return
	}
	cfg := config{
		embedded: os.Getenv("CAPMESH_EMBEDDED_BINARY"), url: os.Getenv("CAPMESH_BINARY_URL"),
		dir: os.Getenv("CAPMESH_BINARY_DIR"), connect: time.Second, download: time.Second,
	}
	if err := launch(cfg, []string{"--example", "two words"}, os.Stderr, replaceProcess); err != nil {
		t.Fatal(err)
	}
	os.Exit(0)
}

func TestLinuxExecSignalsAndEnvironment(t *testing.T) {
	script := []byte("#!/bin/sh\ntrap 'exit 42' TERM\nprintf '%s\\n' \"$1\" \"$2\" \"$CAPMESH_TEST_VALUE\" > \"$CAPMESH_TEST_READY\"\nwhile :; do :; done\n")
	for _, downloaded := range []bool{false, true} {
		name := "embedded-after-exec-error"
		payload := []byte("invalid ELF binary")
		if downloaded {
			name, payload = "downloaded", script
		}
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(payload)
			}))
			defer server.Close()
			cfg := testConfig(t)
			if err := os.WriteFile(cfg.embedded, script, 0o755); err != nil {
				t.Fatal(err)
			}
			ready := filepath.Join(t.TempDir(), "ready")
			cmd := exec.Command(os.Args[0], "-test.run=^TestLinuxExecHelper$")
			cmd.Env = append(os.Environ(), "CAPMESH_TEST_EXEC_HELPER=1", "CAPMESH_EMBEDDED_BINARY="+cfg.embedded,
				"CAPMESH_BINARY_URL="+server.URL, "CAPMESH_BINARY_DIR="+cfg.dir,
				"CAPMESH_TEST_READY="+ready, "CAPMESH_TEST_VALUE=inherited")
			var output bytes.Buffer
			cmd.Stdout, cmd.Stderr = &output, &output
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill() })
			deadline := time.Now().Add(5 * time.Second)
			for {
				data, _ := os.ReadFile(ready)
				if string(data) == "--example\ntwo words\ninherited\n" {
					break
				}
				if time.Now().After(deadline) {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					t.Fatalf("application did not start: %s", output.String())
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			select {
			case err := <-done:
				status, ok := err.(*exec.ExitError)
				if !ok || status.ExitCode() != 42 {
					t.Fatalf("application signal result: %v, output: %s", err, output.String())
				}
			case <-time.After(5 * time.Second):
				_ = cmd.Process.Kill()
				<-done
				t.Fatal("application did not receive SIGTERM")
			}
			want := "source=embedded"
			if downloaded {
				want = "source=downloaded"
			}
			if !strings.Contains(output.String(), want) {
				t.Fatal(output.String())
			}
		})
	}
}
