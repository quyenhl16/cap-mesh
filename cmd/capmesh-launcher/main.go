package main

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

const maxBinaryBytes = 256 << 20

type config struct {
	embedded string
	url      string
	dir      string
	connect  time.Duration
	download time.Duration
}

func main() {
	cfg := config{
		embedded: os.Getenv("CAPMESH_EMBEDDED_BINARY"),
		url:      os.Getenv("CAPMESH_BINARY_URL"),
		dir:      os.Getenv("CAPMESH_BINARY_DIR"),
	}
	if cfg.dir == "" {
		cfg.dir = "/run/capmesh/bin"
	}
	var err error
	cfg.connect, err = timeout("CAPMESH_BINARY_CONNECT_TIMEOUT", 2*time.Second)
	if err == nil {
		cfg.download, err = timeout("CAPMESH_BINARY_DOWNLOAD_TIMEOUT", 15*time.Second)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "launcher: download disabled: %v\n", err)
		cfg.url = ""
	}
	if err := launch(cfg, os.Args[1:], os.Stderr, replaceProcess); err != nil {
		fmt.Fprintf(os.Stderr, "launcher: %v\n", err)
		os.Exit(1)
	}
}

func timeout(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return duration, nil
}

// A successful exec never returns. Only startup/exec errors trigger fallback.
func launch(cfg config, args []string, log io.Writer, replace func(string, []string) error) error {
	if !filepath.IsAbs(cfg.embedded) {
		return fmt.Errorf("CAPMESH_EMBEDDED_BINARY must be an absolute path")
	}
	if cfg.url != "" {
		path, digest, err := fetch(cfg)
		if err == nil {
			fmt.Fprintf(log, "launcher: source=downloaded path=%q sha256=%s\n", path, digest)
			err = replace(path, append([]string{path}, args...))
			if err == nil {
				return nil
			}
		}
		fmt.Fprintf(log, "launcher: fallback=embedded reason=%q\n", err)
	}
	file, err := os.Open(cfg.embedded)
	if err != nil {
		return fmt.Errorf("open embedded binary: %w", err)
	}
	hash := sha256.New()
	_, copyErr := io.Copy(hash, file)
	closeErr := file.Close()
	if copyErr != nil {
		return fmt.Errorf("hash embedded binary: %w", copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close embedded binary: %w", closeErr)
	}
	fmt.Fprintf(log, "launcher: source=embedded path=%q sha256=%x\n", cfg.embedded, hash.Sum(nil))
	return replace(cfg.embedded, append([]string{cfg.embedded}, args...))
}

func fetch(cfg config) (string, string, error) {
	address, err := url.Parse(cfg.url)
	if err != nil || address.Host == "" || (address.Scheme != "http" && address.Scheme != "https") {
		return "", "", fmt.Errorf("CAPMESH_BINARY_URL must be an HTTP(S) URL")
	}
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: cfg.connect}).DialContext,
		TLSHandshakeTimeout:   cfg.connect,
		ResponseHeaderTimeout: cfg.download,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Timeout: cfg.download, Transport: transport}
	response, err := client.Get(cfg.url)
	if err != nil {
		return "", "", fmt.Errorf("download binary: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("download binary: HTTP %d", response.StatusCode)
	}
	if response.ContentLength > maxBinaryBytes {
		return "", "", fmt.Errorf("download binary exceeds %d bytes", maxBinaryBytes)
	}
	if err := os.MkdirAll(cfg.dir, 0o755); err != nil {
		return "", "", fmt.Errorf("create download directory: %w", err)
	}
	file, err := os.CreateTemp(cfg.dir, ".download-*")
	if err != nil {
		return "", "", fmt.Errorf("create download file: %w", err)
	}
	defer os.Remove(file.Name())
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(file, hash), io.LimitReader(response.Body, maxBinaryBytes+1))
	closeErr := file.Close()
	if err != nil {
		return "", "", fmt.Errorf("write downloaded binary: %w", err)
	}
	if closeErr != nil {
		return "", "", fmt.Errorf("close downloaded binary: %w", closeErr)
	}
	if size == 0 || size > maxBinaryBytes {
		return "", "", fmt.Errorf("invalid downloaded size: %d", size)
	}
	if err := os.Chmod(file.Name(), 0o755); err != nil {
		return "", "", fmt.Errorf("chmod downloaded binary: %w", err)
	}
	path := filepath.Join(cfg.dir, "capmesh")
	if err := os.Rename(file.Name(), path); err != nil {
		return "", "", fmt.Errorf("publish downloaded binary: %w", err)
	}
	return path, fmt.Sprintf("%x", hash.Sum(nil)), nil
}
