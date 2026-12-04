# Startup binary downloads

The agent, server and benchmark images include a launcher. On container startup,
the launcher downloads an optional Linux binary, logs its SHA-256 to stderr and
executes it with the container's arguments and environment. The application
becomes PID 1 and receives Kubernetes termination signals directly.

| Setting | Default | Purpose |
| --- | --- | --- |
| `CAPMESH_BINARY_URL` | Empty | HTTP(S) binary URL. Empty runs the embedded binary. |
| `CAPMESH_BINARY_CONNECT_TIMEOUT` | `2s` | TCP connection and TLS handshake timeout. |
| `CAPMESH_BINARY_DOWNLOAD_TIMEOUT` | `15s` | Total download timeout, including redirects and body. |
| `CAPMESH_BINARY_DIR` | `/run/capmesh/bin` | Writable download directory. |

The launcher accepts HTTP 200, downloads at most 256 MiB into a temporary file,
then makes the file executable and renames it. Failed downloads, empty files,
invalid timeout settings, filesystem errors and OS execution errors fall back to
the original binary at `CAPMESH_EMBEDDED_BINARY`, which is set by each image.
Every startup attempts a fresh download. A failed attempt uses the embedded
binary even if an older download exists on the volume. Application errors after
a successful exec follow the container restart policy. Each restart retries the
URL.

## Kubernetes

Build and deploy the updated images once. Configure the individual URLs in
`deploy/base/configmap.yaml` or your overlay:

```yaml
CAPMESH_AGENT_BINARY_URL: http://192.168.5.90:20200/capmesh-agent
CAPMESH_SERVER_BINARY_URL: http://192.168.5.90:20200/capmesh-server
```

Apply your overlay, then restart the workloads to load the ConfigMap and fetch
the binary:

```bash
kubectl apply -k deploy/overlays/production
kubectl -n capmesh rollout restart deployment/capmesh-server
kubectl -n capmesh rollout restart daemonset/capmesh-agent
kubectl -n capmesh rollout status deployment/capmesh-server
kubectl -n capmesh rollout status daemonset/capmesh-agent
```

For subsequent code changes, publish new binaries at those URLs and restart the
corresponding workloads. Set the URL to an empty string and restart to return
to the embedded binary. Restarts interrupt active capture sessions. For custom
download timeouts, allow the same startup time in your health probes.

The manifests mount an `emptyDir` at `/run/capmesh`. Server and benchmark volume
permissions allow UID/GID 65532 to write there. The benchmark keeps its read-only
root filesystem. Set `CAPMESH_BINARY_URL` in both benchmark manifests to
`http://192.168.5.90:20200/capmesh-benchmark`, restart the receiver, and recreate
the runner Job. The updated manifests include this variable with an empty value.

## Build and publish binaries

For Linux amd64 nodes, run on a build machine with Go installed:

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -mod=vendor -trimpath -o bin/capmesh-agent ./cmd/capmesh-agent
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -mod=vendor -trimpath -o bin/capmesh-server ./cmd/capmesh-server
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -mod=vendor -trimpath -o bin/capmesh-benchmark ./cmd/capmesh-benchmark
```

On PowerShell, set the variables before running the same `go build` commands:

```powershell
$env:GOOS = 'linux'
$env:GOARCH = 'amd64'
$env:CGO_ENABLED = '0'
go build -mod=vendor -trimpath -o bin/capmesh-agent ./cmd/capmesh-agent
go build -mod=vendor -trimpath -o bin/capmesh-server ./cmd/capmesh-server
go build -mod=vendor -trimpath -o bin/capmesh-benchmark ./cmd/capmesh-benchmark
```

Publish each file to a temporary name on the HTTP server and rename after the
upload completes. Use `GOARCH=arm64` and architecture-specific URLs for arm64
nodes. The downloaded binary must match the node and the installed runtime
dependencies. The agent still uses the image's dumpcap and iproute2.

The URL is a source of executable code. Use your trusted build server; HTTP
provides no transport authenticity. For benchmark reports, save the launcher's
`source=downloaded` or `source=embedded` log and SHA-256 alongside the binary's
source commit. A mutable URL can serve different bytes on different restarts.

## Docker

```bash
docker run --rm -e CAPMESH_BINARY_URL=http://192.168.5.90:20200/capmesh-benchmark capmesh-benchmark:dev help
```

For `--read-only` containers, mount a writable executable directory at
`/run/capmesh` with permissions for the image's user. The image itself has a
writable `/run/capmesh/bin` owned by its runtime user for ordinary Docker runs.
