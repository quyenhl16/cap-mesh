# CapMesh Kubernetes benchmark

The benchmark uses one binary in two roles:

```text
runner Job -> UDP -> receiver Deployment
     \-> CapMesh session -> agent -> server -> runner subscriber
```

The runner asks CapMesh to capture ingress traffic for the receiver Deployment.
It embeds a run ID, sequence number, and send timestamp in every packet, then
reports throughput, loss, duplicate packets, ordering, and end-to-end latency.

The receiver also exposes HTTP control on TCP 9001. The runner registers the
measurement and warm-up IDs before sending and freezes a sequence snapshot after
drain. Upgrade both receiver and runner binaries and apply the updated Service
before using schema v2. The agent and server keep their current protocol.

## Build the image

From the repository root:

```bash
docker build -f Dockerfile.benchmark \
  --build-arg VERSION=0.1.0 \
  --build-arg GIT_COMMIT=$(git rev-parse --short HEAD) \
  -t capmesh-benchmark:latest .
```

Push the image to the registry used by the cluster, or load it into the local
cluster. Update the image in `k8s/receiver-deployment.yaml` and
`k8s/runner-job.yaml` when it is not available as `capmesh-benchmark:latest`.

The manifests use the existing `capmesh` namespace and expect these CapMesh
secrets to exist:

- `capmesh-auth`, key `token`.
- `capmesh-tls`, key `ca.crt`.

For an insecure development deployment, remove the secret mounts and replace
the TLS/token arguments in the runner Job with `--insecure`.

## Deploy the receiver

```bash
kubectl apply -k benchmarks/k8s
kubectl -n capmesh rollout status deployment/capmesh-benchmark-receiver
```

Keep the receiver at one replica. The runner targets this Deployment with
`maxPods=1` so each generated packet has one controlled destination.

## Run a benchmark

Select a strict capture backend before collecting a comparison. This prevents
the `auto` mode from silently measuring dumpcap after an AF_PACKET startup
failure:

```bash
# Baseline
kubectl apply -k deploy/overlays/benchmark-dumpcap

# Candidate, after saving the baseline result and metric snapshots
kubectl apply -k deploy/overlays/benchmark-afpacket
```

Wait for `daemonset/capmesh-agent` to finish rolling out after each change.

The default Job runs `scenarios/baseline.yaml`:

```bash
kubectl -n capmesh delete job capmesh-benchmark-runner --ignore-not-found
kubectl apply -f benchmarks/k8s/runner-job.yaml
kubectl -n capmesh logs -f job/capmesh-benchmark-runner
```

To run another built-in scenario, change the `--scenario` argument in
`runner-job.yaml` to one of:

- `/benchmarks/scenarios/small-packets.yaml`
- `/benchmarks/scenarios/large-packets.yaml`
- `/benchmarks/scenarios/fanout.yaml`

Every scenario setting can be overridden by a command-line flag. For example:

```yaml
args:
  - run
  - --scenario=/benchmarks/scenarios/baseline.yaml
  - --packet-rate=50000
  - --duration=2m
  - --version-label=phase-1-rebatch
```

The human-readable report contains a Markdown 2x2 table for each subscriber.
The Job writes full schema-v2 JSON to `/results/result.json` and also emits it
as one `CAPMESH_RESULT_JSON` record in stdout. Save that record from the Job log:

```bash
kubectl -n capmesh logs job/capmesh-benchmark-runner > runner.log
sed -n 's/^CAPMESH_RESULT_JSON //p' runner.log > result.json
```

The termination message is now a bounded summary, useful when finding failed or
incomplete runs. It cannot be used as input to `compare`. Save it separately:

```bash
kubectl -n capmesh get pod \
  -l job-name=capmesh-benchmark-runner \
  -o jsonpath='{.items[0].status.containerStatuses[0].state.terminated.message}' \
  > summary.json
```

The Job is retained for one hour. Its results volume is an `emptyDir` and is
removed with the Pod. Copy logs promptly and check that the full JSON marker is
present. For large bitsets or many subscribers, cluster log rotation may discard
the record; use a persistent results volume or a local runner with `--output`
for long-term evidence. A completed Pod cannot run `kubectl exec` to retrieve its
files. Receiver snapshots are already included in the full result.

## Phase 2 receiver and report checks

The runner logs registration, session ID and measurement timings to stderr.
Control calls and subscriber header setup default to a 10-second timeout.
Receiver HTTP requests have a 5-second timeout. `--stream-wait=10s` controls the
post-stop wait for EOF independently of `--drain` before stop.

Start with a short low-load run by overriding the runner Job arguments:

```yaml
- --packet-rate=1000
- --duration=10s
- --max-p99-latency=500ms
```

The baseline scenario retains its original 300 ms reorder window and 100 ms P99
budget so historical configurations keep their meaning. For a new calibration,
choose a latency budget that covers the reorder window, record the override and
use the same settings for both backends.

For receiver-only delivery, use `--capture-disabled` or the built-in
`/benchmarks/scenarios/receiver-only.yaml`. This mode skips CapMesh dial, token
files and session creation. Receiver HTTP/UDP connectivity is still required.
For a local pair of binaries:

```bash
# Terminal 1
capmesh-benchmark receiver --listen=127.0.0.1:9000 --control-listen=127.0.0.1:9001

# Terminal 2
capmesh-benchmark run --capture-disabled --receiver=127.0.0.1:9000 \
  --receiver-control=http://127.0.0.1:9001 --packet-rate=1000 --duration=1s \
  --warmup=0s --settle=0s --drain=100ms --output=result.json
```

Full results contain receiver and subscriber bitsets. Each 2x2 table compares
unique sequences within the range of successful UDP writes. Duplicate and
out-of-range observations do not enter the four cells. The cells sum to
`metrics.packetsSent`. A successful write to the sender's UDP socket does not establish
that a datagram left the host. Receiver `received` establishes an application
read, while subscriber receipt establishes observation at the capture point.

`validity=complete` means the measurement protocol finished; the SLO `verdict`
can still be FAIL, including in intentional-loss experiments. Receiver delivery
and subscriber missing rates are checked against `maxLossPercent`; capture-only
latency is checked against `maxP99Latency`. `partial` preserves observations from
interrupted runs; `unknown` indicates missing or invalid receiver evidence. Each
subscriber has its own EOF/error/canceled/timeout status and evidence validity.
Healthy subscribers retain complete evidence when only another subscriber
fails. A timeout while backlog remains cannot prove permanent loss. Receiver
restart, ID mismatch, missing data and expired registration never become zero
loss. JSON v1 remains readable, with receiver evidence shown as N/A. The legacy
`packetsLost` field still means sent minus subscriber 1's unique observations.

Receiver defaults reserve 32 MiB for live plus frozen bitsets, retain at most 32
runs for 15 minutes, and accept at most 10 million packets per run. Configure
`--run-budget-bytes`, `--max-runs` and `--run-ttl` on the receiver if needed. The
control API is intended for an isolated lab network. Snapshot retries for one
instance/run return the same frozen set, even if more datagrams arrive later.
Malformed, unknown-run and after-freeze diagnostics have receiver-instance scope;
warm-up, duplicate and out-of-range counts belong to the registered run.
The runner accepts up to 64 subscribers, with a separate 32 MiB total bitset
budget and bounded latency sampling on subscriber 1.

For performance diagnostics, save server and agent Prometheus snapshots before
and after each run. The port-forward commands and the metrics to compare are in
[`docs/observability.md`](../docs/observability.md).

## Compare two runs

Build the binary locally with `make benchmark`, then run:

```bash
bin/capmesh-benchmark compare \
  --base results/0.1.0-baseline.json \
  --candidate results/phase-1-rebatch.json
```

Use the same scenario, cluster, node placement, CapMesh configuration, and
resource limits for both runs. Run a scenario several times before treating a
small difference as an improvement or regression.

`compare` accepts compatible v1/v2 capture-enabled results and compares the same
legacy subscriber measurements. It rejects incomplete v2 results, capture-off
results and changed receiver/drain/stream-wait settings. A v1/v2 comparison has
no receiver-delivery comparison because v1 lacks that evidence.
Receiver instrumentation also changes the workload cost. Use historical v1
comparisons for context, and rerun both backends with the same benchmark binary
when attributing a performance improvement to the capture backend.

## Case C: receiver socket overflow

The Linux receiver records requested/actual `SO_RCVBUF`, socket inode, receive
queue bytes and socket drop counters from `/proc/net/udp`. It also samples
`Udp:RcvbufErrors` and the receiver network namespace inode. The runner opens
the counter window after warmup, before measured traffic, and closes it at the
frozen snapshot after drain. Missing samples, changed identities and decreased
counters produce `unknown`, never an assumed zero. Windows reports `unknown`.
These counters support a run-level explanation; they do not identify the reason
for dropping an individual sequence. Namespace counters can include other sockets.
Linux doubles the requested receive buffer for bookkeeping and applies system
limits; always report the returned value ([socket documentation](https://man7.org/linux/man-pages/man7/socket.7.html)).

First run the small-buffer control at the intended load. If it has no loss,
enable pacing with `receiver --read-buffer=32768 --read-delay=2ms`.
The control uses the same buffer and `--read-delay=0s`. Pacing is a lab fault
injection and defaults to zero in normal deployments.

For an existing benchmark deployment with the new binary served over HTTP:

```bash
python3 benchmarks/scripts/run-case-c.py \
  --output /tmp/capmesh-case-c-run1 \
  --binary-url http://BINARY_HOST:20200/capmesh-benchmark \
  --binary-sha256 SHA256_OF_SERVED_BINARY \
  --source-label SOURCE_COMMIT_OR_ARCHIVE_HASH \
  --receiver-node RECEIVER_NODE --runner-node RUNNER_NODE
python3 benchmarks/scripts/replay-results.py /tmp/capmesh-case-c-run1
```

The script requires kubectl rights to patch the receiver and create Jobs in
`capmesh`, plus the existing TLS/auth secrets and launcher-enabled image. It
retains that deployment's image and pull credentials. Output must be an empty
directory; use a fresh `--prefix` for subsequent runs. It runs three paired
control/fault trials, each 512-byte frames, 1000 pps, 10 seconds, one fast
subscriber, no warmup, two seconds settle/drain and a 500 ms subscriber P99
threshold. No warmup keeps the counter window free of queued warmup datagrams.
The node options keep placement constant and require different nodes.

A valid C result has a complete measurement, subscriber-only sequences,
positive socket drops, and an empty receive queue after drain. The script
requires socket drops to equal receiver missing sequences in this isolated lab;
if the queue remains nonempty, increase drain and repeat both configurations.
The fault Job is expected to fail the zero-loss SLO (`verdict=FAIL`) while its
measurement remains `validity=complete`. This is a successful fault experiment.
The script saves full JSON, logs, Job manifests, pod details, receiver snapshots
and a comparison summary. It restores original receive arguments and node
selection in `finally`, retaining the newer binary URL. If interrupted forcibly,
restore from `receiver-before.json`. The existing full-result/log retention
limits still apply; copy this output before Job TTL expires.

## Case B1: slow subscriber

See the [Kubernetes B1 runbook](../docs/cfp-2027-case-b1-runbook.md) for build,
hot reload, recorder isolation, paired trials, metrics and acceptance criteria.
Kubernetes reproduction has been verified for one smoke pair and three measured
pairs using the dumpcap configuration. See the [validation report](../docs/cfp-2027-case-b1-validation.md)
and [raw evidence](results/case-b1-2026-12-05/README.md). AF_PACKET trials remain pending.

`--subscriber-read-delay=1s --slow-subscriber=1 --subscribers=2
--independent-subscribers` paces the selected zero-based subscriber before each
gRPC batch read during measured traffic. Both streams continue receiving actual
server output; the runner never discards packets for fault injection. Pacing is
released before drain, including any active wait. Subscriber 0 supplies legacy
latency measurements and should stay fast for B1. `--require-isolated-server`
rejects other active sessions at preflight, before measurement and after drain;
recorder/consumer inventory still needs the runbook's process metrics and an
exclusive lab window. Normal benchmarks keep all these options disabled.

[run-case-b1.py](scripts/run-case-b1.py) creates paired Jobs, pins their gRPC
connections to one server Pod, samples metrics, and writes `summary.md` plus raw
JSON/manifests/logs. It distinguishes reproduced loss from buffering without
loss and invalid observations. It never patches deployments. Default parameters
are starting points for calibration, not measured K8s acceptance results.

## Stage 4: frozen provenance and per-run evidence

Use the [stage-4 runbook](../docs/cfp-2027-stage-4-runbook.md) for the complete
baseline/C/B1 matrix and optional interleaved backend comparison.
[collect-lab-evidence.py](scripts/collect-lab-evidence.py) freezes source and three
binaries once, then collects read-only before/after metadata and server/agent
metrics. It records executable SHA256, runtime configuration, image/container
identity, Node versions, MTU/capture-veth mapping and offload probes. Missing
tools/samples and counter resets stay explicit; manual CNI/clock/offload reports
can still be required even when runtime/engine verification succeeds.

[run-stage4-baseline.py](scripts/run-stage4-baseline.py) creates paired capture-off/on
Jobs. C/B1 accept `--provenance PATH --expected-engine afpacket` to add the same
per-Job evidence. All drivers retain raw artifacts and simple Markdown/JSON
reports. These additions have local tests; stage-4 Kubernetes execution is pending.

## Scenario fields

```yaml
name: baseline-512b-10kpps
receiver: capmesh-benchmark-receiver:9000
receiverControl: http://capmesh-benchmark-receiver:9001
captureDisabled: false
rpcTimeout: 10s
streamWait: 10s
targetNamespace: capmesh
targetKind: deployment
targetName: capmesh-benchmark-receiver
packetSize: 512
packetRate: 10000
duration: 1m
warmup: 10s
settle: 2s
drain: 2s
subscribers: 1
snaplen: 65535
reorderWindow: 300ms
maxLossPercent: 0.1
maxP99Latency: 100ms
```

`packetSize` is the intended Ethernet frame size without FCS. The current
generator uses IPv4/UDP, so the UDP payload is `packetSize - 42` bytes. The
minimum supported size is 62 bytes.

The runner marks the generator as saturated when its actual send rate is below
95% of the requested rate. Saturated runs should not be used as a CapMesh
capacity baseline.
