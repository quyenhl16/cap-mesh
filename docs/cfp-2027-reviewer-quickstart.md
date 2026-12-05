# CapMesh 0.3.2 — Independent Reviewer Reproduction Quickstart

This guide enables an independent reviewer to **(A) verify all frozen CFP results offline in under 60 seconds** using only Python 3.6+ standard library and Go 1.24+, and **(B) run fresh Kubernetes trials** from Git tag `0.3.2` to confirm that the diagnostic invariants hold on new runs.

---

## 1. Frozen Release & Artifact Hashes

| Item | Value |
| --- | --- |
| **Git Tag / Commit** | `0.3.2` / `6accc2bcf31328390f6cf12afabcfb29890131d9` |
| **Provenance Label** | `v0.3.2-6accc2b` |
| **Evidence Archive** | `capmesh-v0.3.2-cfp-evidence-2026-12-05.tar.gz` |
| **Archive SHA-256** | `074f2daa4da20ddd3f688bd6ef9861290289bc4a9658be61e31bb0e67e22ffc3` |
| **`capmesh-server` SHA-256** | `19de8745e44f6e37711001549fcee1992b4cd7f4a6d990051364be7b1c067da8` |
| **`capmesh-agent` SHA-256** | `665b5185a58f21c2ade23c48b569373498b384a5361751fcec0603b40f60b8dd` |
| **`capmesh-benchmark` SHA-256** | `7a7f8593974a76a93c142396193472a64fbb13c2085cfe9f44f4c206d53cb303` |

---

## 2. Part A — Offline Verification & Bitset Replay (No Cluster Required)

### Step 1: Checkout Tag `0.3.2` and Run Unit Tests

```bash
git checkout 0.3.2
GO111MODULE=on go test -mod=vendor ./...
PYTHONPATH=benchmarks/scripts python3 -m unittest discover -s benchmarks/scripts -p 'test_*.py'
```

*(Optional)* Reproduce the 3-way transport codec micro-benchmark (`v1_copy → v1_opt → v2_packed`):

```bash
GO111MODULE=on go test -mod=vendor -run=^$ -bench=BenchmarkTransportCodecPipeline -benchmem ./internal/adapter/grpcapi
```

### Step 2: Verify Archive Integrity and Provenance

```bash
sha256sum .cache/cfp-v0.3.2-evidence/capmesh-v0.3.2-cfp-evidence-2026-12-05.tar.gz
# Expected: 074f2daa4da20ddd3f688bd6ef9861290289bc4a9658be61e31bb0e67e22ffc3

mkdir -p /tmp/capmesh-v032-review
tar -xzf .cache/cfp-v0.3.2-evidence/capmesh-v0.3.2-cfp-evidence-2026-12-05.tar.gz -C /tmp/capmesh-v032-review
cat /tmp/capmesh-v032-review/provenance/provenance.json
```

### Step 3: Reconstruct 2×2 Tables Directly from Raw Bitsets

`replay-results.py` recomputes the intersection and set differences (`[Both, ReceiverOnly, SubscriberOnly, Neither]`) and first 5 example sequence IDs directly from `receiverSnapshot.seen` and `subscribers[i].seen` 64-bit word bitsets, failing with exit code `1` if any count or example ID disagrees with the recorded evidence:

```bash
# Replay all 6 Case C runs (3 control + 3 fault)
python3 benchmarks/scripts/replay-results.py /tmp/capmesh-v032-review/runs/af-c

# Replay all 6 Case B1 runs (12 subscriber streams: 6 fast + 6 slow)
python3 benchmarks/scripts/replay-results.py /tmp/capmesh-v032-review/runs/af-b1

# Inspect verified per-job Markdown reports for baseline and 100k pps runs
cat /tmp/capmesh-v032-review/runs/af-baseline/cm-v032-base-on-1/report.md
cat /tmp/capmesh-v032-review/runs/hl-af-100k-t1/cm-v32-100k-t1-100k/report.md
```

Expected output: every line prints `RAW_REPLAY_PASS` with exact `[Both, ReceiverOnly, SubscriberOnly, Neither]` counts matching [`cfp-2027-case-study.md`](cfp-2027-case-study.md).

### Step 4: Blind Diagnostic Exercise for Reviewers

Before opening `summary.md` or `validation-summary.json`, inspect the raw evidence of two mystery fault runs and record your operational diagnosis (Network/CNI drop vs. Application socket drop vs. Capture subscriber drop):

```bash
# Mystery Run 1: inspect 2x2 cells + receiver socket drop counters
python3 -c 'import json; r=json.load(open("/tmp/capmesh-v032-review/runs/af-c/cm-v032-c-fault-2.result.json")); print("runId:", r["runId"], "evidence:", r["subscribers"][0]["evidence"], "socketStats:", {k:v for k,v in r["receiverSnapshot"].items() if k!="seen"})'

# Mystery Run 2: inspect 2x2 cells for both subscribers + server drop delta
python3 -c 'import json; r=json.load(open("/tmp/capmesh-v032-review/runs/af-b1/cm-v032-b1-fault-1.result.json")); print("runId:", r["runId"]); [print("sub", s["index"], s["evidence"]) for s in r["subscribers"]]'
grep '^capmesh_server_subscriber_drops_total' \
  /tmp/capmesh-v032-review/runs/af-b1/cm-v032-b1-fault-1.{before,after}.prom
```

Then compare your diagnosis against Section 4.2 (`runId=a8c98517`) and Section 4.3 (`runId=29a44999`) of [`cfp-2027-case-study.md`](cfp-2027-case-study.md).

---

## 3. Part B — Running Fresh Trials on a Kubernetes Cluster

### Prerequisites
- Linux Kubernetes cluster (tested on RHEL 8.10 / kernel `4.18+`, Calico CNI) with `capmesh` namespace deployed (`deploy/base`) and `benchmarks/k8s` receiver Service/Deployment applied.
- Cluster permissions to update `ConfigMap`/`Deployment`/`DaemonSet`, create `Job`s in `capmesh`, and read Pod `/metrics` via API proxy.
- Replace `<RUNNER_NODE>`, `<CAPTURE_NODE>`, `<INTERFACE_LIST>`, and `<BINARY_BASE_URL>` below with your cluster's values (on the reference lab: `bchnicom03`, `bchnicom04`, `--interface bond2.1005 --interface bond2 --interface ens3f1`, `http://192.168.5.90:20200`).

### Step 1: Build Frozen Binaries and Record Provenance

```bash
git checkout 0.3.2
OUT=$(mktemp -d /tmp/capmesh-repro-XXXXXXXX)
mkdir -p "$OUT/build" "$OUT/runs"

tar --exclude='__pycache__' --exclude='benchmarks/results' -czf "$OUT/source.tar.gz" \
  api cmd internal vendor deploy benchmarks go.mod go.sum \
  Dockerfile.agent Dockerfile.server Dockerfile.benchmark VERSION

for role in server agent benchmark; do
  GO111MODULE=on CGO_ENABLED=0 go build -mod=vendor -trimpath \
    -ldflags='-s -w' -o "$OUT/build/capmesh-$role" "./cmd/capmesh-$role"
done

python3 benchmarks/scripts/collect-lab-evidence.py provenance \
  --output "$OUT/provenance" --source-label "v0.3.2-repro" \
  --source "$OUT/source.tar.gz" \
  --server "$OUT/build/capmesh-server" \
  --agent "$OUT/build/capmesh-agent" \
  --benchmark "$OUT/build/capmesh-benchmark"
```

Publish `$OUT/provenance/capmesh-{server,agent,benchmark}` to your HTTP binary server (or container image), configure strict `AF_PACKET` (`CAPMESH_CAPTURE_ENGINE=afpacket`, `CAPMESH_RECORD_DIR=""`), restart `capmesh-server`, `capmesh-agent`, and `capmesh-benchmark-receiver`, and verify `capmesh_server_transport_connections{protocol="v2"}` equals the connected agent count.

### Step 2: Run 5-Second Smoke Pilot (Initializes Prometheus Counter Series)

```bash
BIN_SHA=$(sha256sum "$OUT/provenance/capmesh-benchmark" | awk '{print $1}')
python3 benchmarks/scripts/run-case-b1.py \
  --output "$OUT/runs/pilot" --prefix cm-repro-plt \
  --binary-url "<BINARY_BASE_URL>/capmesh-benchmark" --binary-sha256 "$BIN_SHA" \
  --source-label "v0.3.2-repro" --runner-node "<RUNNER_NODE>" \
  --trials 1 --packet-rate 1000 --duration-seconds 5
```

*(Note: `run-case-b1.py` exits `0` when `B1_REPRODUCED`; pilot data is excluded from formal reporting.)*

### Step 3: Run Representative Formal Experiments

```bash
# 1. Baseline calibration (capture-off vs strict AF_PACKET)
PYTHONPATH=benchmarks/scripts python3 benchmarks/scripts/run-stage4-baseline.py \
  --output "$OUT/runs/af-baseline" --prefix cm-repro-base \
  --provenance "$OUT/provenance/provenance.json" \
  --binary-url "<BINARY_BASE_URL>/capmesh-benchmark" --expected-engine afpacket \
  --capture-node "<CAPTURE_NODE>" --runner-node "<RUNNER_NODE>" \
  --interface bond2.1005 --interface bond2 --interface ens3f1 \
  --trials 1 --packet-rate 1000 --duration-seconds 30

# 2. Case C (slow receiver -> SubscriberOnly == socketDrops)
PYTHONPATH=benchmarks/scripts python3 benchmarks/scripts/run-case-c.py \
  --output "$OUT/runs/af-c" --prefix cm-repro-c \
  --binary-url "<BINARY_BASE_URL>/capmesh-benchmark" --binary-sha256 "$BIN_SHA" \
  --source-label "v0.3.2-repro" --receiver-node "<CAPTURE_NODE>" --runner-node "<RUNNER_NODE>" \
  --trials 1 --provenance "$OUT/provenance/provenance.json" --expected-engine afpacket \
  --interface bond2.1005 --interface bond2 --interface ens3f1

# 3. Case B1 (slow subscriber -> ReceiverOnly == serverDropDelta)
PYTHONPATH=benchmarks/scripts python3 benchmarks/scripts/run-case-b1.py \
  --output "$OUT/runs/af-b1" --prefix cm-repro-b1 \
  --binary-url "<BINARY_BASE_URL>/capmesh-benchmark" --binary-sha256 "$BIN_SHA" \
  --source-label "v0.3.2-repro" --runner-node "<RUNNER_NODE>" \
  --trials 1 --packet-rate 1000 --duration-seconds 30 \
  --slow-delay-ms 1000 --drain-seconds 10 --stream-wait-seconds 30 \
  --provenance "$OUT/provenance/provenance.json" --expected-engine afpacket \
  --interface bond2.1005 --interface bond2 --interface ens3f1

# 4. Replay-verify your fresh runs
python3 benchmarks/scripts/replay-results.py "$OUT/runs/af-c"
python3 benchmarks/scripts/replay-results.py "$OUT/runs/af-b1"
```

### Expected Reproduction Criteria on Fresh Runs
Exact drop counts will vary slightly with OS scheduling, but a valid reproduction confirms:
1. **Baseline:** `Both == 30,000` (`0%` receiver and capture loss), `evidenceStatus == VERIFIED`.
2. **Case C Fault:** `ReceiverOnly == 0`, `Neither == 0`, `SubscriberOnly > 0`, and `SubscriberOnly` matches `/proc/net/udp` per-socket `drops` delta.
3. **Case B1 Fault:** Receiver and fast `sub0` observe `Both == 30,000`, slow `sub1` observes `ReceiverOnly > 0` (`SubscriberOnly == 0`), and `ReceiverOnly` matches `capmesh_server_subscriber_drops_total` delta across the isolated session.
