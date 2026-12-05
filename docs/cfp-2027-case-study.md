# Where Did the Packets Go? Distinguishing Application Loss from Capture Loss on Kubernetes

**Document role:** Technical case study and claim-to-evidence traceability reference supporting the Cloud Native Rejekts EU 2027 CFP submission (and subsequent KubeCon 2027 extensions).  
**Software release:** `CapMesh 0.3.2` (Git commit `6accc2bcf31328390f6cf12afabcfb29890131d9`, frozen provenance label `v0.3.2-6accc2b`).  
**Evidence archive:** `capmesh-v0.3.2-cfp-evidence-2026-12-05.tar.gz` (SHA-256 `074f2daa4da20ddd3f688bd6ef9861290289bc4a9658be61e31bb0e67e22ffc3`).

---

## 1. Motivation and Core Question

During Kubernetes incident response, platform engineers and SREs routinely capture packet streams from Pod `veth`/Calico interfaces or host uplinks. When expected packets are absent from a capture stream, responders face an immediate operational fork:

1. **Network or application path problem:** Did the packet fail to reach the Pod, or did the application's own socket drop it before userspace read it?
2. **Observation artifact:** Did the application actually receive the packet while the capture socket, agent queue, aggregation server, or subscriber stream dropped it?

Acting on the wrong hypothesis wastes critical incident time—either chasing phantom CNI/switch drops when only the capture consumer lagged, or blaming the capture tool when an application's UDP receive buffer is overflowing.

**Core research question:** *When an independent application receiver and a distributed Kubernetes packet-capture subscriber stream observe different sets of datagrams, what can an SRE rigorously conclude, which scoped kernel/pipeline counters corroborate that conclusion, and what are the resource trade-offs of keeping the capture pipeline lossless up to 100,000 packets/second?*

---

## 2. Related Work and Positioning

Distributed Kubernetes packet capture is well represented in the cloud-native ecosystem, including **ksniff** (per-Pod `tcpdump` streaming), **Capper** (multi-target gRPC PCAPNG gateway), **KubeSkoop** (multi-node/Pod capture tasks), **Inspektor Gadget** (Kubernetes-enriched eBPF/PCAPNG live capture), **Microsoft Retina** (distributed capture jobs plus kernel `dropreason` metrics), **Kubeshark** (historical workload traffic indexing), and **Calico Enterprise/Cloud** (selector-based workload packet capture).

While existing tools focus on **acquiring and enriching** traces across Pods and nodes, operators still lack a repeatable, tool-agnostic **verification methodology** that answers whether missing packets in a trace reflect real application loss or observer loss—including explicitly identifying when available signals are insufficient (`unknown` / `Neither`). CapMesh `0.3.2` contributes:

1. **Per-sequence 2×2 set reconciliation** between an independent application receiver snapshot and each capture subscriber stream, paired with strictly scoped kernel and pipeline drop counters.
2. **Controlled Kubernetes fault validation** reproducing two opposite failure modes (**Case C** vs **Case B1**) with 1:1 packet-exact counter reconciliation and offline bitset replay.
3. **Empirical backend & transport engineering results** comparing `AF_PACKET/TPACKET_V3` against `dumpcap` under identical conditions from `1k` to `100k pps`, documenting both an initial implementation pitfall that made `AF_PACKET` slower and the three-layer optimization that cut agent Go CPU by more than half.

---

## 3. Experimental Environment and Methodology

### 3.1. Cluster Topology and Fixed Configuration

All measurements in this case study were executed on a 4-node bare-metal Kubernetes lab cluster under a single frozen build (`v0.3.2-6accc2b`):

| Parameter | Value |
| --- | --- |
| **OS & Kernel** | Red Hat Enterprise Linux 8.10 (`4.18.0-553.el8_10.x86_64`) |
| **Kubernetes & Runtime** | Kubernetes `v1.31.14`, `containerd://1.7.24`, Calico CNI |
| **CPU Hardware** | Intel Xeon Gold 6430 (`128` logical CPUs visible per node) |
| **Placement (isolated roles)** | `capmesh-server` on `bchnicom01`; benchmark generator/subscriber Job on `bchnicom03`; `capmesh-benchmark-receiver` Pod (and active capture agent) on `bchnicom04` |
| **Transport Interfaces Inspected** | `bond2.1005`, `bond2`, `ens3f1` (host); resolved Calico workload interface for target Pod |
| **Datagram Workload** | Synthetic marked UDP datagrams (`512 B` payload, `65535 B` snaplen), distinct run ID and XOR-derived warm-up ID (`runID ^ 0xffffffff`) |
| **Capture Pipeline (`0.3.2`)** | `AF_PACKET/TPACKET_V3` (`64 MiB` ring, `1 MiB` block, `10 ms` block/poll timeout), `10 ms` agent batch & server rebatch max delay (`256` pkts / `1 MiB`), `300 ms` server reorder window, Phase 3 `PackedPacketBatch` (`v2`) agent→server transport, disk recording disabled |
| **Provenance Hashes (SHA-256)** | `server`: `19de8745...7da8` · `agent`: `665b5185...b8dd` · `benchmark`: `7a7f8593...b303` |

### 3.2. Independent Receiver Reconciliation (The 2×2 Matrix)

Before generating traffic, the runner registers `(runID, expectedPackets)` over an out-of-band TCP control channel with `capmesh-benchmark-receiver` and records the receiver's `instanceId`. Both the receiver and each gRPC `StreamPackets` subscriber track unique, in-range sequence numbers in pre-allocated 64-bit word bitsets (`~1.25 MiB` per 10M sequences), counting duplicates, warm-up packets, unknown run IDs, and malformed payloads separately.

After generation completes and a post-send drain window elapses, the receiver freezes its bitset snapshot. If the receiver restarted mid-run (`instanceId` mismatch) or a stream terminated prematurely, evidence validity is marked `incomplete`/`unknown` rather than silently misclassifying missing packets. For every complete run with $N$ successful UDP sends (`[0, N)`), each subscriber's observed set $S$ is reconciled against the receiver's observed set $R$:

| Cell | Set Definition | Operational Interpretation |
| --- | --- | --- |
| **Both** | $R \cap S$ | Observed end-to-end by both the application and the capture subscriber. |
| **ReceiverOnly** | $R \setminus S$ | **Capture pipeline loss:** Application received the datagram, so the network delivered it; loss occurred along the capture socket → agent → server → subscriber path. |
| **SubscriberOnly** | $S \setminus R$ | **Application/host receive loss:** Datagram reached the Pod's capture interface on the target node, but never reached the application's userspace read loop. |
| **Neither** | $[0, N) \setminus (R \cup S)$ | **Upstream or ambiguous loss:** Missing at both endpoints; requires sender/network counters before the capture point to attribute. |

Every reported 2×2 table satisfies $\text{Both} + \text{ReceiverOnly} + \text{SubscriberOnly} + \text{Neither} = N$ and is independently reproducible offline from raw bitsets via `benchmarks/scripts/replay-results.py`.

### 3.3. Scoped Counter Rules

Counters corroborate set-level conclusions only within their exact scope:
- **Receiver UDP socket (`/proc/net/udp` matched by socket inode):** Per-socket kernel drop delta while the socket remains open; paired with namespace-level `Udp:RcvbufErrors` (`/proc/net/snmp`).
- **Capture socket (`AF_PACKET` `tp_drops` / `tp_freeze_q_cnt`):** Kernel ring drops on the active capture node.
- **Agent & Server Prometheus deltas:** Agent outbound queue overflows (`capmesh_agent_outbound_dropped_packets_total`), server sequence-gap events, and server subscriber-queue drops (`capmesh_server_subscriber_drops_total`, process-wide across isolated single-session runs).

---

## 4. Core Diagnostic Experiments (`v0.3.2-6accc2b`)

### 4.1. Baseline Calibration (`capture-off` vs `AF_PACKET` Strict)

At `1,000 pps` for `30 s` (`30,000` datagrams/trial, 2 subscribers, 3 alternating pairs, `6/6 VERIFIED`), enabling strict `AF_PACKET` capture introduced zero receiver loss and zero capture loss:

| Mode | Trials (`runId`) | Actual PPS (`median`, `min–max`) | Receiver Delivered | Subscriber 0 & 1 `Both` | Capture Stream P50 / P99 (`median`) |
| --- | --- | --- | --- | --- | --- |
| `capture-off` | `54c36b60`, `1f13ec5f`, `f60a8984` | `999.98` (`999.97–1000.00`) | `30,000 / 30,000` (`100%`) | `N/A` | `N/A` |
| `AF_PACKET` strict | `f9a93143`, `71922492`, `91c85296` | `999.99` (`999.97–1000.00`) | `30,000 / 30,000` (`100%`) | `30,000 / 30,000` (`100%`) | `305.46 ms` / `312.40 ms` |

*Note on latency scope:* Stream `P50`/`P99` measures sender-timestamp-to-subscriber delivery (intentionally offset by the `300 ms` server reorder window plus `10 ms` batch coalescing), **not** application request/response latency.

### 4.2. Case C — Slow Application Receiver (`SubscriberOnly` Signature)

To test whether operators can distinguish application receive-buffer drops from network or capture loss, `run-case-c.py` ran three paired control/fault trials (`1,000 pps`, `10 s`, `10,000` datagrams, 1 fast subscriber, requested `SO_RCVBUF = 64 KiB`). Fault runs injected a `2 ms` per-read delay in the receiver loop:

| Trial | Control `runId` (`Both / SubOnly / sockDrops`) | Fault `runId` | Sent | `Both` | `ReceiverOnly` | `SubscriberOnly` (Example Seq IDs) | `Neither` | Per-Socket Drops (`/proc/net/udp`) | Namespace `Udp:RcvbufErrors` |
| --- | --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: |
| **1** | `ed4b2192` (`10000 / 0 / 0`) | `7a9c98da` | `10,000` | `5,024` | `0` | **`4,976`** (`[55, 56, 57, 58, 59]`) | `0` | **`4,976`** | **`4,976`** |
| **2** | `ee2d795f` (`10000 / 0 / 0`) | `a8c98517` | `10,000` | `5,023` | `0` | **`4,977`** (`[47, 56, 57, 58, 59]`) | `0` | **`4,977`** | **`4,977`** |
| **3** | `532af37f` (`10000 / 0 / 0`) | `9a62d951` | `10,000` | `5,016` | `0` | **`4,984`** (`[48, 49, 58, 59, 60]`) | `0` | **`4,984`** | **`4,984`** |

**Diagnostic conclusion:** Every single datagram missed by the application (`4,976`, `4,977`, `4,984`) was captured on the Pod's interface (`SubscriberOnly`) and matched **1:1** with the receiver socket's kernel drop counter. An SRE seeing this signature can immediately rule out CNI/network drops and focus on application read-loop stalls or `SO_RCVBUF` limits.

### 4.3. Case B1 — Slow Capture Subscriber (`ReceiverOnly` Signature)

To reproduce the opposite failure mode—where a trace looks severely lossy while the application is completely healthy—`run-case-b1.py` ran three paired control/fault trials (`1,000 pps`, `30 s`, `30,000` datagrams) with **two** independent gRPC subscribers on the same session: `sub0` reading at full speed and `sub1` delayed by `1,000 ms` per batch during the active window:

| Trial | Control `runId` (`sub0` / `sub1` `Both`) | Fault `runId` | Receiver | Fast `sub0` `[Both, RO, SO, N]` | Slow `sub1` `[Both, RO, SO, N]` (Example `RO` IDs) | `capmesh_server_subscriber_drops_total` $\Delta$ |
| --- | --- | --- | ---: | --- | --- | ---: |
| **1** | `4d550537` (`30000 / 30000`) | `29a44999` | `30,000` | `[30000, 0, 0, 0]` | `[3244, 26756, 0, 0]` (`[2689..2693]`) | **`26,756`** |
| **2** | `bce2982b` (`30000 / 30000`) | `abc07f56` | `30,000` | `[30000, 0, 0, 0]` | `[3201, 26799, 0, 0]` (`[2636..2640]`) | **`26,799`** |
| **3** | `06ac6887` (`30000 / 30000`) | `40390590` | `30,000` | `[30000, 0, 0, 0]` | `[3272, 26728, 0, 0]` (`[2711..2715]`) | **`26,728`** |

**Diagnostic conclusion:** Had an operator relied solely on `sub1` without an application reference point, `89.2%` of traffic would appear "lost." Reconciling against the receiver (and `sub0`) proves **zero** application packets were lost, `sub0` remained completely unaffected by its slow neighbor (bounded non-blocking fan-out), and every missing packet on `sub1` is accounted for **1:1** by `capmesh_server_subscriber_drops_total`.

---

## 5. High-Load Backend Trade-Offs and the Three-Layer Optimization

### 5.1. Engineering Lesson: Why Naive `AF_PACKET` Initially Lost to `dumpcap`

Before locking `0.3.2`, an initial `10k–50k pps` sweep revealed a counter-intuitive result: our first `AF_PACKET/TPACKET_V3` implementation consumed **`~9.1–9.9 s`** of agent CPU across `15 s` even at `10k pps`—much worse than `dumpcap` (`1.52 s` at `10k`, `6.76 s` at `50k`). Profiling and code inspection identified three compounding bottlenecks across the capture and transport stack:

1. **Layer 1 — Per-flush 1 MiB heap allocation (`afpacket_linux.go`):** Every `1 ms` batch-timeout flush allocated a fresh `1 MiB` backing slice regardless of how few packets arrived (`~1 GiB/s` of zeroing/GC churn at idle-to-moderate rates). Replacing this with a bump-allocated `256 KiB` byte slab + `1,024`-packet metadata slab using 3-index slice bounds (`data[start:end:end]`) reduced micro-benchmark small-batch flush cost to `181 ns/op`, `0 allocs/op`, cutting K8s agent CPU by `51–77%`.
2. **Layer 2 — `1 ms` vs `10 ms` batch/poll coalescing:** Raising `TPACKET_V3` block retirement, poll timeout, agent batch max delay, and server rebatch max delay from `1 ms` to `10 ms` (well within the `300 ms` reorder budget) eliminated excessive poll/wakeup syscalls and small gRPC frames.
3. **Layer 3 — Packed Transport Protocol `v2` & `v1` ownership (`capture.proto`, `grpcapi`):** Removing a redundant per-packet payload copy in `PacketBatchFromProto`, slab-allocating `[]capmeshv1.Packet` for `StreamPackets`, and introducing `PackedPacketBatch` (`v2`, one contiguous payload buffer + packed proto3 metadata arrays with in-band capability negotiation and per-source error isolation) reduced Xeon Gold 6430 codec allocations per 256-packet batch from **`1,050 → 539 → 26 allocs/op`** (`-95.2%` vs optimized `v1`) and cut K8s server `mallocs` by **`78%`**.

### 5.2. Three-Trial Alternating Backend Comparison on `v0.3.2-6accc2b`

Using the single frozen `v0.3.2-6accc2b` build (both backends sharing the `10 ms` coalescing and `v2` packed transport), we ran three alternating blocks (`AF→dc`, `dc→AF`, `AF→dc`) at `50,000 pps` and `70,000 pps` (`15 s` active window, `512 B` payload, 2 live subscribers), plus three `capture-off` reference trials and three `100,000 pps` ceiling trials for `AF_PACKET`. All **24/24** jobs achieved `VERIFIED` provenance and metrics status:

| Offered Rate | Mode | Capture Loss (`median`, `min–max`) | Agent Go CPU (`15s` window) | Server CPU (`15s` window) | Server Mallocs (`15s`) | Server / Agent RSS (`median`) | Stream P50 / P99 (`ms`, `median`) | Receiver Natural Socket Loss (`median`) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **50k pps** (`750k` pkts) | `capture-off` | `N/A` | `0.01s (0.00–0.01)` | `0.01s (0.01–0.01)` | `0.00M` | `38.2 / 35.9 MiB` | `N/A` | `0.0827%` |
| **50k pps** (`750k` pkts) | `dumpcap` strict* | **`0.0000%`** (`0–0%`) | `6.65s (6.54–6.78)`* | `9.06s (8.80–9.13)` | `1.02M (1.02–1.02)` | `84.6 / 46.7 MiB` | `305.4 / 323.1` | `0.1621%` |
| **50k pps** (`750k` pkts) | **`AF_PACKET` strict** | **`0.0000%`** (`0–0%`) | **`3.41s (3.31–3.42)`** | `9.24s (9.15–9.53)` | `1.05M (1.05–1.06)` | `87.0 / 47.7 MiB` | `305.2 / 326.5` | `0.0233%` |
| **70k pps** (`1.05M` pkts) | `capture-off` | `N/A` | `0.01s (0.01–0.01)` | `0.02s (0.02–0.02)` | `0.01M` | `34.6 / 34.9 MiB` | `N/A` | `0.1433%` |
| **70k pps** (`1.05M` pkts) | `dumpcap` strict* | **`0.0000%`** (`0–0%`) | `9.29s (8.83–9.39)`* | `12.82s (12.49–12.86)` | `1.42M (1.41–1.42)` | `98.1 / 47.5 MiB` | `304.3 / 323.9` | `0.2251%` |
| **70k pps** (`1.05M` pkts) | **`AF_PACKET` strict** | **`0.0000%`** (`0–0%`) | **`4.32s (3.81–4.49)`** | `12.61s (12.53–12.73)` | `1.44M (1.44–1.45)` | `101.9 / 51.3 MiB` | `305.3 / 327.7` | `0.6310%` |
| **100k pps** (`1.50M` pkts) | `capture-off` | `N/A` | `0.00s (0.00–0.02)` | `0.02s (0.00–0.02)` | `0.00M` | `35.3 / 35.2 MiB` | `N/A` | `0.7398%` |
| **100k pps** (`1.50M` pkts) | **`AF_PACKET` strict** | **`0.0000%`** (`0–0%`) | **`5.63s (5.52–5.71)`** | **`17.45s (17.04–17.83)`** | **`2.04M (2.03–2.04)`** | `128.0 / 50.2 MiB` | **`305.5 / 327.9`** | `0.2512%` |

*\*Important CPU accounting scope:* `Agent Go CPU` comes from `process_cpu_seconds_total` of the `capmesh-agent` Go process across the Job window. For `AF_PACKET`, capture runs entirely in-process via `TPACKET_V3` mmap rings. For `dumpcap`, the child `dumpcap` subprocess CPU is **not** included in `process_cpu_seconds_total`—yet `AF_PACKET` still reduces `capmesh-agent` Go CPU by **`48.7%` at `50k pps`** and **`53.5%` (>2.15×) at `70k pps`** with non-overlapping `min–max` intervals, because it eliminates PCAPNG pipe reads and per-packet parsing in Go.

*High-rate diagnostic bonus:* Notice that at `50k–100k pps`, even with `capture-off`, the receiver's kernel UDP socket drops `0.08%–0.74%` of micro-bursts. When `AF_PACKET` or `dumpcap` is enabled, every single packet missed by the receiver at `50k–100k pps` appears in `SubscriberOnly` and matches `recvSockDrops` **1:1**, while `ReceiverOnly = 0` and `Neither = 0` across all `15.67 million` packets transported over `v2` (`capmesh_server_transport_packets_received_total{protocol="v2"} = 1.567e+07`, `0` validation errors).

---

## 6. Applying the Method in Production (Without Synthetic Sequence IDs)

Production traffic does not carry benchmark sequence numbers, but SREs can apply the exact same 2×2 reconciliation logic using natural correlation keys and scoped counters:

| Production Evidence Available | How to Apply the 2×2 Framework | Valid Conclusion Scope |
| --- | --- | --- |
| **Request / Transaction / Correlation IDs** in unencrypted payloads (or Envoy/sidecar access logs) + receiver application logs | Reconcile IDs logged at the application "received/processed" boundary against IDs present in the capture stream over the same time window, allowing for retries. | **Per-message** attribution (`ReceiverOnly` vs `SubscriberOnly`). |
| **TCP Sequence / ACK numbers & retransmissions** | Compare TCP sequence ranges ACKed by the receiver stack against gaps in the capture stream (`tcp.analysis.lost_segment` where an ACK later advances without retransmission is a classic **capture-drop** indicator!). | **Byte-range / connection** attribution. |
| **Scoped kernel & pipeline counters only** (`/proc/net/udp` inode drops, `Udp:RcvbufErrors`, `AF_PACKET` `tp_drops`, `capmesh_server_subscriber_drops_total`, Retina `dropreason`) | Inspect counter deltas across the incident window before blaming the network when packets appear missing. | **Window-level**localization (identifies *which stage* was dropping, without per-packet attribution). |

---

## 7. Explicit Scope Boundaries and Limitations

To prevent over-generalization in the CFP abstract and talk:

1. **Endpoint measured:** All claims in `0.3.2` are verified at the **gRPC subscriber stream** (`StreamPackets`), not at an offline Wireshark `.pcapng` file on disk (server disk recording was disabled to keep runs isolated; offline PCAPNG file replay is planned for future work).
2. **Traffic & latency model:** Experiments use synthetic one-way marked UDP datagrams (`512 B`). Reported `P50`/`P99` (~`305–328 ms`) is **capture-to-subscriber stream latency** (governed by the `300 ms` reorder window), **not** application request/response latency.
3. **CPU measurement boundary:** Agent CPU comes from Prometheus `process_cpu_seconds_total` of `capmesh-agent` (excludes child `dumpcap` CPU; cgroup-v2 total container CPU collection is future work, meaning our comparison understates `AF_PACKET`'s true advantage).
4. **Single-cluster lab validation:** Results come from one 4-node RHEL 8.10 / Calico bare-metal lab cluster; multi-cluster pilots and Pod rollout churn (`Follow=true`) remain future KubeCon extensions.

---

## 8. Claim-to-Evidence Traceability Matrix

Every quantitative claim in the CFP proposal maps directly to verified files inside `capmesh-v0.3.2-cfp-evidence-2026-12-05.tar.gz`:

| Claim in CFP / Paper | Denominator & Endpoint | Supporting `runId`s | Artifact Path in `v0.3.2` Archive |
| --- | --- | --- | --- |
| Provenance locked to single build `v0.3.2-6accc2b` | 3 binaries + source tarball SHA-256 | All 42 runs | `provenance/provenance.json`, `setup/source.label` |
| Baseline `AF_PACKET` achieves `0%` loss at `1,000 pps` (`30,000` pkts × 3) | `30,000` UDP sends; receiver + 2 gRPC subscribers | Off: `54c36b60`, `1f13ec5f`, `f60a8984`<br>On: `f9a93143`, `71922492`, `91c85296` | `runs/af-baseline/summary.json`, `runs/af-baseline/cm-v032-base-*/result.json` |
| Case C: `4,976–4,984 / 10,000` missing at receiver appear in `SubscriberOnly` and match socket drops 1:1 | `10,000` UDP sends; receiver vs 1 gRPC subscriber | Ctrl: `ed4b2192`, `ee2d795f`, `532af37f`<br>Fault: `7a9c98da`, `a8c98517`, `9a62d951` | `runs/af-c/validation-summary.json`, `runs/af-c/cm-v032-c-*.result.json` |
| Case B1: slow subscriber misses `26,728–26,799 / 30,000` (`ReceiverOnly`) matching `server_subscriber_drops_total` 1:1 while receiver & fast subscriber get `30,000` | `30,000` UDP sends; receiver vs 2 gRPC subscribers | Ctrl: `4d550537`, `bce2982b`, `06ac6887`<br>Fault: `29a44999`, `abc07f56`, `40390590` | `runs/af-b1/summary.md`, `runs/af-b1/validation-summary.json`, `runs/af-b1/cm-v032-b1-*.result.json` |
| `AF_PACKET` cuts agent Go CPU by `48.7%` at `50k pps` (`3.41s` vs `6.65s`) and `53.5%` at `70k pps` (`4.32s` vs `9.29s`) with `0%` capture loss | `750,000` (`50k`) & `1,050,000` (`70k`) UDP sends; 3 alternating blocks | AF: `17bbc5e9`, `bfa0b70c`, `e0a3ac52`, `6c5315bf`, `8b936ac0`, `26a63788`<br>DC: `4f4b8f11`, `35035183`, `64da516e`, `caf046fa`, `0caea6d7`, `1c992384` | `runs/hl-af-t*/summary.json`, `runs/hl-dc-t*/summary.json`, per-job `before/*.prom` & `after/*.prom` |
| `AF_PACKET` + `v2` packed transport sustains `0.0000%` capture loss at `100k pps` (`1.50M` pkts × 3) at `5.63s` agent CPU | `1,500,000` UDP sends; receiver + 2 gRPC subscribers | `eca7f6cb`, `277d64fa`, `fcf0341f` (Off: `2038525d`, `6658c93d`, `71dbfe5b`) | `runs/hl-af-100k-t*/summary.json`, `runs/hl-off-t*/summary.json` |
