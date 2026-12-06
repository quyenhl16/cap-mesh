# Where Did the Packets Go? Verifying Capture Loss, Offline PCAPNG Truth, and Three-Tier Resource Cost on Kubernetes

**Document role:** Technical case study and claim-to-evidence traceability reference for **CapMesh `0.3.3`** (supporting the **Open Nexus China 2027** CFP submission; see [`cfp-2027-proposal-open-nexus-china.md`](cfp-2027-proposal-open-nexus-china.md) and [`cfp-2027-reviewer-quickstart-0.3.3.md`](cfp-2027-reviewer-quickstart-0.3.3.md)).  
**Software release:** `CapMesh 0.3.3` — clean public Git commit `927a307162396ba902c0c5c864dad4eaac6c6063` (frozen provenance label `v0.3.3-927a307`, Apache-2.0 licensed).  
**Evidence archive:** `capmesh-v0.3.3-cfp-evidence-2026-12-06.tar.gz` (SHA-256 `fcf636f0cf0b9412311e099d0db1c543826c223735b17c37efb467656bfa032e`, **`632` files audited, `0` leaked identifiers**).

---

## 1. Motivation and What `0.3.3` Solves Beyond `0.3.2`

When packets are missing from a Kubernetes packet capture during an incident, SREs face a classic operational fork: did the **network or application socket** drop the packet, or did the **capture pipeline/observer** drop it?

Our earlier `0.3.2` case study ([`cfp-2027-case-study.md`](cfp-2027-case-study.md)) introduced a per-sequence 2×2 reconciliation model (`Both`, `ReceiverOnly`, `SubscriberOnly`, `Neither`) paired with scoped kernel/pipeline counters, but deliberately left two methodological gaps open:

1. **Offline Wireshark/PCAPNG & tool-independent verification:** `0.3.2` verified packets only at the live gRPC `StreamPackets` subscriber boundary inside CapMesh. Operators needed proof that the exact same 2×2 diagnosis holds end-to-end on **offline `.pcapng`/`.pcap` files**, verified independently by **Wireshark/TShark** and reproduced with **standalone `tcpdump`** (both host-side `cali*` veth and `kubectl debug --profile=netadmin --custom`), with fail-closed redaction before publication.
2. **Full three-tier CPU & memory accounting:** `0.3.2` reported Go-process `process_cpu_seconds_total` only, which excluded `dumpcap` child subprocess CPU, kernel `NET_RX` `softirq + ksoftirqd` overhead, and uncharged `AF_PACKET` `TPACKET_V3` ring buffers.

**CapMesh `0.3.3`** closes both gaps on a **single frozen candidate digest (`v0.3.3-927a307`)** built from the clean public commit `927a307`, across **35 verified Kubernetes lab runs** (`4` regression + `24` three-tier high-load + `3` PCAPNG artifact runs + `3` independent host `tcpdump` runs + `1` `kubectl debug --custom` run).

---

## 2. Experimental Environment and Single-Digest Provenance

All 35 runs executed on a 4-node bare-metal Kubernetes/Calico lab cluster (anonymized as `node-a`, `node-b`, `node-c`, `node-d`) using one frozen build:

| Parameter | Value |
| --- | --- |
| **OS & Kernel** | Red Hat Enterprise Linux 8.10 (`4.18.0-553.el8_10.x86_64`, `CONFIG_IRQ_TIME_ACCOUNTING=y`) |
| **Kubernetes & CNI** | Kubernetes `v1.31.14`, `containerd://1.7.24`, Calico CNI |
| **Hardware** | Intel Xeon Gold 6430 (`128` logical CPUs visible per node) |
| **Isolated Placement** | `capmesh-server` on `node-a`; benchmark runner on `node-c`; `capmesh-benchmark-receiver` Pod and active capture agent on `node-d` |
| **Single Frozen Provenance (`v0.3.3-927a307`)** | `source`: `a1025b5d...0cbf7` · `server`: `00bfb84f...8812` · `agent`: `de8d93cf...3621` · `benchmark`: `2679ebda...2d14` |
| **Capture Pipeline** | `AF_PACKET/TPACKET_V3` (`64 MiB` ring, `1 MiB` block, `10 ms` block/poll timeout) vs `dumpcap` (`10 ms` agent/server batch delay, `300 ms` reorder window, Phase 3 packed transport `v2`, disk recording off) |
| **Offline Verification Tooling** | `capmesh-benchmark verify-pcap` (`strict` + `scan`), `redact-pcap` (fail-closed + RFC 1624 incremental checksum + `--audit`), **`TShark (Wireshark) 3.6.11`**, host `tcpdump 4.9.3` (`libpcap 1.9.1`), ephemeral `tcpdump 4.99.5` (`libpcap 1.10.5`) |
| **Redaction & Security Gate** | `gitleaks 8.24.2` (`0` leaks across full Git history & clean public repo); `redact-pcap --audit` (`0` hits across all `632` archived files / `123.56 MiB`) |

---

## 3. Core 2×2 Diagnosis Across Three Independent Capture Paths

![Fig 1. 2x2 Loss Attribution Across Three Independent Capture Paths](figures/v0.3.3/fig1-2x2-diagnosis.svg)

*Figure 1 (`docs/figures/v0.3.3/fig1-2x2-diagnosis.svg`, data in [`fig1-2x2-diagnosis.data.json`](figures/v0.3.3/fig1-2x2-diagnosis.data.json)) is auto-generated from the frozen archive.*

### 3.1. Regression on `v0.3.3-927a307` (Live gRPC, PCAPNG Off)

All `4/4` regression jobs passed `VERIFIED`, `triangleCheck = PASS`, `auditHits = 0`, and mid-run `AF_PACKET` ring sampling (`maxRingBytes = 64.0 MiB`):

| Job (`runId`) | Mode | Sent | `Both` | `ReceiverOnly` | `SubscriberOnly` | `Neither` | Scoped Counter Match (1:1) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| `v033-reg-casec-control` (`5808869e`) | Case C Control | `10,000` | `10,000` | `0` | `0` | `0` | `socketDrops = 0`, `Udp:RcvbufErrors = 0` |
| `v033-reg-casec-fault` (`171d107c`) | Case C Fault (`2 ms` read delay, `32 KiB` buf) | `10,000` | `5,022` | `0` | **`4,978`** | `0` | **`socketDrops = 4,978` == `Udp:RcvbufErrors = 4,978`** |
| `v033-reg-caseb1-control` (`831b7305`) | Case B1 Control (2 subs) | `30,000` | `30,000` / `30,000` | `0` / `0` | `0` / `0` | `0` | `capmesh_server_subscriber_drops_total = 0` |
| `v033-reg-caseb1-fault` (`beb07622`) | Case B1 Fault (`sub-1` `1,000 ms` delay) | `30,000` | `30,000` (fast)<br>`3,224` (slow) | `0` (fast)<br>**`26,776`** (slow) | `0` | `0` | **`capmesh_server_subscriber_drops_total = 26,776`** |

### 3.2. Offline PCAPNG Artifact Runs + 4-Way `TShark 3.6.11` Verification

To keep performance benchmarks uncontaminated by subscriber disk I/O, `--subscriber-pcapng-dir` sets `"artifactRun": true` (rejected by `capmesh-benchmark compare` against perf runs). We ran three dedicated artifact runs (`4` PCAPNG files total), redacted each with `redact-pcap --drop-unknown` (stripping `shb_hardware`, `shb_os`, `shb_userappl` while preserving every UDP payload and rewriting IPv4/MAC headers with RFC 1624 incremental checksums), verified `redact-pcap --audit` = `0` hits, and confirmed **100% 4-way cryptographic `sequenceSetSha256` identity** across `(raw Go strict == raw TShark 3.6.11 == redacted Go strict == redacted TShark 3.6.11)`:

| Artifact Run (`runId`) | File (Redacted) | `Both / RO / SO / N` | Live 1:1 Scan Match | `scanOnly / strictOnly` | 4-Way `sequenceSetSha256` Match | Audit Hits |
| --- | --- | --- | :---: | :---: | :---: | ---: |
| `v033-art-calib` (`837893dc`) | `sub-0.redacted.pcapng` (`5.44 MB`) | `10,000 / 0 / 0 / 0` | `true` | `0 / 0` | `100%` (`a658f344...`) | `0` |
| `v033-art-casec-fault` (`21f0c6a2`) | `sub-0.redacted.pcapng` (`5.44 MB`) | `5,024 / 0 / 4,976 / 0` (`socketDrops=4,976`) | `true` | `0 / 0` | `100%` (`a658f344...`) | `0` |
| `v033-art-caseb1-fault` (`92f389d1`) | `sub-0.redacted.pcapng` (`16.32 MB`, fast) | `30,000 / 0 / 0 / 0` | `true` | `0 / 0` | `100%` (`ac13b869...`) | `0` |
| `v033-art-caseb1-fault` (`92f389d1`) | `sub-1.redacted.pcapng` (`1.77 MB`, slow) | `3,248 / 26,752 / 0 / 0` (`srvDrops=26,752`) | `true` | `0 / 0` | `100%` (`7bb9b178...`) | `0` |

### 3.3. Tool-Independent `tcpdump` & `kubectl debug` Ground Truth

To prove that our 2×2 reconciliation methodology is completely independent of CapMesh's own capture stack, we disabled CapMesh capture (`--capture-disabled`) and ran **3 independent host-side `cali*` veth `tcpdump` runs** on `node-d` plus **1 Kubernetes-native `kubectl debug --profile=netadmin --custom=debug-root-patch.json` run** on a disposable receiver Pod (deleted immediately after capture). Every `.pcap` passed **fail-closed `redact-pcap`** (zero dropped packets), **`0` kernel drops**, **`0` audit hits**, and **100% 4-way `TShark 3.6.11` `sequenceSetSha256` match**:

| Run (`runId`) | Capture Method | `tcpdump` / `libpcap` | Kernel Drops | `Both / RO / SO / N` | Scoped Counter Match | 4-Way SHA | Audit Hits |
| --- | --- | --- | ---: | --- | --- | :---: | ---: |
| `v033-td-normal` (`2aef4d6d`) | Host `cali*` veth (`-B 65536`) | `4.9.3` / `1.9.1` | `0` | `10,000 / 0 / 0 / 0` | `socketDrops = 0` | `100%` | `0` |
| `v033-td-casec-1` (`b4799e95`) | Host `cali*` veth (`-B 65536`) | `4.9.3` / `1.9.1` | `0` | `5,024 / 0 / 4,976 / 0` | **`4,976 == 4,976 == 4,976`** | `100%` | `0` |
| `v033-td-casec-2` (`d02173c8`) | Host `cali*` veth (`-B 65536`) | `4.9.3` / `1.9.1` | `0` | `5,025 / 0 / 4,975 / 0` | **`4,975 == 4,975 == 4,975`** | `100%` | `0` |
| `v033-kdebug-normal` (`308acfeb`) | `kubectl debug --profile=netadmin --custom` | `4.99.5` / `1.10.5` | `0` | `5,000 / 0 / 0 / 0` | `socketDrops = 0` | `100%` | `0` |

*(Additionally, a real 20-packet anonymized `tcpdump` capture from `node-d` is committed into `internal/benchmark/testdata/tcpdump-golden.pcap` with `0` audit hits and regression-tested in `TestVerifyPCAPRealTcpdumpGolden`.)*

---

## 4. Three-Tier Resource Telemetry (`50k`, `70k`, `100k pps`)

![Fig 2. Three-Tier Capture Cost at 50k–100k PPS](figures/v0.3.3/fig2-backend-3tier-cpu.svg)

*Figure 2 (`docs/figures/v0.3.3/fig2-backend-3tier-cpu.svg`, data in [`fig2-backend-3tier-cpu.data.json`](figures/v0.3.3/fig2-backend-3tier-cpu.data.json)).*

### 4.1. Closing the `dumpcap` Accounting Blind Spot (The CPU Triangle)

In `0.3.3`, `capmesh-agent` consolidates all `cmd.Wait()` sites in `dumpcap.go` into `waitAndAccount`, exposing `capmesh_agent_dumpcap_child_cpu_seconds_total` (exact kernel `wait4` `rusage` `utime + stime`) and `capmesh_agent_dumpcap_active`. Before closing any measurement window, the collector waits for `dumpcap_active == 0` and reconciles **three independent counters**:

- **Tier 1 (Go process):** `process_cpu_seconds_total`
- **Tier 2 (Full container tree):** cgroup v1 `cpuacct.usage` (with `nr_throttled`, `total_rss`; idle probe overhead measured at ≤ `23.5 ms` CPU/pair on agent and ≤ `23.0 ms` on server)
- **Tier 2 child (`dumpcap` only):** `capmesh_agent_dumpcap_child_cpu_seconds_total` (`wait4` `rusage`)
- **Tier 3 (Capture host kernel):** `node-d` `/proc/stat` `softirq` + `/proc/softirqs` `NET_RX` + all `ksoftirqd/*` threads via read-only SSH (`isLowerBound = false` on `24/24` runs), paired against a `capture-off` run in every single alternating block (`off→AF→dc`, `dc→AF→off`, `off→AF→dc` at `50k`/`70k`; `off↔AF` × 3 at `100k`).

### 4.2. Measured Results Across All 24 High-Load Jobs (`24/24 VERIFIED`, `triangle = PASS`, `0.0000%` Capture Loss)

| Offered Rate (`15s`, `512B`, 2 subs) | Mode (`runId`s) | Capture Loss (`ReceiverOnly`) | Agent Go CPU (`med`, `min–max`) | `dumpcap` Child CPU (`wait4`) | **Agent Container Cgroup CPU** | Triangle Err (`%` of cg) | Server Cgroup CPU | Stream P50 / P99 (`ms`) | Node `softirq+ksoftirqd` (`med`) | Net `"capture + transport"` $\Delta$ (`med`, `min–max`) |
| --- | --- | :---: | --- | --- | --- | :---: | --- | --- | --- | --- |
| **50k pps** (`750k` pkts) | `capture-off` (`f784b78f`, `2b9f528f`, `ace321ed`) | `N/A` | `0.01s` (`0.01–0.03`) | `—` | `0.13s` (`0.11–0.17`) | `PASS` | `0.11s` | `N/A` | `31.73s` (`ks=0.79s`) | `0.00s` (baseline) |
| **50k pps** (`750k` pkts) | `dumpcap` (`81cc3bdb`, `64e5ea66`, `23b66a56`) | **`0.0000%`** (`0`) | `7.82s` (`7.75–7.99`) | **`1.63s`** (`1.58–1.64`) | **`9.61s`** (`9.44–9.74`) | **`1.23%`** (`1.19–1.64%`) | `7.43s` | `305.12 / 323.28` | `33.73s` (`ks=0.73s`) | `+2.00s` (`-0.23 to +3.02`) |
| **50k pps** (`750k` pkts) | **`AF_PACKET`** (`7b7a2c52`, `dbfbbadd`, `d280a2d6`) | **`0.0000%`** (`0`) | **`4.15s`** (`4.01–4.26`) | `—` (`64 MiB` ring) | **`4.27s`** (`4.11–4.36`) | **`PASS`** (`0.10–0.12s`) | `7.33s` | `304.93 / 326.80` | `33.37s` (`ks=0.76s`) | `+1.64s` (`-1.28 to +2.49`) |
| **70k pps** (`1.05M` pkts) | `capture-off` (`56371d01`, `c93c7207`, `6565151e`) | `N/A` | `0.03s` (`0.01–0.04`) | `—` | `0.13s` (`0.12–0.16`) | `PASS` | `0.10s` | `N/A` | `34.70s` (`ks=0.87s`) | `0.00s` (baseline) |
| **70k pps** (`1.05M` pkts) | `dumpcap` (`f328e34f`, `b081b269`, `fa203b40`) | **`0.0000%`** (`0`) | `11.17s` (`10.90–11.23`) | **`2.25s`** (`2.22–2.27`) | **`13.50s`** (`13.26–13.61`) | **`0.82%`** (`0.78–0.83%`) | `10.13s` | `303.90 / 323.62` | `35.48s` (`ks=0.87s`) | `+0.87s` (`+0.58 to +1.55`) |
| **70k pps** (`1.05M` pkts) | **`AF_PACKET`** (`3525d15e`, `a14885d2`, `8f8f2203`) | **`0.0000%`** (`0`) | **`5.33s`** (`5.21–5.39`) | `—` (`64 MiB` ring) | **`5.45s`** (`5.33–5.49`) | **`PASS`** (`0.10–0.12s`) | `9.90s` | `304.96 / 327.14` | `35.18s` (`ks=0.90s`) | `+0.56s` (`+0.06 to +1.37`) |
| **100k pps** (`1.50M` pkts) | `capture-off` (`2eee5ef5`, `b84172dd`, `f2ed63d6`) | `N/A` | `0.01s` (`0.01–0.01`) | `—` | `0.13s` (`0.11–0.14`) | `PASS` | `0.12s` | `N/A` | `36.92s` (`ks=1.08s`) | `0.00s` (baseline) |
| **100k pps** (`1.50M` pkts) | **`AF_PACKET`** (`8cd492ce`, `8a7f0fe6`, `9ca88ffb`) | **`0.0000%`** (`0`) | **`6.90s`** (`6.66–7.03`) | `—` (`64 MiB` ring) | **`7.01s`** (`6.78–7.14`) | **`PASS`** (`0.11–0.12s`) | `13.49s` | `304.96 / 329.40` | `37.59s` (`ks=1.11s`) | `+0.83s` (`+0.25 to +1.94`) |

**Key quantitative findings (auto-computed in `fig2-backend-3tier-cpu.data.json`):**
1. **Hidden subprocess cost revealed and reconciled:** The `dumpcap` child process alone consumes **`1.63s` (`16.98%` of container cgroup CPU) at `50k pps`** and **`2.25s` (`16.69%`) at `70k pps`**, reconciling `Go + wait4_child == cgroup` within **`0.78%–1.64%`** (`0.11–0.16s`).
2. **True container CPU advantage:** Moving from Go-only CPU to full container cgroup CPU widens `AF_PACKET`'s advantage from **`-46.93%` (`1.88×`) to `-55.57%` (`2.25×`) at `50k pps`**, and from **`-52.28%` (`2.10×`) to `-59.64%` (`2.48×`) at `70k pps`**, while sustaining **`0.0000%` capture loss at `100,000 pps`** (`1.50M` pkts × 2 subscribers, `7.01s` agent cgroup CPU, `44.08 MiB` RSS + `64.0 MiB` explicit kernel `TPACKET_V3` ring).
3. **Node softirq bounded:** Including `ksoftirqd/*` (`0.59–1.20s` total on `node-d`), the net `"capture + transport"` delta above `capture-off` (`+0.56s` to `+2.00s` median over 15s) is a small fraction of baseline node softirq (`31.7–36.9s`).
4. **High-rate Case C corroboration:** Across all 15 active high-load runs, whenever the receiver's own UDP socket dropped bursts (`193`–`8,369` pkts), `SubscriberOnly` matched `socketDrops` **1:1** while `ReceiverOnly == 0`.

---

## 5. Three-Layer Engineering Evolution

![Fig 3. Three-Layer Engineering Evolution and 0.3.3 Cgroup Scaling](figures/v0.3.3/fig3-three-layer-evolution.svg)

*Figure 3 (`docs/figures/v0.3.3/fig3-three-layer-evolution.svg`, data in [`fig3-three-layer-evolution.data.json`](figures/v0.3.3/fig3-three-layer-evolution.data.json)) contrasts the historical pre-`0.3.3` optimization milestones (`1 MiB`/flush heap churn → `256 KiB` bump slab → `10 ms` coalescing + `v2` packed protobuf) against the frozen `0.3.3` cgroup scaling curves up to `100k pps`.*

---

## 6. Explicit Scope Boundaries and Ongoing Work (`0.4.0`)

1. **Synthetic UDP workload & stream latency:** Benchmarks use marked `512 B` UDP datagrams. Stream `P50`/`P99` (`~305 / 323–329 ms`) measures capture-to-subscriber delivery (dominated by the `300 ms` reorder window), **not** application request/response latency.
2. **Memory accounting transparency:** Cgroup v1 `total_rss` (`~44 MiB` on `AF_PACKET` agent) does not charge kernel-allocated `TPACKET_V3` ring memory; `0.3.3` therefore reports `maxRingBytes = 64.0 MiB` explicitly alongside container RSS on every active `AF_PACKET` run.
3. **Single-cluster lab & ongoing work:** Results come from one 4-node bare-metal RHEL 8.10 / Calico cluster. Kubernetes Pod rolling-update capture continuity (`Follow=true` across `Pod_old → Pod_new` with `conntrack` and uplink gap attribution) is **ongoing work scheduled for `CapMesh 0.4.0`** and is intentionally excluded from `0.3.3` claims.

---

## 7. Claim-to-Evidence Traceability Matrix (`v0.3.3-927a307`)

| Claim | Supporting `runId`s | Archive Path (`capmesh-v0.3.3-cfp-evidence-2026-12-06.tar.gz`) |
| --- | --- | --- |
| Single clean public commit `927a307` & single digest across 35 runs | All 35 runs | `provenance.json`, `SHA256SUMS` (`631` files verified) |
| Zero leaked lab identifiers across archive | All 632 files | Verified via `capmesh-benchmark redact-pcap --audit` (`0` hits) |
| Regression Case C (`4,978 == 4,978`) & Case B1 (`26,776 == 26,776`) | `5808869e`, `171d107c`, `831b7305`, `beb07622` | `regression/regression-summary.json`, `regression/v033-reg-*/{result,report}.json` |
| 3 PCAPNG artifact runs (`4` files) 1:1 live + 4-way `TShark 3.6.11` SHA match | `837893dc`, `21f0c6a2`, `92f389d1` | `artifacts/artifacts-summary.json`, `artifacts/v033-art-*/sub-*.redacted.pcapng`, `verify-sub-*.json` |
| 3 host `cali*` `tcpdump` runs + 1 `kubectl debug --custom` (`droppedByKernel=0`, 4-way SHA) | `2aef4d6d`, `b4799e95`, `d02173c8`, `308acfeb` | `tcpdump/tcpdump-summary.json`, `tcpdump/v033-*/{*.redacted.pcap,verify.json,result.json}` |
| 3-tier `50k/70k/100k` CPU, `dumpcap` triangle (`≤1.64%`), `ksoftirqd`, `0%` capture loss | `24` high-load `runId`s (see Table 4.2) | `highload/highload-summary.json`, `highload/v033-hl-*/{result,report}.json`, `probe-overhead.json` |
| Auto-generated figures & underlying tables | `fig1`, `fig2`, `fig3` | `docs/figures/v0.3.3/fig{1,2,3}.{svg,data.json}`, `charts-manifest.json` |
