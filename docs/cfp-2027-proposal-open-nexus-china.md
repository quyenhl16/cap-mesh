# CFP Submission Package — Open Nexus China 2027 (incl. KubeCon)

**Status:** Ready for author review & Sessionize format check before submission (backed exclusively by **`CapMesh 0.3.3`**, clean public commit `927a307`, `35/35` verified Kubernetes runs, archive SHA-256 `fcf636f0cf0b9412311e099d0db1c543826c223735b17c37efb467656bfa032e`).  
**Supporting technical reference:** [`cfp-2027-case-study-0.3.3.md`](cfp-2027-case-study-0.3.3.md) · **Reviewer reproduction guide:** [`cfp-2027-reviewer-quickstart-0.3.3.md`](cfp-2027-reviewer-quickstart-0.3.3.md) · **Figures:** [`docs/figures/v0.3.3/`](figures/v0.3.3/charts-manifest.json)

> **Pre-submission check (before Jan 2, 2027):** Verify Sessionize (`https://sessionize.com/open-nexus-china-2027`) for Poster availability, abstract character limits, and per-speaker submission limits; ensure Org Publish Approval is finalized before attaching the public repository URL.

---

## 1. Metadata & Format Selection

- **Target Event:** Open Nexus China 2027 (Shanghai, May 12–13, 2027) — CFP deadline: **Jan 10, 2027 (23:59 CST / UTC+8)** *(internal submission target: before Jan 8, 2027)*
- **Primary Format:** **30-Minute Technical Session** *(Optional Poster variant included in Section 7 if supported on Sessionize)*
- **Experience Level:** **Intermediate – Advanced**
- **Suggested Track / Tags:** Observability, Networking, Troubleshooting, Performance, Linux Kernel / Kubernetes Operations

---

## 2. Title Options (Choose One)

- **Recommended Primary Title:**  
  `Where Did the Packets Go? Proving App Drop vs. Capture Drop on Kubernetes with PCAPNG, TShark, and 3-Tier Telemetry`
- **Alternative 1 (Shorter):**  
  `App Drop or Capture Drop? Verifying Distributed Packet Capture on Kubernetes`
- **Alternative 2 (Performance & Methodology focus):**  
  `Trusting Your Kubernetes Packet Captures: 2x2 Verification, TShark Audits, and 3-Tier CPU Accounting to 100k PPS`

---

## 3. Public Abstract (30-Minute Session — 226 words / 1,548 chars)

> When packets vanish from a Kubernetes packet capture during an outage, SREs face a costly fork: did the application's socket drop the packet, or did the capture pipeline drop it? Acting on the wrong assumption sends teams chasing phantom CNI or switch drops while an application receive buffer overflows—or blaming the network when only the capture consumer fell behind.
>
> In this talk, we present a vendor-neutral 2×2 reconciliation methodology (`Both`, `ReceiverOnly`, `SubscriberOnly`, `Neither`) validated end-to-end on a 4-node bare-metal Kubernetes/Calico cluster (`CapMesh 0.3.3`). Across three independent capture paths—live gRPC streams, offline subscriber PCAPNG files, and standalone `tcpdump` (host `cali*` veth plus `kubectl debug --profile=netadmin`)—we reproduce two opposite failures that match kernel socket drops and server fan-out drops 1:1, with 100% cryptographic `sequenceSetSha256` agreement against `TShark 3.6.11` before and after fail-closed PCAP redaction.
>
> Finally, we share candid performance lessons from scaling lossless capture to 100,000 packets/second (`0.0000%` capture loss) using full three-tier telemetry: Go process CPU, container cgroup CPU, `wait4` subprocess accounting, and host `softirq + ksoftirqd`. Measuring only Go CPU hid ~17% of `dumpcap`'s subprocess cost; full cgroup accounting reconciles the CPU triangle within 1.6% and reveals `AF_PACKET/TPACKET_V3` cuts total container CPU by 55.6% at 50k pps and 59.6% at 70k pps.

---

## 4. Benefits to the Ecosystem / Key Takeaways

1. **Tool-agnostic incident verification:** Attendees leave with a repeatable 2×2 set-reconciliation model and exact counter scopes (`/proc/net/udp` per-inode drops, `Udp:RcvbufErrors`, `AF_PACKET` `tp_drops`, stream fan-out drops) that work equally well with `tcpdump`, `kubectl debug`, `ksniff`, `Inspektor Gadget`, `Microsoft Retina`, or `CapMesh`—including how to apply the same reasoning to production traffic using transaction IDs and TCP seq/ACK advancement without synthetic headers.
2. **Trustworthy offline PCAPNG & safe redaction:** Learn how to validate PCAP/PCAPNG captures against `TShark`, catch subtle truncation or tunnel-encapsulation mismatches (`VXLAN`, `IPIP`, `VLAN/QinQ`), and safely redact IPs/MACs/PCAPNG metadata using fail-closed rules and RFC 1624 incremental checksums with automated raw-byte auditing (`0` leaked identifiers).
3. **Honest 3-tier resource budgeting on Linux/Kubernetes:** Understand why process-level CPU metrics mislead when comparing in-process `AF_PACKET/TPACKET_V3` rings against subprocess tools like `dumpcap`, how to close the Go + `wait4` child = cgroup triangle (`≤1.6%` error) while explicitly accounting for `64 MiB` kernel ring buffers and host `softirq + ksoftirqd` against `capture-off` baselines.

---

## 5. Detailed Outline & Notes for Program Committee *(Private to Reviewers)*

### Positioning & Vendor Neutrality
Existing cloud-native projects (**Inspektor Gadget**, **Microsoft Retina**, **ksniff**, **Capper**, **KubeSkoop**, **Kubeshark**) focus on *acquiring* and *enriching* Kubernetes packet traces. This talk is **not** a product pitch; we use Apache-2.0 `CapMesh 0.3.3` strictly as a reproducible open testbed to demonstrate a **tool-independent verification methodology**, corroborated directly by standalone `tcpdump` and `TShark 3.6.11`.

### Completed Experimental Backing (Single Digest `v0.3.3-927a307`, 35/35 Runs)
All numbers come from one frozen candidate build (`v0.3.3-927a307`, public commit `927a307`) on a 4-node RHEL 8.10 (`4.18.0-553.el8_10.x86_64`) / Kubernetes `v1.31.14` / Calico cluster (Intel Xeon Gold 6430), verified in an audited archive (`632` files, `0` redaction audit hits, SHA-256 `fcf636f0...`):
- **Regression (`4/4 VERIFIED`):** Case C fault (`SubscriberOnly = 4,978 == socketDrops == Udp:RcvbufErrors`), Case B1 fault (`ReceiverOnly = 26,776 == capmesh_server_subscriber_drops_total` while fast peer & app lose `0/30,000`).
- **Offline PCAPNG + `TShark 3.6.11` (`3` artifact runs, `4` files):** `100%` 1:1 live match and `100%` 4-way `sequenceSetSha256` identity (raw Go == raw TShark == redacted Go == redacted TShark, `0` audit hits) across Calibration (`10k`), Case C (`4,976` app drops), and Case B1 (fast `30k` vs slow `26,752` drops).
- **Independent `tcpdump` & `kubectl debug` (`4/4` runs, `capture-off`, `0` kernel drops):** 3 host `cali*` veth runs (`1` normal `10k/10k` + `2` Case C reproducing `4,976` and `4,975` `SubscriberOnly == socketDrops` 1:1) + 1 `kubectl debug --profile=netadmin --custom` ephemeral container run (`5k/5k`, disposable Pod cleaned up), all passing fail-closed `redact-pcap`, `0` audit hits, and 4-way `TShark 3.6.11` match.
- **3-Tier High-Load Comparison (`24/24 VERIFIED`, `50k/70k` × 3 alternating blocks `off→AF→dc`, `dc→AF→off`, `off→AF→dc` + `100k` × 3 `off↔AF`, `15s`, `512 B`, 2 subs):** `0.0000%` capture loss (`ReceiverOnly = 0`) on all 15 active runs. `dumpcap` child CPU (`wait4 rusage`) accounts for `16.98%` (`1.63s`) at `50k` and `16.69%` (`2.25s`) at `70k`, closing the cgroup triangle within `0.78%–1.64%`. Full container cgroup CPU drops by **55.57% (`2.25×`: `4.27s` vs `9.61s`) at `50k pps`** and **59.64% (`2.48×`: `5.45s` vs `13.50s`) at `70k pps`** with `AF_PACKET`, sustaining **`100k pps` at `7.01s` agent cgroup CPU** (`+64 MiB` explicit ring). Node `softirq + ksoftirqd` (`isLowerBound = false`) net `"capture + transport"` delta above `capture-off` is `+0.56s` to `+2.00s` median over `15s`.
- **Ongoing work boundary:** Dynamic Pod rollout capture continuity (`Follow=true` across `Pod_old → Pod_new` with `conntrack` attribution) is ongoing work for `0.4.0` and is **not** claimed in this proposal.

### Minute-by-Minute 30-Minute Outline
- **00:00 – 03:30 | The Missing-Packet Fork:** Two lookalike Kubernetes incidents where missing trace packets point to opposite root causes.
- **03:30 – 09:00 | The 2×2 Reconciliation Model & Scoped Counters:** Defining `Both / ReceiverOnly / SubscriberOnly / Neither`, handling `incomplete/unknown` honestly, and matching socket inode, ring, and fan-out drop counters.
- **09:00 – 17:00 | Live/Recorded Walkthrough Across 3 Capture Paths (`Fig 1`):**
  - Case C (`SubscriberOnly == socketDrops`) vs Case B1 (`ReceiverOnly == serverDrops`).
  - Redacting PCAPNG with `redact-pcap` (fail-closed + RFC 1624 + `--audit`), opening the clean redacted capture in Wireshark/TShark, and verifying 100% `sequenceSetSha256` agreement against standalone `tcpdump` and `kubectl debug --custom`.
- **17:00 – 24:00 | Scaling to 100k PPS & Closing the 3-Tier CPU Blind Spot (`Fig 2` & `Fig 3`):**
  - Candid post-mortem of why naive `AF_PACKET` initially lost to `dumpcap` (`1 MiB`/flush churn) and the 3-layer fix (bump slab, `10 ms` coalescing, `v2` packed transport).
  - Why Go-only CPU under-measured `dumpcap` by ~17%, reconciling the Go + `wait4` child = cgroup triangle (`≤1.6%` err), explicit `64 MiB` ring reporting, and `capture-off`-paired `softirq + ksoftirqd` deltas.
- **24:00 – 27:00 | Production Playbook (No Synthetic Headers) & Scope Limits:** Transaction IDs, TCP seq/ACK `lost_segment` patterns, window-scoped counters, and brief preview of ongoing Pod-rollout research (`0.4.0`).
- **27:00 – 30:00 | Q&A** + 60-second offline reviewer verification kit (`verify-pcap`, `tshark-verify.py`, `generate_cfp_charts.py`).

---

## 6. Two-Minute Redacted Demo Video Storyboard *(Optional Supplement)*

*All recordings must run strictly on redacted files from `capmesh-v0.3.3-cfp-evidence-2026-12-06.tar.gz` (already `0` hits on `--audit`), using a clean terminal prompt (`PS1='$ '`) with zero hostnames or internal IPs:*
1. **0:00 – 0:25 (`redact-pcap --audit`):** Run `capmesh-benchmark redact-pcap --audit` on the extracted archive directory → show `632` files scanned, `0` hits.
2. **0:25 – 1:05 (Case C vs Case B1 in `verify-pcap` + `tshark-verify.py`):** Run `verify-pcap --match=strict` and `tshark-verify.py` on `v033-td-casec-1.redacted.pcap` (`SubscriberOnly = 4,976 == socketDrops`) and `v033-art-caseb1-fault/sub-1.redacted.pcapng` (`ReceiverOnly = 26,752 == serverDrops`), highlighting identical `sequenceSetSha256`.
3. **1:05 – 1:35 (Wireshark GUI on redacted PCAPNG):** Open `sub-0.redacted.pcapng` in Wireshark, filter `udp.payload[0:4] == 43:4d:42:31`, verify RFC 5737/198.18 redacted IPs & valid UDP checksums.
4. **1:35 – 2:00 (Reproducible Charts):** Run `python3 benchmarks/scripts/generate_cfp_charts.py --archive ...` showing SHA-256 verification and instant regeneration of `fig1–fig3`.

---

## 7. Poster Variant Summary *(Use Only If Sessionize Lists Poster Format)*

- **Title:** `Where Did the Packets Go? 2x2 Loss Attribution, TShark-Verified PCAPNGs, and 3-Tier CPU Cost on Kubernetes`
- **4-Quadrant Poster Layout:**
  - **Q1 (Problem & 2×2 Matrix):** App socket drop vs. observer drop decision table + production correlation playbook.
  - **Q2 (Cross-Tool Proof — `Fig 1`):** Live gRPC + PCAPNG + host `tcpdump` + `kubectl debug`, 4-way `TShark 3.6.11` SHA-256 match, fail-closed redaction (`0` audit hits).
  - **Q3 (3-Tier Cost — `Fig 2`):** Go vs. `wait4` child vs. cgroup triangle (`≤1.6%` err; `AF_PACKET` `-55.6%`/`-59.6%` container CPU; `0%` capture loss at `100k pps`) + `softirq + ksoftirqd` delta.
  - **Q4 (3-Layer Fix & QR Code — `Fig 3`):** Naive `AF_PACKET` pitfall → 3-layer fix + QR link to 60-second offline verification & chart script.

---

## 8. Speaker Bio Template *(Fill in Before Submitting)*

> **[Speaker Name]** is a **[Role]** at **[Organization]**, specializing in Kubernetes networking, Linux packet telemetry, and high-throughput observability. **[He/She/They]** maintains open-source **CapMesh**, where **[he/she/they]** designed its `AF_PACKET/TPACKET_V3` capture engine, packed gRPC transport protocol, fail-closed PCAPNG redaction/verification tooling, and 3-tier benchmark harness.
