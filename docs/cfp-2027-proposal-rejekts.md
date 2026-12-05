# CFP Submission Package — Cloud Native Rejekts EU 2027

**Status:** Ready for author review and submission (backed by `CapMesh 0.3.2`, commit `6accc2b`, `42/42` verified Kubernetes runs).  
**Supporting technical reference:** [`cfp-2027-case-study.md`](cfp-2027-case-study.md) · **Reproduction guide:** [`cfp-2027-reviewer-quickstart.md`](cfp-2027-reviewer-quickstart.md)

---

## 1. Metadata & Format Selection

- **Target Event:** Cloud Native Rejekts EU 2027 (Barcelona) — CFP window: Dec 7, 2026 – Jan 3, 2027
- **Primary Format:** **30-Minute Session** *(all internal criteria met: two opposite fault cases reproduced across 3 paired trials + 3-trial alternating backend trade-off up to 100k pps)*
- **Experience Level:** **Intermediate**
- **Suggested Track / Tags:** Observability, Networking, Troubleshooting, SRE / Operations

---

## 2. Title Options (Choose One)

- **Recommended Primary Title:**  
  `Where Did the Packets Go? Distinguishing Application Loss from Capture Loss on Kubernetes`
- **Alternative 1 (Shorter, punchier):**  
  `Where Did the Packets Go? Measuring Packet Capture Loss on Kubernetes`
- **Alternative 2 (Engineering & trade-off angle):**  
  `App Drop or Observer Drop? Verifying Distributed Packet Capture on Kubernetes`

---

## 3. Public Abstract (30-Minute Session — 206 words / 1,395 chars)

> When packets go missing from a Kubernetes packet capture during an incident, SREs face a tricky question: did the application actually lose traffic, or did the capture pipeline drop it? Chasing CNI rules when a capture subscriber lagged—or blaming the capture tool when an application's UDP receive buffer overflowed—wastes critical recovery time.
>
> In this talk, we present a practical, tool-agnostic 2×2 reconciliation method that compares what an application endpoint receives against what a capture subscriber stream observes, paired with strictly scoped Linux socket and pipeline drop counters. Testing on a 4-node bare-metal Kubernetes/Calico cluster (`CapMesh 0.3.2`), we reproduce two opposite failure modes that look identical in a naive packet count: an overloaded receiver dropping ~50% of datagrams in kernel socket buffers while the capture stream sees 100%, and a slow capture subscriber losing ~89% of batches while the application and a fast peer subscriber lose zero—both matching kernel and server drop deltas 1:1.
>
> Finally, we share hard-won engineering lessons from benchmarking `AF_PACKET/TPACKET_V3` against `dumpcap` up to 100,000 packets/s: why our initial `AF_PACKET` engine unexpectedly lost to `dumpcap` on CPU, how three targeted capture and packed-protobuf optimizations cut agent Go CPU by 53.5%, and how to apply this diagnostic framework to real production traffic.

---

## 4. Benefits to the Ecosystem / Three Key Takeaways

*(For forms with a dedicated "Benefits to the Ecosystem" or "Audience Takeaways" field)*

1. **Stop misattributing missing packets:** Learn a repeatable 2×2 set-reconciliation model (`Both`, `ReceiverOnly`, `SubscriberOnly`, `Neither`) and learn which exact Linux counters (`/proc/net/udp` per-inode drops, `Udp:RcvbufErrors`, `AF_PACKET` `tp_drops`, stream subscriber queue drops) prove whether loss happened in the network, the application socket, or the observer—regardless of whether you use `ksniff`, `Inspektor Gadget`, `Microsoft Retina`, `tcpdump`, or `CapMesh`.
2. **Apply lab rigor to production traffic without synthetic sequence IDs:** Translate sequence-level lab reconciliation into production incident workflows using request/transaction IDs, TCP sequence/ACK progress vs. `lost_segment` warnings, and window-scoped kernel counters—including knowing when the honest answer is *"insufficient evidence."*
3. **Avoid hidden performance traps in distributed capture:** Understand real resource trade-offs between `dumpcap` subprocesses and in-process `AF_PACKET/TPACKET_V3` mmap rings on Kubernetes—including batch-timeout heap churn, `1 ms` vs `10 ms` coalescing, and packed gRPC protobuf batching that sustains `0.0000%` capture loss at `100,000 pps` (`~820 Mbit/s` fan-out across two subscribers).

---

## 5. Target Audience

Platform engineers, SREs, and Kubernetes network engineers who already know how to capture traffic (`tcpdump`, `ksniff`, `Inspektor Gadget`, `Retina`) across Pods and nodes, and want a rigorous way to verify trace completeness and size capture resource budgets under high packet rates.

---

## 6. Detailed Outline & Notes for Reviewers *(Private to Program Committee)*

### Positioning & Non-Marketing Pledge
Existing CNCF/open-source tools such as **Inspektor Gadget**, **Microsoft Retina**, **ksniff**, **Capper**, and **KubeSkoop** excel at *collecting* and *enriching* Kubernetes packet captures. This talk is **not** a product pitch for a new capture agent; we use open-source `CapMesh 0.3.2` purely as a transparent, reproducible testbed to teach a **vendor-neutral verification methodology** for trace completeness and share candid engineering mistakes we made along the way.

### Experimental Backing (Already Completed & Reproducible)
All claims are backed by **42 verified Kubernetes runs** (`3` trials per condition, alternating backend order) on a 4-node RHEL 8.10 (`4.18.0-553.el8_10.x86_64`) / Kubernetes `v1.31.14` / Calico cluster (Intel Xeon Gold 6430), locked to Git tag `0.3.2` (`6accc2bcf31328390f6cf12afabcfb29890131d9`):
- **Baseline (`1k pps`, 30s × 3):** `0%` loss with `capture-off` and strict `AF_PACKET` (`30,000/30,000` delivered to receiver and 2 gRPC subscribers).
- **Case C — Slow Application Receiver (`1k pps`, 10s × 3 pairs):** Subscriber stream sees `10,000/10,000`, receiver misses `4,976 / 4,977 / 4,984` (`SubscriberOnly`), matching per-inode `/proc/net/udp` drops and `Udp:RcvbufErrors` **1:1**.
- **Case B1 — Slow Capture Subscriber (`1k pps`, 30s × 3 pairs):** Receiver and fast subscriber both observe `30,000/30,000`, while slow subscriber misses `26,756 / 26,799 / 26,728` (`ReceiverOnly`), matching `capmesh_server_subscriber_drops_total` **1:1**.
- **High-Load Alternating Backend Comparison (`50k` & `70k pps` × 3 blocks `AF→dc`, `dc→AF`, `AF→dc`, plus `100k pps` × 3):** Both backends achieve `0.0000%` capture loss. After fixing an initial `1 MiB`-per-`1 ms`-flush allocation bug (`L1` slab) + `10 ms` coalescing (`L2`) + packed protobuf `v2` (`L3`, `-78%` server `mallocs`), `AF_PACKET` cuts `capmesh-agent` Go CPU by **48.7% at 50k pps** (`3.41s` vs `6.65s`) and **53.5% at 70k pps** (`4.32s` vs `9.29s`, excluding child `dumpcap` CPU), and sustains **`0.0000%` capture loss at `100,000 pps`** (`1,500,000` pkts / `15s`, `5.63s` agent CPU).
- **Explicit scope honesty:** We explicitly distinguish capture-to-subscriber gRPC stream latency (`~305–328 ms`, dominated by the `300 ms` reorder window) from application latency, and measure the gRPC subscriber stream endpoint rather than offline Wireshark disk files.

### Minute-by-Minute 30-Minute Outline
- **00:00 – 04:00 | The Incident Trap:** Two real-world lookalike symptoms where missing packets in a Kubernetes capture lead SREs in opposite directions; why single-point packet counts lie.
- **04:00 – 10:00 | The 2×2 Reconciliation Model & Counter Scopes:** Designing an independent ground-truth check (`Both`, `ReceiverOnly`, `SubscriberOnly`, `Neither`), bitset snapshotting across drain windows, and matching counter scopes (socket inode vs. netns vs. `TPACKET_V3` ring vs. gRPC fan-out queue).
- **10:00 – 20:00 | Live / Recorded Walkthrough of Two Opposite Kubernetes Faults:**
  - *Case C (Application Bottleneck):* Reading the `SubscriberOnly` signature + 1:1 `/proc/net/udp` socket drop correlation (`4,976–4,984` drops).
  - *Case B1 (Observer Bottleneck):* Two subscribers on one session—watching the slow subscriber drop `89%` (`ReceiverOnly`) while the fast subscriber and application lose `0%`.
  - *Demo safety:* Live CLI/replay walkthrough backed by frozen `v0.3.2` artifacts and a pre-recorded terminal video fallback.
- **20:00 – 25:00 | Scaling to 100k PPS — When `AF_PACKET` Lost to `dumpcap` (and How We Fixed It):** Candid post-mortem of our first `AF_PACKET` benchmark (`~9.9s` CPU from 1 MiB timeout flushes) and the 3-layer fix (bump-allocated slabs, `10 ms` coalescing, packed protobuf `v2`) validated across 3 alternating trials at `50k–100k pps`.
- **25:00 – 27:00 | Production Playbook & Boundaries:** Applying 2×2 logic without synthetic sequence numbers (transaction IDs, TCP seq/ACK advancement, scoped counters) and recognizing when evidence is genuinely `unknown`.
- **27:00 – 30:00 | Q&A** + link to open reproduction kit (`replay-results.py` runs in <1 second without a cluster).

---

## 7. Backup Variant: 5-Minute Lightning Talk *(Optional)*

- **Title:** `App Drop or Capture Drop? A 5-Minute Check for Missing Packets on Kubernetes`
- **Abstract (124 words):**
  > A packet is missing from your Kubernetes capture stream. Did the network drop it, did the application's socket overflow, or did your capture tool fall behind? Guessing wrong sends incident response down the wrong rabbit hole.
  >
  > In five minutes, we walk through a simple 2×2 reconciliation mental model tested on a 4-node Kubernetes/Calico cluster (`CapMesh 0.3.2`). Using two contrasting experiments—an overloaded UDP receiver (`SubscriberOnly = 4,977`, matching per-socket kernel drops 1:1) and a slow capture subscriber (`ReceiverOnly = 26,756`, matching server fan-out drops 1:1 while the app loses zero)—we show how three scoped counters let SREs separate application failures from observer artifacts in production.
- **5-Minute Pacing:** `0–1'` Symptom · `1–2.5'` The 2×2 table + Case C vs Case B1 side-by-side numbers · `2.5–4'` Three production checks without synthetic IDs · `4–5'` Takeaway checklist & repo link.

---

## 8. Speaker Bio Template *(Fill in Author Details Before Submitting)*

> **[Speaker Name]** is a **[Role, e.g., Systems / Platform / Network Engineer]** at **[Organization]**, focusing on Kubernetes networking, observability, and high-throughput packet telemetry on Linux. **[He/She/They]** maintains **CapMesh**, an open-source distributed packet capture system for Kubernetes/Calico environments, where **[he/she/they]** designed its `AF_PACKET/TPACKET_V3` capture engine, packed gRPC transport protocol, and end-to-end loss-attribution benchmark suite. Previously, **[1 optional sentence on relevant production SRE/telco/cloud-native troubleshooting background]**.
