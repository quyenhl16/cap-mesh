# CapMesh 0.3.3 — Independent Reviewer Reproduction Quickstart

This guide lets an independent reviewer **(A) verify every `CapMesh 0.3.3` CFP claim, PCAP/PCAPNG file, TShark cross-check, redaction audit, and chart offline in under 60 seconds** (no Kubernetes cluster required), and **(B) run a fresh independent `tcpdump` validation** on any Kubernetes/Calico cluster.

---

## 1. Frozen Release & Single-Digest Provenance

| Item | Value |
| --- | --- |
| **Release / Public Commit** | `CapMesh 0.3.3` / `927a307162396ba902c0c5c864dad4eaac6c6063` |
| **Provenance Label** | `v0.3.3-927a307` |
| **Evidence Archive** | `capmesh-v0.3.3-cfp-evidence-2026-12-06.tar.gz` (`5.8 MB`) |
| **Archive SHA-256** | `fcf636f0cf0b9412311e099d0db1c543826c223735b17c37efb467656bfa032e` |
| **`source.tar.gz` SHA-256** | `a1025b5d6c6f9831dd87e349ee1aa5284888e43c351f6d37a65ff5a12ef0cbf7` |
| **`capmesh-server` SHA-256** | `00bfb84ffc414e96f06b78fa4c4bcbcf82d38bf16ebf586c9ee2db9f57398812` |
| **`capmesh-agent` SHA-256** | `de8d93cff0481880d033ce8fe9c1f526694f83a9b7434e4160cc48a6c96f3621` |
| **`capmesh-benchmark` SHA-256** | `2679ebda2e64011c43c51a7ef8035f6f77d7d5ff73ba216ff4f42701b4c02d14` |

---

## 2. Part A — 60-Second Offline Verification (No Cluster Required)

### Step 1: Run Go (`-race`) & Python 3.6+ Unit Tests (incl. Real `tcpdump` Golden Fixture)

```bash
GO111MODULE=on go vet -mod=vendor ./...
GO111MODULE=on go test -mod=vendor -race ./...
PYTHONPATH=benchmarks/scripts python3 -m unittest discover -s benchmarks/scripts -p 'test_*.py' -v
```

Confirm `TestVerifyPCAPRealTcpdumpGolden`, `TestVerifyPCAPFixtures` (a–l), `TestDumpcapWaitAndAccount`, `test_lab_evidence.py`, `test_tshark_verify.py`, and `test_generate_cfp_charts.py` all PASS.

### Step 2: Verify Archive SHA-256, Internal `SHA256SUMS`, and Provenance

```bash
ARCHIVE=.cache/cfp-v0.3.3-evidence/capmesh-v0.3.3-cfp-evidence-2026-12-06.tar.gz
sha256sum "$ARCHIVE"
# Expected: fcf636f0cf0b9412311e099d0db1c543826c223735b17c37efb467656bfa032e

mkdir -p /tmp/capmesh-v033-review
tar -xzf "$ARCHIVE" -C /tmp/capmesh-v033-review
(cd /tmp/capmesh-v033-review/capmesh-v0.3.3-ev && sha256sum -c SHA256SUMS | tail -n 5)
cat /tmp/capmesh-v033-review/capmesh-v0.3.3-ev/provenance.json
```

### Step 3: Cross-Check Redacted PCAP/PCAPNG Files with `verify-pcap` & `TShark`

```bash
GO111MODULE=on go build -mod=vendor -o /tmp/capmesh-benchmark ./cmd/capmesh-benchmark
EV=/tmp/capmesh-v033-review/capmesh-v0.3.3-ev

# 1. CapMesh Case C PCAPNG artifact run (4,976 app socket drops)
/tmp/capmesh-benchmark verify-pcap \
  --file "$EV/artifacts/v033-art-casec-fault/sub-0.redacted.pcapng" \
  --receiver "$EV/artifacts/v033-art-casec-fault/result.json" \
  --match strict --fail-on-rule-mismatch --output /tmp/verify-art-c.json
python3 benchmarks/scripts/tshark-verify.py \
  --file "$EV/artifacts/v033-art-casec-fault/sub-0.redacted.pcapng" \
  --verify-json /tmp/verify-art-c.json

# 2. CapMesh Case B1 slow subscriber PCAPNG (26,752 observer drops)
/tmp/capmesh-benchmark verify-pcap \
  --file "$EV/artifacts/v033-art-caseb1-fault/sub-1.redacted.pcapng" \
  --receiver "$EV/artifacts/v033-art-caseb1-fault/result.json" \
  --match strict --fail-on-rule-mismatch --output /tmp/verify-art-b1.json
python3 benchmarks/scripts/tshark-verify.py \
  --file "$EV/artifacts/v033-art-caseb1-fault/sub-1.redacted.pcapng" \
  --verify-json /tmp/verify-art-b1.json

# 3. Independent host cali* tcpdump Case C run (4,976 app socket drops, 0 kernel drops)
/tmp/capmesh-benchmark verify-pcap \
  --file "$EV/tcpdump/v033-td-casec-1/v033-td-casec-1.redacted.pcap" \
  --receiver "$EV/tcpdump/v033-td-casec-1/result.json" \
  --match strict --fail-on-rule-mismatch --output /tmp/verify-td-c1.json
python3 benchmarks/scripts/tshark-verify.py \
  --file "$EV/tcpdump/v033-td-casec-1/v033-td-casec-1.redacted.pcap" \
  --verify-json /tmp/verify-td-c1.json

# 4. Kubernetes-native kubectl debug --custom capture (5,000/5,000)
/tmp/capmesh-benchmark verify-pcap \
  --file "$EV/tcpdump/v033-kdebug-normal/v033-kdebug-normal.redacted.pcap" \
  --receiver "$EV/tcpdump/v033-kdebug-normal/result.json" \
  --match strict --fail-on-rule-mismatch --output /tmp/verify-kdbg.json
python3 benchmarks/scripts/tshark-verify.py \
  --file "$EV/tcpdump/v033-kdebug-normal/v033-kdebug-normal.redacted.pcap" \
  --verify-json /tmp/verify-kdbg.json
```

Expected: every command exits **`0`** with identical `sequenceSetSha256`, `scanOnly == 0`, and `strictOnly == 0`.

### Step 4: Regenerate All CFP Figures (`fig1–fig3`) & Verify Deterministic Hashes

```bash
python3 benchmarks/scripts/generate_cfp_charts.py \
  --archive "$ARCHIVE" \
  --expected-sha256 fcf636f0cf0b9412311e099d0db1c543826c223735b17c37efb467656bfa032e \
  --output-dir /tmp/capmesh-v033-charts

diff -u docs/figures/v0.3.3/charts-manifest.json /tmp/capmesh-v033-charts/charts-manifest.json
```

Expected: `diff` prints nothing — every SVG and `figN.data.json` matches byte-for-byte with [`docs/figures/v0.3.3/charts-manifest.json`](figures/v0.3.3/charts-manifest.json).

---

## 3. Part B — Independent Cluster `tcpdump` Spot-Check (1 Run)

To confirm the 2×2 invariant on a fresh Kubernetes/Calico cluster without CapMesh capturing at all (`--capture-disabled`):

1. Find the `capmesh-benchmark-receiver` Pod IP (`$RECV_IP`) and host-side `cali*` veth (`ip route get "$RECV_IP"` on the receiver's node).
2. Start `tcpdump` on that node (`-Z root` prevents privilege-drop write errors on RHEL/Debian):
   ```bash
   tcpdump -Z root -i "$CALI_IFACE" -n -B 65536 -s 65535 -w /tmp/repro.pcap udp port 9000
   ```
3. Run a `10s` `capture-off` trial (`1,000 pps`, `512 B`):
   ```bash
   capmesh-benchmark run --capture-disabled --server=unreachable.invalid:1 \
     --receiver="${RECV_IP}:9000" --receiver-control="http://${RECV_IP}:9001" \
     --packet-size=512 --packet-rate=1000 --duration=10s --warmup=0s --settle=2s --drain=2s \
     --output=/tmp/repro-result.json
   ```
4. Stop `tcpdump` with `SIGINT`, confirm **`0 packets dropped by kernel`**, and cross-verify:
   ```bash
   capmesh-benchmark verify-pcap --file /tmp/repro.pcap --receiver /tmp/repro-result.json \
     --match strict --fail-on-rule-mismatch --output /tmp/repro-verify.json
   python3 benchmarks/scripts/tshark-verify.py --file /tmp/repro.pcap --verify-json /tmp/repro-verify.json
   ```
5. *(Before sharing externally)* Redact and audit with your local redaction map (modeled on [`benchmarks/redact-map.example.json`](../benchmarks/redact-map.example.json)):
   ```bash
   capmesh-benchmark redact-pcap --input /tmp/repro.pcap --output /tmp/repro.redacted.pcap --redact-map benchmarks/redact-map.local.json
   capmesh-benchmark redact-pcap --audit --input /tmp/repro.redacted.pcap --redact-map benchmarks/redact-map.local.json
   ```
