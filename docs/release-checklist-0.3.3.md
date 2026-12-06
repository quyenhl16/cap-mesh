# CapMesh `0.3.3` Release & Go/No-Go Checklist (Đợt A)

Theo dõi các cổng kiểm định bắt buộc từ [`cfp-2027-kubecon-upgrade-plan.md`](cfp-2027-kubecon-upgrade-plan.md) (Bản chốt **Rv6**).

---

## 1. Cổng Pháp lý & Công khai *(Mục 4a — bắt buộc PASS trước khi `git push` public hoặc dẫn URL repo trong CFP)*

- [x] **Giấy phép OSS:** Đã thêm [`LICENSE`](../LICENSE) (**Apache License, Version 2.0**, `05/12/2026`).
- [x] **Quét secrets toàn bộ lịch sử Git:**
  - Công cụ & phiên bản: `gitleaks 8.24.2` (cài tại `.tools/gitleaks/gitleaks.exe`, đã ignore trong `.gitignore`).
  - Lệnh: `gitleaks detect --source . --log-opts="--all" --report-format json --report-path .cache/gitleaks-report-0.3.3.json --no-banner`
  - Kết quả (`05/12/2026`): **`24 commits scanned` (`21.98 MB`, `3.06s`) — `0` phát hiện (`exit 0`, `no leaks found`)**.
- [x] **Cấu hình `--redact-map` 1-1 & chống rò rỉ Git:**
  - Schema mẫu công khai: [`benchmarks/redact-map.example.json`](../benchmarks/redact-map.example.json) (`schemaVersion: 1`, hỗ trợ `strings`, `ipv4`, `ipv4Cidrs`, `macs`, `macPreserve`, `macFallbackPrefix`, `auditForbidden`).
  - Bản map thật cục bộ: `benchmarks/redact-map.local.json` (đã xác nhận bị `.gitignore` loại trừ hoàn toàn khỏi Git).
- [ ] **Chấp thuận công bố của tổ chức (luồng song song, hạn chót nội bộ `15/12`):** Chờ văn bản/xác nhận nội bộ trước khi `git push` repo public hoặc chèn link repo vào CFP.
- [x] **Chạy lại `gitleaks` + `redact-pcap --audit` (`0` phát hiện)** trên repo public sạch `0.3.3` và toàn bộ archive/log demo (`06/12/2026`):
  - Repo public cục bộ (commit `927a307162396ba902c0c5c864dad4eaac6c6063`): `gitleaks 8.24.2` (`0` leaks), `0` chuỗi định danh lab trên `1,247` file.
  - Archive bằng chứng `0.3.3` (`capmesh-v0.3.3-cfp-evidence-2026-12-06.tar.gz`, `5.8 MB`, SHA-256 `fcf636f0cf0b9412311e099d0db1c543826c223735b17c37efb467656bfa032e`): `redact-pcap --audit` quét toàn bộ **`632` file (`123.56 MB` chưa nén) — `0` phát hiện (`exit 0`)**.

## 2. Cổng Một Digest Duy Nhất & Provenance Public *(Phần 4 — HOÀN TẤT `06/12/2026`)*

- [x] Xuất repo public sạch cục bộ tại `.cache/capmesh-public-0.3.3` (commit `927a307`, có `LICENSE` Apache-2.0, bỏ toàn bộ file kết quả nội bộ cũ, thay placeholder URL trong `benchmarks/k8s/*.yaml`, `0` rò rỉ) **TRƯỚC** khi build candidate `0.3.3`.
- [x] Build **1 bộ binary digest `v0.3.3-927a307` duy nhất** từ source tarball của commit public đó (`source` SHA-256 `a1025b5d...`, `server` `00bfb84f...`, `agent` `de8d93cf...`, `benchmark` `2679ebda...`); toàn bộ 35 lượt chạy lab (4 regression + 24 high-load + 3 PCAPNG artifact + 4 `tcpdump`/`kubectl debug`) chạy trên đúng 1 bộ digest này và lưu `provenance.json` đã đóng băng trong archive.

## 3. Cổng Mục 3 — Đo tài nguyên 3 tầng *(Phần 2 & Phần 4 — HOÀN TẤT `06/12/2026`)*

- [x] Gom 4 điểm `cmd.Wait()` trong `internal/adapter/capture/dumpcap.go` vào `waitAndAccount`, expose `capmesh_agent_dumpcap_child_cpu_seconds_total` và `capmesh_agent_dumpcap_active` (+ unit test 5 nhánh gồm `ctx.Done()`, PASS `-race` trên Linux Xeon & Windows).
- [x] `lab_evidence.py` (Python 3.6): cgroup v1/v2 + `softirq + ksoftirqd` & `/proc/softirqs` trên `node-d` + đợi `dumpcap_active == 0` + lấy mẫu `afpacket_ring_bytes` giữa run (`MidRunRingSampler`) + redact JSON trước `SHA256SUMS` + `--audit` (20/20 unittest PASS trên Python 3.6.8).
- [x] **Kiểm chứng tam giác `dumpcap` PASS 100% + đủ `capture-off` baseline từng block (`50k/70k/100k`) trên cụm lab (`24/24` job `VERIFIED`, `triangleCheck=PASS`, `auditHits=0`, `nodeIsLowerBound=false`)**:
  - Regression (`4/4` `VERIFIED`, `triangle=PASS`): Case C control (`both=10000`, `drops=0`), Case C fault (`subOnly=4978 == socketDrops=4978 == udpRcvbufErrors=4978`), Case B1 control (`fastBoth=30000`, `drops=0`), Case B1 fault (`fastBoth=30000`, `slowRecvOnly=26776 == serverDropDelta=26776`).
  - High-load (`15s`, `512B`, 2 sub, **0.0000% capture loss `recvOnly=0` trên 15/15 active run**):
    - `50k` (3 block `off→AF→dc`, `dc→AF→off`, `off→AF→dc`): `AF_PACKET` cgroup `4.11–4.36s` (Go `4.01–4.26s`, `maxRingBytes=64 MiB`) vs `dumpcap` cgroup **`9.44–9.74s`** = Go `7.75–7.99s` + child **`1.58–1.64s`** (sai số tam giác `0.11–0.16s`, `≤1.6%`; tỷ lệ cgroup `2.26×`).
    - `70k` (3 block): `AF_PACKET` cgroup `5.33–5.49s` (Go `5.21–5.39s`) vs `dumpcap` cgroup **`13.26–13.61s`** = Go `10.90–11.23s` + child **`2.22–2.27s`** (sai số tam giác `0.11s`, `~0.8%`; tỷ lệ cgroup `2.47×`).
    - `100k` (3 cặp `off↔AF`): `AF_PACKET` cgroup `6.78–7.14s` (Go `6.66–7.03s`, `maxRingBytes=64 MiB`), Server cgroup `13.37–13.56s`, `recvOnly=0` trên `1.5M` gói × 2 sub.
    - Tier 3 `node-d`: `softirq + ksoftirqd` đầy đủ (`ksoftirqd` `0.59–1.20s`), net `"capture + transport"` nhỏ (`0.06–2.49s` AF, `0.58–3.02s` dumpcap trên 15s); overhead cgroup probe ở trạng thái nghỉ ≤ `23.5 ms` CPU/cặp.

## 4. Cổng Mục 1 — Offline PCAP/PCAPNG Verifier, Redact & `tshark` *(Phần 3 & Phần 4 — HOÀN TẤT `06/12/2026`)*

- [x] `capmesh-benchmark run --subscriber-pcapng-dir` gắn `"artifactRun": true` (loại khỏi `ValidateComparable` / bảng hiệu năng; test đầu-cuối PASS).
- [x] `capmesh-benchmark verify-pcap` (`strict` + `scan` + VLAN/QinQ/SLL/SLL2/Raw/IPIP/VXLAN + strict block-level PCAPNG & classic PCAP LE/BE usec/nsec + `sequenceSetSha256`, mã thoát `0/1/2`, đủ bộ fixture a–l; PASS `-race` trên Linux & Windows).
- [x] `capmesh-benchmark redact-pcap` (fail-closed mặc định trên ARP/ICMP/IPv6/LLDP/IP options & SHB/NRB/DSB/IDB unsafe options, RFC 1624 incremental checksum giữ nguyên UDP checksum `== 0`, `--drop-unknown` kèm counter, và `--audit` quét raw bytes + header).
- [x] `benchmarks/scripts/tshark-verify.py` (Python 3.6) đã đối chứng đầu-cuối với **`TShark 3.6.11`**: trùng 100% `sequenceSetSha256` 4 chiều (raw Go strict == raw TShark == redacted Go strict == redacted TShark) trên toàn bộ 4 file PCAPNG `artifactRun` (`calib`, `Case C fault`, `Case B1 fault` fast & slow, `liveScanMatch=true`, `auditHits=0`) và toàn bộ 4 file `.pcap` từ `tcpdump`.
- [x] **3/3 lượt `tcpdump` độc lập trên `cali*` veth (`dropped by kernel == 0`) + 1 lượt `kubectl debug --profile=netadmin --custom=debug-root-patch.json` trên Pod dùng riêng (đã xóa sạch) + 1 file golden ẩn danh từ `tcpdump` thật vào `internal/benchmark/testdata/tcpdump-golden.pcap`**:
  - `v033-td-normal`: `10000/10000`, `both=10000`, `socketDrops=0`, fail-closed `redact-pcap`, 4-way SHA match, `auditHits=0`.
  - `v033-td-casec-1`: `10000/10000`, `both=5024`, `subOnly=4976 == socketDrops=4976 == udpRcvbufErrors=4976`, `droppedByKernel=0`, 4-way SHA match, `auditHits=0`.
  - `v033-td-casec-2`: `10000/10000`, `both=5025`, `subOnly=4975 == socketDrops=4975 == udpRcvbufErrors=4975`, `droppedByKernel=0`, 4-way SHA match, `auditHits=0`.
  - `v033-kdebug-normal` (`tcpdump 4.99.5` trong ephemeral container, Pod tạm đã xóa): `5000/5000`, `both=5000`, `droppedByKernel=0`, fail-closed `redact-pcap`, 4-way SHA match, `auditHits=0`.
  - Golden fixture thật: `internal/benchmark/testdata/tcpdump-golden.pcap` (`20/20`, `0` kernel drops, `0` audit hits, `TestVerifyPCAPRealTcpdumpGolden` PASS).

## 5. Cổng Mục 4 — Biểu đồ & Hồ sơ CFP *(Phần 5 — HOÀN TẤT `06/12/2026`)*

- [x] [`benchmarks/scripts/generate_cfp_charts.py`](../benchmarks/scripts/generate_cfp_charts.py) (Python 3.6+ stdlib, 4/4 unit test PASS trong [`test_generate_cfp_charts.py`](../benchmarks/scripts/test_generate_cfp_charts.py)): xác thực SHA-256 archive (`fcf636f0...`), 631 mục `SHA256SUMS`, `provenance.json`, `31/31` `report.json` (`VERIFIED`, `triangle=PASS`, `auditHits=0`), xuất tất định `fig1–fig3` SVG (bảng màu Okabe-Ito + tương phản grayscale + footer `v0.3.3-927a307` + archive SHA-256) và `figN.data.json` tại [`docs/figures/v0.3.3/`](figures/v0.3.3/charts-manifest.json).
- [x] Hồ sơ kỹ thuật & CFP `0.3.3` sẵn sàng nộp:
  - Case Study `0.3.3`: [`docs/cfp-2027-case-study-0.3.3.md`](cfp-2027-case-study-0.3.3.md) (truy vết đầy đủ 35 lượt chạy, nhúng `fig1–fig3`, Mục 2 ghi rõ là *ongoing work `0.4.0`*).
  - Proposal Open Nexus China 2027 (`0.3.3`): [`docs/cfp-2027-proposal-open-nexus-china.md`](cfp-2027-proposal-open-nexus-china.md) (Talk 30p + Poster dự phòng + kịch bản video demo 2 phút đã redact).
  - Hướng dẫn Reviewer `0.3.3`: [`docs/cfp-2027-reviewer-quickstart-0.3.3.md`](cfp-2027-reviewer-quickstart-0.3.3.md) (kiểm chứng offline 60 giây: `verify-pcap`, `tshark-verify.py`, tái sinh biểu đồ, + 1 lượt `tcpdump` độc lập).
  - Giữ nguyên hồ sơ Rejekts EU 2027 trên `0.3.2`: [`docs/cfp-2027-proposal-rejekts.md`](cfp-2027-proposal-rejekts.md).
- [ ] Reviewer độc lập xác nhận khớp số liệu & tái lập offline + 1 lượt `tcpdump` (trước khi nộp Open Nexus China).
- [ ] Nộp Rejekts EU (`0.3.2`, mở `07/12`, trước `03/01/2027`) & Open Nexus China (`0.3.3`, kiểm Sessionize trước `02/01`, nộp trước `08/01/2027`; chỉ gắn link repo public sau khi hoàn tất Chấp thuận Công bố của tổ chức trước `15/12`).
