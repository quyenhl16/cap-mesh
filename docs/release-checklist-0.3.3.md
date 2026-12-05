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
- [ ] **Chạy lại `gitleaks` + `redact-pcap --audit` (`0` phát hiện)** trên repo public sạch `0.3.3` và toàn bộ archive/log demo trước khi tag & công khai.

## 2. Cổng Một Digest Duy Nhất & Provenance Public *(Phần 4)*

- [ ] Xuất repo public sạch cục bộ (có `LICENSE`, bỏ 75 file kết quả nội bộ cũ, thay placeholder URL trong `benchmarks/k8s/*.yaml`) **TRƯỚC** khi build candidate `0.3.3`.
- [ ] Build 1 bộ binary/image digest `0.3.3` duy nhất từ chính commit public đó; xác nhận `provenance.json` khớp commit public.

## 3. Cổng Mục 3 — Đo tài nguyên 3 tầng *(Phần 2 & Phần 4)*

- [x] Gom 4 điểm `cmd.Wait()` trong `internal/adapter/capture/dumpcap.go` vào `waitAndAccount`, expose `capmesh_agent_dumpcap_child_cpu_seconds_total` và `capmesh_agent_dumpcap_active` (+ unit test 5 nhánh gồm `ctx.Done()`, PASS `-race` trên Linux Xeon & Windows).
- [x] `lab_evidence.py` (Python 3.6): cgroup v1/v2 + `softirq + ksoftirqd` & `/proc/softirqs` trên `node-d` + đợi `dumpcap_active == 0` + lấy mẫu `afpacket_ring_bytes` giữa run (`MidRunRingSampler`) + redact JSON trước `SHA256SUMS` + `--audit` (18/18 unittest PASS trên Python 3.6.8 & parse sống thành công trên `bchnicom04`).
- [ ] Kiểm chứng tam giác `dumpcap` PASS, đủ `capture-off` baseline từng block (`50k/70k/100k`) trên cụm lab (Phần 4).

## 4. Cổng Mục 1 — Offline PCAP/PCAPNG Verifier, Redact & `tshark` *(Phần 3 & Phần 4)*

- [x] `capmesh-benchmark run --subscriber-pcapng-dir` gắn `"artifactRun": true` (loại khỏi `ValidateComparable` / bảng hiệu năng; test đầu-cuối PASS).
- [x] `capmesh-benchmark verify-pcap` (`strict` + `scan` + VLAN/QinQ/SLL/SLL2/Raw/IPIP/VXLAN + strict block-level PCAPNG & classic PCAP LE/BE usec/nsec + `sequenceSetSha256`, mã thoát `0/1/2`, đủ bộ fixture a–l; PASS `-race` trên Linux & Windows).
- [x] `capmesh-benchmark redact-pcap` (fail-closed mặc định trên ARP/ICMP/IPv6/LLDP/IP options & SHB/NRB/DSB/IDB unsafe options, RFC 1624 incremental checksum giữ nguyên UDP checksum `== 0`, `--drop-unknown` kèm counter, và `--audit` quét raw bytes + header).
- [x] `benchmarks/scripts/tshark-verify.py` (Python 3.6) đã đối chứng đầu-cuối trên `BCHNICOM01` với **`TShark 3.6.11`**: trùng 100% `sequenceSetSha256` với `verify-pcap --match=strict` trên cả file gốc lẫn file đã redact (`plain + VXLAN + IPIP`, `0` audit hits).
- [ ] 3/3 lượt `tcpdump` độc lập (`dropped by kernel == 0`) + 1 lượt `kubectl debug --custom` trên Pod dùng riêng (đã dọn sạch) + 1 file golden nhỏ đã ẩn danh từ `tcpdump` thật vào `testdata/` (Phần 4).

## 5. Cổng Mục 4 — Biểu đồ & Hồ sơ CFP *(Phần 5)*

- [ ] `generate_cfp_charts.py` xác thực SHA-256 archive, xuất `fig1–fig3` + `figN.data.json`.
- [ ] Reviewer độc lập xác nhận khớp số liệu & tái lập offline + 1 lượt `tcpdump`.
- [ ] Nộp Rejekts EU (`0.3.2`, trước `03/01/2027`) & Open Nexus China (`0.3.3`, trước `08/01/2027`).
