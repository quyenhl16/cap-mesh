# Kế hoạch nâng cấp CapMesh cho KubeCon 2027 (Talk 30 phút & Poster Session)

**Trạng thái:** **Bản chốt Rv6 (Đã được Rv3 DUYỆT ngày `05/12/2026` để triển khai Đợt A `0.3.3`; đã hợp nhất đầy đủ 3 `[Major]` & `[Minor]` vòng 3 cùng kết quả kiểm thử thực tế trên `BCHNICOM01`/`bchnicom04`).**  
**Mốc nền hiện tại:** `CapMesh 0.3.2` (commit `6accc2bcf31328390f6cf12afabcfb29890131d9`, provenance `v0.3.2-6accc2b`, `42/42` run `VERIFIED`, archive SHA-256 `074f2daa...ffc3`) — **dùng để nộp Cloud Native Rejekts EU 2027** (hạn `03/01/2027`).  
**Tài liệu nền:** [`cfp-2027-case-study.md`](cfp-2027-case-study.md) · [`cfp-2027-proposal-rejekts.md`](cfp-2027-proposal-rejekts.md) · [`cfp-2027-reviewer-quickstart.md`](cfp-2027-reviewer-quickstart.md).

---

## 0. Nhật ký tiếp thu phản biện Rv3 (Chốt vòng 3 → Bản Rv6)

Toàn bộ **3 `[Blocker]` vòng 1**, **6 `[Major]` vòng 2**, và **3 `[Major]` + `[Minor]` vòng 3** đã được chốt đầy đủ và kiểm chứng thực nghiệm trên lab:

| Hạng mục Rv3 (Vòng 3) | Quyết định chốt trong Rv6 |
| --- | --- |
| **[Major #1, Đợt A] Tầng 3 — Thiếu `ksoftirqd` (`irqtime_account_irq()`)** | Tiếp thu 100%. Đã kiểm chứng trên `bchnicom04`: `/proc/cmdline` không có `noirqtime`, `dmesg` không báo lỗi TSC/`irqtime`, và `root@BCHNICOM01` có **SSH read-only không cần mật khẩu sang `bchnicom04` (`node-d`)** đọc trực tiếp `ksoftirqd/0..127`. Chốt phương án **(b) + (a)**: đọc `utime+stime` của toàn bộ `ksoftirqd/*` + `/proc/softirqs` theo CPU + `/proc/stat` (`softirq` & `system`) tại `before`/`after`, đặt tên chỉ số **`"softirq + ksoftirqd"`** và gọi delta so với `capture-off` là **`"capture + transport"`**. |
| **[Major #2, Đợt A] `redact-pcap` fail-closed & quét byte độc lập (`--audit`)** | Tiếp thu 100%. `capmesh-benchmark redact-pcap` hoạt động **fail-closed mặc định** (gặp ARP, ICMP error, IPv6/NDP, LLDP, gói/block/option PCAPNG chưa xử lý như NRB, `opt_comment`, `shb_hardware`, `shb_userappl`, `if_description`, `if_IPv4addr`, `if_MACaddr` → thoát mã lỗi khác `0`); hỗ trợ `--drop-unknown` kèm counter ghi vào report. Cập nhật checksum tăng dần theo **RFC 1624** (giữ nguyên UDP checksum `== 0`). Bổ sung lệnh **`redact-pcap --audit`** quét raw bytes toàn bộ file sau ẩn danh (PCAP/PCAPNG, JSON, `.prom`, log quay video) tìm IPv4 4-byte + chuỗi, MAC 6-byte + chuỗi, hostname, registry → bắt buộc **`0` phát hiện** (đưa vào Cổng Pháp lý). |
| **[Major #3, Đợt B] Route status chỉ đọc trên `receiver` & phương án dự phòng conntrack** | Tiếp thu 100%. Bổ sung route chỉ đọc **`GET /runs/{id}/status`** trong [`receiver_control.go`](../internal/benchmark/receiver_control.go) (trả `received`, `lastPacketAtNs`, `lastSequence`, `instanceId`, `frozen`, không freeze, `404` cho run chưa đăng ký + unit test không đổi `Frozen`/`AfterFreeze`). Dry-run #2 dùng đúng image & manifest `receiver` thật, lấy mẫu `conntrack -L -p udp --dport 9000` mỗi `~200 ms` trên node gửi (`node-c`), và ghi rõ 2 phương án dự phòng `(i)`/`(ii)` phải chốt trước khi code Mục 2. |
| **[Minor] `afpacket_ring_bytes`, thứ tự cắt giảm Đợt A, nhất quán Rejekts `0.3.2`** | Tiếp thu 100%. Lấy mẫu gauge sẵn có `capmesh_agent_afpacket_ring_bytes` & `capmesh_agent_afpacket_active_rings` **trong lúc job đang chạy** (1 Hz / giữa job); sửa diễn đạt `memcg` chuẩn xác theo `alloc_pg_vec()` không có `__GFP_ACCOUNT` + đưa insight Pod `limits`/eviction vào talk; ghi rõ thứ tự cắt giảm ưu tiên Đợt A và buffer `24/12–01/01`; giữ rõ phạm vi **"agent Go-process CPU"** cho abstract Rejekts `0.3.2` để không mâu thuẫn với số cgroup `0.3.3`. |

---

## 1. Mục tiêu và phạm vi

- **Nhánh Rejekts EU 2027 (hạn `03/01/2027`):** Nộp bằng mốc nền **`CapMesh 0.3.2`** đã hoàn thiện ([`cfp-2027-proposal-rejekts.md`](cfp-2027-proposal-rejekts.md), không chèn link repo; giữ rõ phạm vi so sánh là *"agent Go-process CPU"* để không mâu thuẫn với số container cgroup của `0.3.3`; nếu được chọn trình bày tháng `03/2027`, cập nhật số liệu 3 tầng của `0.3.3` kèm ghi chú).
- **Nhánh KubeCon + CloudNativeCon 2027 (Talk 30 phút chính + Poster Session):** Nâng cấp theo 2 mốc phát hành:
  1. **Đợt A — Tag `0.3.3` (nhắm Open Nexus China, hạn `10/01/2027`):**
     - **Mục 4a:** `LICENSE` (`Apache-2.0`), chấp thuận công bố (luồng song song), `gitleaks`, ẩn danh đồng bộ cả JSON + PCAP/PCAPNG (`redact-pcap` fail-closed + `--audit` 0 byte rò rỉ), xuất repo public sạch cục bộ *trước* build candidate `0.3.3`.
     - **Mục 3:** Bộ thu tài nguyên **3 tầng** (*Process Go + `dumpcap_child_cpu`* → *Container cgroup v1/v2 + `afpacket_ring_bytes` giữa run* → *Node `softirq + ksoftirqd` + `system` + `/proc/softirqs`* so với `capture-off` baseline).
     - **Mục 1:** Bộ kiểm chứng **Offline PCAP/PCAPNG Verifier** (`verify-pcap`), đối chứng `tshark` 100% (`sequenceSetSha256`), ghi PCAPNG `artifactRun`, 3 lượt `tcpdump` độc lập + 1 lượt `kubectl debug --profile=netadmin --custom`.
  2. **Đợt B — Tag `0.4.0` (sau `10/01/2027`, nhắm KubeCon Japan `08/2027`):**
     - **Mục 2:** Thí nghiệm đặc thù Kubernetes **Pod Rollout (`Follow=true`)** — Dry-run #2 đo conntrack `200 ms` trên manifest thật → chốt phương án conntrack → `GET /runs/{id}/status`, pre-register qua `set env`, `preStop: { sleep: { seconds: 20 } }`, đo cả **đầu `Pod_new`** và **đuôi `Pod_old`** theo sequence (`≥ 20` trial theo 4 block xen kẽ `5s/1s`).
     - **Mục 4b:** Biểu đồ `fig4` event timeline + hồ sơ Talk 30p & Poster theo quy cách kỳ CFP Japan.

### Ngoài phạm vi (Non-goals — quyết định có chủ đích)

- Không triển khai Phase 4 (tách control/data lane) hay arena fast path cho `PackedPacketBatch`.
- Không sửa wire protocol `v2` hay đổi định dạng `capture.proto`.
- Không chuyển `Follow=true` từ polling sang Kubernetes Watch/Informer trong `0.3.3`–`0.4.0` (đưa rõ vào *Future Work*; trong Mục 2 đo kèm tần suất `GET pods` / `WorkloadEndpoints` của polling `1s` vs `5s`).
- Không thay đổi `ReceiverSnapshot.SchemaVersion` (`== 1`); mọi trường bổ sung cho Mục 2 dùng `omitempty` tương thích ngược với `validateSnapshot()`.
- Không mở rộng sang eBPF/AF_XDP, HA đa server, hay cam kết pilot cluster CNI thứ hai trong phạm vi `0.3.3`–`0.4.0`.

---

## 2. Kết quả khảo sát & kiểm chứng thực tế trên cụm lab `BCHNICOM01` (`05/12/2026`)

| Hạng mục khảo sát / kiểm thử | Thực tế đo được trên cụm lab | Hệ quả trực tiếp lên thiết kế |
| --- | --- | --- |
| **OS, Kernel, Boot & `ksoftirqd`** | RHEL 8.10 (`4.18.0-553.el8_10.x86_64`, đồng nhất trên `BCHNICOM01` & `bchnicom04`), Intel Xeon Gold 6430 (128 vCPU); **`CONFIG_IRQ_TIME_ACCOUNTING=y`**, `CONFIG_NO_HZ_FULL=y`, `CLK_TCK=100`. Trên `bchnicom04`: `/proc/cmdline` **không có `noirqtime`** (`ipv6.disable=1`), `dmesg` **không có cảnh báo TSC/`irqtime`**. `root@BCHNICOM01` có **SSH read-only không cần mật khẩu tới `bchnicom04` (`192.168.5.6`)** đọc trực tiếp `ksoftirqd/0..127`. | Thu trọn **`"softirq + ksoftirqd"`** (phương án `b + a`): `/proc/stat` (`softirq` & `system`), `utime+stime` của toàn bộ `ksoftirqd/*`, và `/proc/softirqs` theo CPU. |
| **`/proc/stat` trên `bchnicom04`** | Đọc trực tiếp từ container `agent`: `softirq 807750583089 25 3272970759 85524370 881661802 631053695 0 3450196487 1356016557 40646 3504168988` → **`NET_RX` ở index 5** (`881661802`). | Parse theo map tên trường (`HI, TIMER, NET_TX, NET_RX, ...`) + dùng dòng thật này làm unit test fixture. |
| **Cgroup v1 & Kiểm chứng `memcg` cho `AF_PACKET` ring** | Cgroup v1 (`tmpfs`), độ trễ 2 lần đọc `cpuacct.usage` ~`1.09 ms`. Trong phiên `AF_PACKET` `10s` thật (`BENCH_RC=0`, `64 MiB` TPACKET_V3 ring): `BEFORE` (`usage=33.77 MiB`, `total_rss=13.75 MiB`) → `DURING` (`usage=35.19 MiB` **`+1.42 MiB`**, `total_rss=15.53 MiB` `+1.78 MiB`) → `AFTER` (`usage=34.59 MiB`, `total_rss=15.11 MiB`). | **Không quan sát thấy trong `memcg`** (`+1.42 MiB` so với `64 MiB` ring, phù hợp với `alloc_pg_vec()` trong `net/packet/af_packet.c` cấp phát không có `__GFP_ACCOUNT`). Mục 3 lấy mẫu gauge `capmesh_agent_afpacket_ring_bytes` & `capmesh_agent_afpacket_active_rings` **trong lúc run** và đưa insight vận hành (*bộ nhớ ring không nằm trong Pod `limits`/eviction*) vào talk. |
| **Kubernetes, PSA & `kubectl debug`** | Server `v1.31.4`, Client `v1.31.14`; namespace `capmesh` không bật PSA `restricted`. Thử nghiệm trên Pod giống `receiver` (`runAsNonRoot: true`, `readOnlyRootFilesystem: true`): **(B1)** `--profile=netadmin` thuần lỗi **`CreateContainerConfigError`**; **(B2)** `--profile=netadmin --custom=<patch.json>` (`runAsUser: 0, runAsNonRoot: false`) **THÀNH CÔNG 100%** (`uid=0`, `/tmp` ghi được, `tcpdump -i eth0` chạy sạch, `kubectl cp` hoạt động). | Dùng `--profile=netadmin --custom=<patch.json>` trên Pod dùng riêng (xóa/rollout sau khi đo) cho lượt đối chứng K8s gốc; ghi rõ bài học `runAsNonRoot: true` vs `--profile=netadmin` trong talk KubeCon. |
| **`TShark 3.6.11` & Python trên host** | `BCHNICOM01` có `TShark 3.6.11` & **Python 3.6**. Port `9000` không bị dissector khác chiếm (`eth:ethertype:ip:udp:data`); `tshark -Y 'udp.payload[0:4] == 43:4d:42:31' -T fields -e udp.payload` chạy sạch (`rc=0`) cho **plain UDP**, **IPIP**, và **VXLAN** (VXLAN trả `<outer>,<inner>` phân tách bằng dấu phẩy). | `tshark-verify.py` dùng `udp.payload`, tách theo `,` chọn đúng lớp bắt đầu bằng `434d4231`, và giữ tương thích **Python 3.6** (`stdout=PIPE, stderr=PIPE`). |
| **kube-proxy, Calico & Dry-run Rollout #1** | `kube-proxy` **`iptables`**, `nf_conntrack_udp_timeout=30s/120s`; `CALICO_IPV4POOL_IPIP=CrossSubnet` (4 node cùng `192.168.5.0/24` → uplink `bond2.1005` đi **native IP BGP, không IPIP**). Dry-run #1 (`maxSurge=1, maxUnavailable=0`, `initialDelaySeconds=0`, chưa có `preStop`): `t=0` trigger → `+0.16s` `Pod_new` tạo → `+4.04s` `Pod_new Ready=true` & `Pod_old deletionTimestamp` → `+4.11s` EndpointSlice đổi → `+4.48s` (`0.44s` sau `deletionTimestamp`) `Pod_old` thoát ngay (`Succeeded`). | Xác nhận bắt buộc có `preStop: { sleep: { seconds: 20 } }` + giữ `SIGTERM`. Dry-run #2 đầu Đợt B chạy trên đúng manifest `receiver` thật và lấy mẫu `conntrack -L -p udp --dport 9000` mỗi `200 ms` trên `node-c`. |
| **Kiểm toán Repo & `gitleaks`** | Chưa có `LICENSE`; `docs/server-access.local.md` chưa từng xuất hiện trong `git log --all`; **`75` file** (ngoài `vendor/.git/.cache`) chứa chuỗi nội bộ; `gitleaks` chưa cài sẵn trên máy Windows hay `BCHNICOM01`. | Cài bản phát hành cố định của `gitleaks` ngay bước đầu Đợt A, ghi phiên bản vào checklist `0.3.3`, tạo `LICENSE` (`Apache-2.0`), và xuất repo public sạch cục bộ trước khi build candidate `0.3.3`. |

---

## 3. Chi tiết kỹ thuật 4 hạng mục (Bản chốt Rv6)

### Mục 4a (Chạy ĐẦU Đợt A) — Pháp lý, LICENSE, Ẩn danh fail-closed & Provenance Repo Public

1. **Giấy phép OSS & chấp thuận công bố (luồng song song):**
   - Thêm file `LICENSE` (**Apache-2.0**, chuẩn CNCF) vào thư mục gốc repo.
   - Luồng xin xác nhận công bố nội bộ chạy song song (hạn chót nội bộ: **`15/12`**); chưa có xác nhận thì Cổng Pháp lý chặn bước `git push` public và không chèn link repo vào CFP, nhưng không chặn việc code hay chạy lab cục bộ.
2. **Quét secrets toàn bộ lịch sử:**
   - Cài phiên bản cố định của `gitleaks`, chạy thống nhất **`gitleaks detect --source . --log-opts="--all"`**, lưu phiên bản `gitleaks` và báo cáo `0` phát hiện vào release checklist `0.3.3`.
3. **Ẩn danh đồng bộ CẢ JSON lẫn PCAP/PCAPNG (`--redact-map`, fail-closed + `--audit`):**
   - File map cục bộ (trong `.gitignore`, KHÔNG commit vào repo public) định nghĩa ánh xạ **1-1**:
     - Hostname: `bchnicom01..04` → `node-a..node-d`
     - Node IP: `192.168.5.x` → `192.0.2.x` (RFC 5737 TEST-NET-1)
     - Pod IP: ánh xạ 1-1 `172.16.x.y` → `198.51.100.z` (nhất quán 100% giữa header gói tin và `podIP` trong JSON)
     - MAC address: ánh xạ 1-1 sang MAC cục bộ `02:00:00:xx:xx:xx`
     - Registry & binary server: `harbor-registry:8018/...` → `registry.example.invalid/capmesh/...`; `http://192.168.5.90:20200/...` → `http://artifact-server.invalid/...`
   - **JSON & metadata:** Áp dụng cùng 1 `--redact-map` lên cả `result.json` của `capmesh-benchmark` lẫn toàn bộ đầu ra `lab_evidence.py` *trước* `write_hashes` và `freeze_provenance` (kiểm `replay-results.py` PASS).
   - **File gói tin (`capmesh-benchmark redact-pcap` — fail-closed + RFC 1624):**
     - Rewrite 1-1 IPv4/MAC (kể cả lớp trong IPIP/VXLAN) và `if_name` trong PCAPNG IDB ([`pcapng/writer.go`](../internal/adapter/pcapng/writer.go)) theo `--redact-map`.
     - **Cập nhật checksum tăng dần theo RFC 1624:** chỉ bù độ chênh địa chỉ IPv4 để không "sửa" gói có checksum offload sai từ gốc; **giữ nguyên UDP checksum `== 0`** (ví dụ outer VXLAN).
     - **Fail-closed mặc định:** Gặp bất kỳ gói/giao thức nào không rewrite trọn vẹn được (`ARP`, `ICMP error`, `IPv6/NDP`, `LLDP`, EtherType lạ) hoặc block/option PCAPNG có nguy cơ rò rỉ (Name Resolution Block `NRB`, `opt_comment`, `shb_hardware`, `shb_userappl`, `if_description`, `if_IPv4addr`, `if_MACaddr`) → **thoát mã lỗi khác `0`** (không im lặng cho qua).
     - Cờ tùy chọn **`--drop-unknown`**: cho phép drop gói nền không phải benchmark và strip các block/option PCAPNG không an toàn, bắt buộc xuất counter chi tiết (`droppedUnknownPackets`, `strippedBlocks`, `strippedOptions`) vào JSON report.
   - **Hai lớp kiểm chứng độc lập sau ẩn danh:**
     1. *Toàn vẹn dữ liệu:* `verify-pcap` và `tshark-verify.py` trên **cả file gốc lẫn file đã redact** có `sequenceSetSha256` và 4 ô 2×2 **trùng khớp 100%**.
     2. *Chứng minh sạch rò rỉ (`redact-pcap --audit`):* Quét **toàn bộ raw bytes** của mọi file sau redact (PCAP/PCAPNG, JSON, `.prom`, log terminal dùng để quay video) tìm tất cả giá trị gốc trong `--redact-map`: IPv4 dạng 4 byte nhị phân và dạng chuỗi, MAC dạng 6 byte nhị phân và chuỗi, hostname, registry, URL → **bắt buộc `0` lần xuất hiện** (điều kiện cứng trong Cổng Pháp lý). Chỉ file đã qua `--audit` mới đưa vào archive và `SHA256SUMS`.
4. **Chuỗi provenance chuẩn với repo public:**
   - **TRƯỚC khi build digest candidate `0.3.3` (cuối mốc `09–17/12`):** Xuất repo public sạch cục bộ (có `LICENSE`, bỏ 75 file kết quả nội bộ cũ, thay toàn bộ comment URL nội bộ trong `benchmarks/k8s/*.yaml` bằng placeholder chuẩn).
   - Build toàn bộ binary/image digest `0.3.3` từ **chính commit trên repo public sạch đó** để `gitCommit` trong `provenance.json` tồn tại và khớp 100% trên repo public.

---

### Mục 3 (Đợt A — `0.3.3`) — Đo tài nguyên 3 tầng (Process + Container cgroup + Node `softirq + ksoftirqd`)

#### 3.1. Kiến trúc 3 tầng đo
Mỗi job benchmark ghi nhận đủ 3 tầng độc lập trong `report.json` và `report.md`:

| Tầng | Nguồn đọc | Phạm vi & giới hạn ghi rõ trong report |
| --- | --- | --- |
| **Tầng 1 — Process** | Prometheus `/metrics` (`process_cpu_seconds_total`, `process_resident_memory_bytes`, `go_memstats_mallocs_total`, `go_gc_duration_seconds_count`, `capmesh_agent_dumpcap_child_cpu_seconds_total`, `capmesh_agent_dumpcap_active`, `capmesh_agent_afpacket_ring_bytes`, `capmesh_agent_afpacket_active_rings`) | Chỉ tính tiến trình Go `capmesh-agent`/`capmesh-server`; `dumpcap_child_cpu_seconds_total` cộng dồn `UserTime()+SystemTime()` từ `wait4/rusage` của từng tiến trình con `dumpcap` đã thoát. Riêng 2 gauge `afpacket_ring_bytes` / `active_rings` được **lấy mẫu trong lúc job đang chạy** (1 Hz / giữa job, do mốc `after` về `0`). |
| **Tầng 2 — Container (cgroup)** | Probe gộp 1 lệnh `sh -c` trong container `agent` & `server` (tự nhận diện **cgroup v1** hoặc **cgroup v2**) | Tính toàn bộ cây tiến trình trong container (gồm cả `dumpcap` con), kèm `nr_periods`/`nr_throttled`/`throttled_seconds`, `total_rss` (số chính), `total_cache` (cột riêng), và cột `afpacket_ring_bytes` (đo từ gauge giữa run; chú thích rõ không quan sát thấy trong `memcg` trên kernel `4.18` do `alloc_pg_vec()` không dùng `__GFP_ACCOUNT`). **Không bao gồm** CPU softirq/ksoftirqd của kernel. |
| **Tầng 3 — Node (`softirq + ksoftirqd`)** | Đọc tại `before`/`after` qua 1 lệnh SSH read-only tới `bchnicom04` (`node-d`, đã xác nhận không cần mật khẩu từ `root@BCHNICOM01`): `/proc/stat`, `/proc/<ksoftirqd_pid>/stat`, `/proc/softirqs` | Gồm 3 chỉ số đặt cạnh nhau: **(1)** `softirq` CPU time (dòng `cpu` cột thứ 7 sau nhãn, `/ CLK_TCK`, hợp lệ do `CONFIG_IRQ_TIME_ACCOUNTING=y` & không `noirqtime`) **cộng** tổng `utime+stime` của toàn bộ thread `ksoftirqd/*` → **`"softirq + ksoftirqd"`**; **(2)** delta `system` toàn node (đối chiếu); **(3)** số lần ngắt `NET_RX` (parse theo tên từ dòng `softirq` **index 5** + phân bố theo CPU từ `/proc/softirqs`). Delta so với `capture-off` cùng rate trong cùng block được đặt tên chính xác là **`"capture + transport"`** (gồm cả `NET_TX`/ACK của luồng gRPC `agent → server`). |

#### 3.2. Chi tiết kỹ thuật & Kiểm chứng tam giác
- **Tối thiểu hóa overhead probe:** Gộp probe cgroup của container vào **1 lệnh `kubectl exec ... sh -c '...'`** và probe node `bchnicom04` vào **1 lệnh SSH `sh -c '...'`** cho mỗi mốc `before`/`after`. Đo overhead probe lúc không tải (3 cặp liên tiếp) và ghi trong report.
- **Kiểm chứng tam giác cho `dumpcap`:**
  - Gom cả **4 điểm gọi `cmd.Wait()`** (`L69, L82, L92, L98`) trong [`internal/adapter/capture/dumpcap.go`](../internal/adapter/capture/dumpcap.go) vào **1 helper duy nhất `waitAndAccount(cmd)`** + unit test cho nhánh hủy `<-ctx.Done()`.
  - Expose gauge `capmesh_agent_dumpcap_active` (giảm **sau khi** `waitAndAccount` cộng xong `ProcessState`); `lab_evidence.py` poll đợi `active == 0` (timeout `10s` → `status: "unknown"`) rồi mới lấy mẫu `after`.
  - **Ngưỡng sanity check (kèm sai số tương đối %):**
    - `AF_PACKET`: `|cgroup_cpu_delta − go_cpu_delta| ≤ max(5% × go_cpu_delta, floor)` (hiệu chỉnh sàn `floor`, mặc định `0.2 CPU-s`, sau lượt `50k` đầu).
    - `dumpcap`: `|(cgroup_cpu_delta − go_cpu_delta) − dumpcap_child_cpu_delta| ≤ max(5% × cgroup_cpu_delta, floor)`.
- **Xử lý bộ nhớ trên cgroup v1 (RHEL 8.10):** Không restart Pod giữa các nhóm tải; số chính `total_rss`, tách `total_cache` & `usage_in_bytes`, `max_usage_in_bytes` ghi phụ nhãn `"container lifetime peak"`; đọc `capmesh_agent_afpacket_ring_bytes` & `active_rings` **giữa job** (không hardcode `64 MiB`).
- **Fail-safe & unit test (tương thích Python 3.6):** Kiểm tra `containerID`, `podUID`, `restarts` không đổi và `after >= before`; sai lệch trả `status: "unknown"`. Unit test trong [`benchmarks/scripts/test_lab_evidence.py`](../benchmarks/scripts/test_lab_evidence.py) phủ cgroup v1, dòng `/proc/stat` & `/proc/softirqs` & `ksoftirqd` thật từ `bchnicom04`, cgroup v2, counter reset, và timeout `dumpcap_active`.

---

### Mục 1 (Đợt A — `0.3.3`) — Offline PCAP/PCAPNG Verifier, `tshark` Cross-Check & Đối chứng `tcpdump`

#### 1.1. Tách rõ 2 mức bằng chứng
- **Kiểm tra tự nhất quán (Self-consistency):** `sub-N.pcapng` của subscriber khớp 1:1 với bitset `Seen` live VÀ khớp 100% `sequenceSetSha256` trích độc lập bằng **dissector Wireshark (`tshark`)**.
- **Bằng chứng độc lập công cụ (Independent verification):** File `.pcap` thu bằng **`tcpdump` độc lập** (`capture-off`, không chạy CapMesh) đối chiếu qua `verify-pcap` với `receiverSnapshot` tái lập bảng 2×2.

#### 1.2. Thiết kế `capmesh-benchmark verify-pcap` & `artifactRun`
- **Giao diện CLI & mã thoát chuẩn:**
  ```text
  capmesh-benchmark verify-pcap \
    --file <path.pcap|path.pcapng> \
    --receiver <snapshot.json|result.json> \
    [--live <result.json> --subscriber-index <0|1>] \
    [--sent <N>] [--run-id <hex>] \
    [--interface <name-or-substring>] \
    [--match strict|scan] \
    [--fail-on-rule-mismatch] \
    [--output <verify-result.json>]
  ```
  - `--sent` mặc định lấy từ `registration.expected` trong `--receiver`; xuất **`sequenceSetSha256`** để so khớp với `tshark-verify.py`.
  - `scanOnly > 0` hoặc `strictOnly > 0` mặc định là cảnh báo (exit `0`), trả exit `1` khi bật `--fail-on-rule-mismatch`.
  - **Mã thoát:** `0` = `complete` và khớp mọi kiểm tra; `1` = `complete` nhưng lệch `--live` (hoặc lệch luật khi bật `--fail-on-rule-mismatch`); `2` = `incomplete` (file cụt, snapshot lỗi, sai `runId`, sai tham số).
- **Decoder hai chế độ (`internal/benchmark/pcap_verify.go`):**
  - `--match=strict` *(mặc định)*: giải mã L2→L3→L4 bằng `gopacket/layers` (`pcapgo v1.4.0`), hỗ trợ `Ethernet`, `Dot1Q`, `LinuxSLL`/`LinuxSLL2`, `Raw IPv4/IPv6`, **IPIP (proto 4)** và **VXLAN (UDP 4789 → inner Ethernet)**, trích UDP payload rồi khớp `CMB1` tại offset `0`; gói cắt cụt ghi `malformed`.
  - `--match=scan`: khớp đúng luật `bytes.Index("CMB1")` của live analyzer + xuất `scanOnly` / `strictOnly`.
  - Hỗ trợ PCAP chuẩn, nanosecond (`0xa1b23c4d`), big-endian, PCAPNG đơn/đa interface (`--interface`), multi-SHB (`mergecap`), `if_tsresol` khác mặc định; file cắt cụt trả `validity: "incomplete"` (exit `2`).
- **Ghi PCAPNG (`--subscriber-pcapng-dir`) gắn `"artifactRun": true`:** Dùng lại [`grpcapi.PacketBatchFromProto`](../internal/adapter/grpcapi/convert.go) và [`pcapng.Writer`](../internal/adapter/pcapng/writer.go) (kiểm tra `Flush()`/`Close()`), tự động loại khỏi mọi bảng hiệu năng / P99.
- **Cross-check độc lập bằng `tshark` (`benchmarks/scripts/tshark-verify.py`, tương thích Python 3.6):** Chạy `tshark -r <file> -Y 'udp.payload[0:4] == 43:4d:42:31' -T fields -e udp.payload` (+ `-e frame.interface_name` khi lọc PCAPNG), tách `,` cho VXLAN/IPIP lấy đúng lớp bắt đầu `434d4231`, xuất cùng `sequenceSetSha256` để đối chiếu 100% với `verify-pcap --match=strict`.

#### 1.3. Thí nghiệm Đợt A (trên 1 digest candidate duy nhất build từ repo public sạch `0.3.3`)
1. **Hồi quy & High-load 3 tầng trên digest `0.3.3`:**
   - Tối thiểu `1` cặp Case C + `1` cặp Case B1 (tắt cờ PCAPNG) xác nhận bất biến 2×2 giữ nguyên như `0.3.2`.
   - High-load 3 tầng kèm **`capture-off` baseline** trong mỗi block:
     - `50k` & `70k` (`15s`, `512B`, 2 subs): `3` block xen kẽ **`off → AF → dc`**, **`dc → AF → off`**, **`off → AF → dc`** (mỗi rate `9` job).
     - `100k` (`15s`, `512B`, 2 subs): `3` cặp xen kẽ **`off ↔ AF`** (`6` job).
     - Đối chiếu cột Go CPU khớp khoảng `min–max` của `0.3.2`, báo cáo delta **`"capture + transport"` (`softirq + ksoftirqd`)** so với `capture-off`, lấy mẫu `afpacket_ring_bytes` giữa run, và kiểm chứng tam giác `dumpcap` PASS.
2. **Artifact runs kèm PCAPNG + redact + audit + `tshark` cross-check:** `1` lượt hiệu chỉnh (`1k pps`, `10s`), `1` lượt Case C fault, `1` lượt Case B1 fault bật `--subscriber-pcapng-dir` → `redact-pcap` → `redact-pcap --audit` (`0` hits) → `verify-pcap` & `tshark-verify.py` khớp 100% trên cả bản gốc lẫn bản đã redact.
3. **Thí nghiệm độc lập với `tcpdump` trên host-side `veth` (3 lượt, `capture-off`):**
   - **1 lượt bình thường** (`N / 0 / 0 / 0`) + **2 lượt Case C** (`SubscriberOnly == socketDrops > 0`), lệnh `tcpdump -i <cali_iface> -n -B 65536 -s 65535 -w <out.pcap> udp port 9000`; bắt buộc `dropped by kernel == 0`; qua `redact-pcap` + `--audit`.
   - **Mở rộng K8s gốc (`kubectl debug`):** `1` lượt trên **1 Pod `receiver` dùng riêng** (xóa/rollout sạch sau khi đo): `kubectl -n capmesh debug <pod> --image=<agent-image> --profile=netadmin --custom=debug-root-patch.json --target=receiver -- tcpdump -i eth0 -n -B 65536 -s 65535 -w /tmp/dbg.pcap udp port 9000` → `kubectl cp` → `redact-pcap` + `--audit` + `verify-pcap` + `tshark-verify.py`.
4. **Unit tests & golden fixture:** Đủ bộ fixture (a)–(l), gồm 1 file golden nhỏ đã qua `redact-pcap` + `--audit` từ `tcpdump` thật commit vào `testdata/`.

---

### Mục 2 (Đợt B — `0.4.0`, sau `10/01/2027`) — Thí nghiệm đặc thù Kubernetes: Pod Rollout (`Follow=true`)

#### 2.1. Dry-run #2 (đầu Đợt B, trước khi code Mục 2) & Phương án dự phòng Conntrack
- Dry-run #2 bắt buộc chạy trên **đúng image và manifest `receiver` thật** sẽ dùng cho Mục 2 (có `preStop: { sleep: { seconds: 20 } }`, `maxSurge=1, maxUnavailable=0`, pin `node-d`), kèm `tcpdump -w` trên hai `cali*` veth, phiên `Follow=true` thật, và **lấy mẫu `conntrack -L -p udp --dport 9000` mỗi `~200 ms` trên node gửi (`node-c`)** quanh thời điểm EndpointSlice chuyển sang `ready=false, serving=true, terminating=true`.
- **Phương án dự phòng (chốt chọn 1 phương án ngay sau Dry-run #2, TRƯỚC khi code & chạy trial Đợt B):**
  - *Nếu `kube-proxy` xóa entry conntrack ngay khi swap:* giữ mô hình 1 socket UDP liên tục + luật quiescence `≥ 2s`.
  - *Nếu `kube-proxy` giữ entry conntrack cho terminating endpoint tới khi `Pod_old` chết:* chọn dứt khoát giữa **(i)** định nghĩa "đuôi `Pod_old`" là phần đến lúc teardown (freeze sau `SIGTERM`, nới timeout) hoặc **(ii)** generator xoay source port định kỳ (ví dụ mỗi `1s`, ghi rõ mô hình client *"nhiều luồng ngắn"*). Không đổi phương án sau khi đã thấy số liệu trial.

#### 2.2. Thiết kế kỹ thuật (đã xử lý đủ Blocker & Major vòng 1–3)
- **Route chỉ đọc mới trên `receiver` ([`receiver_control.go`](../internal/benchmark/receiver_control.go)):**
  - Bổ sung **`GET /runs/{id}/status`** (chỉ đọc, không freeze, không tạo snapshot): trả `received`, `lastPacketAtNs`, `lastSequence`, `instanceId`, `frozen`; trả `404` nếu run chưa đăng ký. Unit test xác nhận gọi nhiều lần không thay đổi `Frozen`/`AfterFreeze`.
  - Bổ sung env pre-register `CAPMESH_RECEIVER_PRE_REGISTER_RUN_ID` + `CAPMESH_RECEIVER_PRE_REGISTER_EXPECTED` (`WarmupID = RunID ^ 0xffffffff`, tự lấy mẫu socket telemetry `before`).
- **RBAC runner & Manifest rollout:**
  - ServiceAccount + Role cho `capmesh-benchmark-runner` trong namespace `capmesh`: `pods` (`get, list, watch`), `endpointslices.discovery.k8s.io` (`get, list, watch`), `deployments.apps` (`get, patch` giới hạn `resourceNames: ["capmesh-benchmark-receiver"]`) để runner tự patch env kích hoạt rollout đúng giây thứ 10.
  - Pin cả 2 Pod lên `node-d`, `maxSurge=1, maxUnavailable=0`, **`preStop: { sleep: { seconds: 20 } }`** (chuẩn K8s `v1.31`), `terminationGracePeriodSeconds: 45`. *(Trạng thái kế tiếp: `Pod_old` trial `N` giữ `runId` cũ của trial `N-1`, vô hại vì `maxRuns=32`.)*
- **Vòng đời dừng Kubelet & Luật Quiescence:**
  - `t = 0`: `deletionTimestamp` → `preStop: sleep 20s` (chưa gửi `SIGTERM`).
  - `t ≈ 20s`: `SIGTERM` → `receiver` giữ UDP/HTTP mở tới khi nhận `POST /snapshot` (freeze) hoặc `(grace - 5s) ≈ 40s`. (`SIGKILL` ở `t = 45s`.)
  - **Luật quiescence** *(khi conntrack được flush khi swap)*: runner poll **`GET /runs/{id}/status`** của `Pod_old` qua Pod IP và chỉ gọi `POST /snapshot` freeze `Pod_old` khi `received` không tăng `≥ 2s` VÀ `Pod_new` đã nhận gói (quá `t = 35s` → `invalid`).
- **Trường mới trên `ReceiverSnapshot` (`schemaVersion: 1`, `omitempty`):** `podName`, `podUID`, `podIP`, `firstPacketAtNs`, `lastPacketAtNs`, `firstSequence`, `lastSequence`.
- **Phân tích theo sequence + 3 thành phần + Cỡ mẫu:** Session gồm `target-workload` (`Follow=true, MaxPods=4`) + `target-uplink` (`bond2.1005`). Đo cả $G_{\text{new}} = R_{\text{new}} \setminus S_{\text{veth,new}}$ và $G_{\text{old}} = R_{\text{old}} \setminus S_{\text{veth,old}}$, tỷ lệ bù uplink, tách 3 thành phần `(a)/(b)/(c)`, chạy **`≥ 10` trial/cấu hình** (`20` trial tổng) theo 4 block xen kẽ **`5×5s → 5×1s → 5×5s → 5×1s`**, yêu cầu `serverDropDelta == 0`. Không áp đặt trước kết luận `1s < 5s`.

---

### Mục 4b — Biểu đồ truy vết tự động & Hồ sơ CFP 2027 (Rejekts `0.3.2` + KubeCon `0.3.3`/`0.4.0`)

#### 4.1. Script sinh biểu đồ (`benchmarks/scripts/generate_cfp_charts.py`)
- Chỉ đọc từ archive đã freeze & qua `--audit`, xác thực SHA-256 theo `provenance.json`, in footer `tag + short commit (repo public) + archive SHA-256 rút gọn`, xuất `figN.data.json`, mọi % tính tự động.
- Dùng **dot/strip plot + vạch median** cho `n=3`, bảng màu Okabe-Ito (kiểm đọc tốt ở grayscale).
- **Đợt A (`0.3.3`):** `fig1-2x2-diagnosis.svg`, `fig2-backend-3tier-cpu.svg` (Process Go + Container cgroup + Node `softirq + ksoftirqd` delta `"capture + transport"` ở `50k/70k/100k`), `fig3-three-layer-evolution.svg`.
- **Đợt B (`0.4.0`):** `fig4-rollout-event-timeline.svg`.

#### 4.2. Bảng kiểm chứng chính thức các kỳ CFP 2027 *(kiểm tra `05/12/2026`, tự đối chiếu trực tiếp trước ngày nộp)*

| Sự kiện | Hạn CFP | Mốc CapMesh nộp | Định dạng hỗ trợ | Liên kết chính thức |
| --- | --- | --- | --- | --- |
| **KubeCon + CloudNativeCon Europe 2027** (Barcelona, 15–18/03) | **Đã đóng (`11/10/2026`)** | *(Không nộp — đã đóng)* | Talk, Poster | https://events.linuxfoundation.org/kubecon-cloudnativecon-europe/ |
| **Cloud Native Rejekts EU 2027** (Barcelona, 13–14/03) | **`03/01/2027`** *(mở `07/12/2026`)* | **`0.3.2`** *(đã sẵn; ghi rõ phạm vi Go CPU)* | Talk 30p, Lightning 5p *(không Poster)* | https://cloud-native.rejekts.io |
| **Open Nexus China 2027** *(gồm KubeCon)* (Thượng Hải, 12–13/05) | **`10/01/2027`** (23:59 CST / UTC+8) | **`0.3.3` (Đợt A)** | *Kiểm trang Sessionize trước 02/01 về Poster & giới hạn số bài* | https://sessionize.com/open-nexus-china-2027 |
| **KubeCon + CloudNativeCon Japan 2027** (Yokohama, 25–26/08) | Chưa công bố *(dự kiến Q1/2027)* | **`0.4.0` (Đợt B)** | *Kiểm khi CFP mở (Talk + quy cách Poster)* | https://events.linuxfoundation.org/kubecon-cloudnativecon-japan/ |
| **Open Nexus India 2027** *(gồm KubeCon)* (Bengaluru, 09–10/09) | Chưa công bố | **`0.4.0` (Đợt B)** | *Kiểm khi CFP mở* | https://events.linuxfoundation.org |
| **KubeCon + CloudNativeCon NA 2027** (New Orleans, 08–11/11) | Chưa công bố *(dự kiến Q2/2027)* | **`0.4.0` (Đợt B)** | *Kiểm khi CFP mở* | https://events.linuxfoundation.org/kubecon-cloudnativecon-north-america/ |

#### 4.3. Nguyên tắc nội dung & Video demo
- Talk 30p và Poster kể **cùng một câu chuyện cốt lõi**; proposal Open Nexus China **chỉ trích kết quả `0.3.3`** (Mục 2 chỉ nhắc là *ongoing work* nếu cần); abstract Rejekts `0.3.2` giữ rõ phạm vi *"agent Go-process CPU"* (nếu được chọn trình bày tháng `03/2027`, cập nhật số liệu 3 tầng `0.3.3` kèm ghi chú).
- Video demo (~2 phút) quay hoàn toàn trên dữ liệu **đã qua `redact-pcap` + `--audit`** (terminal `PS1`, log và màn hình Wireshark sạch 100%).

---

## 4. Lộ trình thực hiện theo 2 đợt & Cổng Go/No-Go

### 4.1. Lịch mốc cụ thể & Thứ tự cắt giảm dự phòng

**Luồng song song — Pháp lý & Rejekts EU (`0.3.2`):**
- **06–15/12:** Xin văn bản/quyết định chấp thuận công bố của tổ chức (hạn chót nội bộ `15/12`; chặn `git push` public, không chặn code/lab).
- **07/12 – trước 02/01/2027:** Nộp **Cloud Native Rejekts EU 2027** bằng bộ hồ sơ **`0.3.2`** ([`cfp-2027-proposal-rejekts.md`](cfp-2027-proposal-rejekts.md)) sau khi mở Pretalx `07/12`.

**Đợt A — Tag `0.3.3` (~6.5–8 ngày công · Đích: nộp Open Nexus China trước `08/01/2027` · Buffer tùy chọn: `24/12–01/01`)**

| Mốc ngày | Công việc chính | Đầu ra kiểm tra được |
| --- | --- | --- |
| **06–08/12** *(khảo sát kỹ thuật đã xong `05/12`)* | Thêm `LICENSE` (`Apache-2.0`), chốt file `--redact-map` cục bộ, cài `gitleaks` bản cố định và chạy `gitleaks detect --source . --log-opts="--all"`. | `LICENSE`, `--redact-map` cục bộ, báo cáo `gitleaks` (ghi version, `0` phát hiện). |
| **09–17/12** | Code **Mục 3** (cgroup v1/v2 + `softirq + ksoftirqd` qua SSH `node-d` + `system` + `/proc/softirqs` + `waitAndAccount` 4 nhánh trong `dumpcap.go` + `dumpcap_active` + lấy mẫu `afpacket_ring_bytes` giữa run + redact JSON + unittest) và **Mục 1** (`verify-pcap` strict+scan+IPIP/VXLAN+`sequenceSetSha256`, `redact-pcap` fail-closed + RFC 1624 + `--audit`, `tshark-verify.py` Python 3.6, `--subscriber-pcapng-dir` gắn `artifactRun: true`, fixture a–l). **Cuối 16–17/12:** xuất **repo public sạch cục bộ** và build **1 bộ binary/digest candidate `0.3.3` duy nhất từ chính commit public đó**. | `go vet`, `go test -race`, Python unittest PASS; commit public sạch & digest candidate `0.3.3` đóng băng. |
| **18–20/12** | Chạy toàn bộ lab Đợt A trên **1 digest `0.3.3` duy nhất** (hồi quy Case C & B1, 3 block xen kẽ có `capture-off` ở `50k/70k` + `3×(off↔AF)` ở `100k`, 3 artifact runs PCAPNG + `redact-pcap` + `--audit` + `tshark`, 3 lượt `tcpdump` độc lập + 1 lượt `kubectl debug --custom` trên Pod dùng riêng). Reviewer độc lập chạy lại offline & 1 lượt `tcpdump`. | Archive `0.3.3` qua `--audit` (`0` hits) trước `SHA256SUMS`, 100% `VERIFIED`, tam giác `dumpcap` PASS, xác nhận Reviewer. |
| **21–23/12** | Tag **`0.3.3`** trên repo public sạch, sinh `fig1–fig3` + `figN.data.json`; nếu đã qua Cổng Pháp lý thì `git push` công khai repo public `0.3.3`. *(Khoảng `24/12–01/01` là buffer nếu cần.)* | Tag `0.3.3`, 3 biểu đồ có footer SHA-256 + commit public khớp `provenance.json`. |
| **02–06/01/2027** | Kiểm trực tiếp trang Sessionize Open Nexus China (`https://sessionize.com/open-nexus-china-2027`), cập nhật Case Study + Proposal `0.3.3`, quay video demo 2 phút trên dữ liệu + Wireshark đã qua `--audit`, rà soát từng số. | Hồ sơ hoàn chỉnh sẵn sàng nộp. |
| **Trước 08/01/2027** | Nộp CFP **Open Nexus China** (dự phòng 2 ngày trước hạn `10/01`). | Xác nhận nộp bài thành công. |

- **Thứ tự cắt giảm Đợt A nếu sát tiến độ `09–17/12`:**
  - *Cắt theo thứ tự ưu tiên:* (1) lượt `kubectl debug --custom`, (2) fixture `multi-SHB` & `if_tsresol`, (3) lượt Case B1 PCAPNG artifact.
  - ***Tuyệt đối KHÔNG cắt:*** `redact-pcap` + `--audit`, hồi quy `0.3.3`, 3 lượt `tcpdump` độc lập, kiểm chứng tam giác `dumpcap` & `softirq + ksoftirqd`.

**Đợt B — Tag `0.4.0` (~6–9 ngày công · Sau `10/01/2027`, nhắm KubeCon Japan `08/2027`)**

- Dry-run #2 trên manifest `receiver` thật (`conntrack` `200 ms` trên `node-c`) → chốt phương án dự phòng conntrack → Code & chạy **Mục 2** (`GET /runs/{id}/status` + pre-register + `SIGTERM` trap + quiescence + RBAC runner + 4 block xen kẽ `5s/1s` `≥ 20` trial trên 1 digest `0.4.0` build từ repo public sạch).
- Hoàn thiện **Mục 4b** (`fig4` event timeline, Talk 30p + Poster theo đúng quy cách CFP Japan).

### 4.2. Danh sách Cổng Go/No-Go bắt buộc

| Cổng | Điều kiện bắt buộc để PASS |
| --- | --- |
| **Cổng Pháp lý & Công khai** *(qua TRƯỚC khi `git push` public hoặc dẫn URL repo trong CFP)* | Có `LICENSE` (`Apache-2.0`), có chấp thuận công bố của tổ chức, `gitleaks detect --source . --log-opts="--all"` sạch `0` phát hiện (ghi version), ẩn danh đồng bộ cả JSON lẫn PCAP/PCAPNG (`redact-pcap` fail-closed + RFC 1624) trước `write_hashes`, **`redact-pcap --audit` trả `0` phát hiện** trên toàn bộ archive & log demo, repo public sạch không chứa IP/hostname/MAC/registry nội bộ. |
| **Cổng Một Digest Duy Nhất & Provenance Public** | Toàn bộ số liệu công bố cho `0.3.3` (và `0.4.0`) đến từ đúng **1 bộ artifact SHA-256 / image digest** duy nhất build từ **chính commit trên repo public sạch** ghi trong `provenance.json`. |
| **Cổng Hồi quy `0.3.3`** | Tối thiểu 1 cặp Case C và 1 cặp Case B1 (tắt PCAPNG) trên digest `0.3.3` giữ đúng bất biến `SubscriberOnly == socketDrops` và `ReceiverOnly == serverDropDelta`; cột Go CPU ở `50k/70k/100k` khớp khoảng biến thiên `0.3.2`. |
| **Cổng Mục 1 (Wireshark / PCAPNG)** | `verify-pcap` PASS 100% fixture biên (a–l); khớp 1:1 giữa PCAPNG subscriber (`artifactRun: true`) với live `Seen`; `sequenceSetSha256` từ `tshark-verify.py` trùng 100% với `verify-pcap --match=strict` trên **cả file gốc lẫn file đã redact**; 3/3 lượt `tcpdump` độc lập có `dropped by kernel == 0` và tái lập đúng 2×2; lượt `kubectl debug --custom` (nếu không cắt giảm) chạy trên Pod dùng riêng & đã dọn sạch. |
| **Cổng Mục 3 (3 tầng tài nguyên)** | 100% job có `cgroup.status == "known"` (`v1`), `dumpcap_active == 0` trước mọi mốc `after`, `AF_PACKET` đạt `|cgroup − go| ≤ max(5% go, floor)`, `dumpcap` qua kiểm chứng tam giác `|(cgroup − go) − dumpcap_child_cpu| ≤ max(5% cgroup, floor)` (kèm sai số tương đối %), có đủ `capture-off` baseline từng block cho delta **`"capture + transport"` (`softirq + ksoftirqd`)** kèm cột `system` node, và lấy mẫu `afpacket_ring_bytes` trong lúc run. |
| **Cổng Mục 2 (Pod Rollout — Đợt B)** | Đã chốt phương án conntrack sau Dry-run #2; `GET /runs/{id}/status` chỉ đọc PASS unit test; đủ snapshot hợp lệ (`frozen=true`) của cả `Pod_old` và `Pod_new`, `serverDropDelta == 0`, `≥ 10` trial hợp lệ mỗi cấu hình (`5s`/`1s`), có timeline sự kiện & phân rã 3 thành phần cho từng trial. Không áp đặt trước kết luận `1s < 5s`. |
| **Cổng Mục 4 (Truy vết biểu đồ & Proposal)** | Script sinh biểu đồ xác thực SHA-256 archive thành công, xuất `figN.data.json`, và Reviewer độc lập kiểm khớp tự động mọi con số trong biểu đồ và Proposal với raw JSON của tag tương ứng. |
