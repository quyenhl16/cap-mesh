# Phase 4 (`0.4.0`) — Bước 5: Báo cáo Nghiệm thu Kubernetes (`4A combined` vs `4B split`)

**Ngày nghiệm thu:** `2026-12-06` (UTC `16:53Z–17:10Z`)  
**Phiên bản / Commit đóng băng:** `CapMesh 0.4.0` — commit `5837aab79cdd6d813ff8ede48d2db690d930e0e1` (`5837aab`)  
**Cấu trúc tài liệu liên quan:**
- Kế hoạch chốt Rv5: [`phase-4-control-data-plan.md`](phase-4-control-data-plan.md)
- Baseline `0.3.3` (stall harness): [`phase-4-baseline-0.3.3.md`](phase-4-baseline-0.3.3.md)
- Cổng đo `4A → 4B` (`CAPMESH_AGENT_DATA_SEPARATE_CONN=true`): [`phase-4a-gate-report.md`](phase-4a-gate-report.md)
- Hướng dẫn Canary Rollout & Rollback: [`phase-4-canary-rollback-runbook.md`](phase-4-canary-rollback-runbook.md)
- Bằng chứng thô local *(gitignored)*: `.cache/phase4-v0.4.0-evidence/` (`101` file)

**Kết luận tổng thể:** **ĐẠT 100% (GO gắn tag `0.4.0`)** — trên **cùng 1 bộ binary digest duy nhất**, chế độ `4B (split, separate_conn=true)` đạt:
- **`0.0000%` capture loss** (`ReceiverOnly = 0` trên `24/24` luồng subscriber, `0` drop ở `AF_PACKET`, outbound queue, sequence gap và subscriber fanout across `13,499,711` gói tới `cali*` veth).
- Chi phí **cgroup v1 CPU (`split` vs `combined`)** ở `50k pps`: Agent median **`-2.59%`** (mean **`-2.16%`**), Server median **`+3.14%`** (mean **`+2.19%`**) — **đạt SLO `<= +5%`**.
- Chi phí **cgroup v1 CPU (`split` vs `combined`)** ở `100k pps`: Agent median **`-1.68%`** (mean **`+0.17%`**), Server median **`+0.74%`** (mean **`+1.02%`**) — **đạt SLO `<= +5%`**.
- **`drain_verified = true`**, `status = "COMPLETED"`, `truncated = false`, `30,000 / 30,000` gói trên cả 3 phiên ghi đĩa PCAPNG (`F1 combined`, `F2 split`, `F4b auto → combined rollback`).
- **9/9 bài test Linux `AF_PACKET` (`A0` & `A0b`) PASS** trực tiếp trên kernel `4.18.0-553.el8_10.x86_64`.

---

## 1. Môi trường & Provenance 1 Binary Digest Duy nhất

Toàn bộ bài kiểm thử chạy trên cụm Kubernetes/Calico 4 node bare-metal (ẩn danh thành `node-a`, `node-b`, `node-c`, `node-d`), giữ nguyên quy hoạch cách ly từ chiến dịch `0.3.3`:

| Tham số | Giá trị |
| --- | --- |
| **OS & Kernel** | Red Hat Enterprise Linux 8.10 (`4.18.0-553.el8_10.x86_64`, cgroup `v1`) |
| **Kubernetes & Runtime** | Kubernetes `v1.31.14`, `containerd://1.7.24`, Calico CNI |
| **Bố trí cách ly** | `capmesh-server` (`replicas = 1`) trên `node-a`; benchmark runner Job trên `node-c`; `capmesh-benchmark-receiver` + capture `capmesh-agent` trên `node-d` |
| **Toolchain & Cờ build** | `go1.24.0` (`GO111MODULE=on CGO_ENABLED=0 GOOS=linux GOARCH=amd64 -mod=vendor -trimpath -ldflags="-s -w"`) |
| **Pipeline capture** | `AF_PACKET/TPACKET_V3` (`64 MiB` ring, `1 MiB` block, `10 ms` block/poll timeout), batch `256 pkt / 1 MiB / 10 ms`, packed transport **`v2`** (`auto`), reorder `300 ms`, `CAPMESH_AGENT_MAX_ACTIVE_CAPTURES=256`, `CAPMESH_SERVER_STOP_DRAIN_TIMEOUT=5s` |
| **Chuyển đổi giữa `4A` và `4B`** | **Chỉ thay đổi biến môi trường** (`CAPMESH_SERVER_SPLIT_STREAM_ENABLED` & `CAPMESH_AGENT_STREAM_MODE`); giữ `CAPMESH_AGENT_DATA_SEPARATE_CONN=true` và **cùng SHA-256 binary** xác minh qua log `capmesh-launcher` (`source=downloaded`) trước mỗi lượt đo |

### Bảng SHA-256 Đóng băng (`commit 5837aab79cdd6d813ff8ede48d2db690d930e0e1`)

| Thành phần | Kích thước (bytes) | SHA-256 |
| --- | ---: | --- |
| `source.tar` (`git archive HEAD`) | `24,586,240` | `483e1f905cc4fd61cb4621cdc02b7537afedf32b349f20a3f870dd6d028b686e` |
| `capmesh-server` | `16,236,728` | `8669e60548a593959f4f9047dddeab7126e6d3c248e4184a85dc4395358fb56a` |
| `capmesh-agent` | `16,171,192` | `29cb62e01c79e844b86e2de9dfc3de20d480ad255b3a2854377c06f1c00d965c` |
| `capmesh-benchmark` | `14,733,496` | `86c5b24d6891bdb546d8133d431d6c3fc6677ebd2ee75732cbd19cd86965995c` |
| `capmesh-client` | `13,566,136` | `204c2761a6fcb97e83432adf5554b78d3ef6454303c5dafa7998ce201f60b92f` |
| `capture_linux.test` | `7,478,616` | `48499b41cfc005d1ddc98344b05d7c3760411a33f1c2b024594bd85d8b42cfba` |

---

## 2. Kiểm thử `F0` — Unit Test `AF_PACKET` (`A0` & `A0b`) trên Linux

Chạy binary biên dịch `capture_linux.test -test.v -test.count=1 -test.run 'TestA0|TestAFPacket'` trực tiếp trên `node-a` (kernel `4.18.0-553.el8_10.x86_64`):

- `TestAFPacketBatchOwnsPayloadAfterRingReuse` — **PASS (`0.00s`)**
- `TestAFPacketSlabIsolationAcrossBatches` — **PASS (`0.00s`)**
- `TestAFPacketConfigValidation` — **PASS (`0.00s`)**
- `TestAFPacketConfigRejectsSubMillisecondTimeout` — **PASS (`0.00s`)**
- `TestA0_AFPacketCaptureLoopStopsAtStopTsWithoutDroppingPriorPackets` — **PASS (`0.00s`)**
- `TestA0b_AFPacketWaitsForBlockRetireWhenPollTimeoutLessThanBlockTimeout` (`PollTimeout=1ms`, `BlockTimeout=15ms`) — **PASS (`0.02s`)**
- `TestA0b_TPacketV3DrainTimeoutRequiresBlockPlusPollTimeout` — **PASS (`0.00s`)**
- `TestA0_StopCutoffUsesWallClockUnixNano` — **PASS (`0.00s`)**
- `TestA0_DumpcapBatcherFlushesTrailingPartialBatchOnSoftStop` — **PASS (`0.00s`)**

---

## 3. Kiểm thử Chức năng, Recording `drain_verified` & Rollback (`F1`, `F2`, `F4`)

Cả 3 bài chạy bật ghi đĩa server-side (`CAPMESH_RECORD_DIR=/app/captures`, segment `10 MiB`), tải `10,000 pps × 3s` (`30,000` gói `512 B`, `1` subscriber, `drain = 3s`):

| Bài | Cấu hình (`server split` / `agent mode`) | `ListAgents` (4/4 node) | Gửi / Bắt (`loss%`) | `metadata.json` (`status` / `drain_verified` / `truncated` / `packet_count`) | `stream_state` (`ctrl` / `data`) | `data_attach` (`accepted`) | `stop_drain` (`outcome=complete`) | `v2` batches (`tx / rx`) |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`F1`** | `false` / `combined` | `4× READY_COMBINED` | `30,000 / 30,000` (`0%`) | `COMPLETED` / **`true`** / `false` / `30,000` (`2` segments, `16,320,368 B`) | `1` / *(n/a)* | *(n/a)* | `1` (`76.91 ms`) | `268 / 268` |
| **`F2`** | `true` / `split` | `4× READY` | `30,000 / 30,000` (`0%`) | `COMPLETED` / **`true`** / `false` / `30,000` (`2` segments, `16,320,368 B`) | **`1` / `1`** | **`4`** | `1` (`285.30 ms`) | `264 / 264` |
| **`F4a`** | `true` / `auto` | `4× READY` | *(xác minh trạng thái)* | *(xác minh chuyển sang split)* | `1` / `1` | `4` | *(n/a)* | *(n/a)* |
| **`F4b`** | **`false` / `auto`** *(chỉ restart server)* | **`4× READY_COMBINED`** *(cùng giây `17:09:24Z`)* | `30,000 / 30,000` (`0%`) | `COMPLETED` / **`true`** / `false` / `30,000` (`2` segments, `16,320,368 B`) | `1` / *(n/a)* | *(n/a)* | `1` (`73.88 ms`) | `268 / 268` |

- **Kiểm chứng phụ `FailedPrecondition` cho `mode=split` (strict):** Trong lúc driver chuyển `F2 → B1` và `B2 split → B2 combined` (khi `capmesh-server` đã restart về `split=false` trước khi `capmesh-agent` strict `split` được rollout sang `combined`), `capmesh_server_transport_validation_errors_total{reason="protocol_mismatch"}` ghi nhận lần lượt `14` và `8` lần từ chối sạch, và **`0` lần** trong `F4b` khi agent chạy `mode=auto`. Điều này xác nhận trực tiếp trên cụm K8s lý do production nên dùng `mode=auto` cho canary rollout/rollback.

---

## 4. Ma trận Đối chứng Xen kẽ `F3` (`n = 3`, `AB / BA / AB`, 12 lượt)

Để triệt tiêu sai lệch theo thời gian trên cụm thực, 3 block được chạy theo thứ tự đối xứng **`Block 1: combined → split`**, **`Block 2: split → combined`**, **`Block 3: combined → split`**. Sau mỗi lần restart chuyển mode có `1` lượt warmup (`10k pps × 2s`, loại khỏi thống kê). Mỗi lượt đo chạy **`15s`**, **`512 B`**, **`2` independent subscribers**, **`reorder = 300 ms`**, **`drain = 10s`**, **tắt ghi đĩa (`CAPMESH_RECORD_DIR=""`)** để đo thuần chi phí control/data plane.

### 4.1. Tổng hợp Đối chiếu `4B (split)` vs `4A (combined)` (Ngưỡng SLO `<= +5%`)

| Mức tải | Chỉ số CPU | `combined` Median | `split` Median | **Delta Median** | `combined` Mean | `split` Mean | **Delta Mean** | Paired Block Delta (`B1, B2, B3`) | SLO `<= +5%` |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | :---: |
| **`50k pps`** | **Agent cgroup v1 (`cpuacct.usage`)** | `3.2714 s` | `3.1866 s` | **`-2.59%`** | `3.2860 s` | `3.2149 s` | **`-2.16%`** | `+1.18%`, `-5.83%`, `-1.76%` | **ĐẠT** |
| **`50k pps`** | Agent Tier 1 (`process_cpu_seconds`) | `3.2500 s` | `3.1700 s` | `-2.46%` | `3.2700 s` | `3.1967 s` | `-2.24%` | — | **ĐẠT** |
| **`50k pps`** | **Server cgroup v1 (`cpuacct.usage`)** | `9.3593 s` | `9.6530 s` | **`+3.14%`** | `9.4420 s` | `9.6489 s` | **`+2.19%`** | `+3.14%`, `+2.51%`, `+0.96%` | **ĐẠT** |
| **`50k pps`** | Server Tier 1 (`process_cpu_seconds`) | `9.3300 s` | `9.6300 s` | `+3.22%` | `9.4200 s` | `9.6300 s` | `+2.23%` | — | **ĐẠT** |
| **`100k pps`** | **Agent cgroup v1 (`cpuacct.usage`)** | `5.5775 s` | `5.4839 s` | **`-1.68%`** | `5.6460 s` | `5.6555 s` | **`+0.17%`** | `+14.43%`*, `-8.18%`, `-5.47%` | **ĐẠT** |
| **`100k pps`** | Agent Tier 1 (`process_cpu_seconds`) | `5.5500 s` | `5.4600 s` | `-1.62%` | `5.6300 s` | `5.6333 s` | `+0.06%` | — | **ĐẠT** |
| **`100k pps`** | **Server cgroup v1 (`cpuacct.usage`)** | `18.2793 s` | `18.4140 s` | **`+0.74%`** | `18.2019 s` | `18.3874 s` | **`+1.02%`** | `-0.60%`, `+2.59%`, `+1.10%` | **ĐẠT** |
| **`100k pps`** | Server Tier 1 (`process_cpu_seconds`) | `18.2500 s` | `18.3900 s` | `+0.77%` | `18.1800 s` | `18.3667 s` | `+1.03%` | — | **ĐẠT** |

*\*Ghi chú đối chứng: `B1 split 100k` có spike CPU ngắn phía agent (`6.3616 s`, `proc=6.34 s` trên cụm lab dùng chung có tải nền ~38/96 vCPU), hai block sau `split` thấp hơn `combined` (`5.1210 s` vs `5.5775 s`, `5.4839 s` vs `5.8013 s`), đưa cả median (`-1.68%`) lẫn mean (`+0.17%`) về sát `0%`. Tier 1 `process_cpu_seconds_total` và Tier 2 `cgroup v1 cpuacct.usage` khớp nhau trong sai số `<= 0.03 s` (`< 0.6%`) ở mọi lượt.*

- **Độ trễ P99 live stream** (bao gồm `300 ms` reorder window):
  - `50k pps`: median `326.26 ms` (`combined`) vs `326.22 ms` (`split`) (`-0.04 ms`).
  - `100k pps`: median `328.00 ms` (`combined`) vs `328.44 ms` (`split`) (`+0.44 ms`).
- **Bộ nhớ cgroup (`memcg` cuối lượt):**
  - Agent: `55.0–64.4 MiB` (`combined`) vs `57.6–67.2 MiB` (`split`, chênh `~+2.6 MiB` cho TCP `ClientConn` thứ 2).
  - Server: `112.6–173.2 MiB` (`combined`) vs `101.5–161.0 MiB` (`split`).
- **Tín hiệu control plane `0.4.0` dưới tải thực `50k–100k pps`:**
  - `capmesh_agent_heartbeat_rtt_seconds` mean: **`0.46–0.61 ms`** (`split`) vs **`0.38–0.81 ms`** (`combined`) — thấp hơn ngưỡng SLO `100 ms` **> 160×**.
  - `capmesh_agent_data_attach_duration_seconds` mean (1-RTT `ConnectData` trên TCP conn riêng + TLS): **`5.36–5.71 ms`**.
  - `capmesh_server_data_attach_total{result="accepted"}`: **`4`** ở mọi lần bật `split` (`0` lỗi).
  - `capmesh_agent_data_down_transitions_total`, `capmesh_server_sessions_degraded_total`, `capmesh_server_estimated_inflight_lost_packets_total`: **`0`** trên toàn bộ 12 lượt.
  - `capmesh_agent_active_captures` sau `StopSession`: **`0`** trên toàn bộ 12 lượt.

### 4.2. Chi tiết 12 Lượt Đo & Đối chiếu 2×2 (`Both / RO / SO / Neither`)

| Job | Block / Mode | Rate (`actual pps`) | Sent / Captured | `Both / RO / SO / Neither` *(cả 2 sub giống hệt)* | CapMesh Loss | P99 (ms) | Agent CG (s) | Server CG (s) | Drain (ms) | HB Mean (ms) | `v2` Batches (`tx=rx`) |
| --- | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `p4-b1-combined-50k` | B1 `combined` | `49,996.0` | `750,000 / 750,000` | `748,978 / 0 / 1,022 / 0` | `0.0000%` | `328.63` | `3.2714` | `9.3593` | `69.71` | `0.484` | `3,862` |
| `p4-b1-combined-100k` | B1 `combined` | `99,845.1` | `1,500,000 / 1,500,000` | `1,487,030 / 0 / 12,970 / 0` | `0.0000%` | `330.57` | `5.5593` | `18.3775` | `53.55` | `0.721` | `6,511` |
| `p4-b1-split-50k` | B1 `split` | `49,997.3` | `750,000 / 750,000` | `749,320 / 0 / 680 / 0` | `0.0000%` | `326.22` | `3.3100` | `9.6530` | `73.51` | `0.554` | `3,834` |
| `p4-b1-split-100k` | B1 `split` | `99,848.2` | `1,500,000 / 1,500,000` | `1,491,616 / 0 / 8,384 / 0` | `0.0000%` | `327.25` | `6.3616` | `18.2678` | `89.33` | `0.606` | `6,509` |
| `p4-b2-split-50k` | B2 `split` | `49,997.7` | `750,000 / 750,000` | `749,126 / 0 / 874 / 0` | `0.0000%` | `325.46` | `3.1481` | `9.5434` | `369.64` | `0.472` | `3,830` |
| `p4-b2-split-100k` | B2 `split` | `99,991.8` | `1,500,000 / 1,500,000` | `1,493,934 / 0 / 6,066 / 0` | `0.0000%` | `328.44` | `5.1210` | `18.4140` | `67.89` | `0.456` | `6,490` |
| `p4-b2-combined-50k` | B2 `combined` | `49,998.3` | `750,000 / 750,000` | `748,080 / 0 / 1,920 / 0` | `0.0000%` | `325.62` | `3.3430` | `9.3094` | `399.13` | `0.492` | `3,808` |
| `p4-b2-combined-100k` | B2 `combined` | `99,989.4` | `1,500,000 / 1,500,000` | `1,495,990 / 0 / 4,010 / 0` | `0.0000%` | `328.00` | `5.5775` | `17.9490` | `74.61` | `0.380` | `6,491` |
| `p4-b3-combined-50k` | B3 `combined` | `49,995.8` | `750,000 / 750,000` | `748,096 / 0 / 1,904 / 0` | `0.0000%` | `326.26` | `3.2437` | `9.6572` | `98.85` | `0.463` | `3,856` |
| `p4-b3-combined-100k` | B3 `combined` | `99,767.3` | `1,500,000 / 1,499,711` | `1,487,022 / 0 / 12,689 / 289` | **`0.0000%`*** | `327.06` | `5.8013` | `18.2793` | `65.36` | `0.812` | `6,483` |
| `p4-b3-split-50k` | B3 `split` | `49,995.5` | `750,000 / 750,000` | `748,771 / 0 / 1,229 / 0` | `0.0000%` | `326.85` | `3.1866` | `9.7502` | `83.09` | `0.456` | `3,814` |
| `p4-b3-split-100k` | B3 `split` | `99,852.1` | `1,500,000 / 1,500,000` | `1,499,960 / 0 / 40 / 0` | `0.0000%` | `332.25` | `5.4839` | `18.4805` | `74.95` | `0.552` | `6,540` |

*\*Phân tích minh bạch cho `verdict` runner & `289` gói của `p4-b3-combined-100k`:*
1. Toàn bộ 12 lượt đều đặt `--max-loss-percent=0` (và `generatorSaturated = false`, `validity = "complete"`). Runner gắn `verdict=FAIL` **chỉ vì `receiver missing` `0.0027%–0.8652%`** (`SubscriberOnly = 40..12,970` gói): ứng dụng UDP receiver trên `node-d` rơi gói tại socket nhận ở tải cao, trong khi `AF_PACKET` trên `cali*` veth đã bắt trọn 100% (`ReceiverOnly = 0` trên toàn bộ `24/24` subscriber).
2. Ở riêng `p4-b3-combined-100k`, `289` gói (`0.0193%`) nằm hoàn toàn ở ô **`Neither = 289`** (rơi trên đường truyền trước khi tới `cali*` veth của `node-d`): cả `sub-0` lẫn `sub-1` nhận **giống hệt** `1,499,711` gói, khớp 1:1 qua mọi tầng counter Prometheus:
   - `capmesh_agent_afpacket_socket_packets_total` delta = `1,499,711` (`socket_drops = 0`)
   - `capmesh_agent_packets_captured_total` = `capmesh_agent_packets_sent_total` = `1,499,711` (`outbound_drops = 0`)
   - `capmesh_server_packets_received_total` = `capmesh_server_packets_emitted_total` = `1,499,711` (`sequence_gap_packets = 0`, `subscriber_drops = 0`)
3. Riêng nhánh **`4B split` (`6/6` lượt = `6,750,000` gói gửi / `13,500,000` lượt giao subscriber)**: **`0` gói mất ở cả mạng lẫn CapMesh (`100.0000%`)**.

---

## 5. Tổng hợp Tiến triển Định lượng Phase 4 (`0.3.3` → `4A` → `4B / 0.4.0`)

| Tiêu chí SLO (Mục 10.1) | Baseline `0.3.3` (`119c4c9`) | Chặng `4A` (`08b95e7`) | Chặng `4B` (`5837aab`, `0.4.0`) | Ngưỡng Go/No-Go | Kết quả |
| --- | :---: | :---: | :---: | :---: | :---: |
| **Tail loss `<= stopTs`** (`10k pps`) | `3 / 20,099` (`0.015%`; `fast`: `2.222%`) | `0 / 20,120` (`0.000%`) | `0` mất (3 node song song + K8s `30k/30k`, `drain_verified=true`) | `0` gói mất | **ĐẠT** |
| **Slow `Start` blocking** (`1.5s`) | `1,495.9 ms` | `1.0 ms` | `1.0 ms` | không chặn control | **ĐẠT** |
| **Heartbeat P99 RTT dưới stall** (`C1a` / `C1b`) | `2,400.83 ms` (`C1b`) | `2,400.89 ms` (`C1b`) | **`1.18 ms` (`C1a`) / `3.23 ms` (`C1b`)** *(K8s live mean `0.46–0.61 ms`)* | `<= 100 ms` | **ĐẠT** |
| **Stop Ack dưới data stall** (`C1a` / `C1b`) | `1,252.4 ms` | `1,255.6 ms` | **`5.94 ms` (`C1a`) / `5.33 ms` (`C1b`)** | `<= 250 ms` | **ĐẠT** |
| **Transient `TCP RST` trên data** | `StopAll() = 1` | `StopAll() = 1` | **`StopAll() = 0`**, reattach `< 0.25 s` (`PARTIAL`) | `<= 1.5 s`, `0` `StopAll()` | **ĐẠT** |
| **K8s cgroup CPU `split` vs `combined`** (`50k` / `100k`) | *(n/a)* | *(n/a)* | Agent **`-2.59%` / `-1.68%`**, Server **`+3.14%` / `+0.74%`** | `<= +5%` | **ĐẠT** |
| **K8s capture loss** (`50k` / `100k`, 2 subs) | *(n/a)* | *(n/a)* | **`0.0000%`** (`RO = 0` trên `24/24` sub; `0` pipeline drop) | `0.0000%` | **ĐẠT** |

---

## 6. Khôi phục Cụm & Dọn dẹp Sau Nghiệm thu

- Toàn bộ `19` Job benchmark tạm (`F1`, `F2`, `4` warmup, `12` matrix, `F4b`) và `3` thư mục recording thử nghiệm trong `/app/captures` đã được xóa sạch.
- `ConfigMap/capmesh-config` và 3 binary gốc trên `artifact-server.invalid` đã được khôi phục nguyên trạng, đối chiếu khớp SHA-256 trước khi chạy; `6/6` Pod trong namespace `capmesh` chạy `1/1 Running` (`0` restart).
- Thư mục tạm trên `node-a` đã được xóa hoàn toàn sau khi tải `101` file bằng chứng về `.cache/phase4-v0.4.0-evidence/`.
