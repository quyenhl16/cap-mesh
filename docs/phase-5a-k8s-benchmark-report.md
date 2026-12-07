# Phase 5A-2 (`0.5.x`) — Báo cáo Kiểm thử Linux Durability & Benchmark Storage Pipeline trên Kubernetes

**Ngày đo:** `2026-12-07` (`08:30–08:56` giờ địa phương / UTC `01:30Z–01:56Z`)  
**Dòng commit đo trên cụm:**
- Correctness (`5A-1a`): `3a7c177` (durable atomic write + `SyncDir`, `SpoolLock` `unix.Flock`, quarantine `.part`, durable delete intent, sửa false `COMPLETED` & 3 bug `P5-03`, parallel shutdown + `Recreate` / `terminationGracePeriodSeconds: 45`, shared `logrecording`)
- Guards & Admission (`5A-1b`): `023d23d` (memory admission, `v2` arena copy-detach, `statfs` guard + accounting 7 nhóm, `max_segments=4096`, 14 cờ cấu hình, `disable_recording` / `require_recording` per-session)
- Bugfix phát hiện trong chính chiến dịch `5A-2`: `233bfe7` (`fix(session): allow Stop on live-only sessions without recovery metadata`)
- Tuning đạt cổng **`GO`** *(commit tách riêng sau đo)*:
  - `30fb6cc` (`perf(pcapng): cache interface display key and stride clock checks`)
  - `077f719` (`perf(recording): enable post-fsync FADV_DONTNEED default after 5A-2 gate`)

**Tài liệu liên quan:**
- Kế hoạch Phase 5 Rv2: [`phase-5-storage-pipeline-plan.md`](phase-5-storage-pipeline-plan.md)
- Nghiệm thu Phase 4 (`0.4.0`): [`phase-4-k8s-acceptance-0.4.0.md`](phase-4-k8s-acceptance-0.4.0.md)
- Bằng chứng thô local *(gitignored)*: `.cache/phase5a2-evidence/results/` (`118` file, `3,304,623` bytes)

---

## Tóm tắt Điều hành & Bảng Chốt Go/No-Go

Toàn bộ **`25` lượt ghi đĩa PCAPNG** (`T1b` + `50k pps` + `21 × 100k pps × 15s` + `2 × 100k pps × 30s`) đã hoàn tất an toàn trên cụm Kubernetes/Calico 4 node bare-metal (RHEL 8.10 `cgroup v1`, local `xfs` trên mảng RAID SSD/NVMe):
- **`38,278,092 / 38,278,092` gói** đã bắt được ghi bền xuống đĩa (**`0.0000%` recording loss vs live stream**, **`0` queue overflows**, **`0` write/stage errors**).
- **`T0` Linux durability & fault tests** (`storageio_linux.test` + `recording_linux.test`) **PASS 100%** trực tiếp trên kernel `4.18.0-553.el8_10.x86_64`, bao gồm cross-process `unix.Flock` thật (`TestSpoolLockFencesSeparateOSProcess`, `0.01s`).
- Phát hiện **1 bug thực tế** khi chạy `T1a → T1b` (`Stop()` thất bại với `ports.ErrNotFound` trên phiên live-only không có `capture-recovery.json`), đã vá và kiểm thử hồi quy tại `233bfe7` trước khi chạy ma trận.
- Phát hiện **sai lệch dung lượng PV thực tế**: PVC `capmesh-captures` khai báo `100Gi` nhưng mount `/dev/mapper/vg_root-lv_root` (`xfs`) chỉ có **`30G` tổng / `11G` trống (`67%` used)** — khẳng định giá trị thực tế của `statfs` guard (`P5-01`/`5A-1b`).
- Cụm lab đã được tự động khôi phục sạch về **`CapMesh 0.4.0` chính thức** (`6/6` pod `1/1 Running`, `0` restarts, `RollingUpdate grace=30`, khớp đủ 4 SHA-256 `0.4.0`) và dọn sạch thư mục tạm.

### Quyết định Go / No-Go từng Candidate (`5A-2`)

| Candidate | Thay đổi đơn yếu tố (vs `C0_baseline`) | Kết quả chính (`100k pps`, `51.88 MiB/s` encoded) | Quyết định | Hành động |
| --- | --- | --- | :---: | --- |
| **`pcapng.Writer` quick win** (`C5`) | Cache `interfaceCacheKey` + `clockCheckStride=64` | Server `cgroup` CPU **`-12.0%`** (`19.96s → 17.56s`), `process` CPU **`-12.9%`**, `mallocs` toàn server **`-64.4%`** (`13.98M → 4.97M`, giảm đúng `9.01M` alloc = `6 alloc/pkt`), heap alloc **`-18.6%`** (`-632.9 MiB`), GC cycles **`-17.4%`**, `write_mean` **`-34.2%`**, `write_p99` **`-61.5%`** | **`GO`** | Commit riêng tại `30fb6cc` |
| **`POSIX_FADV_DONTNEED`** (`C1`, `L1`) | `CAPMESH_RECORD_DROP_PAGE_CACHE=true` (gọi sau `file.Sync()`) | `15s`: page cache **`-98.0%`** (`794.2 → 15.6 MiB`), `mem_max` **`-79.7%`** (`972.9 → 197.7 MiB`), CPU **`-2.0%`**. `30s` (`1.52 GiB` > `1 GiB` pod limit): tránh kịch trần **`1024.0 MiB` → `165.2 MiB` (`-83.9%`)**, cache **`875.0 → 15.7 MiB` (`-98.2%`)**, CPU **`-1.2%`**, `0` lỗi; `finalize_mean` tăng nhẹ `+4.4–5.6 ms` | **`GO`** | Bật mặc định `true` tại `077f719` *(tắt về `"false"` nếu đọc lại ngay hoặc bật `5B`)* |
| **Kết hợp `pcapng` + `FADV_DONTNEED`** (`C6`) | Binary `30fb6cc` + `DROP_PAGE_CACHE=true` | CPU **`-10.1%`** (`19.96s → 17.94s`), `mallocs` **`-64.5%`**, `write_p99` **`-66.2%`**, `mem_after` **`-83.8%`** (`946.5 → 153.4 MiB`), cache **`-98.0%`**, `mem_max` **`-81.6%`** (`178.5 MiB`), `live_p99 = 327.2 ms`, `0` overflow | **`GO`** | Trở thành cấu hình mặc định mới của `5A` |
| **Write buffer `1 MiB`** (`C2`) | `CAPMESH_RECORD_WRITE_BUFFER_SIZE=1MiB` (vs `256KiB`) | CPU **`-1.5%`** (nằm trong dải nhiễu `19.38–20.00s`), `write_mean` `-4.8%`, `write_p99` tăng (`1.18 → 1.44 ms`), tốn RAM buffer **`4×`**, alloc **`+62.5 MiB`** | **`NO-GO`** | Giữ mặc định `256KiB` *(vẫn chỉnh được qua env/flag)* |
| **Write buffer `4 MiB`** (`C3`) | `CAPMESH_RECORD_WRITE_BUFFER_SIZE=4MiB` (vs `256KiB`) | CPU **`-1.2%`**, `write_mean` `-2.2%`, `write_p99` tăng (`1.18 → 1.57 ms`), tốn RAM buffer **`16×`**, alloc **`+300.5 MiB`** do `bufio.NewWriterSize` cấp phát mới mỗi lần rotate (`78 × 3.75 = 292.5 MiB`) | **`NO-GO`** | Giữ mặc định `256KiB` *(nếu dùng `4MiB` sau này nên `Reset()` `bufio.Writer`)* |
| **Segment size `64 MiB`** (`C4`) | `CAPMESH_RECORD_SEGMENT_SIZE=64MiB` (vs `10MiB`) | CPU **`-1.0%`** (không đáng kể), nhưng `finalize_mean` tăng **`9.3×`** (`8.53 → 79.54 ms`), `finalize_p99` tăng **`6.1×`** (`31.2 → 191.5 ms`), `finalize_sum` tăng **`+55.3%`**, đồng thời nới RPO độ bền **`6.4×`** (`0.19s → 1.23s` giữa các lần `fsync` finalize) | **`NO-GO`** | Giữ mặc định `10MiB` *(xem phân tích RPO riêng ở Mục 6)* |
| **Bounded finalizer handoff** | Tách goroutine `fsync`/rename riêng | **`0` queue overflow** trên `38.28M` gói; tổng thời gian writer goroutine ở `100k pps` chỉ chiếm **`~21.1%` của 1 core** (`write_sum + rot_sum = 3.17s / 15s`); `rot_p99 = 41–63 ms` chỉ tích lũy **`~3.3 MiB` / `64 MiB` queue (`5.1%`)** | **`NO-GO / DEFERRED`** | Giữ inline single-owner; chỉ xem xét lại nếu đổi sang đĩa chậm/HDD (`rot_p99 > 500 ms` gây overflow) hoặc tải `> 200 MiB/s` |

---

## 1. Môi trường, Thiết bị Lưu trữ & Provenance Binary

Toàn bộ bài đo chạy trên cụm Kubernetes/Calico 4 node bare-metal (ẩn danh thành `node-a`, `node-b`, `node-c`, `node-d`), giữ nguyên **100% pipeline Phase 4** (`split=true`, `mode=auto`, `separate_conn=true`, `packed v2`, `AF_PACKET/TPACKET_V3`, các timeout `10ms`, reorder `300ms`) theo quy tắc tách biến của [`phase-5-storage-pipeline-plan.md`](phase-5-storage-pipeline-plan.md) Mục 10.2.

| Tham số | Giá trị |
| --- | --- |
| **OS & Kernel** | Red Hat Enterprise Linux 8.10 (`4.18.0-553.el8_10.x86_64`, `cgroup v1`) |
| **Bố trí cách ly** | `capmesh-server` (`replicas=1`, limit live `1024 MiB` / `1Gi`, `strategy: Recreate`, `terminationGracePeriodSeconds: 45` trong lúc đo) trên `node-a`; runner Job trên `node-c`; `capmesh-benchmark-receiver` + capture `capmesh-agent` trên `node-d` |
| **Block device & RAID (`lsblk`)** | `sda` — `ROTA=0`, `1.8T`, `MR408i-o Gen11` *(bộ điều khiển RAID phần cứng SSD/NVMe)* |
| **Filesystem PV (`/app/captures`)** | `/dev/mapper/vg_root-lv_root` — `xfs` (`rw,relatime,attr2,inode64,logbufs=8,logbsize=64k,sunit=128,swidth=128,noquota`) |
| **Dung lượng PV thực tế** | **`30G` tổng / `20G` đã dùng / `11G` trống (`67%`)** — *dù PVC claim `100Gi`*; inodes `15,728,640` tổng / `103,194` dùng / `15,625,446` trống (`1%`) |
| **Cấu hình `5A-1` giữ cố định** | `queue_size=256`, `queue_max_bytes=64MiB`, `max_memory_bytes=128MiB`, `max_active_sessions=8`, `max_segments=4096`, `flush_max_packets=4096`, `flush_interval=1s`, `sync_interval=10s`, `min_free_bytes=1GiB`, `min_free_inodes=10000`, `guard_interval=2s`, `accounting_interval=30s` |
| **Dọn đĩa giữa các trial** | Đọc `cgroup` memory & Prometheus `.prom` **trước** khi `rm -rf` thư mục capture của trial *(tránh `unlink()` làm tụt page cache sai số đo)*; xóa ngay sau khi lưu `metadata.json` để luôn giữ `~11 GiB` trống |
| **Toolchain & Cờ build** | `go1.24.0` (`GO111MODULE=on CGO_ENABLED=0 GOOS=linux GOARCH=amd64 -mod=vendor -trimpath -ldflags="-s -w"`) |

### Bảng SHA-256 Binary Đo Đạc (Hai Binary `capmesh-server` Độc Lập)

Để tách rạch ròi `pcapng.Writer` quick win khỏi control baseline `5A-1` trên **cùng một chiến dịch cụm**:
- `capmesh-server` (commit `233bfe7` thuần) dùng cho `T1`, `50k`, `C0`–`C4`, `L0`, `L1`.
- `capmesh-server-pcapng` (`233bfe7` + **duy nhất** `internal/adapter/pcapng/writer.go` ở `30fb6cc`) dùng cho `C5` và `C6`.
- Launcher (`source=downloaded` từ `artifact-server.invalid`) được kiểm tra khớp SHA-256 trên pod logs trước **mọi** trial.

| Thành phần | Kích thước (bytes) | SHA-256 | Vai trò |
| --- | ---: | --- | --- |
| `capmesh-server` | `16,371,896` | `6dda92684b946eab8e8ba6a6a8b664751cd58b4a25214722b40c704aa5b404b1` | Control baseline `5A-1` (`233bfe7`) cho `T1`, `50k`, `C0`–`C4`, `L0`, `L1` |
| `capmesh-server-pcapng` | `16,375,992` | `ef207710857f077abcdae46e1b49a4ab35dba99e1d4f6562760d571ea77e75d3` | `233bfe7` + `pcapng.Writer` quick win (`30fb6cc`) cho `C5`, `C6` |
| `capmesh-agent` | `16,175,288` | `4137e0f55e600c50125012996a3e3888a15e2fc5c1b854a9419626f53aab13d6` | Agent `5A-1` (`023d23d`, không đổi ở `233bfe7`) |
| `capmesh-benchmark` | `14,737,592` | `734da3e8cba85b34b7f7814275a08f5b33cc10fc1e0a7a4293ef2ea321686e5a` | Runner / Receiver `5A-1` (hỗ trợ `--disable-recording`) |
| `capmesh-client` | `13,570,232` | `ae3517060d562ca3c6343592c4cf21087d6c38b9ec1b56f3799c94e220b2dea1` | CLI `5A-1` (`--list-agents` readiness gate) |
| `storageio_linux.test` | `4,822,055` | `f08ed89bfed580d63a5f2daf6206f8d7c16bc7009fc9d15f8703ddbd3c3523e1` | Kiểm thử `T0` Linux (`unix.Flock`, `SyncDir`, fault seams) |
| `recording_linux.test` | `12,937,492` | `1fd99cbecec2612fd3e58a14a96a793ad15c919540cabf3e100472f143981db4` | Kiểm thử `T0` `TestPhase5A_*` (`12/12` test) trên Linux |

---

## 2. Kiểm thử `T0` — Linux Durability & Recording Fault Tests (`RHEL 8.10`)

Chạy trực tiếp trên `node-a` (`kernel 4.18.0-553.el8_10.x86_64`), **PASS 100%**:

### `storageio_linux.test -test.v -test.count=1`
- `TestWriteAtomicReplacesWithoutPriorRemoveAndSyncsDir` — **PASS (`0.00s`)**
- `TestWriteAtomicPreservesExistingFileOnFaults/{sync_error,close_error,rename_error}` — **PASS (`0.00s`)**
- `TestSpoolLockFencesInProcessAndReleasesCleanly` — **PASS (`0.00s`)**
- **`TestSpoolLockFencesSeparateOSProcess` *(cross-process `unix.Flock` thật)*** — **PASS (`0.01s`)**
- `TestPlatformDurabilityExplicit` (`true` trên Linux) — **PASS (`0.00s`)**

### `recording_linux.test -test.v -test.count=1 -test.run TestPhase5A_` (`12/12` PASS)
- `TestPhase5A_FinishSegmentFaultBoundariesAndNoDoubleClose/{sync,close,rename,dir_sync}` — **PASS (`0.06s`)**
- `TestPhase5A_FinalMetadataFailureNeverReportsCompletedAndPreservesDrainVerified` — **PASS (`0.01s`)**
- `TestPhase5A_CompactJSONAndNoRemoveBeforeRename` — **PASS (`0.01s`)**
- `TestPhase5A_ReadSessionMetadataPrefersCommittedOverPart` — **PASS (`0.00s`)**
- `TestPhase5A_LoadExistingSegmentsPreservesStatsAdoptsValidOrphanAndQuarantinesInvalid` — **PASS (`0.00s`)**
- `TestPhase5A_CatalogCountsAndProtectsQuarantinedFiles` — **PASS (`0.00s`)**
- `TestPhase5A_DurableDeleteIntentRecovery` — **PASS (`0.01s`)**
- `TestPhase5A_ManagerLockRootFencesDuplicateWriter` — **PASS (`0.00s`)**
- `TestPhase5A_MemoryAdmissionAndMaxActiveCaps` — **PASS (`0.01s`)**
- `TestPhase5A_SpoolGuardFreeBytesInodesSpoolSizeAndStaleness` — **PASS (`0.00s`)**
- `TestPhase5A_RuntimeGuardBreachStopsRecordingPreservingLiveStream` — **PASS (`0.03s`)**
- `TestPhase5A_MaxSegmentsAndDropPageCacheBestEffort` — **PASS (`0.02s`)**

---

## 3. Kiểm thử Chức năng Live (`SpoolLock`, `T1a`, `T1b`, Bugfix `233bfe7`) & Guard Metrics

1. **`SpoolLock` trên PVC thực tế:** Pod `capmesh-server` tạo và giữ độc quyền `/app/captures/.capmesh-spool.lock` (`-rw-r----- 1 65532 65532`, `57 B`, nội dung `{"pid":1,"acquired_at":"2026-12-07T01:30:43.475474456Z"}`).
2. **Bug phát hiện ở lượt thử đầu tiên & đã sửa tại `233bfe7`:**
   - Ở bản `023d23d`, `session.Service.Stop()` gọi vô điều kiện `s.setDesiredState(id, "STOPPED")`. Với phiên live-only (`DISABLED_BY_REQUEST` hoặc `DISABLED_CAPACITY`), `recorder.Start()` không chạy nên không có `capture-recovery.json` → `SetSessionDesiredState` trả `ports.ErrNotFound`, khiến phiên `T1a` kẹt ở trạng thái `RUNNING` và làm `T1b` (`--require-isolated-server`) bị từ chối.
   - Đã sửa `internal/application/session/service.go` để bỏ qua `setDesiredState` đối với `DISABLED_BY_REQUEST` / `DISABLED_CAPACITY` (vẫn propagate lỗi fail-closed với `ENABLED`), thêm 3 subtest hồi quy trong `internal/application/session/phase5a1b_test.go`, pass `-race`.
3. **Kết quả `T1a` & `T1b` sau bản vá `233bfe7`:**

| Bài | Tải | `disable_recording` | Thư mục mới | Gửi / Bắt / Ghi | Trạng thái / `drain_verified` / `compact_json` | Arena detach | Server CPU (`cg`) | RAM sau chạy (`cache` / `rss`) |
| --- | --- | :---: | :---: | --- | --- | ---: | ---: | --- |
| **`T1a`** | `100k pps × 5s` | `true` | **`0`** | `500,000 / 500,000 / 0` | `OFF` *(dừng `STOPPED` sạch)* | `1,309` | `5.107 s` | `139.8 MiB` (`15.6` / `108.9`) |
| **`T1b`** | `10k pps × 3s` | `false` | **`1`** | `30,000 / 30,000 / 30,000` | `COMPLETED` / **`true`** / **`true`** (`2` segs, `FINALIZED_LOCAL`, manifest `1,148 B`) | `34` | `0.510 s` | `120.0 MiB` (`31.2` / `49.2`) |

4. **Prometheus `statfs` guard & root accounting (`T1b` snapshot):**
   - `capmesh_spool_fs_free_bytes = 10,817,683,456` (`10.07 GiB`), `capmesh_spool_fs_free_inodes = 15,625,440`, `capmesh_spool_guard_age_seconds = 0`
   - `capmesh_spool_accounted_bytes{category="normal"} = 434,447,232` (`414.3 MiB` dữ liệu sẵn có trước phiên test), `{category="metadata"} = 32,366`, các nhóm `continuous`, `logs`, `part`, `quarantine`, `upload_pending` = `0`, `capmesh_spool_accounting_age_seconds = 0`
   - `capmesh_recording_memory_admitted_bytes = 0` sau khi phiên kết thúc *(trả budget 100%, không rò rỉ)*.

---

## 4. Microbenchmark `pcapng.Writer` Quick Win (Trước / Sau)

Chạy `go test -mod=vendor -bench . -benchmem -count=5 ./internal/adapter/pcapng` (`256` gói × `512 B` / op, Windows dev workstation `i7-1065G7`):

| Benchmark | Baseline `023d23d` (median) | Quick Win `30fb6cc` (median) | Cải thiện |
| --- | ---: | ---: | :---: |
| `BenchmarkWriterDiscard` | `165,122 ns/op` (`793.79 MB/s`), `81,921 B/op`, `1,536 allocs/op` | **`29,239 ns/op` (`4,482.72 MB/s`), `0 B/op`, `0 allocs/op`** | **`5.65×` nhanh hơn (`-82.3%`), `-100%` alloc** |
| `BenchmarkWriterTempFile` | `250,337 ns/op` (`523.58 MB/s`), `81,921 B/op`, `1,536 allocs/op` | **`119,833 ns/op` (`1,093.79 MB/s`), `0 B/op`, `0 allocs/op`** | **`2.09×` nhanh hơn (`-52.1%`), `-100%` alloc** |

Nguyên nhân gốc ở baseline: `interfaceDisplayName(batch)` tạo `6 allocs / 320 B` trên **mỗi gói** (`1,536 / 256 = 6`), tương đương `600,000 allocs/s` ở `100k pps`. Khi chuyển lên cụm K8s thực (`C5` bên dưới), `go_memstats_mallocs_total` giảm đúng **`9.01M`** cho `1.5M` gói (`13.98M → 4.97M`, khớp lý thuyết `1.5M × 6 = 9.00M`!).

---

## 5. Ma trận Single-Factor Kubernetes (`50k` & `C0`–`C6` ở `100k pps × 15s`, `n = 3`)

### 5.1. Tổng hợp Median (`C0`–`C6`: `100,000 pps × 15s`, gói `512 B`, `1` subscriber, encoded `51.88 MiB/s`)

Mỗi candidate được rollout pod `capmesh-server` sạch + 1 lượt warmup loại trừ (`10k pps × 2s`, xóa dir ngay) trước khi đo `3` trial (`816,014,352 B` = `778.21 MiB` encoded mỗi trial `1.5M` gói).

| Candidate | `segs` | `ovf` / `rec_loss` | Server `cg` CPU (s) | Δ CPU vs `C0` | `mem_after` (MiB) | `cache_after` (MiB) | `rss_after` (MiB) | `mem_max` (MiB) | `write_mean` / `p99` (ms) | `fin_mean` / `p99` (ms) | `rot_p99` (ms) | `man_p99` (ms) | `live_p99` (ms) |
| --- | :---: | :---: | ---: | :---: | ---: | ---: | ---: | ---: | :---: | :---: | ---: | ---: | ---: |
| *`C0_50k` (ref, n=1)* | `39` | `0` / `0%` | `10.881` | *(ref 50k)* | `515.8` | `404.9` | `68.1` | `529.1` | `0.230` / — | `8.20` / `41.22` | `41.47` | `2.56` | `325.15` |
| **`C0_baseline`** | `78` | `0` / `0%` | `19.958` | `0.0%` | `946.5` | `794.2` | `108.8` | `972.9` | `0.231` / `1.180` | `8.53` / `31.23` | `41.34` | `5.56` | `328.36` |
| **`C1_fadvise`** | `78` | `0` / `0%` | `19.556` | `-2.0%` | **`155.9`** | **`15.6`** | `107.8` | **`197.7`** | `0.258` / `1.060` | `14.17` / `47.21` | `47.26` | `3.87` | `328.38` |
| **`C2_buf1m`** | `78` | `0` / `0%` | `19.661` | `-1.5%` | `943.2` | `794.2` | `100.5` | `968.0` | `0.220` / `1.437` | `9.05` / `44.54` | `44.63` | `5.56` | `329.98` |
| **`C3_buf4m`** | `78` | `0` / `0%` | `19.721` | `-1.2%` | `949.4` | `794.2` | `112.3` | `962.1` | `0.226` / `1.574` | `9.59` / `44.54` | `46.27` | `5.14` | `328.14` |
| **`C4_seg64m`** | `13` | `0` / `0%` | `19.753` | `-1.0%` | `936.2` | `793.9` | `108.0` | `947.7` | `0.250` / `0.723` | **`79.54` / `191.49`** | **`192.51`** | `2.98` | `327.79` |
| **`C5_pcapng_quickwin`** | `78` | `0` / `0%` | **`17.560`** | **`-12.0%`** | `939.5` | `794.2` | `114.7` | `951.2` | **`0.152` / `0.454`** | `9.17` / `44.54` | `44.63` | `5.56` | `328.64` |
| **`C6_pcapng_fadvise`** | `78` | `0` / `0%` | **`17.938`** | **`-10.1%`** | **`153.4`** | **`15.7`** | `112.9` | **`178.5`** | **`0.190` / `0.399`** | `14.44` / `62.46` | `62.98` | `5.77` | `327.17` |

*(Ghi chú: `mem_failcnt_delta = 0` trên toàn bộ mọi trial.)*

### 5.2. Phân rã Heap Allocation, GC & Tổng Thời gian Goroutine Writer (`15,000 ms` wall time)

Trích trực tiếp từ delta `server.before.prom` → `server.after.prom` (median `n = 3`):

| Candidate | `alloc_bytes` (MiB) | `mallocs` (triệu) | GC count | GC STW sum (ms) | `arena_detach` | `write_sum` (ms) | `fin_sum` (ms) | `rot_sum` (ms) | `man_sum` (ms) | `flush` / `sync` cnt |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |
| **`C0_baseline`** | `3,399.3` | `13.98` | `86` | `16.15` | `4,184` | `2,394.6` | `665.7` | `728.8` | `63.0` | `29` / `2` |
| **`C1_fadvise`** | `3,426.1` | `13.97` | `87` | `16.16` | `4,139` | `2,699.3` | `1,105.2` | `1,163.0` | `50.3` | `29` / `2` |
| **`C2_buf1m`** | `3,461.8` | `13.98` | `88` | `16.10` | `4,173` | `2,309.6` | `705.5` | `789.0` | `59.1` | `29` / `2` |
| **`C3_buf4m`** | `3,699.8` *(+300.5)* | `13.96` | `87` | `14.33` | `4,198` | `2,362.0` | `747.8` | `898.4` | `56.8` | `29` / `2` |
| **`C4_seg64m`** | `3,365.1` | `13.96` | `87` | `15.01` | `4,166` | `2,613.3` | `1,034.1` | `1,046.0` | `9.2` | `29` / `2` |
| **`C5_pcapng_quickwin`** | **`2,766.4`** *(-18.6%)* | **`4.97`** *(-64.4%)* | **`71`** | **`13.10`** | `4,037` | **`1,567.3`** | `715.3` | `776.5` | `56.8` | `29` / `2` |
| **`C6_pcapng_fadvise`** | **`2,803.6`** *(-17.5%)* | **`4.96`** *(-64.5%)* | **`73`** | **`12.84`** | `4,050` | **`1,968.0`** | `1,126.0` | `1,198.7` | `63.1` | `29` / `2` |

**Quan sát nổi bật:**
- **`v2` arena copy-detach (`P5-04`) hoạt động hiệu quả liên tục:** `~4,037–4,198` lần copy-detach / 15s (`~270–280/s`), giữ `RSS` Go ổn định quanh `100–115 MiB` thay vì bị pin arena.
- **`C3_buf4m` phát sinh `+300.5 MiB` heap churn** vì mỗi segment mới (`78` segment) gọi `bufio.NewWriterSize(counter, 4MiB)` thay vì tái sử dụng buffer (`78 × 3.75 MiB = 292.5 MiB` khớp thực đo).
- **Chi phí compact JSON manifest rất nhỏ:** `18,450 B` ở `78` segment (`C0-1`, `~237 B/seg`), `36,273 B` ở `156` segment (`L0`, `~233 B/seg`), `man_sum = 50–63 ms` (`~0.4%` thời gian chạy 15s). Ngoại suy tới `CAPMESH_RECORD_MAX_SEGMENTS=4096` chỉ `~0.95 MiB` → tiếp tục hoãn phân trang/compaction manifest.

### 5.3. Minh bạch các Trial có UDP Packet Drop Phía Mạng / Receiver

- Không có lượt nào bị `generatorSaturated = true`.
- Ở `100k pps` UDP, ứng dụng `capmesh-benchmark-receiver` user-space nhận qua socket UDP có thiếu `0.26%–0.98%` gói (làm `verdict` tổng hợp của benchmark CLI trả `FAIL` do cờ `--max-loss-percent=0` áp dụng lên cả `receiver`).
- Về phía `capmesh` capture: **18/21 trial `100k × 15s` + 2/2 long-run `30s` + `50k` + `T1a` + `T1b` bắt đủ 100.0000% gói gửi**; có `3` trial thiếu rất nhỏ trên đường capture live trước recorder:
  - `p5-c1-fadvise-2`: `1,499,923 / 1,500,000` (`0.0051%` live) — recorder ghi **`1,499,923 / 1,499,923` (`0.0000%` rec loss)**
  - `p5-c4-seg64m-2`: `1,499,768 / 1,500,000` (`0.0155%` live) — recorder ghi **`1,499,768 / 1,499,768` (`0.0000%` rec loss)**
  - `p5-c5-pcapng-quickwin-1`: `1,498,401 / 1,500,000` (`0.1066%` live) — recorder ghi **`1,498,401 / 1,498,401` (`0.0000%` rec loss)**
- Một outlier đơn lẻ về `finalize` latency: `p5-c1-fadvise-1` có `fin_p99 = 124.93 ms` / `rot_p99 = 125.95 ms` (1 segment trên 78 segment của RAID lab; 2 trial còn lại là `47.21 ms` và `44.54 ms`), vẫn `0` overflow.

---

## 6. Long-Run `30s` Vượt Pod RAM (`L0` vs `L1`, `~1.52 GiB` > `1 GiB` limit)

Chạy `100,000 pps × 30s` = **`3,000,000` gói**, **`156` segment**, **`1,632,028,704 B` (`1,556.42 MiB` / `1.52 GiB`)** ghi bền xuống đĩa — vượt `1.52×` limit live `1024 MiB` (`1Gi`) của pod `capmesh-server` (và `3.04×` limit `512 MiB` của base manifest):

| Chỉ số | `L0_baseline_30s` (`DROP_PAGE_CACHE=false`) | `L1_fadvise_30s` (`DROP_PAGE_CACHE=true`) | Chênh lệch |
| --- | ---: | ---: | :---: |
| Gói bắt / ghi (`ovf`) | `3,000,000 / 3,000,000` (`0`) | `3,000,000 / 3,000,000` (`0`) | `0.0000%` rec loss |
| Tổng dung lượng / segments | `1,556.42 MiB` / `156` | `1,556.42 MiB` / `156` | giống nhau |
| `arena_detach_delta` | `8,275` | `8,455` | `+2.2%` |
| Server `cgroup` CPU / `proc` CPU | `40.579 s` / `40.06 s` | **`40.101 s` / `39.60 s`** | **`-1.2%` CPU** |
| `mem_before` → `mem_after` | `60.61` → **`1,021.86 MiB`** | `59.83` → **`151.68 MiB`** | **`-85.2%`** |
| `mem_max` (`memory.max_usage_in_bytes`) | **`1,023.97 MiB` (`100.0%` limit!)** | **`165.18 MiB` (`16.1%` limit)** | **`-83.9%`** |
| `cache_after` (peak sample) | **`875.02 MiB`** (`889.02 MiB`) | **`15.66 MiB`** (`25.45 MiB`) | **`-98.2%`** (`-97.1%`) |
| `rss_after` (peak sample) | `114.27 MiB` (`116.93 MiB`) | `113.89 MiB` (`116.70 MiB`) | phẳng (`~114 MiB`) |
| `write` `mean` / `p99` / `sum` | `0.264 ms` / `1.568 ms` / `5,522 ms` | `0.257 ms` / `1.098 ms` / `5,404 ms` | `-2.7%` mean, `-30.0%` p99 |
| `finalize` `mean` / `p99` / `sum` | `9.305 ms` / `46.421 ms` / `1,452 ms` | `13.747 ms` / `49.408 ms` / `2,144 ms` | `+4.4 ms` mean (`+3.0 ms` p99) |
| `rotation` `mean` / `p99` / `sum` | `10.246 ms` / `47.680 ms` / `1,588 ms` | `14.736 ms` / `49.792 ms` / `2,284 ms` | `+4.5 ms` mean (`+2.1 ms` p99) |
| `live_p50` / `live_p99` | `304.88 ms` / `317.60 ms` | `304.80 ms` / `313.59 ms` | `-4.0 ms` p99 |

### Chuỗi thời gian `cgroup v1` Memory (`L0` vs `L1`, lấy mẫu mỗi `~2.2s`)

| `t` (s) | `L0` `mem` (MiB) | `L0` `cache` (MiB) | `L0` `rss` (MiB) | `L1` `mem` (MiB) | `L1` `cache` (MiB) | `L1` `rss` (MiB) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `0.2` | `61.18` | `15.62` | `42.82` | `59.71` | `15.62` | `41.34` |
| `6.7` | `168.04` | `53.32` | `111.39` | `135.40` | `25.45` | `105.53` |
| `11.0` | `405.08` | `277.23` | `111.70` | `141.07` | `24.39` | `100.75` |
| `15.4` | `637.07` | `502.45` | `111.09` | `152.09` | `24.39` | `106.94` |
| `19.8` | `864.39` | `728.80` | `111.11` | `135.68` | `19.90` | `95.45` |
| `24.1` | **`1,022.84`** | **`874.22`** | `113.82` | `154.44` | `21.65` | `111.07` |
| `28.5` | **`1,022.80`** | **`887.32`** | `108.17` | `151.88` | `21.91` | `107.31` |
| `35.0` | **`1,021.90`** | **`875.08`** | `114.79` | `146.88` | `22.04` | `102.11` |
| `43.7` | **`1,022.23`** | `875.27` | `114.25` | `158.57` | `22.08` | `113.86` |
| `50.3` *(sau stop)* | **`1,022.05`** | **`875.02`** | `114.26` | **`151.76`** | **`15.66`** | `113.87` |

**Kết luận:** Với `L0`, page cache tăng tuyến tính `~51.9 MiB/s`, **chạm trần `1,024.0 MiB` sau ~18 giây ghi thực** (và với base limit `512 MiB` sẽ chạm sau ~8 giây!), ép kernel reclaim liên tục và giữ nguyên `875 MiB` cache ngay cả sau khi phiên kết thúc. Với `L1`, `POSIX_FADV_DONTNEED` giữ `cache` chỉ đúng ~1 segment đang mở (`15.7–25.5 MiB`, tổng RAM `135–165 MiB`), an toàn cả trong limit `512 MiB` lẫn `1 GiB`.

---

## 7. Báo cáo Riêng về Tần suất `fsync` & Bằng chứng `NO-GO` cho Handoff

### 7.1. Độ bền thực tế (`C0_baseline` `10 MiB` vs `C4_seg64m` `64 MiB`)

Theo Plan Rv2 Mục 10.2, `CAPMESH_RECORD_SYNC_INTERVAL=10s` chỉ chạy `2` lần trong trial `15s` (`4` lần trong `30s`). Nguồn `fsync` chi phối thực tế là **segment finalize**:
- **`10 MiB` (`C0`):** `78` lần finalize / `15s` ≈ **`5.2 syncs/s`**, chu kỳ **`~0.19 s`**, tối đa **`≤ 10 MiB`** dữ liệu chưa `fsync`.
- **`64 MiB` (`C4`):** `13` lần finalize / `15s` ≈ **`0.87 syncs/s`**, chu kỳ **`~1.23 s`**, tối đa **`≤ 64 MiB`** dữ liệu chưa `fsync` (**nới RPO `6.4×`**), trong khi lại tăng tổng `finalize_sum` **`+55.3%`** (`665.7 → 1,034.1 ms`) và kéo dài từng đợt stall `p99` lên **`191.5 ms`** (`~10.3 MiB` dồn queue mỗi lần rotate).

### 7.2. Định lượng `NO-GO / DEFERRED` cho `bounded finalizer handoff`

1. **Tỷ lệ bận của goroutine writer đơn (`sessionRecorder.run`):**
   - `C0_baseline`: `(write_sum 2,394.6 + rot_sum 728.8) / 15,000 ms` = **`20.8%`** của 1 CPU core.
   - `C6_pcapng_fadvise`: `(write_sum 1,968.0 + rot_sum 1,198.7) / 15,000 ms` = **`21.1%`** của 1 CPU core (**còn `~79%` dư địa**).
   - `L1_fadvise_30s`: `(5,403.7 + 2,284.0) / 30,000 ms` = **`25.6%`** của 1 CPU core.
2. **Độ đầy queue ước tính khi gặp stall rotate `p99`:**
   - Ở `51.88 MiB/s` encoded, `rot_p99 = 41.3–63.0 ms` chỉ tích lũy **`2.14–3.27 MiB`** trong queue **`64 MiB`** (**`3.3%–5.1%`** dung lượng); ngay cả outlier `125.95 ms` (`C1-1`) chỉ chiếm **`6.54 MiB` (`10.2%`)**.
   - `time-to-overflow` xấp xỉ **`64 / 51.88 ≈ 1.23 s`** đĩa treo hoàn toàn.
3. **Ngưỡng kích hoạt xem xét lại (`revisit triggers`):** Chỉ triển khai `bounded finalizer handoff` khi (a) chuyển sang HDD/network PVC có `rot_p99 > 500 ms` làm phát sinh `capmesh_recording_queue_overflows_total > 0` trong khi sustained throughput đĩa vẫn lớn hơn tốc độ ingest, hoặc (b) tải ghi bền vững vượt `> 200 MiB/s` trên một session.

---

## 8. Giới hạn Phạm vi & Dữ liệu Thô Đã Xác minh Khôi phục

- **Giới hạn đo:** Ma trận `5A-2` đo gói `512 B`, `1` session, `1` subscriber trên RAID SSD/NVMe cục bộ (`xfs`). Sweep `64 B / 1500 B`, đa phiên đồng thời cạnh tranh workload logs và `SIGKILL` pod live là các bài bổ sung tùy chọn trước khi rollout `0.5.0` diện rộng *(không tuyên bố chống power-loss toàn node từ bài đo process-crash/RAID cache)*.
- **Xác nhận khôi phục cụm lab (`0.4.0`):** `6/6` pod `1/1 Running` (`0` restarts), `deployment/capmesh-server` trở về `RollingUpdate` (`terminationGracePeriodSeconds=30`), cả 4 binary khớp digest `0.4.0` (`8669e605...` server, `29cb62e0...` agent, `86c5b24d...` benchmark, `204c2761...` client), và thư mục staging trên `node-a` đã xóa sạch (`CLEAN_NO_CAPMESH_DIRS`).
- **Tài liệu RAW (local gitignored):** `.cache/phase5a2-evidence/results/{phase5a2-summary.json,campaign.log,pv-disk-info.txt,t0-storageio-linux.log,t0-recording-linux.log,t1a-disable-rec/,t1b-smoke-rec/,c0-50k/,matrix/*/,long/*/}`.
