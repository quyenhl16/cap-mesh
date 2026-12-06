# Phase 4 (`0.4.x`) — Bước 1: Báo cáo Baseline `CapMesh 0.3.3` trên Harness Hai Tầng Stall (`C1a` / `C1b`)

**Ngày đo:** `2026-12-06`  
**Mốc mã nguồn:** `CapMesh 0.3.3` tại commit `119c4c9` (không chỉnh sửa bất kỳ file production nào)  
**Dòng phát hành đích:** `0.4.x` (theo đặc tả đã chốt [`docs/phase-4-control-data-plan.md`](phase-4-control-data-plan.md) — Bản chốt Rv5)  
**Môi trường đo:** `go1.24.0` (`windows/amd64`), loopback TCP thật (`127.0.0.1`), `google.golang.org/grpc v1.75.1` (`v2` `PackedPacketBatch`)  
**Gói harness:** [`internal/adapter/grpcserver/stallharness`](../internal/adapter/grpcserver/stallharness)  
**File JSON gốc (gitignored):** `.cache/phase4-baseline-0.3.3.json`

---

## 1. Cấu trúc Harness Tái Dùng (`C1a` + `C1b`)

| Thành phần | Tệp | Chức năng |
| --- | --- | --- |
| In-process TCP Proxy (`C1b`) | [`tcp_proxy.go`](../internal/adapter/grpcserver/stallharness/tcp_proxy.go) | Proxy TCP loopback thật hỗ trợ `SO_RCVBUF`/`SO_SNDBUF`, `PauseClientToServer()` (ép TCP zero-window chặn `grpc-go` `loopyWriter`), `SetClientToServerRate()` (throttling), `SetBlackhole()` (nuốt gói không `FIN`/`RST`), `CloseActiveConnections()` (`FIN`/`EOF`), `ResetActiveConnections()` (`SO_LINGER=0` `RST`). |
| App-level Stall Wrappers (`C1a`) | [`interceptors.go`](../internal/adapter/grpcserver/stallharness/interceptors.go) | `StallGate`, `StallAgentServer` (chặn ngay tại `stream.Recv()` sau `RegisterAgent`), và `StallPacketPublisher` (chặn trong `Publish()`, tái dùng cho test `A4b`). |
| Synthetic Capture Engine | [`synthetic_engine.go`](../internal/adapter/grpcserver/stallharness/synthetic_engine.go) | Tái hiện đúng cơ chế gom batch + kênh `cap = 16` của `AFPacket` (`afpacket_linux.go:62,136-214`) kèm theo dõi chính xác timestamp từng sequence number (`<= serverStopAt` và `<= agentStopAt`). |
| HTTP/2 Multiplex Probe | [`probe_service.go`](../internal/adapter/grpcserver/stallharness/probe_service.go) | Dịch vụ gRPC bidi `Echo` + `DataSink` chỉ dùng trong test (không sửa `capture.proto`) để đối chứng `Shared ClientConn` vs `Separate ClientConn` dưới `C1a` và `C1b`. |
| Baseline Orchestrator & Tests | [`harness.go`](../internal/adapter/grpcserver/stallharness/harness.go), [`baseline_test.go`](../internal/adapter/grpcserver/stallharness/baseline_test.go), [`tcp_proxy_test.go`](../internal/adapter/grpcserver/stallharness/tcp_proxy_test.go) | Chạy 6 kịch bản baseline ở chế độ `fast` (~5s, an toàn cho CI) hoặc `full` (~20s, cửa sổ stall `2.5s`, `10,000 pps` trong `2s`, `outbound=256`). |

### Lệnh tái lập

```powershell
$env:GO111MODULE = "on"
# Chạy nhanh (~5s)
go test -mod=vendor -v -count=1 ./internal/adapter/grpcserver/stallharness/...

# Chạy đầy đủ (~20s) và xuất JSON baseline
$env:CAPMESH_STALL_HARNESS_PROFILE = "full"
$env:CAPMESH_STALL_HARNESS_OUT = ".cache/phase4-baseline-0.3.3.json"
go test -mod=vendor -v -count=1 ./internal/adapter/grpcserver/stallharness/...
```

---

## 2. Kết quả Baseline `CapMesh 0.3.3` (Profile `full`)

### 2.1. Tổng hợp 5 kịch bản End-to-End trên `AgentServer` + `AgentTransport` (`v2`)

| Kịch bản | Cấu hình chính | Chỉ số đo được trên `0.3.3` | Ngưỡng đích Phase 4 |
| --- | --- | --- | --- |
| **Tail Loss khi `StopSession`** | `10,000 pps`, `512 B`, `2,000.4 ms`, `batch=64`, `0` lỗi mạng | `emitted=20,099`, `received=20,096`, **mất `3` gói (`0.015%`)** (`unflushed=3`; ở lượt `fast` `350ms` mất **`80/3,600 = 2.222%`**: `16` unflushed + `64` đang trên đường/channel). `StopSession` trả về ngay `0.00 ms` không đợi drain. | **`0` gói mất** (`timestamp <= stopTs`, `drain_verified=true`) |
| **`C1a` App-level `Recv` Stall** | `30,000 pps`, `1,024 B`, stall `2,500.2 ms`, `outbound=256`, gọi `Stop` tại `t=1,250 ms` | `overflow_batches=912`, **`dropped_pkts=58,368`**, `srv_gap_pkts=58,368`, **`degraded=0`, `failed=0`**, `stop_dispatch=1,250.9 ms`, **`stop_ack=1,252.4 ms`** (treo trọn nửa sau của stall!), `status=STOPPED`. | Stop Ack P99 **`<= 250 ms`**, phát `DEGRADED` → **`PARTIAL`** |
| **`C1b` TCP Proxy Stall** | `30,000 pps`, `1,024 B`, stall `2,500.6 ms`, `outbound=256`, `SO_BUF=16 KiB`, gọi `Stop` tại `t=1,250 ms` | `overflow_batches=931`, **`dropped_pkts=59,584`**, **`srv_gap_pkts=0`** *(server hoàn toàn mù!)*, **`degraded=0`, `failed=0`**, `stop_dispatch=1,250.7 ms`, **`stop_ack=1,251.8 ms`**, `status=STOPPED`. | Stop Ack P99 **`<= 250 ms`**, báo `dropped_packets` tích lũy → **`PARTIAL`** |
| **Đứt kết nối thoáng qua (`TCP RST`)** | `5,000 pps`, cắt socket bằng `SO_LINGER=0` (mô phỏng vòng lặp `cmd/capmesh-agent/main.go:250-278`) | `active_before=1`, `connect_errs=1`, **`stop_all=1`**, **`captures_killed=1`**, `reconnect=54.0 ms`, `active_after=0` (phiên đang chạy bị giết hẳn). | **`0` lần `StopAll()`** trong cửa sổ `DATA_DOWN < 30s` (`4B`) |
| **Chặn đồng bộ khi `Start` chậm** | Session 1 chạy `5,000 pps`, Session 2 có `StartDelay=1,500 ms` (mô phỏng `ip route`/`dumpcap -ddd`) | **`max_batch_gap=1,502.9 ms`**, **`stop_dispatch_delay=1,495.9 ms`** (mọi batch và lệnh `StopCapture` của Session 1 bị đóng băng trọn `1.5s`!). | `Heartbeat` RTT `< 50 ms`, `Stop` Session 1 không chờ Session 2 (`4A`) |

### 2.2. Ma trận Đối chứng HTTP/2 Multiplexing (`Rv3-04` — Stall `2,500 ms`, `100 ms` fill + `2,400 ms` probe)

| Ô thử nghiệm | Tầng Stall | `Separate ClientConn` | Số probe hoàn tất | P50 RTT | P99 RTT | Max RTT |
| --- | --- | :---: | :---: | :---: | :---: | :---: |
| `c1a_shared_conn` | `C1a` (App-level `Recv`) | `false` | `116` | `0.00 ms` | `1.265 ms` | `1.299 ms` |
| `c1a_separate_conn` | `C1a` (App-level `Recv`) | `true` | `115` | `0.00 ms` | `1.542 ms` | `2.151 ms` |
| **`c1b_shared_conn`** | **`C1b` (TCP `PauseRead`)** | **`false`** | **`1`** | **`2,400.832 ms`** | **`2,400.832 ms`** | **`2,400.832 ms`** |
| **`c1b_separate_conn`** | **`C1b` (TCP `PauseRead`)** | **`true`** | **`115`** | **`0.00 ms`** | **`0.961 ms`** | **`1.039 ms`** |

**Ý nghĩa cho `Rv3-04` và Cổng Bước 3:**
- Ở `C1a` (ngừng `stream.Recv()` trên luồng data), HTTP/2 flow-control theo từng stream tự cô lập được luồng control ngay cả khi dùng chung `ClientConn` (`1.265 ms` P99).
- Ở `C1b` (socket TCP bị đầy buffer), `loopyWriter` của `grpc-go` bị chặn cứng và **đóng băng luôn cả luồng control riêng biệt trên cùng `ClientConn` suốt `2,400.832 ms`** — trong khi tách `ClientConn` riêng giữ control RTT ở **`0.961 ms` P99** (~**2,500×** thấp hơn). Điều này là bằng chứng sớm rất mạnh ủng hộ `CAPMESH_AGENT_DATA_SEPARATE_CONN=true` khi đánh giá Cổng `4A → 4B` ở Bước 3.

---

## 3. Phát hiện Mã nguồn Quan trọng Ghi nhận cho Bước 2 (Chặng `4A`)

1. **`metrics.Agent.SendBatch` nuốt ngầm `ports.ErrQueueFull` ([`internal/adapter/metrics/agent.go:119-125`](../internal/adapter/metrics/agent.go#L119-L125)):**
   - Trong production (`cmd/capmesh-agent/main.go:226`), `appagent.Service` gọi qua wrapper `metricadapter.Agent`. Wrapper này bắt `ports.ErrQueueFull`, tăng counter Prometheus rồi **trả về `nil`** mà **không phát bất kỳ `CaptureStatus` nào lên server** — dẫn tới hành vi không nhất quán giữa có/không bọc metrics (không bọc thì giết source bằng `reportFailed`, có bọc thì **rơi âm thầm `58,368–59,584` gói** mà phiên vẫn `STOPPED`/`COMPLETED`).
   - **Hành động ở Bước 2 (`4A`):** Cập nhật `metricadapter.Agent.SendBatch` để hỗ trợ `ports.ErrBatchDropped` (ghi đủ metric drop mà **không** chuyển thành `stream_errors`), đồng thời để `grpcclient.Reporter.SendBatch` đánh dấu `degradedPending = true` + `statusWake` phát `DEGRADED(dropped_packets)` tích lũy lên server bất kể có bọc metrics hay không.
2. **Server-side sequence gap không thể phát hiện mất gói ở đuôi (`c1b_tcp_stall`):**
   - Trong kịch bản `c1b_tcp_stall`, `59,584` gói bị drop cuối phiên nhưng vì `StopCapture` chạy ngay trước khi có batch hậu-overflow nào lọt lên server nên `capmesh_server_sequence_gap_packets_total == 0`.
   - Khẳng định sự cần thiết bắt buộc của trường `dropped_packets` tích lũy trên `CaptureStatus(STOPPED/DEGRADED)` và `SourceBarrier` trong Chặng `4A`/`4B`.
