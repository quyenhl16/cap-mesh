# Phase 4 — Tách vòng đời Control Plane và Data Plane (Control/Data Separation)

**Trạng thái:** **Hoàn tất 100% (`CapMesh 0.4.0`)** — Bản chốt chính thức Rv5 đã đóng trọn vẹn phản biện Rv3 (`Rv3-01` → `Rv3-35`: `13 [Major]`, `20 [Minor]`, `3 [Nit]`) và đã triển khai, kiểm chứng đầy đủ cả 5 bước: Bước 1 ([`phase-4-baseline-0.3.3.md`](phase-4-baseline-0.3.3.md), `0493b54`), Bước 2 Chặng `4A` (`08b95e7`), Bước 3 Cổng đo `4A → 4B` khóa mặc định `CAPMESH_AGENT_DATA_SEPARATE_CONN=true` ([`phase-4a-gate-report.md`](phase-4a-gate-report.md)), Bước 4 Chặng `4B` (`5837aab`), và Bước 5 Nghiệm thu Kubernetes ([`phase-4-k8s-acceptance-0.4.0.md`](phase-4-k8s-acceptance-0.4.0.md)) + Runbook Canary/Rollback ([`phase-4-canary-rollback-runbook.md`](phase-4-canary-rollback-runbook.md)).  
**Dòng phiên bản mục tiêu:** `0.4.x` — mốc local **`0.4.0`** *(dành riêng cho Phase 4 — tách vòng đời control/data; mặc định phát hành giữ an toàn `CAPMESH_SERVER_SPLIT_STREAM_ENABLED=false`, `CAPMESH_AGENT_STREAM_MODE=combined`, và `CAPMESH_AGENT_DATA_SEPARATE_CONN=true` khi bật `split`; tag nhánh CFP sẽ được điều chỉnh riêng sau)*.  
**Mốc mã nguồn tham chiếu:** `CapMesh 0.3.3` tại commit `119c4c9` (đã hoàn tất [`Phase 1`](phase-1-batch-pipeline.md), [`Phase 2`](phase-2-afpacket.md) `AF_PACKET/TPACKET_V3`, và [`Phase 3`](phase-3-packed-transport-plan.md) `PackedPacketBatch` `v2` + `TransportNegotiation` + `Reporter` dual-queue + cô lập lỗi theo `captureGen`).  
**Liên kết lộ trình:** Cụ thể hóa Giai đoạn 4 của [`performance-roadmap.md`](performance-roadmap.md) và thiết lập ranh giới attachment/fencing làm điều kiện đầu vào cho [`Phase 6`](phase-6-horizontal-scaling-ha-plan.md).

---

## 0. Nhật ký tiếp thu phản biện Rv3 (Từ Bản Rv2 → Bản Rv3)

Toàn bộ **9 `[Major]`**, **12 `[Minor]`** và **1 `[Nit]`** của Rv3 đã được kiểm chứng trên code `0.3.3` và hợp nhất trực tiếp vào đặc tả Mục 1–11:

| Mã Rv3 | Mức độ | Vấn đề Rv3 chỉ ra | Quyết định chốt trong Bản Rv3 | Mục cập nhật |
| --- | :---: | --- | --- | --- |
| **`Rv3-01`** | **Major** | Hủy `ctx` khi Stop làm mất gói đuôi ngay tại `afpacket_linux.go:148-159`, `agent/service.go:228` và `SendBatch` trước khi vào `r.outbound`. | Tách 2 tín hiệu: `CaptureRequest.StopReading` (graceful: dừng đọc ring / gửi `SIGINT` cho `dumpcap`, flush batch dở `FlushReason="stop"`, đóng `batches`; `forwardBatches` rút cạn kênh với `agentDrainCtx` `3s`) và `ctx` (hard cancel khi hết `3s` hoặc `StopAll()`). | Mục 2, 5.4, 7.2, 9 (A0) |
| **`Rv3-02`** | Minor | Race trong `pipeline.close()` (`stream/service.go:271-283`): gọi `emitUntil` trước khi đặt `p.closed = true`. | Đặt cờ `p.closing = true` dưới `p.mu` để chặn `Publish` mới trước, sau đó flush cạn heap lần cuối rồi đóng kênh subscriber (`p.closed = true`). | Mục 2, 5.3, 7.2 |
| **`Rv3-03`** | Nit | (a) Sai link ở dòng #5 bảng Mục 2; (b) khóa `sequences` (`agent_server.go:235`) thiếu `capture_generation`. | (a) Sửa đúng link `cmd/capmesh-agent/main.go#L257-L268`; (b) đổi khóa `sequences` thành `session_id/source_id/capture_generation/interface` và chuyển lên phạm vi attachment. | Mục 2, 5.3, 6.4 |
| **`Rv3-04`** | **Major** | Ngừng gọi `Recv()` ở `ConnectData` chỉ làm đầy cửa sổ stream trong `grpc-go`, không đo được HOL mức TCP/`loopyWriter` của shared `ClientConn`. | Harness và test `C1` tách bắt buộc 2 kịch bản: **(C1a) App-level stall** (ngừng `Recv()`) và **(C1b) Transport-level TCP stall** (in-process TCP proxy ngừng đọc socket / giới hạn băng thông). Chốt mặc định `CAPMESH_AGENT_DATA_SEPARATE_CONN` theo kết quả **(C1b)**. | Mục 3, 9 (C1a/b), 10.1 |
| **`Rv3-05`** | **Major** | Thiếu thương lượng tính năng cho `4A`: server mới chờ `data_drained=true` của agent `0.3.3` sẽ timeout `5s` và đánh `PARTIAL` giả; agent trước Phase 3 không nhận `TransportNegotiation`. | Thêm `RegisterAgent.features` & `TransportNegotiation.accepted_features` (`"heartbeat_ack"`, `"command_id"`, `"stop_drain_v1"`). Server chỉ đợi drain khi đã chốt `"stop_drain_v1"`; với peer cũ dùng grace ngắn `200ms` (`outcome="legacy_no_drain"`, không đánh `PARTIAL` giả). Ghi rõ hành vi cho peer trước Phase 3. | Mục 4.1, 6.2, 7.3, 9 (A6, B1) |
| **`Rv3-06`** | Minor | Làm rõ ngữ nghĩa `dropped_packets` tích lũy, mở rộng `ports.AgentCommand`, và comment `DEGRADED`. | Chốt `dropped_packets` là **tổng tích lũy theo `capture_generation`** (idempotent); cập nhật `ports.AgentCommand` + `commandToProto`; ghi chú rõ các giá trị `state` trong proto để peer cũ bỏ qua an toàn. | Mục 4.1, 7.3, 10.2 |
| **`Rv3-07`** | **Major** | Watchdog `30s` ở `combined` mode có thể evict nhầm agent khỏe khi chính server kẹt `Publish` (`touch()` đặt sai chỗ) hoặc nghẽn flow control. | Đưa `touch()` (atomic) vào ngay goroutine `stream.Recv()` cho mọi message, **không evict** khi hàng đợi ingress của kết nối đó trên server đang còn backlog chưa tiêu thụ, và nối cờ `CAPMESH_AGENT_HEARTBEAT_INTERVAL`. | Mục 4.3, 5.1, 9 (A4b) |
| **`Rv3-08`** | Minor | LRU `command_id` theo `control_generation` không bắt được retry qua reconnect; thiếu quy tắc reset và chủ sở hữu `capture_generation`. | `session.Service` cấp `capture_generation` tăng dần trong bộ nhớ theo `(session_id, source_id)`; khóa idempotency tại agent là `(session_id, source_id, capture_generation)` và bắt buộc **reset cùng `StopAll()`** khi mất `Connect`. | Mục 5.2 |
| **`Rv3-09`** | Minor | Capture ctx đang gắn vào ctx tiến trình (`main.go:259`); vòng lặp `main.go` cần tách lỗi `ConnectData` ở `4B`. | Gắn capture ctx làm con của `controlGenCtx`; tái cấu trúc `cmd/capmesh-agent/main.go` để `DataSupervisor` chạy dưới `controlGenCtx` và lỗi `ConnectData` không bao giờ làm thoát `Connect`. | Mục 5.2, 6.4, 10.2 |
| **`Rv3-10`** | **Major** | Hai kênh `controlOut` + `commands` trong cùng `select` làm mất thứ tự FIFO giữa `DataReadyAck` và `StartCapture`; entry `PREPARED` không được lộ trong `r.agents`. | Kết hợp với `Rv3-12a`: **bỏ `DataReadyAck`**, giữ kết nối `PREPARED` ở bảng riêng ngoài `r.agents` tới sau `DataAccepted`, và gom mọi `AgentCommand` điều khiển (`Start`, `Stop`, `DataGrant`) vào **1 kênh FIFO duy nhất** (chỉ tách slot coalesced `HeartbeatAck` không có ràng buộc thứ tự). | Mục 5.3, 6.1, 9 (B3) |
| **`Rv3-11`** | Minor | `Registry.Send` trả `ErrUnavailable` khi kênh lệnh đầy bị `session.Service.Stop` bỏ qua, gây chờ `5s` vô ích. | `drainTracker` kiểm tra lỗi trả về của `agents.Send`: nếu gửi `StopCapture` thất bại, đánh dấu ngay source không thể drain và gọi `MarkIncomplete` tức thì cho source đó. | Mục 7.3 |
| **`Rv3-12`** | Minor | `DataReadyAck` dư thừa khi đã gate `READY` phía server và `DataAccepted(gen)` phía agent; cách tính RTT chưa thống nhất. | Chọn Phương án **(a)**: bỏ hẳn `DataReadyAck` khỏi `.proto`. Định nghĩa thống nhất thời gian attach `ConnectData` tính từ lúc gửi `AttachData` tới khi nhận `DataAccepted` (`1 RTT` trên `ConnectData`). | Mục 4.1, 6.1 |
| **`Rv3-13`** | Minor | `DataAttachGrant` thiếu địa chỉ đích cho Phase 6; rủi ro lặp `wrong_boot` nếu `DATA_SEPARATE_CONN=true` đi qua Service nhiều replica. | Thêm `string data_endpoint = 6` vào `DataAttachGrant` (rỗng ở Phase 4 = dùng target của `Connect`); ghi rõ ràng buộc vận hành Phase 4: `capmesh-server` chạy `replicas=1` (hoặc trả pod endpoint trực tiếp). | Mục 4.1, 4.3, 6.3 |
| **`Rv3-14`** | **Major** | `agent/service.go:266-277` coi mọi lỗi `SendBatch` (`ErrQueueFull`, `ErrUnavailable`) là lỗi fatal giết source, mâu thuẫn với `DATA_DOWN`. | Đổi chính sách thống nhất cho cả `4A` & `4B`: `queue_full` và `data_down` là **non-fatal counted drop** (phát đúng 1 `CaptureStatus(DEGRADED)` ở lần drop đầu tiên của `capture_generation` → recording `PARTIAL`); giữ fatal cho `invalid_metadata`/`encode_error`. Ghi rõ vào Mục 11. | Mục 5.4, 6.4, 11 |
| **`Rv3-15`** | **Major** | Không phát hiện được `ConnectData` rơi vào TCP blackhole im lặng (đặc biệt trên shared `ClientConn`). | Thêm `CAPMESH_AGENT_DATA_STALL_TIMEOUT=5s` (sender progress watchdog): nếu đang gửi/có hàng trong `outbound` mà `0` lệnh `Send` hoàn tất suốt `5s` → cancel `ConnectData` ctx, vào `DATA_DOWN`. Phân biệt rõ với backpressure chậm (vẫn có `Send` hoàn tất `< 5s` → chỉ drop `queue_full`, không reattach). | Mục 4.3, 6.4, 9 (C2b), 10.1 |
| **`Rv3-16`** | **Major** | Thiếu bảng trạng thái phía server, thiếu quy tắc lập lịch/hiển thị `ListAgents`, thiếu hành vi server khi `ConnectData` `EOF`, và bảng agent thiếu dòng `CONTROL_ONLY_DEGRADED`. | Bổ sung đầy đủ cả hai bảng trạng thái Agent & Server (`PREPARED`, `READY`, `DATA_DOWN`, `CONTROL_ONLY_DEGRADED`), tách `CaptureReadyNodes()`, xuất trạng thái data ra `ListAgents`, định nghĩa rõ xử lý `EOF` phía server, và đặt `sequences` trên attachment. | Mục 6.4 |
| **`Rv3-17`** | **Major** | Từ chối `StartCapture` khi `DATA_DOWN` không có cơ chế retry ở `session.Service`, làm hỏng vĩnh viễn phiên mới. | Chọn Phương án **(a)**: trong cửa sổ `DATA_DOWN` (`< 30s`), agent **vẫn nhận `StartCapture`**, chạy capture, đếm drop `data_down`, báo `DEGRADED` (`PARTIAL`), và tự thông gói ngay khi reattach xong. Chỉ loại node khỏi lập lịch khi đã sang `CONTROL_ONLY_DEGRADED` (`> 30s`). | Mục 6.4, 9 (C2c) |
| **`Rv3-18`** | Minor | Go channel không có khái niệm "gắn với vị trí tail"; cần bảo đảm `STOPPED(data_drained=true)` không đi qua `r.statuses` ở `combined`. | Cấp phát `outbound` với `cap = OUTBOUND_QUEUE_SIZE + maxActiveSources` (`256 + 50`); `SendBatch` chỉ nạp khi `len < 256`; phần dư `+50` dành riêng cho `kindDrainMarker`. Ở `combined`, `STOPPED(data_drained=true)` đi qua chính `kindDrainMarker` trong `outbound`, **không** qua `r.statuses`. | Mục 5.4, 7.2, 7.3 |
| **`Rv3-19`** | Minor | Làm rõ mục đích `SourceBarrierAck`, deadline client cho `StopSession`, TTL stop chạy nền và drain song song nhiều node. | Định nghĩa rõ `SourceBarrierAck` giúp agent giải phóng `inflightBarriers` và chờ tối đa `min(shutdownCtx, 5s)` khi pod nhận `SIGTERM`; cập nhật timeout CLI/client `StopSession`, đồng bộ đường TTL-expiry, và drain song song mọi node dưới chung 1 chặn trên `STOP_DRAIN_TIMEOUT`. | Mục 7.2, 7.3 |
| **`Rv3-20`** | Minor | Sửa trực tiếp `ports.CaptureRecorder` làm gãy các mock test hiện có; cần chốt thứ tự gọi trước `CloseSession`. | Khai báo interface mở rộng tùy chọn `ports.RecordingIntegrityMarker { MarkIncomplete(sessionID, reason string) }` dùng type assertion (như `CaptureRecoveryStore`), bắt buộc gọi **trước** `packets.CloseSession`. | Mục 7.4 |
| **`Rv3-21`** | Minor | Bổ sung các test `A0, A4b, A6, B3 (10k race), C1a/b, C2b, C2c` và liệt kê rõ ma trận `B1`. | Đã đưa đầy đủ toàn bộ các test case mới và bảng tổ hợp tường minh `B1` vào Mục 9. | Mục 9 |
| **`Rv3-22`** | Minor | Định nghĩa đo lường cụ thể cho SLO `0` tail loss, stall `4B`, và thời gian hồi phục RST/EOF vs blackhole. | Đã chuẩn hóa định nghĩa toán học/đo lường cho từng hàng trong bảng SLO Mục 10.1. | Mục 10.1 |

### 0.2. Nhật ký tiếp thu phản biện Vòng 4 (`Rv3-23` → `Rv3-32b`, Từ Bản Rv3 → Bản chốt Rv4)

| Mã Rv3 | Mức độ | Vấn đề Rv3 chỉ ra | Quyết định chốt trong Bản Rv4 | Mục cập nhật |
| --- | :---: | --- | --- | --- |
| **`Rv3-23`** | **Major** | `incoming` là unbuffered channel (`len == 0` luôn đúng), nên khi server kẹt xử lý thì `Recv` dừng ở `incoming <- msg`, `lastSeenNano` đứng yên và sweeper vẫn evict nhầm agent khỏe. | Thêm `recvHandoffPending atomic.Bool`: bật `true` trước `incoming <- msg`, cập nhật lại `lastSeenNano` **trước** khi tắt `recvHandoffPending = false` ngay lúc gửi xong. Sweeper chỉ evict khi `!recvHandoffPending.Load() && len(incoming) == 0 && now - lastSeen > timeout`. | Mục 5.1, 9 (A4b), 11 |
| **`Rv3-24`** | **Major** | Phần dư `+50` trong `outbound` vẫn vỡ trong 3 trường hợp: (1) TOCTOU `len < 256` giữa 50 producer; (2) restart source tạo nhiều marker `> 50`; (3) hủy queue khi `DATA_DOWN` làm mất marker đã xếp khiến server chờ `5s`. | Dùng **cặp semaphore tách biệt**: `dataSlots` (`cap=256`, lấy không chặn ở `SendBatch`, trả khi rút batch) và `markerSlots` (`cap=50`, cấp ngay lúc `Start` cho mỗi `capture_generation`, trả khi phát xong marker hoặc hủy). Khi hủy queue lúc `DATA_DOWN`, mọi `kindDrainMarker` bị rút bỏ đều phát `STOPPED(data_barrier_aborted=true)` trên `Connect`. | Mục 5.4, 7.1, 7.2, 9 (A5b, C4) |
| **`Rv3-25`** | **Major** | Đẩy `DEGRADED` vào `r.statuses` trực tiếp từ `SendBatch` làm chặn đường nóng `forwardBatches` (nguy cơ tự deadlock khi nghẽn); thiếu hạn chờ trên `SendStatus`. | `SendBatch` **không bao giờ** ghi vào `r.statuses`: chỉ tăng atomic `droppedPackets`, bật cờ `degradedPending` trên state nguồn và kích `degradedWake` (`cap=1`, không chặn) để control sender gom phát `DEGRADED`. Khôi phục hạn chờ `CAPMESH_AGENT_CONTROL_SEND_TIMEOUT=2s` cho mọi `SendStatus` (quá hạn → hủy `controlGenCtx` reconnect sạch). | Mục 4.3, 5.2, 5.4, 9 (A1) |
| **`Rv3-26`** | Minor | `onStatus` phía server chỉ nhận 5 chuỗi và `session.Service.CaptureStatus` bỏ qua mọi state khác `FAILED`. | Thay chữ ký callback bằng struct `ports.CaptureStatusEvent`; xử lý đầy đủ `RUNNING`, `DEGRADED`, `STOPPED`, `FAILED` trong `session.Service` và chỉ khớp `drainTracker` khi đúng `capture_generation`. | Mục 5.3, 7.2, 10.2 |
| **`Rv3-27`** | Minor | Batch đã qua `Send` nhưng nằm trong TCP/HTTP2 buffer lúc đứt stream sẽ mất mà agent không đếm được → không thể assert `gap == dropped_packets`. | Sửa quy tắc Mục 6.4 và test `C2a`: `serverSequenceGap >= agentDroppedPackets`; phần chênh lệch ghi nhận vào metric quan sát `inflight_lost`, recording mang `PARTIAL`. | Mục 6.4, 8, 9 (C2a) |
| **`Rv3-28`** | Minor | Ngừng đọc ring ngay khi `StopReading` đóng sẽ bỏ rơi các gói đã vào kernel ring trước thời điểm dừng. | Khi `StopReading` đóng, ghi `stopTs = time.Now()` và đọc tiếp ring (tối đa `STOP_FLUSH_TIMEOUT=3s`) tới khi `ErrTimeout` (ring rỗng) **hoặc** `pkt.Timestamp > stopTs` (chỉ nhận gói `<= stopTs`) rồi mới `flush("stop")`. Cập nhật SLO Tail Loss theo `timestamp <= stopTs`. | Mục 5.4, 7.1, 9 (A0), 10.1 |
| **`Rv3-29`** | Minor | Phiên có agent cũ `0.3.3` (`legacy_no_drain`) không đánh `PARTIAL` giả nhưng cũng không nên coi tương đương bản đã kiểm chứng `0` tail loss. | Thêm `drain_verified: bool` + `drain_note` vào `metadata.json` của recording (`drain_verified=false, drain_note="legacy_agent_no_drain"` khi có peer cũ; `true` khi mọi nguồn hoàn tất drain mới). | Mục 7.3, 9 (A6) |
| **`Rv3-30`** | Minor | Dừng cấp phiên (`source_id=""`, `capture_generation=0` khi `runtime == nil` sau restore) chưa có khóa khớp trong `drainTracker`. | Agent dừng mọi source đang chạy của phiên (mỗi source dùng `markerSlot` sẵn có của nó) và trả kèm danh sách `stopped_sources [(source_id, capture_generation)]` trên `CaptureStatus(source_id="")` để server chuyển sang chờ đúng tập nguồn đó (nếu `0` nguồn thì hoàn tất ngay). | Mục 4.1, 7.2, 9 (C4) |
| **`Rv3-31`** | Minor | Khi `StartCapture` bị `StopCapture` hủy giữa chừng, code hiện tại phát `FAILED` làm server tưởng source hỏng. | Khi hủy do `StopCapture` khớp nguồn trước lúc đọc gói: trả lại ngay `markerSlot`, **không** gửi `FAILED`, chỉ gửi `STOPPED(data_drained=true, dropped_packets=0)` (ở cả `combined` và `split` đều coi là đã drain xong ngay không cần `SourceBarrier`). | Mục 5.2, 7.2, 9 (A2) |
| **`Rv3-32`** | Nit | Biến atomic `pendingHeartbeatAck` không tự đánh thức `select` của sender goroutine. | Đi kèm kênh tín hiệu `ackWake chan struct{}` (`cap=1`): phía nhận `Store(seq)` rồi gửi không chặn vào `ackWake`; sender đọc `ackWake` rồi `Swap(0)` lấy `seq` mới nhất. | Mục 5.1, 5.3 |
| **`Rv3-32b`** | Nit | Gọi `MarkIncomplete` ngay khi `ConnectData` `EOF` mang tính bảo thủ khi nguồn đang rảnh. | Giữ hành vi an toàn này và ghi rõ ngữ nghĩa `reason="data_stream_eof"` là *"khả năng thiếu gói in-flight"* để phân biệt với các nguyên nhân chắc chắn mất gói (`agent_drop`, `drain_timeout`). | Mục 6.4, 7.3 |

### 0.3. Nhật ký tiếp thu phản biện Vòng 5 (`Rv3-33` → `Rv3-35`, Từ Bản Rv4 → Bản chốt chính thức Rv5)

Toàn bộ 11 mục của Vòng 4 (`Rv3-23` → `Rv3-32b`) đã được Rv3 xác nhận đóng 100%; 3 điểm tinh chỉnh cuối cùng của Vòng 5 được hợp nhất dứt điểm để khóa đặc tả triển khai:

| Mã Rv3 | Mức độ | Vấn đề Rv3 chỉ ra | Quyết định chốt trong Bản Rv5 | Mục cập nhật |
| --- | :---: | --- | --- | --- |
| **`Rv3-33`** | **Major** | Đặt `markerSlots(cap=50)` theo `maxSourcesPerNode=50` (vốn chỉ là giới hạn **theo từng phiên** ở `session/service.go:834-843`) vô tình khóa trần **toàn agent** ở 50 capture đồng thời và gây lỗi không có retry cho phiên thứ 2+. | Thêm `CAPMESH_AGENT_MAX_ACTIVE_CAPTURES=256`: đặt `markerSlots.cap = 256` và `outbound.cap = 256 + 256 = 512` (gỡ trần `50` ở cả Mục 5.2 & 5.4). Agent quảng bá `TransportLimits.max_active_captures`, `ListAgents` xuất `active_captures`/`max_active_captures`, server kiểm tra trần trước khi lập lịch; nếu vẫn vượt tại agent thì `Start` fail-fast không chờ với `FAILED("agent_capture_limit")`. Thêm test `A5c`. | Mục 4.1, 4.3, 5.2, 5.3, 5.4, 9 (A5c), 10.2, 11 |
| **`Rv3-34`** | Minor | Ở `TPACKET_V3`, nếu `PollTimeout < BlockTimeout`, lần `ErrTimeout` đầu tiên sau `stopTs` có thể đến trước khi kernel retire block đang chứa các gói `<= stopTs`; cần ghi rõ phạm vi software timestamp. | Chỉ coi ring đã đọc cạn khi nhận `afpacket.ErrTimeout` **VÀ** `time.Since(stopTs) >= BlockTimeout + PollTimeout` (hoặc gặp gói có `Timestamp.UnixNano() > stopTs.UnixNano()`). Ghi chú rõ so sánh `stopTs` áp dụng cho software timestamp của kernel (`CLOCK_REALTIME`), loại trừ hardware NIC timestamp. Thêm biến thể test `A0b` (`PollTimeout=1ms, BlockTimeout=10ms`). | Mục 5.4, 9 (A0b), 10.1 |
| **`Rv3-35`** | Minor | Dùng điều kiện "`r.statuses` đầy quá `2s`" để hủy `controlGenCtx` là quá gắt ở `combined` mode khi server đang backpressure hợp lệ `> 2s` kèm dồn lệnh `Start/Stop` (dẫn tới `StopAll()` giết oan mọi capture). | Tách rời hạn chờ caller (`SendStatus` quá `2s` chỉ trả lỗi cục bộ + ghi metric, **không** hủy `controlGenCtx`) khỏi watchdog chết kết nối (chỉ hủy `controlGenCtx` khi sender không hoàn tất được **bất kỳ** lệnh `Send` nào trong `CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT=30s`). Gộp `RUNNING` (và trạng thái nguồn bị nghẽn) vào cờ pending đánh thức bằng `statusWake` giống `degradedPending`. Thêm test `A1b`. | Mục 4.3, 5.2, 5.4, 9 (A1b), 11 |

---

## 1. Mục tiêu, Phạm vi và Ngoài phạm vi

### 1.1. Mục tiêu kép của Phase 4
1. **Độ tin cậy, không mất đuôi và độ trễ điều khiển có chặn trên:** Giữ `Heartbeat` RTT, `StartCapture`/`StopCapture`, `CaptureStatus` và quá trình đóng phiên (`StopSession` drain) hoạt động đúng hạn ngay cả khi đường dữ liệu chạy `100,000+ pps`, gặp backpressure, blackhole hoặc đứt kết nối dữ liệu thoáng qua; bảo đảm `0` gói bị đánh rơi giữa capture engine và recorder khi dừng phiên bình thường.
2. **Ranh giới kiến trúc cho Phase 6:** Tách rõ vòng đời `Control Generation` khỏi `Data Attachment` (có `audience_boot_id`, `data_endpoint`, `attachment_id`, `data_generation`, one-time ticket và `SourceBarrier`) để Phase 6 nối `ConnectData` sang các Ingest Server riêng mà không phải thay đổi giao thức hay ngữ nghĩa stop/drain.

### 1.2. Phạm vi trong Phase 4 (`4A` + `4B`)
- **Chặng `4A` (trên `combined` stream hiện hữu, thương lượng qua `features`):**
  - Tách thực thi lệnh bất đồng bộ theo `sourceKey` trên Agent và tách goroutine gửi/nhận trên Server.
  - Chuẩn hóa chính sách non-fatal drop (`queue_full`) kèm báo cáo `DEGRADED` → `PARTIAL`.
  - Tách tín hiệu dừng đọc mềm (`StopReading`) khỏi `ctx` hủy cứng ở cả `AFPacket` và `Dumpcap`, kết hợp `kindDrainMarker` trong phần dư dự phòng của `outbound` và điều phối `SessionStopping` có deadline trên Server.
  - Bổ sung `control_generation` fencing khi node đăng ký đè, `HeartbeatAck` đo RTT monotonic, server heartbeat watchdog chống evict nhầm khi nghẽn server, và gRPC keepalive.
- **Chặng `4B` (bổ sung `split` stream `Connect` + `ConnectData`):**
  - Hai trục thương lượng độc lập: **stream mode** (`combined | split`) và **packet encoding** (`v1 | v2`), cộng tập cờ **`features`** cho tương thích lăn.
  - Hỗ trợ dùng chung `grpc.ClientConn` hoặc tách `grpc.ClientConn` riêng cho `ConnectData` (`CAPMESH_AGENT_DATA_SEPARATE_CONN`, chốt mặc định từ đo kiểm TCP stall thực tế).
  - Bảng máy trạng thái tường minh trên cả Agent lẫn Server (`PREPARED`, `READY`, `DATA_DOWN`, `CONTROL_ONLY_DEGRADED`), kèm `DATA_STALL_TIMEOUT` phát hiện blackhole im lặng và chấp nhận `StartCapture` trong cửa sổ `DATA_DOWN`.
  - Đồng bộ hóa dừng nguồn xuyên hai stream bằng cặp `(CaptureStatus STOPPED, SourceBarrier)` song song trên mọi node dưới một hạn `STOP_DRAIN_TIMEOUT` duy nhất.

### 1.3. Ngoài phạm vi (Non-goals)
- Chưa mở nhiều data lane theo interface/queue trên cùng một agent; chưa thay gRPC; chưa có disk spool/replay tại agent; không phát lại các batch đang bay (`in-flight`) khi đứt `ConnectData`.
- Chưa triển khai routing đa Ingest hay PostgreSQL state (`capmesh-server` ở Phase 4 vẫn chạy `replicas=1`; đa Ingest thuộc [`Phase 6`](phase-6-horizontal-scaling-ha-plan.md)).
- Chưa tách luồng `fsync` của local recorder (thuộc [`Phase 5`](phase-5-storage-pipeline-plan.md)).

---

## 2. Phân tích thực trạng mã nguồn `0.3.3` (Căn cứ kỹ thuật)

Đối chiếu trực tiếp mã nguồn `0.3.3` tại commit `119c4c9` xác định **6 nhóm lỗi/điểm nghẽn thực tế**:

| # | Vị trí trong code `0.3.3` | Hiện trạng & Hậu quả thực tế | Giải quyết ở |
| --- | --- | --- | --- |
| **1** | [`grpcclient/agent.go:456-591`](../internal/adapter/grpcclient/agent.go#L456-L591) & [`agent/service.go:64-132`](../internal/application/agent/service.go#L64-L132) | **Chặn đồng bộ & nguy cơ tự deadlock trên Agent:** Một goroutine duy nhất vừa rút `r.statuses`, gửi `outbound`, gửi `heartbeat`, vừa gọi đồng bộ `handle(command)`. `Service.Start()` gọi `ip route get`, `dumpcap -ddd` và `mmap` `64 MiB` chặn đứng heartbeat/batch, rồi gọi `SendStatus("RUNNING")` đẩy vào `r.statuses` trong khi chính goroutine này đang bị chặn không thể đọc `r.statuses` (tự deadlock nếu `r.statuses` đầy). | **Chặng `4A`** |
| **2** | [`afpacket_linux.go:148-159`](../internal/adapter/capture/afpacket_linux.go#L148-L159), [`dumpcap.go:50,169`](../internal/adapter/capture/dumpcap.go#L50), [`agent/service.go:158-161,228`](../internal/application/agent/service.go#L158-L161), [`grpcclient/agent.go:147,459`](../internal/adapter/grpcclient/agent.go#L459-L468), [`session/service.go:258-272`](../internal/application/session/service.go#L258-L272) & [`stream/service.go:271-283`](../internal/application/stream/service.go#L271-L283) | **Chuỗi 6 điểm gây mất gói đuôi khi Stop (ngay cả ở `combined` mode):** (a) Cancel `ctx` làm `AFPacket` và `Dumpcap` vứt bỏ batch đang gom dở; (b) `forwardBatches` thoát ngay trên `<-ctx.Done()` bỏ rơi các batch còn nằm trong kênh `batches`; (c) `SendBatch` từ chối nhận vì `ctx.Err()`; (d) `Connect` ưu tiên đọc `r.statuses` vượt mặt `r.outbound`; (e) `session.Service.Stop()` gọi `CloseSession(id)` ngay lập tức không đợi agent drain; (f) `pipeline.close()` gọi `emitUntil` trước khi đặt `p.closed = true`, hở cửa sổ race với `Publish`. | **Chặng `4A`** & mở rộng **`4B`** |
| **3** | [`agent/service.go:266-277`](../internal/application/agent/service.go#L266-L277) | **Lỗi đầy queue / mất data làm chết luôn source:** Mọi lỗi trả về từ `SendBatch` (kể cả `ErrQueueFull` và `ErrUnavailable`) đều gọi `reportFailed` hủy capture, trái với nguyên tắc bounded queue drop-and-count và làm hỏng cơ chế `DATA_DOWN`. | **Chặng `4A`** & **`4B`** |
| **4** | [`grpcserver/agent_server.go:143-235`](../internal/adapter/grpcserver/agent_server.go#L143-L235) & [`stream/service.go:80-106`](../internal/application/stream/service.go#L80-L106) | **Coupling gửi/nhận trên Server & khóa `sequences` thiếu generation:** Một vòng `select` làm chung cả `stream.Send(command)` lẫn `Unpack + Publish` (tranh chấp `p.mu` với `emitUntil`); khóa `sequences` chưa có `capture_generation` nên báo gap giả khi mở lại cùng source. | **Chặng `4A`** |
| **5** | [`grpcserver/registry.go:37-70`](../internal/adapter/grpcserver/registry.go#L37-L70) & [`grpcserver/auth.go:39-50`](../internal/adapter/grpcserver/auth.go#L39-L50) | **Thiếu fencing, thiếu heartbeat expiry & auth mặc định:** Đăng ký đè cùng `node` không hủy vòng `Connect` cũ đang `publishBatch`; `lastSeenAt` chưa có bộ quét hết hạn hay keepalive; `tokensForMethod` rơi về `AdminToken` cho RPC mới. | **Chặng `4A`** & **`4B`** |
| **6** | [`cmd/capmesh-agent/main.go:257-268`](../cmd/capmesh-agent/main.go#L257-L268) & [`grpcclient/agent.go:410-414`](../internal/adapter/grpcclient/agent.go#L410-L414) | **HOL blocking & `StopAll()` khi lỗi đường data:** Chung 1 stream/TCP socket làm nghẽn control khi đường data bị stall; mọi lỗi `EOF`/reset trên data đều thoát `Connect` và gọi `service.StopAll()`. | **Chặng `4B`** |

---

## 3. Chiến lược 2 Chặng và Cổng Go/No-Go trung gian

```mermaid
flowchart LR
    B0["Baseline 0.3.3 (Combined)"] --> P4A["Chặng 4A: Feature Neg + Async Executor + Non-fatal Drop + Graceful Stop Drain + Fencing/Watchdog"]
    P4A --> G1{"Cổng Đo & Đánh giá 4A"}
    G1 -->|"Đạt correctness (0 tail loss), đo C1a/C1b HOL stall & mở contract Phase 6"| P4B["Chặng 4B: Split Connect + ConnectData + 1-RTT Attach + DATA_DOWN/Stall Watchdog + SourceBarrier"]
    G1 -->|"Chưa đạt ổn định"| FIX["Hiệu chỉnh 4A trước khi mở 4B"]
    P4B --> G2{"Nghiệm thu K8s Phase 4"}
```

### Quy tắc Cổng giữa `4A` và `4B`
1. **Hoàn tất và nghiệm thu `4A` trước khi code `4B`:** Bảo đảm đường `combined` đạt `0` tail loss, không tự deadlock, không evict nhầm và tương thích lăn với `0.3.3`.
2. **Đo tách biệt hai cơ chế HOL trong Harness (`Rv3-04`) để chốt `CAPMESH_AGENT_DATA_SEPARATE_CONN`:**
   - **(C1a) App-level stall:** Server ngừng gọi `stream.Recv()` trên `ConnectData` (chỉ làm đầy cửa sổ HTTP/2 của riêng stream `ConnectData` trong `grpc-go`).
   - **(C1b) Transport-level TCP stall:** Chèn in-process TCP proxy dừng đọc socket hoặc giới hạn băng thông thấp hơn tốc độ phát (`tc tbf`/`netem`), làm đầy TCP send buffer khiến `loopyWriter` dùng chung của `grpc-go` bị chặn.
   - Đo P99 `Heartbeat` RTT ở cả hai kịch bản trên `DATA_SEPARATE_CONN=false` và `true`; **chốt giá trị mặc định của `CAPMESH_AGENT_DATA_SEPARATE_CONN` dựa trên kết quả của (C1b)**.
3. **Ngân sách chi phí ròng của `4B` so với `4A`:** Ở `50k` và `100k pps` không tiêm lỗi, CPU cgroup của agent và server ở `4B` không tăng quá `+5%` so với `4A`, memory nằm trong giới hạn hàng đợi, và capture loss giữ `0.0000%`.

---

## 4. Đặc tả Giao thức (Protobuf) và Cấu hình

### 4.1. Mở rộng Schema `api/capmesh/v1/capture.proto` (Additive, Tương thích ngược)

Giữ nguyên toàn bộ field numbers hiện có của `0.3.3`; bổ sung cờ thương lượng tính năng `features` cho `4A` và RPC `ConnectData` cho `4B` (đã bỏ `DataReadyAck` theo `Rv3-10`/`Rv3-12a` và thêm `data_endpoint` theo `Rv3-13`):

```protobuf
service AgentService {
  rpc Connect(stream AgentMessage) returns (stream AgentCommand);
  // Chặng 4B: luồng dữ liệu tách rời (yêu cầu SharedToken hoặc AgentToken)
  rpc ConnectData(stream DataClientMessage) returns (stream DataServerMessage);
}

message TransportLimits {
  uint32 max_packets = 1;
  uint32 max_payload_bytes = 2;
  uint32 max_encoded_bytes = 3;
  uint32 max_active_captures = 4;            // 4A (Rv3-33): trần capture đồng thời toàn agent (0 = peer 0.3.3 cũ)
}

message AgentInfo {
  string node_name = 1;
  map<string, string> interfaces = 2;
  int64 connected_at_ns = 3;
  int64 last_seen_at_ns = 4;
  string status = 5;
  uint32 active_captures = 6;                // 4A (Rv3-33): số nguồn capture đang hoạt động trên node
  uint32 max_active_captures = 7;            // 4A (Rv3-33): trần capture toàn agent do node quảng bá
}

message RegisterAgent {
  string node_name = 1;
  map<string, string> interfaces = 2;
  repeated string supported_protocols = 3;     // Phase 3: ["v1", "v2"]; rỗng => pre-Phase-3 legacy
  TransportLimits limits = 4;                  // Phase 3
  repeated string supported_stream_modes = 5;  // 4B: ["combined", "split"]; rỗng => ["combined"]
  repeated string features = 6;                // 4A: ["heartbeat_ack", "command_id", "stop_drain_v1"]
}

message TransportNegotiation {
  string protocol = 1;                         // "v1" | "v2"
  TransportLimits limits = 2;
  string stream_mode = 3;                      // 4B: "combined" (mặc định) | "split"
  string server_boot_id = 4;                   // 4A/4B: UUID sinh mỗi lần server khởi động
  uint64 control_generation = 5;               // 4A/4B: epoch đơn điệu trên server cho kết nối này
  DataAttachGrant initial_data_grant = 6;      // 4B: cấp ngay khi stream_mode == "split"
  repeated string accepted_features = 7;       // 4A: giao của features đôi bên hỗ trợ
}

message DataAttachGrant {
  string ticket = 1;                           // Random 128-bit hex, one-time, có TTL (KHÔNG log/metric)
  string audience_boot_id = 2;                 // Phase 4: server_boot_id; Phase 6: boot ID của Ingest đích
  string attachment_id = 3;                    // Phase 4: "node:<node_name>/ctrl:<control_generation>"
  uint64 data_generation = 4;                  // Bắt đầu từ 1, tăng mỗi lần reattach trong cùng attachment
  int64 expires_unix_nano = 5;                 // Mốc hết hạn hiển thị/chẩn đoán (server kiểm tra bằng monotonic)
  string data_endpoint = 6;                    // Phase 6: địa chỉ Ingest đích; Phase 4: "" (= dùng cùng target với Connect)
}

message AgentMessage {
  RegisterAgent register = 1;
  Heartbeat heartbeat = 2;
  CaptureStatus status = 3;
  PacketBatch batch = 4;                       // Bị từ chối trên Connect nếu stream_mode == "split"
  PackedPacketBatch packed_batch = 5;          // Bị từ chối trên Connect nếu stream_mode == "split"
  RequestDataGrant request_data_grant = 6;     // 4B: xin cấp ticket mới khi reattach ConnectData
}

message AgentCommand {
  StartCapture start = 1;
  StopCapture stop = 2;
  TransportNegotiation transport_negotiation = 3;
  HeartbeatAck heartbeat_ack = 4;              // 4A: phản hồi khi đã chốt feature "heartbeat_ack"
  DataAttachGrant data_grant = 5;              // 4B: cấp ticket mới cho RequestDataGrant
}

message Heartbeat {
  int64 timestamp_ns = 1;
  uint64 seq = 2;                              // 4A: khớp HeartbeatAck để đo RTT monotonic tại agent
}

message HeartbeatAck {
  uint64 seq = 1;
}

message StartCapture {
  string session_id = 1;
  string logical_interface = 2;
  string filter = 3;
  uint32 snaplen = 4;
  CaptureSource source = 5;
  string command_id = 6;                       // 4A ("command_id")
  uint64 capture_generation = 7;               // 4A ("command_id"): cấp bởi session.Service theo (session, source)
}

message StopCapture {
  string session_id = 1;
  string source_id = 2;
  string command_id = 3;                       // 4A ("command_id")
  uint64 capture_generation = 4;               // 4A: 0 = dừng mọi generation hiện hành của source/session
}

message StoppedSourceRef {
  string source_id = 1;
  uint64 capture_generation = 2;
}

message CaptureStatus {
  string session_id = 1;
  string node_name = 2;
  // Các giá trị chuẩn: "RUNNING" | "STOPPED" | "FAILED" | "DEGRADED".
  // Peer cũ (0.3.3) chỉ xử lý "FAILED" và bỏ qua các giá trị khác một cách an toàn.
  string state = 3;
  string error = 4;
  string source_id = 5;
  string command_id = 6;                       // 4A: khớp StartCapture/StopCapture tương ứng
  uint64 capture_generation = 7;               // 4A
  bool data_drained = 8;                       // true ở combined khi đã xả hết batch, hoặc khi Stop hủy Start chưa đọc gói
  uint64 dropped_packets = 9;                  // Tổng gói drop TÍCH LŨY từ đầu capture_generation này (idempotent)
  bool data_barrier_aborted = 10;              // 4B: true nếu dừng lúc DATA_DOWN hoặc marker bị hủy theo queue
  repeated StoppedSourceRef stopped_sources = 11; // 4A/4B (Rv3-30): danh sách nguồn thực tế bị dừng khi Stop cấp phiên (source_id="")
}

message RequestDataGrant {
  string attachment_id = 1;
  uint64 previous_data_generation = 2;
  string reason = 3;
}

// --- Các message dành riêng cho RPC ConnectData (Chặng 4B) ---

message DataClientMessage {
  AttachData attach = 1;
  PacketBatch batch = 2;
  PackedPacketBatch packed_batch = 3;
  SourceBarrier barrier = 4;
}

message DataServerMessage {
  DataAccepted accepted = 1;
  SourceBarrierAck barrier_ack = 2;
}

message AttachData {
  string ticket = 1;
  string audience_boot_id = 2;
  string attachment_id = 3;
  uint64 control_generation = 4;
  uint64 data_generation = 5;
  string node_name = 6;
}

message DataAccepted {
  string attachment_id = 1;
  uint64 data_generation = 2;
  TransportLimits limits = 3;
}

message SourceBarrier {
  string session_id = 1;
  string source_id = 2;
  string command_id = 3;
  uint64 capture_generation = 4;
  uint64 data_generation = 5;
  uint64 dropped_packets = 6;                  // Tổng gói drop TÍCH LŨY của capture_generation này
}

message SourceBarrierAck {
  string session_id = 1;
  string source_id = 2;
  string command_id = 3;
  uint64 capture_generation = 4;
}
```

### 4.2. Phân quyền RPC & Ràng buộc kích thước Wire
- **Auth (`internal/adapter/grpcserver/auth.go`):** Thêm `"/capmesh.v1.AgentService/ConnectData"` vào cùng nhánh với `Connect` (`SharedToken`, `AgentToken`). Unit test xác nhận `ViewerToken` bị từ chối (`PermissionDenied`) và thiếu token trả `Unauthenticated`.
- **Giới hạn kích thước:** Sau khi thương lượng `split`, mọi message đến trên `Connect` bị kiểm tra trần `MaxControlMessageBytes = 64 KiB` và từ chối ngay nếu mang `batch`/`packed_batch`. `ConnectData` dùng `MaxEncodedBytes` đã thương lượng của Phase 3 (`~1.25 MiB` mặc định).

### 4.3. Biến môi trường, Cờ cấu hình & Ràng buộc vận hành

```text
# Chặng 4A (áp dụng chung cho cả combined và split)
CAPMESH_AGENT_HEARTBEAT_INTERVAL=10s           # Thay thế hằng số cứng 10s trong grpcclient/agent.go
CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT=30s     # Bắt buộc >= 2.5 * HEARTBEAT_INTERVAL (cũng là ngưỡng non-progress của control sender)
CAPMESH_AGENT_MAX_ACTIVE_CAPTURES=256          # Trần capture đồng thời TOÀN AGENT (khác với maxSourcesPerNode=50 theo từng phiên — Rv3-33)
CAPMESH_AGENT_COMMAND_QUEUE_SIZE=128           # Hàng đợi lệnh bất đồng bộ phía agent
CAPMESH_AGENT_CONTROL_STATUS_QUEUE_SIZE=256    # Hàng đợi status điều khiển phía agent
CAPMESH_AGENT_CONTROL_SEND_TIMEOUT=2s          # Hạn chờ caller của SendStatus (quá hạn chỉ trả lỗi cục bộ, KHÔNG hủy controlGenCtx — Rv3-35)
CAPMESH_AGENT_STOP_FLUSH_TIMEOUT=3s            # Hạn đọc cạn ring (<= stopTs) & rút kênh batches phía agent (< STOP_DRAIN_TIMEOUT)
CAPMESH_SERVER_STOP_DRAIN_TIMEOUT=5s           # Hạn chờ drain song song phía server trước khi CloseSession

# Chặng 4B (tách stream Connect + ConnectData)
CAPMESH_AGENT_STREAM_MODE=combined             # combined (mặc định) | auto | split
CAPMESH_SERVER_SPLIT_STREAM_ENABLED=false      # false (mặc định) | true
CAPMESH_AGENT_DATA_SEPARATE_CONN=false         # false | true (chốt mặc định theo kết quả C1b)
CAPMESH_AGENT_OUTBOUND_QUEUE_SIZE=256          # Dung lượng dataSlots (r.outbound cấp phát = OUTBOUND_QUEUE_SIZE + MAX_ACTIVE_CAPTURES = 512)
CAPMESH_AGENT_STREAM_HANDSHAKE_TIMEOUT=5s      # Hạn hoàn tất AttachData -> DataAccepted
CAPMESH_AGENT_DATA_STALL_TIMEOUT=5s            # Watchdog phát hiện ConnectData treo cứng (0 Send hoàn tất)
CAPMESH_AGENT_DATA_RECOVERY_TIMEOUT=30s        # Tổng thời gian tối đa của một đợt DATA_DOWN
```

- **Ràng buộc vận hành Phase 4 với `CAPMESH_AGENT_DATA_SEPARATE_CONN=true` (`Rv3-13`):** Ở Phase 4 `capmesh-server` chạy đơn bản (`replicas = 1`); nếu triển khai sau một Kubernetes `Service` có `> 1` replica trước khi lên Phase 6, `data_endpoint` rỗng sẽ quay về Service VIP và có thể rơi sang pod khác gây lỗi `wrong_boot`. Tài liệu vận hành và kiểm tra khởi động ghi rõ ràng buộc `replicas = 1` ở Phase 4.

---

## 5. Thiết kế Chặng `4A` — Hardening Toàn diện trên `combined` Mode

### 5.1. Epoch Fencing & Heartbeat Watchdog An toàn trong `AgentRegistry` (`Rv3-07`)
- **Cấp `control_generation` cho mọi kết nối:** Kể cả agent trước Phase 3 (không gửi `supported_protocols`, không nhận `TransportNegotiation` trên wire — xem Mục 6.2), server vẫn cấp `control_generation` nội bộ tăng đơn điệu (`atomic.Uint64`) và gắn `connCtx, cancelConn`.
- **Fencing tức thì khi đăng ký đè cùng `node_name`:**
  1. Đánh dấu `oldConn.revoked.Store(true)` **trước** khi ghi `r.agents[node] = newConn`, nhả lock rồi gọi `oldConn.cancelConn()`.
  2. Mọi lệnh `publishBatch` và `onStatus` kiểm tra `!connection.revoked.Load()`: gói/status trễ từ vòng lặp cũ bị bỏ ngay, không thể lọt vào pipeline của owner mới; `unregister(node, oldConn)` không xóa nhầm `newConn` và không gọi `OnDisconnect`.
- **Watchdog chống evict nhầm dưới tải nghẽn (`Rv3-07`, `Rv3-23`, `Rv3-32`):**
  1. Trong goroutine `stream.Recv()`, ngay khi đọc được message: cập nhật `connection.lastSeenNano.Store(now)`, bật `connection.recvHandoffPending.Store(true)`, đẩy vào `connection.incoming`, rồi **cập nhật lại `connection.lastSeenNano.Store(time.Now().UnixNano())` TRƯỚC khi đặt `connection.recvHandoffPending.Store(false)`**. Thứ tự ghi nguyên tử này bảo đảm sweeper không bao giờ nhìn thấy `!recvHandoffPending` đi kèm mốc `lastSeenNano` cũ sau một đợt kẹt dài trên server.
  2. Goroutine sweeper (mỗi `min(timeout/4, 2s)`) chỉ đánh dấu hết hạn khi **`!connection.recvHandoffPending.Load()` VÀ `len(connection.incoming) == 0` VÀ `now - lastSeen > HEARTBEAT_TIMEOUT`**. Nếu `recvHandoffPending == true` hoặc `len(incoming) > 0`, nút thắt nằm ở phía server đang tiêu thụ chậm — tuyệt đối không evict oan agent.
  3. Bật thêm gRPC keepalive (`ServerParameters{Time: 30s, Timeout: 10s}`, `EnforcementPolicy{MinTime: 5s, PermitWithoutStream: true}`, `ClientParameters{Time: 30s, Timeout: 10s}`).
  4. Nếu peer hỗ trợ `"heartbeat_ack"`, server lưu `seq` vào biến nguyên tử `pendingHeartbeatAck.Store(seq)` rồi gửi tín hiệu không chặn vào `ackWake chan struct{}` (`cap = 1`, `select/default`); sender goroutine thức dậy trên `ackWake`, gọi `Swap(0)` lấy `seq` mới nhất để phát `HeartbeatAck` mà không phá thứ tự hàng đợi lệnh. Agent không nhận được `HeartbeatAck` từ peer cũ sẽ bỏ qua đo RTT chứ không coi là mất kết nối.

### 5.2. Async Command Executor, `capture_generation` & Vòng đời Context trên Agent (`Rv3-08`, `Rv3-09`)
- **Chủ sở hữu `capture_generation` (`Rv3-08`):** `session.Service` trên server giữ bộ đếm tăng đơn điệu trong bộ nhớ cấp phát `capture_generation >= 1` cho mỗi lần khởi chạy `(session_id, source_id)` và truyền kèm trong `ports.AgentCommand` → `StartCapture`/`StopCapture`.
- **Khóa Idempotency, Trần Toàn Agent & Reset khi mất Control (`Rv3-08`, `Rv3-33`):**
  - Phân biệt rõ hai tầng giới hạn: `maxSourcesPerNode = 50` trong `session.Service` chỉ là giới hạn **trong phạm vi một phiên**, còn `CommandExecutor` trên agent quản lý các `sourceKey = (session_id, source_id)` xuyên suốt nhiều phiên đồng thời dưới trần **toàn agent** `CAPMESH_AGENT_MAX_ACTIVE_CAPTURES = 256`.
  - Khóa khử trùng lặp và chống ghi đè ngược là `(session_id, source_id, capture_generation)`: lệnh `StartCapture` trùng generation đang chạy trả thành công idempotent; lệnh có `capture_generation` nhỏ hơn generation đã biết của `sourceKey` bị bỏ qua.
  - Khi `Connect` kết thúc (cùng lúc gọi `service.StopAll()`), **toàn bộ bảng trạng thái `capture_generation` trên agent bắt buộc được xóa sạch (`clear`)** để nếu server khởi động lại và cấp lại từ `capture_generation = 1`, agent vẫn chấp nhận bình thường.
- **Hủy sớm `Start` đang chạy, phân cấp Context, Coalescing Trạng thái & Watchdog Tiến triển Sender (`Rv3-09`, `Rv3-25`, `Rv3-31`, `Rv3-35`):**
  - Mọi capture được tạo với `captureCtx` là con của `controlGenCtx` (không gắn trực tiếp vào `mainCtx` của tiến trình).
  - Nếu `StopCapture` đến khi `StartCapture` của cùng `sourceKey` còn đang kẹt ở `PodInterfaceResolver` hoặc `dumpcap -ddd` (chưa đọc gói nào), executor hủy ngay `startCtx` của lệnh `Start` đó, trả lại ngay `markerSlot` đã cấp, **không gửi `FAILED` cho lệnh `Start`**, mà chỉ gửi duy nhất `CaptureStatus{State: "STOPPED", DataDrained: true, DroppedPackets: 0}` ứng với lệnh `Stop` (ở cả `combined` và `split` đều báo `data_drained = true` để `drainTracker` kết thúc ngay mà không đợi `SourceBarrier`).
  - **Tách hạn chờ caller khỏi điều kiện hủy kết nối (`Rv3-35`):** Mọi lời gọi `SendStatus` trực tiếp đều bị chặn trên bởi `min(callerCtx, CAPMESH_AGENT_CONTROL_SEND_TIMEOUT = 2s)` để không chặn `CommandExecutor`. Nếu hết `2s` mà `r.statuses` vẫn đầy (ví dụ ở `combined` mode khi sender đang bị giữ hợp lệ trong `stream.Send(batch)` do server backpressure), `SendStatus` **không hủy `controlGenCtx`**: trạng thái của `(sourceKey, captureGen)` (đặc biệt là `RUNNING`, cùng cơ chế với `degradedPending` và trạng thái kết thúc nguồn khi kênh đầy) được ghi vào cờ pending trên bảng nguồn kèm tín hiệu không chặn `statusWake chan struct{}` (`cap = 1`) để sender tự gom phát ngay khi thông luồng mà không làm rơi trạng thái.
  - **Watchdog hủy `controlGenCtx` dựa trên tiến triển thực tế của sender (`Rv3-35`):** Chỉ khi đang có thông điệp cần gửi mà sender goroutine không hoàn tất được **bất kỳ** lệnh `stream.Send` nào trong suốt `CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT` (`30s` — thời điểm phía server cũng đã coi kết nối hết hạn), watchdog mới hủy `controlGenCtx` để đóng kết nối và reconnect sạch.

### 5.3. Tách Goroutine Gửi/Nhận trên Server & Sửa Race `pipeline.close()` (`Rv3-02`, `Rv3-03`, `Rv3-10`)
- **Một hàng đợi FIFO duy nhất cho `AgentCommand` có thứ tự & Đường dẫn `CaptureStatusEvent` (`Rv3-10`, `Rv3-26`, `Rv3-32`):**
  - Mọi lệnh có ràng buộc thứ tự (`StartCapture`, `StopCapture`, và `DataAttachGrant` ở `4B`) đi qua **duy nhất một kênh FIFO `connection.commands`**. Riêng `HeartbeatAck` dùng cặp `pendingHeartbeatAck atomic.Uint64` + `ackWake chan struct{}` (`cap = 1`) để đánh thức sender phát xen giữa các message mà không đảo thứ tự lệnh điều khiển.
  - Thay callback `onStatus` 5 chuỗi trong `AgentServer` bằng struct `ports.CaptureStatusEvent` mang đầy đủ `{Node, SessionID, SourceID, State, Error, CommandID, CaptureGeneration, DataDrained, DroppedPackets, DataBarrierAborted, StoppedSources}` chuyển sang `session.Service.CaptureStatus`.
  - **Kiểm tra trần `max_active_captures` trước khi lập lịch & Hiển thị `ListAgents` (`Rv3-33`):** `AgentRegistry` lưu `max_active_captures` từ `RegisterAgent.limits` (`0` ở agent `0.3.3` cũ nghĩa là chưa áp trần mới) và xuất cả `active_captures` lẫn `max_active_captures` ra `ListAgents` (`AgentInfo`). Trước khi tạo phiên mới (hoặc thêm pod trong `reconcile`), `session.Service` kiểm tra tổng số nguồn đang hoạt động/đặt chỗ trên từng node cộng số nguồn mới không vượt `max_active_captures` của node đó, giúp trả lỗi cấu hình/tài nguyên rõ ràng ngay từ đầu thay vì tạo phiên dở dang.
- **Khóa `sequences` có `capture_generation` (`Rv3-03`):** Đổi khóa kiểm tra sequence gap trong `publishBatch` thành `session_id + "/" + source_id + "/" + strconv.FormatUint(captureGen, 10) + "/" + interface_name` để khi mở lại cùng source (sequence engine quay về `1`) không sinh cảnh báo/metric gap giả.
- **Đóng kín khe hở race trong `stream/service.go:pipeline.close()` (`Rv3-02`):**
  1. Khóa `p.mu`, đặt `p.acceptingClosed = true` ngay đầu hàm `close()` để mọi lời gọi `Publish()` đến sau thời điểm này bị từ chối tức thì.
  2. Gọi `emitUntil(time.Time{}, time.Time{}, true)` để xả sạch 100% gói còn trong heap xuống các kênh subscriber/recorder.
  3. Khóa lại `p.mu`, đặt `p.closed = true`, đóng tất cả kênh `subscriber.batches` và `p.done`.

### 5.4. Chính sách Non-fatal Drop Không Chặn, Đọc Cạn Ring tới `stopTs` & Semaphore Đôi cho `outbound` (`Rv3-01`, `Rv3-14`, `Rv3-18`, `Rv3-24`, `Rv3-25`, `Rv3-28`, `Rv3-33`, `Rv3-34`)
- **Non-fatal Drop hoàn toàn không chặn đường nóng (`Rv3-14`, `Rv3-25`):**
  - `Reporter.SendBatch` **tuyệt đối không bao giờ ghi vào `r.statuses`**. Khi không lấy được token dữ liệu (`dataSlots` đầy) hoặc đang ở `DATA_DOWN` (`4B`), `SendBatch` chỉ cộng dồn atomic `droppedPackets` trên state của `(sourceKey, captureGen)`, đánh dấu `degradedPending = true`, kích không chặn kênh `statusWake chan struct{}` (`cap = 1`), ghi metric drop và trả ngay `ports.ErrBatchDropped`.
  - `forwardBatches` nhận `ErrBatchDropped` thì bỏ qua và đọc gói tiếp (không gọi `reportFailed`). Chính **control sender goroutine** thức dậy từ `statusWake`, quét các nguồn có cờ pending (`runningPending`, `degradedPending`, ...) để phát `CaptureStatus` tương ứng (với `DEGRADED` kèm `DroppedPackets: cumDrops`, idempotent vì `dropped_packets` là tích lũy).
  - Lỗi `invalid_metadata` và `encode_error` giữ nguyên là **fatal** cho riêng `captureGen` đó (`FAILED`).
- **Tách `StopReading` đọc cạn Ring tới `stopTs` và `ctx` hủy cứng (`Rv3-01`, `Rv3-28`, `Rv3-34`):**
  - Thêm trường tùy chọn `StopReading <-chan struct{}` vào `ports.CaptureRequest` (`nil` giữ hành vi cũ cho test hiện hữu).
  - **`AFPacket` (`afpacket_linux.go`):** Khi `StopReading` đóng, `captureLoop` ghi nhận ngay `stopTs := time.Now()` (`stopTsUnixNano := stopTs.UnixNano()`), tiếp tục đọc khỏi ring (trong giới hạn `CAPMESH_AGENT_STOP_FLUSH_TIMEOUT = 3s`) cho tới khi nhận `afpacket.ErrTimeout` **VÀ `time.Since(stopTs) >= a.Config.BlockTimeout + a.Config.PollTimeout`** *(bảo đảm mọi block `TPACKET_V3` chưa đầy chứa gói `<= stopTs` đều đã kịp retire sang userspace ngay cả khi cấu hình `PollTimeout < BlockTimeout` — `Rv3-34`)*, **hoặc** gặp gói có `captureInfo.Timestamp.UnixNano() > stopTsUnixNano` (chỉ thu nhận các gói `<= stopTs`, không để lưu lượng mới sau lúc bấm Stop kéo dài vòng đọc), sau đó gọi `flush("stop")` đẩy nốt batch dở vào `batches` rồi đóng kênh và thoát `nil`. *(Ghi chú phạm vi: phép so sánh với `stopTs` dựa trên software timestamp mặc định của nhân Linux theo `CLOCK_REALTIME`; chế độ hardware NIC timestamp nằm ngoài phạm vi Phase 4.)*
  - **`Dumpcap` (`dumpcap.go`):** Khi `StopReading` đóng, gửi `SIGINT` cho tiến trình `dumpcap` để flush stdout tới `io.EOF` trong khi `ctx` vẫn sống cho `batchCapturedPackets` thực hiện `flush("capture_end")`.
- **Cặp Semaphore `dataSlots` + `markerSlots` theo Trần Toàn Agent (`Rv3-24`, `Rv3-33`):**
  - Cấp phát `r.outbound` với `cap = OUTBOUND_QUEUE_SIZE + MAX_ACTIVE_CAPTURES` (`256 + 256 = 512`; phần dư chỉ giữ descriptor marker nhỏ nên chi phí RAM không đáng kể), đi kèm hai kênh semaphore độc lập:
    1. `dataSlots chan struct{}` (`cap = OUTBOUND_QUEUE_SIZE = 256`): `SendBatch` phải chiếm được 1 `dataSlot` bằng `select/default` không chặn **trước** khi đẩy `kindBatch` vào `r.outbound`; sender trả `<-r.dataSlots` ngay khi rút `kindBatch` ra (triệt tiêu hoàn toàn race TOCTOU giữa nhiều producer).
    2. `markerSlots chan struct{}` (`cap = CAPMESH_AGENT_MAX_ACTIVE_CAPTURES = 256`): mỗi `capture_generation` mới phải chiếm trước **1 `markerSlot` không chặn (`select/default`) ngay tại thời điểm `Start`**. Nếu cả `256` slot đều đang bận, `Start` **fail-fast ngay lập tức (không chờ)** với `CaptureStatus{State: "FAILED", Error: "agent_capture_limit"}` (lỗi vượt trần rõ ràng, không retry; thực tế đã được server chặn sớm nhờ kiểm tra `RegisterAgent.limits.max_active_captures`). Slot này được dùng đúng 1 lần để đẩy `kindDrainMarker` vào `r.outbound` sau khi `forwardBatches` rút cạn `batches`, và chỉ được trả lại `<-r.markerSlots` khi sender đã rút `kindDrainMarker` ra xử lý (hoặc trả ngay nếu `Start` lỗi/bị hủy trước khi chạy).
  - Khi hủy hàng đợi `r.outbound` (do chuyển sang `DATA_DOWN` hoặc đứt kết nối), vòng xả hủy kiểm tra từng phần tử: nếu là `kindBatch` thì trả `dataSlot` và đếm `generation_discard`; nếu là `kindDrainMarker` thì trả `markerSlot` và **phát ngay `CaptureStatus(STOPPED, data_barrier_aborted=true)`** qua đường control để server kết thúc drain ngay lập tức thay vì chờ `5s`.

---

## 6. Thiết kế Chặng `4B` — Giao thức Split Stream (`Connect` + `ConnectData`)

### 6.1. Thiết lập Cặp Stream & Handshake 1-RTT trên `ConnectData` (`Rv3-10`, `Rv3-12`)

Bỏ hoàn toàn cả `ReadyConfirm` lẫn `DataReadyAck`: việc sẵn sàng gửi/nhận dữ liệu được khóa trực tiếp bằng trạng thái bảng `prepared` trên Server và thông điệp `DataAccepted(data_gen)` ngay trên đầu luồng `ConnectData`.

```mermaid
sequenceDiagram
    participant A as Agent (Control + Data Sup)
    participant S as Server (AgentServer + Registry)

    A->>S: Connect: RegisterAgent(protocols=[v2,v1], modes=[split,combined], features=[...])
    Note over S: Lưu vào bảng riêng preparedConns (CHƯA vào r.agents, ConnectedNodes/Send không thấy)<br/>Sinh one-time ticket (TTL=5s, boot_id, ctrl_gen=G, data_gen=1)
    S->>A: Connect: TransportNegotiation(protocol=v2, mode=split, accepted_features=[...], grant={ticket, data_gen=1})
    A->>S: ConnectData: AttachData(ticket, boot_id, attachment_id, ctrl_gen=G, data_gen=1)
    Note over S: 1. Xác thực & hủy one-time ticket, gắn stream vào attachment (state = READY)<br/>2. Gửi đồng bộ DataAccepted(1) trên ConnectData<br/>3. Đưa kết nối vào r.agents[node] & gọi OnConnect(node)
    S->>A: ConnectData: DataAccepted(attachment_id, data_gen=1, limits)
    Note over A: ConnectData nhận DataAccepted(1) -> Bắt đầu vòng đọc r.outbound gửi batch lên ConnectData
```

- **Chứng minh không có race (cả attach đầu và reattach):**
  - *Phía Server:* Kết nối chỉ xuất hiện trong `r.agents` (cho phép `CreateSession`/`OnConnect` xếp `StartCapture`) **sau khi** server đã gắn xong `ConnectData` và gửi `DataAccepted(1)` trước khi bước vào vòng `ConnectData.Recv()`.
  - *Phía Agent:* Kể cả khi `StartCapture` trên `Connect` đến tới Agent sớm hơn `DataAccepted(1)` trên `ConnectData` vài mili-giây, capture chỉ đẩy batch vào `r.outbound`; goroutine `ConnectData` bắt buộc phải đọc xong `DataAccepted(gen)` trên chính stream đó rồi mới bắt đầu rút `r.outbound` để gọi `Send`. Khi reattach (`data_gen = N+1`), quy tắc tương tự bảo đảm không một gói nào đi lên stream mới trước khi server đã fence xong `data_gen <= N` và phát `DataAccepted(N+1)`.
- **Định nghĩa điểm đo thời gian Handshake (`Rv3-12`):** Metric `capmesh_agent_data_attach_duration_seconds` và hạn `CAPMESH_AGENT_STREAM_HANDSHAKE_TIMEOUT` (`5s`) được đo thống nhất tại Agent bằng monotonic clock tính từ lúc bắt đầu mở `ConnectData` (bao gồm dial TLS nếu `DATA_SEPARATE_CONN=true`) tới khi nhận xong `DataAccepted` (`1 RTT` ứng dụng trên `ConnectData` khi chung kết nối).

### 6.2. Ma trận Tương thích & Rolling Upgrade (`Rv3-05`)

| Phiên bản Agent | Cấu hình Agent | Phiên bản & Cấu hình Server | Kết quả `protocol` / `stream_mode` / `accepted_features` |
| --- | --- | --- | --- |
| Pre-Phase-3 (`0.3.1`) | Legacy (`supported_protocols=[]`) | Server `Phase 4` (bất kỳ) | Server **không gửi** `TransportNegotiation`; khóa `v1` + `combined` + `features=[]`, cấp `control_generation` nội bộ để fence |
| `0.3.2` / `0.3.3` | `auto` / `v1` (`features=[]`) | Server `Phase 4` (bất kỳ) | `v2` (hoặc `v1`) + `combined` + `accepted_features=[]`; khi Stop dùng grace `200ms` (`legacy_no_drain`, không đánh `PARTIAL` giả) |
| `Phase 4` | `combined` hoặc `auto` | Server `0.3.3` | `v2` (hoặc `v1`) + `combined` + `accepted_features=[]`; Agent tắt chờ `HeartbeatAck` và dùng đường gửi `STOPPED` tương thích |
| `Phase 4` | `combined` (mặc định) | Server `Phase 4` (`split=false/true`) | `v2`/`v1` + **`combined`** + `["heartbeat_ack","command_id","stop_drain_v1"]` |
| `Phase 4` | `auto` | Server `Phase 4` (`split=false`) | `v2`/`v1` + **`combined`** + đủ `accepted_features` |
| `Phase 4` | `auto` | Server `Phase 4` (`split=true`) | `v2`/`v1` + **`split`** + đủ `accepted_features` |
| `Phase 4` | `split` (strict) | Server `Phase 4` (`split=true`) | `v2`/`v1` + **`split`** + đủ `accepted_features` |
| `Phase 4` | `split` (strict) | Server `0.3.3` hoặc `split=false` | **Lỗi cấu hình rõ ràng (`FailedPrecondition`), đóng kết nối, không bắt gói** |

### 6.3. Hợp đồng `Audience / Attachment` chuẩn bị cho Phase 6 (`Rv3-13`)

| Trường trong `DataAttachGrant` | Giá trị ở Phase 4 (`replicas=1`) | Cách mở rộng ở Phase 6 (Multi-Ingest) |
| --- | --- | --- |
| `control_generation` | Số nguyên đơn điệu trên server hiện tại | Cộng thêm `control_term` bền vững từ PostgreSQL |
| `audience_boot_id` | `server_boot_id` của chính `capmesh-server` | `boot_id` của Ingest Server được phân quyền nhận session |
| `data_endpoint` | `""` (Agent tự nối về cùng địa chỉ `Connect`) | `"ingest-2.capmesh.svc:18443"` (Agent dial `dataConn` tới đúng Ingest đích) |
| `attachment_id` | `"node:<node>/ctrl:<ctrl_gen>"` | `"session:<sid>/node:<node>"` |
| `data_generation` | Đơn điệu riêng bên trong `attachment_id` đó | Đơn điệu riêng theo từng `attachment_id` |

### 6.4. Máy Trạng thái Phía Agent & Phía Server (`Rv3-15`, `Rv3-16`, `Rv3-17`)

#### A. Bảng Máy Trạng thái phía Agent (`AgentSupervisor`)

| Trạng thái | Ý nghĩa vận hành | Điều kiện chuyển trạng thái |
| --- | --- | --- |
| `DISCONNECTED` | Chưa có `Connect` | Dial & gửi `RegisterAgent` → `NEGOTIATING` |
| `NEGOTIATING` | Đang chờ `TransportNegotiation` (hoặc lệnh đầu tiên từ server pre-Phase-3) | Chốt `combined` → `READY_COMBINED`<br>Chốt `split` + `grant` → `PREPARED_SPLIT`<br>Timeout / lỗi → `DISCONNECTED` |
| `READY_COMBINED` | Chạy 1 luồng (có đủ hardening `4A`) | Lỗi stream / hủy ctx → `StopAll()` + xóa bảng `capture_generation` → `DISCONNECTED` |
| `PREPARED_SPLIT` | Đã có `Connect`, đang mở `ConnectData(gen=1)` | Nhận `DataAccepted(1)` trong `5s` → `READY_SPLIT`<br>Quá `HANDSHAKE_TIMEOUT` / lỗi auth / wire → đóng `Connect` → `DISCONNECTED` |
| `READY_SPLIT` | Cả `Connect` và `ConnectData` khỏe | `ConnectData` gặp `EOF`/lỗi mạng transient **HOẶC** chạm `DATA_STALL_TIMEOUT` (`5s` không hoàn tất nổi 1 lệnh `Send` khi đang có batch cần gửi) → hủy `ConnectData` hiện tại, khởi động `recoveryDeadline = now + 30s`, vào **`DATA_DOWN`**<br>Đứt `Connect` hoặc lỗi protocol/auth terminal → `StopAll()` → `DISCONNECTED` |
| `DATA_DOWN` | `Connect` sống; capture hiện hữu **và `StartCapture` mới đều được chấp nhận chạy** (`Rv3-17a`), các batch sinh ra bị drop có đếm (`data_down`) và phát `DEGRADED` | Đúng 1 worker backoff (`200ms..5s`) gửi `RequestDataGrant` → `AttachData(gen+1)` → nhận `DataAccepted(gen+1)` trước `recoveryDeadline` → xóa `recoveryDeadline`, về **`READY_SPLIT`** (giữ nguyên `capture_generation` & `sequence` của các source đang chạy)<br>Quá `recoveryDeadline` (`30s`, **không** reset khi chỉ mới nhận ticket) → dừng mọi source đang chạy với `FAILED("data_recovery_timeout")`, sang **`CONTROL_ONLY_DEGRADED`** |
| `CONTROL_ONLY_DEGRADED` | Đã quá `30s` mất đường data; `Connect` vẫn sống để báo cáo/nhận `Stop`, từ chối `StartCapture` mới ngay lập tức với `FAILED("data_unavailable")`; worker nền vẫn thử reattach thưa (`5s`) | Khi một lượt reattach nền nhận được `DataAccepted(gen+k)` thành công → quay lại **`READY_SPLIT`**<br>Đứt `Connect` → `DISCONNECTED` |

#### B. Bảng Máy Trạng thái Attachment phía Server (`AgentRegistry` + `AgentServer` — `Rv3-16`)

| Trạng thái trên Server | Trong `ConnectedAgents()` (`ListAgents`) | Trong `CaptureReadyNodes()` (lập lịch phiên mới / `OnConnect`) | Hành vi khi chuyển trạng thái & Xử lý lỗi |
| --- | :---: | :---: | --- |
| `PREPARED` | Không (nằm ở `preparedConns` tối đa `256`) | **Không** | Đang chờ `AttachData(1)`; quá `5s` hoặc đứt `Connect` → hủy ticket & xóa khỏi `preparedConns`. |
| `READY` | Có (`status="READY"` hoặc `"READY_COMBINED"`) | **Có** | Cả control & data sẵn sàng; khi vừa từ `PREPARED` sang `READY` mới gọi `OnConnect(node)` đúng 1 lần. |
| `DATA_DOWN` | Có (`status="DATA_DOWN"`) | **Có** *(theo `Rv3-17a`: vẫn nhận `StartCapture` trong cửa sổ `< 30s`)* | Vào khi `ConnectData(gen)` trả `EOF`/error (nếu `current_gen == gen`): server **lập tức gọi `MarkIncomplete(sid, "data_stream_eof")`** cho mọi phiên đang có nguồn chạy trên node này và đặt hẹn giờ `35s` (`DATA_RECOVERY_TIMEOUT + 5s`). Nếu `AttachData(gen+1)` thành công → về `READY` (không gọi lại `OnConnect`). |
| `CONTROL_ONLY_DEGRADED` | Có (`status="CONTROL_ONLY_DEGRADED"`) | **Không** *(loại khỏi lập lịch phiên mới)* | Vào khi hẹn giờ `35s` phía server nổ hoặc nhận `FAILED("data_recovery_timeout")` từ agent; thoát về `READY` nếu sau đó `AttachData` thành công (và lúc đó gọi lại `reconcileRecovered` cho các phiên continuous/following đang chờ). |
| `CLOSED` / `FENCED` | Không | **Không** | Đứt `Connect`, quá `HEARTBEAT_TIMEOUT`, hoặc bị kết nối mới cùng `node` fence → hủy mọi ticket/`ConnectData` con và bắn `OnDisconnect` (nếu chưa có owner mới thay thế). |

- **Phạm vi map `sequences` & Quan hệ với gói đang bay (`Rv3-16`, `Rv3-27`, `Rv3-32b`):**
  - Map `sequences` đặt trên đối tượng kết nối của `control_generation`, dùng khóa `session_id/source_id/capture_generation/interface`. Khi `ConnectData` reattach từ `DATA_DOWN → READY`, tổng sequence gap mà server quan sát thỏa bất đẳng thức **`serverSequenceGap >= agentDroppedPackets`** (vì các batch đã qua `stream.Send` nhưng còn kẹt trong bộ đệm HTTP2/TCP lúc đứt stream hoặc bị fence ở `data_gen` cũ sẽ mất trên đường truyền mà agent không biết; phần chênh `serverSequenceGap - agentDroppedPackets` được ghi vào metric `capmesh_server_estimated_inflight_lost_packets_total` để quan sát).
  - Việc gọi `MarkIncomplete(sid, "data_stream_eof")` ngay khi `ConnectData` `EOF` là quyết định bảo thủ có chủ đích: mã lý do `"data_stream_eof"` biểu thị *"có khả năng thiếu gói in-flight khi đứt luồng data"*, tách biệt rõ trong `metadata.json` với các lý do chắc chắn đã mất gói (`"agent_drop"`, `"drain_timeout"`).
- **Phân biệt Backpressure chậm vs Stalled/Blackhole (`Rv3-15`):** Nếu server đọc chậm (ví dụ chỉ tiêu thụ được vài batch mỗi giây), lệnh `stream.Send` trên `ConnectData` vẫn hoàn tất định kỳ `< 5s` → `lastSendProgress` vẫn nhích lên, agent giữ `READY_SPLIT` và chỉ drop gói quá tải ở đầu vào `outbound` (`queue_full`) chứ **không** reattach oan. Chỉ khi đang kẹt trong `Send` suốt `5s` tròn không xong nổi 1 frame nào (TCP blackhole hoặc đối tác chết cứng) thì watchdog mới cắt `ConnectData` đưa vào `DATA_DOWN`.

---

## 7. Đóng Phiên, Drain Song Song và `SourceBarrier` (`Rv3-01`, `Rv3-18`, `Rv3-19`, `Rv3-20`)

### 7.1. Sơ đồ Tuần tự Đóng Phiên Chuẩn (`0` Tail Loss)

```mermaid
sequenceDiagram
    participant C as Client / TTL Timer
    participant SS as Server (Session + DrainTracker)
    participant A as Agent (Executor + Engine + Sender)

    C->>SS: StopSession(session_id)
    Note over SS: 1. Persist desired_state=STOPPED, chuyển SessionStopping<br/>2. Đăng ký drainTracker SONG SONG cho mọi active source (chung 1 deadline 5s)<br/>3. Gửi StopCapture tới các node (nếu Send lỗi -> đánh dấu source lỗi ngay, không đợi 5s)
    SS->>A: Connect: StopCapture(session_id, source_id, cmd_id, cap_gen)
    Note over A: 1. Đóng StopReading -> Engine đọc cạn ring <= stopTs, flush("stop") & đóng kênh batches<br/>2. forwardBatches rút cạn batches vào outbound (tối đa 3s)<br/>3. Đẩy kindDrainMarker bằng markerSlot đã cấp từ Start (đúng sau batch cuối)
    alt Peer Combined có "stop_drain_v1" (4A)
        A->>SS: Connect (từ outbound): [Các PacketBatch cuối...] -> CaptureStatus(STOPPED, data_drained=true, dropped)
    else Peer Split (4B)
        par Đi song song trên 2 stream
            A->>SS: Connect (từ statuses): CaptureStatus(STOPPED, data_drained=false, dropped, barrier_aborted?)
            A->>SS: ConnectData (từ outbound): [Các PacketBatch cuối...] -> SourceBarrier(cmd_id, cap_gen, dropped)
        end
        SS-->>A: ConnectData: SourceBarrierAck(cmd_id, cap_gen) (Agent giải phóng inflightBarrier)
    else Peer Legacy 0.3.3 (không có "stop_drain_v1")
        Note over SS: Chờ grace ngắn 200ms rồi hoàn tất (outcome="legacy_no_drain", không đánh PARTIAL giả)
    end
    Note over SS: Khi mọi source hoàn tất (hoặc chạm chung 5s deadline):<br/>1. Nếu có bất kỳ dropped > 0, Send lỗi, barrier_aborted hoặc timeout:<br/>   gọi RecordingIntegrityMarker.MarkIncomplete(session_id, reason) TRƯỚC<br/>2. Gọi packets.CloseSession(session_id) (chặn Publish mới -> flush cạn heap -> đóng kênh)<br/>3. Chuyển SessionStopped
    SS->>C: Trả CaptureSession(status=STOPPED, message=...)
```

### 7.2. Các Quy tắc Chi tiết cho Stop & Drain (`Rv3-11`, `Rv3-18`, `Rv3-19`, `Rv3-26`, `Rv3-30`)
1. **Không bao giờ đi qua `r.statuses` đối với `STOPPED(data_drained=true)` ở `combined` (`Rv3-18`):** Ở `combined` mode, thông điệp `CaptureStatus(STOPPED, data_drained=true)` bắt buộc được phát bởi sender goroutine khi rút tới `kindDrainMarker` trong `r.outbound`.
2. **Đối chiếu chặt `capture_generation` & Hỗ trợ Stop cấp Phiên sau Restore (`Rv3-26`, `Rv3-30`):**
   - `drainTracker` trên `session.Service` nhận `ports.CaptureStatusEvent` và `SourceBarrier`, chỉ khớp hoàn tất khi `capture_generation` trùng với thế hệ đang dừng (status trễ của thế hệ cũ bị bỏ qua).
   - Khi dừng phiên vừa khôi phục mà server chưa có danh sách nguồn chi tiết (`runtime == nil`, gửi `StopCapture(session_id, source_id="", capture_generation=0)` theo từng node): agent dừng toàn bộ `K` nguồn đang chạy của phiên đó (mỗi nguồn vẫn đẩy `kindDrainMarker`/`SourceBarrier` bằng `markerSlot` sẵn có của chính nó) và gửi thêm 1 `CaptureStatus{SessionId: sid, SourceId: "", State: "STOPPED", StoppedSources: [(s_1, gen_1)..(s_K, gen_K)]}` để `drainTracker` chuyển mục tiêu chờ của node đó thành đúng tập `K` cặp `(s_i, gen_i)` (nếu `K == 0`, trả `data_drained=true` và hoàn tất ngay cho node đó mà không tốn slot marker nào).
3. **Dừng nhanh khi `DATA_DOWN`, hủy `outbound` hoặc lỗi `Send` (`Rv3-11`, `Rv3-24`):** Nếu dừng lúc đang `DATA_DOWN`, hoặc `kindDrainMarker` đã xếp vào `outbound` bị hủy khi rớt sang `DATA_DOWN`, agent phát `CaptureStatus(STOPPED, data_barrier_aborted=true)` trên `Connect`; `drainTracker` kết thúc chờ cho nguồn đó ngay lập tức và gọi `MarkIncomplete`. Tương tự nếu `s.agents.Send(..., stop)` trả lỗi ngay trên server.
4. **Vai trò của `SourceBarrierAck` (`Rv3-19a`):** Server phát `SourceBarrierAck` ngay sau khi đã `Publish` toàn bộ batch đi trước `SourceBarrier` và cập nhật `drainTracker`. Agent giữ `inflightBarriers`: khi pod nhận `SIGTERM`, vòng tắt graceful chờ tối đa `min(shutdownTimeout, STOP_DRAIN_TIMEOUT)` tới khi `inflightBarriers == 0` trước khi đóng kết nối.
5. **Song song hóa đa node, TTL-expiry & Deadline phía Client (`Rv3-19b,c`):** Mọi nguồn trên nhiều node dùng chung **1 `context.WithTimeout(..., STOP_DRAIN_TIMEOUT = 5s)`**; đường TTL-expiry đi qua cùng hàm `Stop(...)`; client/CLI nâng timeout `StopSession` lên `max(rpcTimeout, STOP_DRAIN_TIMEOUT + 5s)`.

### 7.3. Giao tiếp Không Phá Vỡ với `recording.Manager` & Cờ `drain_verified` (`Rv3-20`, `Rv3-29`)
- **Không sửa chữ ký `ports.CaptureRecorder`** để giữ tương thích 100% với mọi mock/test hiện có. Khai báo thêm interface tùy chọn trong [`internal/core/ports/ports.go`](../internal/core/ports/ports.go):
  ```go
  type RecordingIntegrityMarker interface {
      MarkIncomplete(sessionID string, reason string)
      SetDrainVerified(sessionID string, verified bool, note string)
  }
  ```
- Bổ sung hai trường vào `metadata.json` của recording: `drain_verified` (`bool`) và `drain_note` (`string, omitempty`):
  - Khi tất cả các nguồn của phiên đều hoàn tất `stop_drain_v1` / `SourceBarrier` không lỗi và `dropped == 0`: ghi `Status = "COMPLETED"`, `drain_verified = true`.
  - Khi phiên có agent cũ `0.3.3` không hỗ trợ `"stop_drain_v1"` (và không phát hiện lỗi khác): giữ `Status = "COMPLETED"` (không đánh `PARTIAL` giả) nhưng ghi **`drain_verified = false, drain_note = "legacy_agent_no_drain"`** để phân biệt minh bạch với bản đã kiểm chứng `0` tail loss (`Rv3-29`).
- Mọi lời gọi `MarkIncomplete` và `SetDrainVerified` trong `session.Service` **bắt buộc thực hiện TRƯỚC `s.packets.CloseSession(id)`**.

---

## 8. Quan sát (Metrics) & Quy tắc Bảo vệ Cardinality

Tuyệt đối không đưa `node_name`, `session_id`, `source_id`, `command_id`, `attachment_id` hay `ticket` vào label Prometheus:

- **Agent (`capmesh_agent_*`):**
  - `capmesh_agent_stream_state{stream="control|data", mode="combined|split"}` (gauge `0/1`)
  - `capmesh_agent_data_attach_duration_seconds` (histogram: từ lúc mở `ConnectData` tới khi nhận `DataAccepted`)
  - `capmesh_agent_data_down_transitions_total{reason="eof|rpc_error|stall_timeout"}` & `capmesh_agent_data_recovery_duration_seconds`
  - `capmesh_agent_heartbeat_rtt_seconds{mode}` (histogram monotonic từ `Heartbeat.seq` → `HeartbeatAck.seq`)
  - `capmesh_agent_active_captures` (gauge số nguồn đang giữ slot capture trên agent)
  - `capmesh_agent_command_queue_depth` & `capmesh_agent_command_exec_duration_seconds{kind="start|stop"}`
  - `capmesh_agent_control_status_coalesced_total` (bộ đếm số lần trạng thái điều khiển được gộp qua `statusWake` khi `r.statuses` đầy tạm thời)
  - `capmesh_agent_outbound_drops_by_reason_total{reason="queue_full|data_down|generation_discard|source_failed|invalid_metadata|encode_error|inflight_send_error"}`
- **Server (`capmesh_server_*`):**
  - `capmesh_server_agent_heartbeat_expirations_total` & `capmesh_server_agent_fenced_connections_total`
  - `capmesh_server_data_attach_total{result="accepted|invalid_ticket|expired|wrong_boot|fenced|limit_exceeded"}`
  - `capmesh_server_command_roundtrip_seconds{kind="start|stop", mode}`
  - `capmesh_server_stop_drain_duration_seconds{mode, outcome="complete|timeout|aborted|send_failed|legacy_no_drain"}`
  - `capmesh_server_sessions_degraded_total{reason="data_down|data_stream_eof|agent_drop|drain_timeout|agent_disconnect"}`
  - `capmesh_server_estimated_inflight_lost_packets_total` (phần chênh `serverSequenceGap - agentDroppedPackets` khi reattach `ConnectData` — `Rv3-27`)

---

## 9. Ma trận Kiểm thử Bắt buộc (`Rv3-21`)

### Nhóm A — Chặng `4A` (Engine Flush, Non-fatal Drop, Async Executor, Fencing, Watchdog & Combined Drain)
- [x] **A0 & A0b (Graceful engine tail flush up to `stopTs` & `TPACKET_V3` block retire — `Rv3-01`, `Rv3-28`, `Rv3-34`):** (A0) Kiểm thử cả `AFPacket` và `Dumpcap` khi trong ring/pipe còn gói có `timestamp <= stopTs` và batch gom dở: đóng `StopReading` đọc cạn các gói `<= stopTs` (`flush("stop")`), `0` gói `<= stopTs` bị mất; (A0b) biến thể `AFPacket` với **`PollTimeout = 1ms`, `BlockTimeout = 15ms`** xác nhận vòng đọc chờ đủ `BlockTimeout + PollTimeout` trước khi thoát trên `ErrTimeout`, không làm rơi gói trong block chưa retire. *(Đã xác minh trực tiếp trên Linux kernel `4.18.0-553.el8_10.x86_64`, `9/9 PASS`.)*
- [x] **A1 & A1b (Non-blocking `DEGRADED`, `statusWake` coalescing & sender progress watchdog — `Rv3-14`, `Rv3-25`, `Rv3-35`):** (A1) `SendBatch` không bao giờ chạm `r.statuses`, `statusWake` gom phát `RUNNING`/`DEGRADED` khi thông luồng, và nếu sender chết cứng `0` `Send` suốt `HEARTBEAT_TIMEOUT` (`30s`) thì hủy `controlGenCtx` reconnect sạch; (A1b) ở `combined` mode, giả lập **server backpressure `10s` kèm dồn `300` lệnh `Start/Stop`** → `CommandExecutor` không kẹt, agent **`0` lần hủy `controlGenCtx` / reconnect**, trạng thái cuối cùng hội tụ đầy đủ sau khi hết nghẽn.
- [x] **A2 (Slow startup & early cancel clean `STOPPED` — `Rv3-31`):** Giả lập `PodInterfaceResolver` / `dumpcap -ddd` tốn `3s`: `Heartbeat` RTT vẫn `< 50ms`; gửi `StopCapture` hủy ngay `StartCapture`, trả lại `markerSlot`, **không** phát `FAILED` mà chỉ phát `STOPPED(data_drained=true, dropped_packets=0)`.
- [x] **A3 (Duplicate node fencing & `capture_generation` reset — `Rv3-08`):** `Connect #2` cùng `node` cắt ngay `Connect #1`, chặn sạch gói trễ từ `#1`, không bắn `OnDisconnect` giả; khi agent mất `Connect` rồi nối vào server mới cấp lại `capture_generation=1`, lệnh được nhận bình thường.
- [x] **A4a & A4b (Heartbeat expiry & `recvHandoffPending` anti-false-eviction — `Rv3-07`, `Rv3-23`):** (A4a) Agent im lặng hoàn toàn quá `30s` bị fence đúng hạn; (A4b) Server dừng tiêu thụ kênh unbuffered `incoming` suốt `40s` trong khi agent vẫn gửi đều → `recvHandoffPending == true` và cập nhật kép `lastSeenNano` bảo vệ agent **không bị evict nhầm** cả trong lúc kẹt lẫn ngay khi vừa nhả ra.
- [x] **A5, A5b & A5c (Dual-semaphore `dataSlots`/`markerSlots`, multi-session cap & `pipeline.close` race — `Rv3-02`, `Rv3-18`, `Rv3-24`, `Rv3-33`):** (A5) `outbound` đầy `256` batch rồi gọi `StopSession` nhận đủ 100% gói; (A5b) **50 goroutine producer ghi đồng thời khi `dataSlots` ở mức `255/256`**, kết hợp lặp `Start → Stop` liên tục dưới backpressure — xác nhận không bao giờ tràn vào phần dư `markerSlots` (`cap=256`) và không rớt marker; (A5c) **`3` phiên × `30` source (`90` capture đồng thời) trên cùng một node đều chạy thành công**, nguồn thứ `MAX_ACTIVE_CAPTURES + 1` nhận ngay `FAILED("agent_capture_limit")` (kèm kiểm chứng server pre-check theo `RegisterAgent.limits.max_active_captures` và hiển thị `active_captures` trên `ListAgents`).
- [x] **A6 (Mixed-version rolling upgrade & `drain_verified=false` — `Rv3-05`, `Rv3-29`):** Server `4A` + Agent `0.3.3` dừng phiên trong `< 300ms` (`legacy_no_drain`), giữ `COMPLETED` nhưng ghi `drain_verified=false, drain_note="legacy_agent_no_drain"`; Agent `4A` + Server `0.3.3` chạy ổn định không báo lỗi thiếu `HeartbeatAck`.

### Nhóm B — Chặng `4B` (Compatibility Matrix, Handshake 1-RTT, Auth & Security)
- [x] **B1 (Explicit compatibility matrix — `8` tổ hợp cụ thể của Mục 6.2):** Test tự động chạy đủ cả 8 hàng của bảng Mục 6.2 cho cả `v1` và `v2`; xác nhận đổi `stream_mode` không làm đổi ngầm `protocol`.
- [x] **B2 (Auth interceptor):** `ConnectData` cho phép `AgentToken`/`SharedToken`, chặn `ViewerToken` và không token.
- [x] **B3 (Handshake & FIFO command race — `Rv3-10`, `Rv3-12`):** Ép `AttachData`/`DataAccepted`, `OnConnect` và `CreateSession` xảy ra đồng thời lặp **`≥ 10,000` vòng dưới `-race`**: `prepared` không bao giờ lộ ra `ConnectedNodes()`, không có gói nào lên `ConnectData` trước `DataAccepted(gen)`.
- [x] **B4 (Ticket security & `PREPARED` cap):** Ticket sai, hết hạn `5s`, sai `audience_boot_id`, sai `control_generation`, replay lần 2, hoặc vượt trần `256` kết nối `PREPARED` đều bị từ chối sạch mà không ảnh hưởng owner hợp lệ và không rò rỉ goroutine.
- [x] **B5 (Strict wire separation):** Chặn `batch`/`packed_batch` (hoặc message `> 64 KiB`) trên `Connect` khi ở `split` mode; chặn batch trước `AttachData` hoặc `AttachData` lần 2 trên `ConnectData`.

### Nhóm C — Chặng `4B` (Hai loại Stall HOL, Blackhole, `DATA_DOWN`, `SourceBarrier` & Leak)
- [x] **C1a & C1b (App-level stall vs Transport-level TCP stall — `Rv3-04`):** Đo tách biệt (C1a) server ngừng `ConnectData.Recv()` và (C1b) TCP proxy ngừng đọc socket ở cả `DATA_SEPARATE_CONN=false` và `true`; xác minh `Heartbeat` RTT (`1.18 ms` / `3.23 ms`) và `StopCapture` (`5.94 ms` / `5.33 ms`) đạt SLO trên cấu hình mặc định `DATA_SEPARATE_CONN=true`.
- [x] **C2a (`DATA_DOWN` EOF recovery & sequence gap bound — `Rv3-16`, `Rv3-27`):** Ngắt `ConnectData` (`EOF`) giữa phiên: server chuyển `DATA_DOWN` & gọi `MarkIncomplete(..., "data_stream_eof")`, `Connect` sống, reattach `< 0.25s`, tổng sequence gap server ghi nhận thỏa **`serverSequenceGap >= agentDroppedPackets`** (phần chênh ghi vào `estimated_inflight_lost_packets_total`), recording mang `PARTIAL`, không tạo capture trùng.
- [x] **C2b (`ConnectData` silent blackhole — `Rv3-15`):** Chặn đen chiều TCP của `ConnectData` (không gửi `RST`/`FIN`): watchdog `DATA_STALL_TIMEOUT` (`5s`) cắt stream đưa vào `DATA_DOWN` đúng hạn; ngược lại khi server chỉ đọc chậm (`1` batch / `200ms`), agent chỉ drop `queue_full` chứ **không** reattach.
- [x] **C2c (`StartCapture` trong lúc `DATA_DOWN` & loại trừ khi `CONTROL_ONLY_DEGRADED` — `Rv3-16`, `Rv3-17`):** Gọi `CreateSession` khi node đang `DATA_DOWN` (`< 30s`): phiên khởi tạo thành công, báo `DEGRADED`/`PARTIAL`, và chảy gói ngay khi reattach xong; khi đã quá `30s` sang `CONTROL_ONLY_DEGRADED`, `CaptureReadyNodes()` loại node đó ra và `ListAgents` hiển thị đúng trạng thái.
- [x] **C3 (`DATA_RECOVERY_TIMEOUT` non-reset):** Xin được ticket mới nhưng `AttachData` lỗi liên tiếp quá tổng `30s` → đồng hồ không bị reset, dừng các source đang chạy đúng hạn.
- [x] **C4 (`SourceBarrier` races, discarded-marker abort, session-level stop & `SIGTERM` — `Rv3-24`, `Rv3-30`):** Kiểm thử cả 2 thứ tự đến của `STOPPED` và `SourceBarrier`, marker đã nằm trong `outbound` bị hủy khi rớt sang `DATA_DOWN` tự phát `STOPPED(data_barrier_aborted=true)` thoát ngay `< 50ms`, dừng cấp phiên (`source_id=""`, `runtime == nil` sau restore) khớp đúng `stopped_sources`, dừng song song 3 node dưới chung hạn `5s`, và pod agent nhận `SIGTERM` chờ `SourceBarrierAck`.
- [x] **C5 & C6 (`PARTIAL` integrity, `-race` & Goroutine leak):** Mọi kịch bản từng có drop/EOF/timeout đều ghi `PARTIAL` (`Truncated=true`) gọi `MarkIncomplete` trước `CloseSession`; vòng kiểm thử `TestPhase4B_C6` (`20` chu kỳ connect/reattach/stop liên tiếp dưới `-race`, `baseline=5 → 11` goroutine) không rò rỉ goroutine và toàn bộ `25/25` package Go PASS (`0` data race).

---

## 10. Ngưỡng SLO Định Lượng và Lộ trình Triển khai (`Rv3-22`)

### 10.1. Định nghĩa Đo lường & Ngưỡng Go/No-Go

| Chỉ số kiểm định | Định nghĩa đo lường chính xác & Điều kiện thử nghiệm | Ngưỡng Go/No-Go |
| --- | --- | --- |
| **Tail Loss đến thời điểm `stopTs` (`4A` & `4B` — `Rv3-28`)** | Tải `10,000 pps`, gọi `StopSession` ngay trong lúc luồng gói đang chảy đều (không tiêm lỗi mạng, `tp_drops == 0`). Đối chiếu tập gói có **`timestamp <= stopTs`** (mốc agent nhận `StopReading`) với tập gói subscriber/recorder nhận được. | **`0` gói mất** (`100%` gói có `timestamp <= stopTs` đều tới subscriber/recorder, `drain_verified == true`) |
| **Heartbeat P99 RTT dưới Stall (`4B`)** | Đo bằng đồng hồ monotonic tại agent (`Heartbeat.seq` → `HeartbeatAck.seq`) ở tải `100,000 pps` (`512 B`, 2 sub) kèm tiêm lỗi `10s` theo **cả 2 kịch bản (C1a) App-level stall và (C1b) Transport-level TCP stall**, báo cáo riêng từng chế độ `DATA_SEPARATE_CONN`. | **`≤ 100 ms`** trên cấu hình `4B` được chọn |
| **Stop Latency dưới Data Stall (`4B`)** | Trong lúc `ConnectData` bị stall và `outbound` đầy `256/256`: (1) thời gian từ lúc server gửi `StopCapture` tới khi nhận `CaptureStatus(STOPPED)` trên `Connect`; (2) tổng thời gian RPC `StopSession` trên nhiều node song song. | (1) Stop Ack P99 **`≤ 250 ms`**<br>(2) `StopSession` **`≤ STOP_DRAIN_TIMEOUT + 500 ms`** |
| **Thời gian hồi phục `ConnectData` (`4B`)** | Tính từ thời điểm lỗi mạng được tiêm tới khi agent quay lại `READY_SPLIT` (mạng đã thông lại ngay sau khi cắt): tách riêng **(a) Lỗi có `RST`/`EOF`** và **(b) Lỗi Blackhole im lặng**. | (a) `RST`/`EOF`: **`≤ 1.5 s`**<br>(b) Blackhole: **`≤ DATA_STALL_TIMEOUT + 1.5 s`** (`≤ 6.5 s`), `0` lần gọi `StopAll()` |
| **Chi phí tài nguyên ròng `4B` vs `4A`** | So sánh trên cùng 1 binary digest ở `50k` & `100k pps` (`15s`, `AF_PACKET` + `v2`, không tiêm lỗi), `n = 3` block xen kẽ (`combined` ↔ `split`). | Agent & Server cgroup CPU chênh **`≤ +5%`**; capture loss **`0.0000%`** |

### 10.2. Thứ tự Bàn giao 5 Bước

1. **Bước 1 — Harness hai tầng Stall (`C1a` + `C1b`) & Baseline `0.3.3`:** Xây dựng harness gRPC HTTP/2 thật có lớp TCP proxy điều khiển stall/blackhole để đo chính xác baseline `0.3.3`.
2. **Bước 2 — Triển khai Chặng `4A`:** Mở rộng `capture.proto` (`features`, `HeartbeatAck`, `command_id`/`capture_generation`, `data_drained`, `stopped_sources`, `TransportLimits.max_active_captures`, `AgentInfo.active_captures`/`max_active_captures`) + cập nhật `ports.AgentCommand`/`commandToProto` & `ports.CaptureStatusEvent` (`session.Service.CaptureStatus` + pre-check trần node), `CaptureRequest.StopReading` đọc tới `stopTs` chờ đủ `BlockTimeout + PollTimeout` (`AFPacket` & `Dumpcap`), non-blocking `DEGRADED`/`RUNNING` (`statusWake`) + control sender non-progress watchdog (`30s`), cặp semaphore `dataSlots(256)` + `markerSlots(256)` (`CAPMESH_AGENT_MAX_ACTIVE_CAPTURES`) cho `outbound`, `pipeline.close()` fix, async `CommandExecutor`, `AgentRegistry` fencing/`recvHandoffPending` watchdog + `ackWake`, và `RecordingIntegrityMarker` (`MarkIncomplete` + `SetDrainVerified`). Vượt qua trọn bộ **Nhóm test A (`A0`–`A6`, gồm `A0b`, `A1b`, `A5b`, `A5c`)**.
3. **Bước 3 — Cổng Đo `4A → 4B`:** Đo lại bằng harness sau `4A`; chạy đối chứng sơ bộ `Shared ClientConn` vs `Separate ClientConn` dưới **(C1b) TCP stall** để khóa mặc định `CAPMESH_AGENT_DATA_SEPARATE_CONN`.
4. **Bước 4 — Triển khai Chặng `4B`:** Thêm RPC `ConnectData`, `auth.go`, bảng `preparedConns` + one-time ticket + handshake 1-RTT `DataAccepted`, tách vòng lặp `cmd/capmesh-agent/main.go` (`DataSupervisor` chạy dưới `controlGenCtx`), bảng trạng thái Agent/Server + `CaptureReadyNodes()` + `ListAgents` + `DATA_STALL_TIMEOUT` watchdog, và đồng bộ `SourceBarrier` / `SourceBarrierAck`. Vượt qua trọn bộ **Nhóm test B & C (`B1`–`C6`)** dưới `-race`.
5. **Bước 5 — Nghiệm thu Kubernetes & Tài liệu Canary/Rollback:** Chạy benchmark đối chứng `4A (combined)` vs `4B (split)` trên cụm K8s (`replicas=1`) với 1 binary digest duy nhất; cập nhật timeout `StopSession` của client/CLI và hướng dẫn rollout/rollback (`CAPMESH_SERVER_SPLIT_STREAM_ENABLED` / `CAPMESH_AGENT_STREAM_MODE`).

---

## 11. Nhật ký Quyết định Kiến trúc (Đã hợp nhất sau Rv3)

| Quyết định | Lý do kỹ thuật | Mục đặc tả |
| --- | --- | --- |
| Tách 2 chặng `4A` → Cổng → `4B` kèm thương lượng `features` | Sửa dứt điểm tự deadlock, mất gói đuôi và thiếu fencing ngay trên `combined` mà vẫn tương thích lăn 100% với `0.3.3` (không đánh `PARTIAL` giả cho agent cũ) | Mục 3, 4.1, 5, 6.2 |
| Tách `StopReading` đọc cạn tới `stopTs` (`>= BlockTimeout + PollTimeout`) + cặp semaphore `dataSlots(256)` / `markerSlots(256)` | Bảo toàn mọi gói `CLOCK_REALTIME <= stopTs` kể cả trong block `TPACKET_V3` chưa retire, hỗ trợ đa phiên trên cùng node (`MAX_ACTIVE_CAPTURES=256`, fail-fast + server pre-check) và triệt tiêu hoàn toàn race TOCTOU | Mục 5.3, 5.4, 7.2, 10.1 |
| Đổi `queue_full` / `data_down` sang non-fatal drop + `statusWake` coalescing + watchdog tiến triển sender `30s` | Giữ phiên sống qua micro-burst/backpressure hợp lệ ở `combined` mà không chặn `forwardBatches`/`CommandExecutor`, không mất `RUNNING`/`DEGRADED` và không hủy nhầm `controlGenCtx` | Mục 5.2, 5.4, 6.4 |
| Bỏ cả `ReadyConfirm` lẫn `DataReadyAck`, dùng Handshake 1-RTT (`AttachData` → `DataAccepted`) + 1 kênh lệnh FIFO | Giữ kết nối `PREPARED` ngoài `r.agents` tới sau `DataAccepted` kết hợp cổng chờ trên chính `ConnectData` đã triệt tiêu mọi race và xóa luôn bài toán đua giữa hai kênh `select` trên server | Mục 5.3, 6.1 |
| Chấp nhận `StartCapture` trong cửa sổ `DATA_DOWN` (`< 30s`), chỉ loại khỏi lập lịch khi sang `CONTROL_ONLY_DEGRADED` | Tránh làm hỏng vĩnh viễn phiên mới chỉ vì đường data chập chờn `1–2s` mà không cần xây dựng máy trạng thái retry phức tạp trong `session.Service` | Mục 6.4 |
| Bổ sung `DATA_STALL_TIMEOUT` (`5s`) trên `ConnectData` và cờ `recvHandoffPending` trên Server Watchdog | Phát hiện kịp thời TCP blackhole im lặng mà không nhầm với backpressure chậm, đồng thời ngăn server tự evict nhầm agent khỏe trên kênh unbuffered `incoming` | Mục 5.1, 6.4 |
| Dùng interface tùy chọn `ports.RecordingIntegrityMarker` (`MarkIncomplete` + `SetDrainVerified`) gọi trước `CloseSession` | Bảo toàn tương thích cho toàn bộ test/mock của `CaptureRecorder`, chốt cứng `PARTIAL` trước `finalize()`, và phân biệt minh bạch `drain_verified=false` cho agent `0.3.3` cũ | Mục 7.3 |
