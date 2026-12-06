# CapMesh `0.4.0` (Phase 4) — Hướng dẫn Canary Rollout & Rollback

**Áp dụng cho:** `CapMesh 0.4.x` (tách vòng đời Control/Data plane — Chặng `4A` + `4B`)  
**Tài liệu liên quan:**
- Đặc tả thiết kế chốt Rv5: [`phase-4-control-data-plan.md`](phase-4-control-data-plan.md)
- Báo cáo cổng đo `4A → 4B`: [`phase-4a-gate-report.md`](phase-4a-gate-report.md)
- Báo cáo nghiệm thu Kubernetes `0.4.0`: [`phase-4-k8s-acceptance-0.4.0.md`](phase-4-k8s-acceptance-0.4.0.md)

---

## 1. Ràng buộc Vận hành Bắt buộc (Phase 4)

> **Cảnh báo `replicas = 1`:** Trong nhánh `0.4.x`, `capmesh-server` **bắt buộc chạy `replicas = 1`** khi bật split stream (`CAPMESH_SERVER_SPLIT_STREAM_ENABLED=true`). `DataAttachGrant.data_endpoint` để rỗng (`""`), nên `capmesh-agent` mở `ConnectData` (mặc định trên `grpc.ClientConn` TCP riêng) về cùng địa chỉ `CAPMESH_SERVER`. Nếu có `> 1` replica sau cùng một Service load balancer, `ConnectData` có thể hạ cánh sang pod server khác và bị từ chối với `result="wrong_boot"` hoặc `result="invalid_ticket"`. Triển khai đa replica (Multi-Ingest HA) thuộc phạm vi Phase 6 ([`phase-6-horizontal-scaling-ha-plan.md`](phase-6-horizontal-scaling-ha-plan.md)).

- **Mặc định an toàn khi nâng cấp lên `0.4.0`:** Cả server và agent đều mặc định chạy **`combined` (Chặng `4A`)** — kích hoạt đầy đủ `stop_drain_v1`, async `CommandExecutor`, `HeartbeatAck`, epoch fencing, `dataSlots(256)`/`markerSlots(256)`, `drain_verified` và non-fatal drop mà **chưa** bật `ConnectData` cho tới khi operator chủ động mở cờ.
- **Mặc định đã khóa bởi Cổng `4A → 4B`:** Khi `split` được thương lượng, `CAPMESH_AGENT_DATA_SEPARATE_CONN` mặc định là **`true`** (2 kết nối TCP/HTTP2 độc lập để chặn Head-of-Line blocking tầng TCP `C1b`: P99 `2.02 ms` vs `2,400.89 ms` khi dùng chung `ClientConn`).
- **Tài khoản / Token RBAC cho `ConnectData`:** `AgentService/ConnectData` chấp nhận `AgentToken` (`CAPMESH_AGENT_TOKEN`) và `SharedToken` (`CAPMESH_TOKEN`); chặn `ViewerToken`, `AdminToken` (khi tách token) và kết nối không token. Không cần thay đổi `Secret` so với `0.3.3`.
- **NetworkPolicy / Firewall / Ingress:** `ConnectData` đi trên **cùng cổng gRPC `:18443`** với `Connect` (TLS/mTLS giữ nguyên), chỉ tăng tối đa `1` kết nối TCP bổ sung trên mỗi node agent khi `CAPMESH_AGENT_DATA_SEPARATE_CONN=true`.

---

## 2. Tham chiếu Biến Môi trường & Cờ CLI (`0.4.0`)

### 2.1. Server (`capmesh-server`)

| Biến môi trường | Cờ CLI | Mặc định | Ý nghĩa |
| --- | --- | :---: | --- |
| `CAPMESH_SERVER_SPLIT_STREAM_ENABLED` | `--split-stream` | **`false`** | Bật thương lượng chế độ `split` (`Connect` + `ConnectData`). Yêu cầu `replicas = 1`. |
| `CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT` | `--agent-heartbeat-timeout` | `30s` | Ngưỡng watchdog ngắt kết nối agent im lặng (có bảo vệ `recvHandoffPending` chống evict nhầm). |
| `CAPMESH_SERVER_STOP_DRAIN_TIMEOUT` | `--stop-drain-timeout` | `5s` | Thời hạn chờ drain song song các agent khi `StopSession` hoặc TTL hết hạn. |
| `CAPMESH_SERVER_PACKED_TRANSPORT_ENABLED` | `--packed-transport` | `true` | Thương lượng packed transport `v2` (độc lập hoàn toàn với `stream_mode`). |

### 2.2. Agent (`capmesh-agent`)

| Biến môi trường | Cờ CLI | Mặc định | Ý nghĩa |
| --- | --- | :---: | --- |
| `CAPMESH_AGENT_STREAM_MODE` | `--stream-mode` | **`combined`** | `combined`: chỉ 1 stream (`4A`); `auto`: dùng `split` nếu server hỗ trợ, tự lùi về `combined` nếu server tắt/cũ; `split`: **strict** (lỗi `FailedPrecondition` nếu server không bật `split`). |
| `CAPMESH_AGENT_DATA_SEPARATE_CONN` | `--data-separate-conn` | **`true`** | Mở `grpc.ClientConn` TCP riêng cho `ConnectData`. Chỉ đặt `false` khi đối chứng lab. |
| `CAPMESH_AGENT_STREAM_HANDSHAKE_TIMEOUT` | `--stream-handshake-timeout` | `5s` | Hạn hoàn tất 1-RTT `AttachData → DataAccepted` trên `ConnectData`. |
| `CAPMESH_AGENT_DATA_STALL_TIMEOUT` | `--data-stall-timeout` | `5s` | Watchdog cắt `ConnectData` vào `DATA_DOWN` khi `0` tiến triển `Send` trong `5s` (TCP blackhole). Backpressure chậm có tiến triển không bị cắt nhầm. |
| `CAPMESH_AGENT_DATA_RECOVERY_TIMEOUT` | `--data-recovery-timeout` | `30s` | Tổng thời gian tối đa ở `DATA_DOWN` (không reset khi chỉ mới xin ticket) trước khi dừng các source đang chạy (`FAILED("data_recovery_timeout")`) và chuyển `CONTROL_ONLY_DEGRADED`. |
| `CAPMESH_AGENT_MAX_ACTIVE_CAPTURES` | `--max-active-captures` | `256` | Trần số nguồn capture đồng thời trên mỗi node (khớp dung lượng semaphore `markerSlots`). |
| `CAPMESH_AGENT_OUTBOUND_QUEUE_SIZE` | `--outbound-queue-size` | `256` | Dung lượng hàng đợi batch data `dataSlots`. |
| `CAPMESH_AGENT_COMMAND_QUEUE_SIZE` | `--command-queue-size` | `128` | Hàng đợi lệnh bất đồng bộ của `CommandExecutor`. |
| `CAPMESH_AGENT_CONTROL_STATUS_QUEUE_SIZE` | `--control-status-queue-size` | `256` | Hàng đợi thông điệp `CaptureStatus` ưu tiên trên `Connect`. |
| `CAPMESH_AGENT_CONTROL_SEND_TIMEOUT` | `--control-send-timeout` | `2s` | Thời gian chờ tối đa trước khi gộp trạng thái qua `statusWake`. |
| `CAPMESH_AGENT_STOP_FLUSH_TIMEOUT` | `--stop-flush-timeout` | `3s` | Thời gian tối đa rút cạn batch từ engine vào `outbound` khi dừng graceful. |
| `CAPMESH_AGENT_HEARTBEAT_INTERVAL` | `--heartbeat-interval` | `10s` | Chu kỳ gửi `Heartbeat` đo RTT qua `HeartbeatAck`. |
| `CAPMESH_SERVER_AGENT_HEARTBEAT_TIMEOUT` | `--sender-stall-timeout` | `30s` | Watchdog phát hiện control sender kẹt cứng (`0` `Send` suốt `30s`) để reconnect sạch. |

### 2.3. Client / CLI (`capmesh-client` & `capmesh-benchmark`)

- `capmesh-client` tự động nâng timeout RPC `StopSession` lên **`max(rpcTimeout, STOP_DRAIN_TIMEOUT + 5s)` = `10s`** để không cắt ngang quá trình drain song song `5s` của server.
- `capmesh-benchmark` giữ `--rpc-timeout=10s` mặc định (khuyến nghị `15s` khi chạy tải lớn đa node).

---

## 3. Bảng Tương thích Rolling Upgrade (`0.3.3` ↔ `0.4.0`)

Thương lượng `stream_mode` (`combined`/`auto`/`split`) và `protocol` (`v1`/`v2`) là **hai trục độc lập**. Đổi `stream_mode` không bao giờ làm đổi ngầm `protocol`.

| Phiên bản Agent | `CAPMESH_AGENT_STREAM_MODE` | Phiên bản Server | `SPLIT_STREAM_ENABLED` | Chế độ hoạt động | Trạng thái trên `ListAgents` | `metadata.json` (`drain_verified`) |
| --- | :---: | --- | :---: | :---: | :---: | :---: |
| `0.3.3` (legacy) | *(n/a)* | `0.4.0` | `false` / `true` | `combined` (legacy) | `CONNECTED` *(hoặc `READY_COMBINED` nếu có `supported_protocols`)* | `false` (`legacy_agent_no_drain`, vẫn `COMPLETED`) |
| `0.4.0` | `combined` | `0.3.3` | *(n/a)* | `combined` | `CONNECTED` | *(schema `0.3.3`)* |
| `0.4.0` | `auto` | `0.3.3` | *(n/a)* | `combined` | `CONNECTED` | *(schema `0.3.3`)* |
| `0.4.0` | `combined` | `0.4.0` | `false` / `true` | `combined` (`4A`) | `READY_COMBINED` | **`true`** |
| `0.4.0` | `auto` | `0.4.0` | `false` | `combined` (`4A`) | `READY_COMBINED` | **`true`** |
| `0.4.0` | `auto` | `0.4.0` | `true` | **`split` (`4B`)** | **`READY`** | **`true`** |
| `0.4.0` | `split` (strict) | `0.4.0` | `true` | **`split` (`4B`)** | **`READY`** | **`true`** |
| `0.4.0` | `split` (strict) | `0.3.3` hoặc `0.4.0` | `false` | **Từ chối (`FailedPrecondition`)** | *(không kết nối)* | *(không bắt gói)* |

> **Quy tắc vàng:** Trong rollout và canary production, **luôn dùng `CAPMESH_AGENT_STREAM_MODE=auto`**. Chỉ dùng `split` (strict) trong lab/CI hoặc sau khi toàn cụm đã khóa vĩnh viễn server `split=true`, vì chế độ `split` sẽ từ chối kết nối nếu server rollback về `split=false`.

---

## 4. Quy trình Canary Rollout 4 Bước (Zero-Downtime, Không Mất Tương thích)

### Bước 0 — Tiền kiểm tra
```bash
kubectl -n capmesh get deploy capmesh-server -o jsonpath='{.spec.replicas}{"\n"}'
# Bắt buộc trả về: 1

kubectl -n capmesh get pods -o wide
```
Đảm bảo không có phiên capture quan trọng nào đang chạy nếu sắp restart `capmesh-server` (hoặc thực hiện trong cửa sổ bảo trì ngắn).

### Bước 1 — Nâng cấp Binary lên `0.4.0` ở chế độ `4A combined` (an toàn mặc định)
Giữ `CAPMESH_SERVER_SPLIT_STREAM_ENABLED="false"` và `CAPMESH_AGENT_STREAM_MODE="combined"`:
1. Publish binary/image `0.4.0` (ghi nhận SHA-256).
2. Nâng cấp **`capmesh-server` trước**, kiểm tra log `launcher:` (nếu dùng startup download) và rollout ready:
   ```bash
   kubectl -n capmesh rollout restart deploy/capmesh-server
   kubectl -n capmesh rollout status deploy/capmesh-server --timeout=120s
   ```
   *(Trong lúc agent còn ở `0.3.3`, `StopSession` vẫn hoàn tất trong `< 300ms` với `outcome="legacy_no_drain"` và `drain_verified=false`.)*
3. Nâng cấp **`capmesh-agent` DaemonSet** (và client `capmesh-client`):
   ```bash
   kubectl -n capmesh rollout restart ds/capmesh-agent
   kubectl -n capmesh rollout status ds/capmesh-agent --timeout=120s
   ```
4. Kiểm chứng toàn bộ node đã ở `READY_COMBINED`:
   ```bash
   capmesh-client --list-agents
   # Kỳ vọng: mỗi node hiển thị status=READY_COMBINED
   ```
5. Chạy 1 phiên smoke capture ngắn có ghi đĩa, kiểm tra `metadata.json`:
   - `"status": "COMPLETED"`, `"drain_verified": true`, `"truncated": false`.

### Bước 2 — Mở khả năng `split` phía Server (chưa đổi Agent)
Đặt `CAPMESH_SERVER_SPLIT_STREAM_ENABLED="true"` trong `ConfigMap/capmesh-config` và restart **chỉ `capmesh-server`**:
```bash
kubectl -n capmesh patch configmap capmesh-config --type merge \
  -p '{"data":{"CAPMESH_SERVER_SPLIT_STREAM_ENABLED":"true"}}'
kubectl -n capmesh rollout restart deploy/capmesh-server
kubectl -n capmesh rollout status deploy/capmesh-server --timeout=120s
```
- Vì agent vẫn ở `combined`, 100% node tiếp tục chạy `READY_COMBINED`. Không có thay đổi đường dữ liệu nào diễn ra.

### Bước 3 — Canary `split` trên 1 node Agent (bằng `mode=auto`)
Gắn nhãn node canary (hoặc patch tạm DaemonSet canary / override env trên 1 node) với:
- `CAPMESH_AGENT_STREAM_MODE="auto"`
- `CAPMESH_AGENT_DATA_SEPARATE_CONN="true"`

Xác minh trên node canary trong tối thiểu 15–30 phút tải thực:
1. `capmesh-client --list-agents`: node canary ở **`status=READY`**, các node còn lại vẫn **`status=READY_COMBINED`**.
2. Metrics trên agent canary (`:19091/metrics`):
   - `capmesh_agent_stream_state{mode="split",stream="control"} == 1`
   - `capmesh_agent_stream_state{mode="split",stream="data"} == 1`
   - `capmesh_agent_data_down_transitions_total == 0`
   - P99 `capmesh_agent_heartbeat_rtt_seconds{mode="split"} <= 0.1` (`100 ms`)
3. Metrics trên server (`:19090/metrics`):
   - `capmesh_server_data_attach_total{result="accepted"}` tăng đúng số node canary (`0` `invalid_ticket`, `0` `expired`, `0` `wrong_boot`, `0` `limit_exceeded`).
   - `capmesh_server_stop_drain_duration_seconds_count{mode="split",outcome="complete"} >= 1` sau phiên smoke.
   - `capmesh_server_estimated_inflight_lost_packets_total == 0`.
4. Kiểm tra recording `metadata.json` của phiên canary: `"status": "COMPLETED"`, `"drain_verified": true`, `"truncated": false`.

### Bước 4 — Bật `mode=auto` trên toàn cụm
```bash
kubectl -n capmesh patch configmap capmesh-config --type merge \
  -p '{"data":{"CAPMESH_AGENT_STREAM_MODE":"auto","CAPMESH_AGENT_DATA_SEPARATE_CONN":"true"}}'
kubectl -n capmesh rollout restart ds/capmesh-agent
kubectl -n capmesh rollout status ds/capmesh-agent --timeout=120s
capmesh-client --list-agents
# Kỳ vọng: tất cả node hiển thị status=READY
```

---

## 5. Quy trình Rollback Tức thời

### 5.1. Rollback 1 bước không cần restart Agent *(khuyến nghị — khi agent đang chạy `mode=auto`)*
Tắt cờ phía server và restart **chỉ `capmesh-server`**. Toàn bộ agent `mode=auto` tự reconnect và hạ cấp sạch về **`READY_COMBINED` (`4A`)** trong vài giây:
```bash
kubectl -n capmesh patch configmap capmesh-config --type merge \
  -p '{"data":{"CAPMESH_SERVER_SPLIT_STREAM_ENABLED":"false"}}'
kubectl -n capmesh rollout restart deploy/capmesh-server
kubectl -n capmesh rollout status deploy/capmesh-server --timeout=120s
capmesh-client --list-agents
# Kỳ vọng: tất cả node tự động quay về status=READY_COMBINED
```
*(Đã kiểm chứng trực tiếp trên cụm Kubernetes ở bài test `F4b` trong [`phase-4-k8s-acceptance-0.4.0.md`](phase-4-k8s-acceptance-0.4.0.md).)*

### 5.2. Rollback khi Agent đang khóa cứng `mode=split` (strict)
> **Lưu ý thứ tự:** Nếu agent đang đặt `CAPMESH_AGENT_STREAM_MODE=split`, **bắt buộc chuyển agent về `combined` (hoặc `auto`) TRƯỚC khi tắt cờ server**, nếu không agent sẽ gặp `FailedPrecondition` và từ chối kết nối cho tới khi được restart lại.

```bash
kubectl -n capmesh patch configmap capmesh-config --type merge \
  -p '{"data":{"CAPMESH_AGENT_STREAM_MODE":"combined"}}'
kubectl -n capmesh rollout restart ds/capmesh-agent
kubectl -n capmesh rollout status ds/capmesh-agent --timeout=120s

kubectl -n capmesh patch configmap capmesh-config --type merge \
  -p '{"data":{"CAPMESH_SERVER_SPLIT_STREAM_ENABLED":"false"}}'
kubectl -n capmesh rollout restart deploy/capmesh-server
kubectl -n capmesh rollout status deploy/capmesh-server --timeout=120s
```

### 5.3. Rollback Binary đầy đủ về `0.3.3` (nếu cần)
1. Thực hiện Mục `5.1` hoặc `5.2` để đưa toàn cụm về `combined`.
2. Khôi phục binary/image `0.3.3` cho `capmesh-agent` trước hoặc `capmesh-server` trước đều an toàn (tương thích hai chiều ở `combined`).
3. Xác nhận `capmesh-client --list-agents` đủ số node và chạy 1 phiên capture smoke kiểm chứng `0%` loss.

---

## 6. Biểu thức PromQL & Ngưỡng Cảnh báo Gợi ý

| Tín hiệu | PromQL | Ngưỡng cảnh báo | Hành động |
| --- | --- | --- | --- |
| **Control RTT dưới tải/stall** | `histogram_quantile(0.99, sum by (le, mode) (rate(capmesh_agent_heartbeat_rtt_seconds_bucket[5m])))` | `> 0.1` (`100 ms`) trong `2m` | Kiểm tra `CAPMESH_AGENT_DATA_SEPARATE_CONN` (`true`), nghẽn CPU node hoặc mạng control plane |
| **Luồng `ConnectData` mất kết nối** | `sum(capmesh_agent_stream_state{mode="split",stream="data"} == 0)` | `> 0` kéo dài `> 30s` | Xem `capmesh-client --list-agents` (`DATA_DOWN` vs `CONTROL_ONLY_DEGRADED`); kiểm tra lý do `capmesh_agent_data_down_transitions_total{reason}` |
| **Lỗi handshake `ConnectData`** | `sum by (result) (rate(capmesh_server_data_attach_total{result!="accepted"}[5m]))` | `> 0` | Nếu `wrong_boot`/`invalid_ticket`: **kiểm tra ngay `replicas == 1`** của `capmesh-server`! Nếu `expired`: kiểm tra độ trễ TLS/mạng (`> 5s`) |
| **Drain `StopSession` quá hạn** | `sum(rate(capmesh_server_stop_drain_duration_seconds_count{outcome=~"timeout|aborted|send_failed"}[5m]))` | `> 0` | Đối chiếu `metadata.json` (`PARTIAL`), kiểm tra backpressure subscriber/recorder |
| **Mất gói in-flight khi rớt data** | `rate(capmesh_server_estimated_inflight_lost_packets_total[5m])` | `> 0` | Xảy ra sau `DATA_DOWN` `EOF`; đối chiếu phiên bị gắn `"data_stream_eof"` |
| **Chạm trần capture trên node** | `max(capmesh_agent_active_captures)` | `> 200` (trần mặc định `256`) | Kiểm tra phiên treo hoặc nâng `CAPMESH_AGENT_MAX_ACTIVE_CAPTURES` đồng bộ với tài nguyên RAM/ring budget |
| **Điều kiện trigger Rollback ngay** | `wrong_boot > 0`, `DATA_DOWN` lặp lại (`reason="stall_timeout"`), loss `> 0%` ở tải bình thường, hoặc cgroup CPU tăng `> +5%` kéo dài | Bất kỳ | Chạy ngay Mục `5.1` (hoặc `5.2`) |
