# Phase 4 (`0.4.x`) — Bước 3: Báo cáo Cổng Đo `4A → 4B`

**Ngày đo:** `2026-12-06`  
**So sánh:** Baseline `CapMesh 0.3.3` (`119c4c9`) vs Chặng `4A` (`08b95e7`, `combined` mode)  
**Profile:** `full` (`go1.24.0`, `windows/amd64`, real loopback TCP + `grpc-go v1.75.1`, `v2` `PackedPacketBatch`)  
**JSON gốc (gitignored):** `.cache/phase4-baseline-0.3.3.json` & `.cache/phase4a-gate-08b95e7.json`

---

## 1. Bảng Đối chiếu Định lượng `0.3.3` vs `4A` (Profile `full`)

| Kịch bản | Baseline `0.3.3` (`119c4c9`) | Chặng `4A` (`08b95e7`) | Đánh giá Cổng |
| --- | --- | --- | :---: |
| **Tail Loss khi `StopSession`** (`10k pps`, `512 B`, `2s`) | `20,096 / 20,099` — **mất `3` gói (`0.015%`)** (`unflushed=3`; lượt `fast` mất `80/3,600 = 2.222%`), `stop_ms = 0.00 ms` | **`20,120 / 20,120` — mất `0` gói (`0.000%`)**, `unflushed=0`, `stop_ms = 1.33 ms` | **ĐẠT (`0` tail loss)** |
| **Chặn đồng bộ khi `Start` chậm** (`StartDelay = 1,500 ms`) | `max_batch_gap = 1,502.9 ms`, `stop_dispatch = 1,495.9 ms` | **`max_batch_gap = 5.2 ms`**, **`stop_dispatch = 1.0 ms`** (~**1,500×** nhanh hơn) | **ĐẠT** |
| **`C1a` App-level `Recv` Stall** (`2,500 ms`, `Stop` tại `t=1,250 ms`) | `dropped=58,368`, **`degraded=0`** *(mất âm thầm)*, `stop_dispatch=1,250.9 ms` | `dropped=58,560`, `srv_gap=58,560`, **`degraded=1`, `failed=0`**, `stop_dispatch=1,255.6 ms` | **Báo `PARTIAL` ĐẠT** *(cần `4B` tách HOL)* |
| **`C1b` TCP Proxy Stall** (`2,533 ms`, `Stop` tại `t=1,250 ms`) | `dropped=59,584`, `srv_gap=0`, **`degraded=0`**, `stop_dispatch=1,250.7 ms` | `dropped=59,328`, `srv_gap=59,136`, **`degraded=4`, `failed=0`**, `stop_dispatch=1,283.5 ms` | **Báo `PARTIAL` ĐẠT** *(cần `4B` tách HOL)* |
| **Đứt kết nối thoáng qua (`TCP RST`)** | `stop_all = 1`, `captures_killed = 1`, `reconnect = 54.0 ms` | `stop_all = 1`, `captures_killed = 1`, `reconnect = 57.5 ms` | *(Cần `4B` `DATA_DOWN`)* |

---

## 2. Quyết định Cổng `CAPMESH_AGENT_DATA_SEPARATE_CONN` (`Rv3-04`)

| Ô thử nghiệm (`stall = 2,500 ms`) | Tầng Stall | `Separate ClientConn` | Số probe | P50 RTT | P99 RTT | Max RTT | SLO `<= 100 ms` |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: |
| `c1a_shared_conn` | `C1a` (App `Recv`) | `false` | `115` | `0.00 ms` | `1.18 ms` | `1.29 ms` | Đạt |
| `c1a_separate_conn` | `C1a` (App `Recv`) | `true` | `115` | `0.00 ms` | `1.20 ms` | `2.00 ms` | Đạt |
| **`c1b_shared_conn`** | **`C1b` (TCP `PauseRead`)** | **`false`** | **`1`** | **`2,400.89 ms`** | **`2,400.89 ms`** | **`2,400.89 ms`** | **KHÔNG ĐẠT (24×)** |
| **`c1b_separate_conn`** | **`C1b` (TCP `PauseRead`)** | **`true`** | **`113`** | **`0.00 ms`** | **`2.02 ms`** | **`2.48 ms`** | **ĐẠT (50× dư địa)** |

### Kết luận chính thức Cổng `4A → 4B`
1. **GO sang Chặng `4B`:** Toàn bộ correctness của `4A` (`A0`–`A6` dưới `-race` + `0` tail loss trên `20,120` gói + cross-build Linux) đã đạt 100%.
2. **Chốt giá trị mặc định `CAPMESH_AGENT_DATA_SEPARATE_CONN=true`:** Dưới stall tầng TCP (`C1b`), dùng chung 1 `grpc.ClientConn` làm `loopyWriter` đóng băng cả stream control suốt **`2,400.89 ms`**, trong khi tách 2 `ClientConn` TCP giữ P99 ở **`2.02 ms`**. Cờ vẫn cho phép đặt `false` khi muốn đối chứng hoặc chạy canary trên 1 kết nối TCP. *(Ghi nhớ ràng buộc vận hành Phase 4: `capmesh-server` chạy `replicas = 1` cho tới Phase 6.)*
