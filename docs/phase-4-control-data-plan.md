# Phase 4 — Tách control stream và data stream

Trạng thái: **đã lên kế hoạch, chưa triển khai**.

Tài liệu này cụ thể hóa Giai đoạn 4 của
[`performance-roadmap.md`](performance-roadmap.md), kế thừa batch/ownership của
[`Phase 1`](phase-1-batch-pipeline.md), capture engine
[`Phase 2`](phase-2-afpacket.md) và transport contract trong
[`plan Phase 3`](phase-3-packed-transport-plan.md).

## 1. Mục tiêu và phạm vi

Giữ heartbeat, start/stop và capture status phản hồi trong thời gian đã chốt khi
đường packet bị tải cao, backpressure hoặc reconnect.

Phạm vi bản đầu:

- Một control stream và một data stream cho mỗi agent/control generation trong
  một data audience; Phase 4 chỉ hỗ trợ audience là server instance hiện tại.
- Queue, sender và receiver độc lập giữa hai stream, dùng gRPC hiện tại.
- Binding data stream với đúng control generation đã xác thực.
- Data reconnect có giới hạn và không làm dừng control stream đang khỏe.
- Stop/drain có giới hạn thời gian và kết quả recording phản ánh mất dữ liệu.
- Tương thích agent/server cũ, cấu hình canary và rollback về combined stream.

Contract bổ sung audience/attachment scope để Phase 6 mở rộng nhiều owner mà
không dùng data generation global làm giả định vĩnh viễn (mục 4.4). Phase 4 chưa
triển khai routing đa ingest, online clustered authorization hoặc channel pool.

Bản đầu dùng hai RPC trên cùng `grpc.ClientConn`, cùng endpoint server. Hai
stream vẫn chia sẻ HTTP/2 connection, TCP, network và CPU; không cam kết cách ly
hoàn toàn khi các tài nguyên đó bị nghẽn. Chỉ đánh giá connection riêng nếu
benchmark chứng minh cách tách stream chưa đạt control latency mục tiêu.

Ngoài phạm vi: nhiều data lane theo interface/receive queue, transport ngoài gRPC,
disk spool/replay, acknowledgement từng batch, exactly-once delivery, HA/routing
giữa ingest server, CI và dashboard. Data handshake/barrier xác nhận trạng thái
stream hoặc drain; không phải cơ chế replay packet.

## 2. Hiện trạng, điều kiện đầu vào và baseline

Code hiện tại dùng `AgentService.Connect`: packet/status chung outbound queue;
gửi packet, heartbeat và xử lý command nằm trong cùng vòng lặp agent. Server
cũng xử lý command và publish packet trong vòng lặp Connect. `Connect` kết thúc
thì `cmd/capmesh-agent` gọi `StopAll()`.

Các điểm cần thay đổi:

| Thành phần | Contract Phase 4 |
| --- | --- |
| Agent transport | Supervisor cho control, data và data reconnect; data EOF không trả lỗi thành control disconnect |
| Reporter | Data queue và control/status queue riêng; không dùng một cờ connected cho mọi trạng thái |
| Agent application | Context theo control/capture generation; xử lý command không chặn heartbeat |
| Agent registry | Phân biệt prepared, control-connected và capture-ready; hook khôi phục capture chỉ chạy khi data sẵn sàng |
| Server ingress | Control handler không decode/publish packet trong split mode |
| Auth interceptor | Cho phép AgentToken với cả RPC Connect và RPC data mới |
| Session/recorder lifecycle | Chờ kết quả drain hoặc timeout trước finalize; STOPPED local không đủ xác nhận data đã tới |

Có thể viết schema/harness độc lập khi Phase 3 còn ở trạng thái plan. Trước tích
hợp production phải chốt contract Phase 3 hoặc chọn rõ baseline v1 được hỗ trợ;
không giả định packed codec đã có trong code. Lấy baseline combined trên cùng
encoding, cấu hình capture và workload dùng cho thử nghiệm split.

Hai trục negotiation độc lập: **stream mode** (`combined`/`split`) và **packet
encoding** (`v1`/`v2`). Thay stream mode không được làm đổi codec âm thầm. Chỉ
triển khai tổ hợp encoding đã có implementation và được test ở thời điểm đó.

## 3. RPC và cấu hình

Giữ `AgentService.Connect` cho kết nối ban đầu và compatibility. Khi chọn split,
Connect trở thành control stream; bổ sung bidirectional RPC `ConnectData` để
attach, gửi packet, data barrier và nhận xác nhận attach/barrier.

| Luồng | Message được phép |
| --- | --- |
| Connect, combined | Registration/negotiation, heartbeat, command, status và batch theo contract legacy/Phase 3 |
| Connect, split | Registration/negotiation, heartbeat, command/status, data attachment grant, ready confirmation và ReadyAck |
| ConnectData | Attach request, attach acknowledgement, batch theo encoding đã chọn, barrier và barrier acknowledgement |

Message/control/status mang command ID và capture generation khi cần đối chiếu
kết quả; sequence number packet giữ nguyên nghĩa Phase 3. Data envelope có data
generation. Giữ nguyên field number và RPC cũ, thêm field/message mới bằng số
chưa dùng và regenerate bindings bằng `make generate`.

Split mode từ chối batch trên control và command/status trên data. ConnectData
phải bắt đầu bằng attach; packet trước attach/readiness bị từ chối. Áp dụng
hard size limit Phase 3 cho data, giới hạn nhỏ riêng cho control envelope và
validate cấu hình/metadata trước gửi; không tăng receive limit toàn server để
phục vụ RPC mới hoặc làm client API cũ bị ảnh hưởng.

Cấu hình dự kiến, chỉ là thiết kế cho implementation:

```text
CAPMESH_AGENT_STREAM_MODE=combined       # combined | auto | split
CAPMESH_SERVER_SPLIT_STREAM_ENABLED=false
CAPMESH_AGENT_CONTROL_QUEUE_SIZE=256
CAPMESH_AGENT_OUTBOUND_QUEUE_SIZE=256    # data batches; chuẩn hóa binding khi triển khai
CAPMESH_AGENT_DATA_RECOVERY_TIMEOUT=30s
CAPMESH_AGENT_STOP_DRAIN_TIMEOUT=5s
CAPMESH_AGENT_STREAM_HANDSHAKE_TIMEOUT=5s
```

Giữ heartbeat interval 10s ở baseline ban đầu. Heartbeat expiry phía server cần
được triển khai và chốt cùng timeout/watchdog, lớn hơn heartbeat interval và
phù hợp control SLO. Giá trị trên là khởi điểm thử nghiệm, chưa phải số đo đạt
SLO. Nếu đã có flag tương đương sau Phase 3 thì tái sử dụng, không tạo binding
trùng hoặc đổi đơn vị queue hiện tại.

`combined` là mặc định rollout ban đầu. `auto` chọn split khi server quảng bá hỗ
trợ; `split` là strict mode dùng canary/benchmark và báo lỗi nếu peer không hỗ
trợ. Server flag điều khiển offer cho connection mới, không đổi mode của
connection đang hoạt động.

## 4. Negotiation, binding và compatibility

### 4.1. Luồng thiết lập

1. Agent mở Connect, xác thực và register node/interface, encoding/stream modes
   hỗ trợ cùng giới hạn liên quan. Supervisor tạo context/generation local mới.
2. Server validate registration, chọn mode/encoding và tạo control generation
   chưa được route start command. Split mode có attach ticket ngẫu nhiên, chỉ
   dùng cho generation/server instance này và có thời hạn; audience bind server
   boot ID, attachment ID/scope và data generation theo mục 4.4.
3. Server gửi selection acknowledgement đồng bộ trước khi kích hoạt routing
   hoặc gọi hook `OnConnect`. Selection chứa mode, encoding, giới hạn và thông
   tin attach. Peer cũ chỉ nhận message đã được nó hỗ trợ.
4. Combined mode kích hoạt registry theo contract Phase 3. Split mode giữ trạng
   thái prepared; agent mở ConnectData bằng cùng credential và attach ticket.
5. Server kiểm tra generation/ticket, nhận một data stream, gửi DataAccepted.
   Agent xử lý xác nhận này, gửi ReadyConfirm qua control nhưng chưa mở data
   admission cho generation mới.
6. Server nhận ReadyConfirm khớp stream đã attach, chuẩn bị data ingress rồi gửi
   ReadyAck đồng bộ trên control. Gửi thành công mới expose capture-ready và
   chạy callback khôi phục lần đầu. Reattach chỉ cập nhật data readiness, không
   chạy lại callback tạo capture.
7. Agent nhận ReadyAck khớp data generation mới mở admission/data sender. Mọi
   start tiếp theo đi sau ReadyAck trên cùng control stream. Quy tắc này cũng
   áp dụng reattach để capture còn sống không gửi batch trước server readiness.

Prepared generation được lưu trong state có giới hạn riêng; không gọi
`registry.register()` hiện tại rồi hy vọng test sẽ sửa thứ tự hook. Handshake
timeout phải hủy pending ticket/state/RPC, có cleanup ở cả hai phía.

### 4.2. Binding và fencing

- Mỗi RPC phải qua auth. Cập nhật `AuthConfig.tokensForMethod` cho ConnectData;
  không để RPC mới rơi vào default admin-token branch hoặc cho ViewerToken.
- Ticket gắn với control owner, node, audience boot ID, attachment ID/scope và
  data generation được cấp; có thời hạn,
  dùng một lần. Không ghi ticket/token vào log hoặc metric label.
- Ban đầu chỉ một data stream active trong audience duy nhất mỗi control generation.
  Reattach phải xin grant mới qua control, có data generation mới và handshake lại.
- Control generation bị revoke thì mọi ticket/data stream con hết hiệu lực.
  Connection mới thay thế node cũ phải fence ingress cũ trước khi active; cleanup
  cũ không được unregister hoặc hủy source của generation mới.
- Epoch validation và quyền publish phải được phối hợp với revoke; không chỉ
  check epoch một lần rồi publish sau khi connection khác đã thay thế.
- Attach sai/stale/không được phép bị từ chối mà không hủy một control owner hợp
  lệ khác. Batch trên data stream hợp lệ vẫn phải validate identity/layout/limits.

Control/data phải về cùng server instance giữ binding. Bản đầu kế thừa server
một replica; khi RPC mới vô tình về instance khác, attach phải thất bại và
thiết lập lại cặp stream, không publish vào server chưa có owner. Không dùng
node name do client khai làm bằng chứng duy nhất cho binding.

Giới hạn cùng-instance là implementation/capability của Phase 4, không phải
định nghĩa mọi control generation chỉ có thể có một audience ở các phase sau.

### 4.3. Ma trận compatibility

| Agent | Server | Mode |
| --- | --- | --- |
| Legacy hoặc Phase 3 | Phase 4 | Combined, giữ codec chung được hỗ trợ |
| Phase 4 auto | Legacy | Combined v1 |
| Phase 4 auto | Phase 3 | Combined, encoding đã negotiation |
| Phase 4 auto | Phase 4 bật split | Split, encoding đã negotiation |
| Phase 4 combined | Phase 4 | Combined |
| Phase 4 split | Server không offer split | Lỗi unsupported rõ ràng; không bắt đầu capture |
| Phase 4 auto | Phase 4 tắt split | Combined |

Fallback chỉ xảy ra lúc chọn mode, trước capture đầu tiên. Selection split rồi
ConnectData trả Unimplemented là lỗi deployment/protocol cần báo rõ, không thử
gửi packet qua combined. Không dò capability bằng cách mở đồng thời hai đường
gửi packet, không downgrade mode/encoding sau lỗi runtime.

### 4.4. Audience/attachment contract để mở rộng ở Phase 6

| Thành phần binding | Phase 4 bản đầu | Extension Phase 6 |
| --- | --- | --- |
| Control generation | Một owner/generation của node đã auth | Vẫn parent generation; bổ sung cluster/control term durable |
| Data audience | Server instance boot ID cùng endpoint control | Ingest member + boot ID do control authorize |
| Attachment scope/ID | Node/control-generation scope, một attachment audience | Session/source attachments dưới mỗi audience |
| Data generation | Tăng khi reattach trong audience/attachment đó | Không một global counter thay thế mọi audience; owner khác không bị reset |
| Ready/barrier/status correlation | Control/capture + audience/attachment/data generation | Thêm session owner epoch; barrier không ack nhầm owner/source |

Ticket attach và ready/barrier acks phải đối chiếu audience/attachment identity;
wrong audience, old boot hoặc replay không được publish. Phase 4 chỉ negotiate
single-audience capability, không offer multi-owner chỉ vì schema có field mở
rộng. Peer cũ giữ fallback/version đã test; field mới additive, chỉ bắt buộc khi
capability tương ứng được chọn. Không tự đổi opaque ticket Phase 4 thành signed
grant hoặc triển khai pool nhiều connection trong phase này.

Supervisor/sender API có thể nhận audience/attachment key thay vì giấu một global
data pointer; runtime Phase 4 vẫn chỉ tạo một key. Revoke control generation hủy
mọi attachment con; data reconnect chỉ thay generation đúng attachment. Phase 6
phải bổ sung online authorization/cross-endpoint readiness và budget/fairness
toàn pool, không tái sử dụng giả định ticket local hợp lệ trên ingest bất kỳ.

## 5. Agent scheduling, queue và command handling

- Một control sender, một data sender; mỗi stream có tối đa một người gọi Send
  và một người gọi Recv tại một thời điểm.
- Heartbeat do control sender lập lịch độc lập data queue. Status/command response
  có giới hạn kích thước và queue riêng; heartbeat có fairness, không bị status
  flood làm mất cơ hội gửi.
- Control receiver dispatch command tới executor có giới hạn và thứ tự theo
  capture source; không gọi mở capture, compile filter, drain hoặc chờ data Send
  đồng bộ trong vòng lặp heartbeat/Recv.
- Stop có thể cancel start đang xử lý cho cùng capture generation. Command ID
  giúp retry start/stop không mở trùng capture; result cũ không ghi đè trạng thái
  của capture mới. Reconciliation server vẫn sở hữu desired state.
- Khi command queue đầy, trả kết quả lỗi/không sẵn sàng có giới hạn; stop phải
  được nhận qua đường điều khiển dự phòng có giới hạn. Nếu không thể bảo toàn
  command/status quan trọng thì kết thúc control generation rõ ràng, không
  âm thầm drop hoặc tăng queue vô hạn.
- Data queue giữ immutable domain batch và các generation theo contract Phase 3.
  Kiểm tra metadata trước enqueue, encode ở data sender, giữ hard size limit.
- Không giữ registry lock hoặc control-state lock trong khi Send, decode, publish,
  ghi disk hay thực hiện capture startup. Lock chia sẻ phải có critical section
  ngắn; tách RPC nhưng vẫn giữ một lock dài sẽ không đạt mục tiêu Phase 4.

Control sender bị treo Send phải được watchdog hủy bằng context/deadline đã chốt.
Không đặt lifetime deadline ngắn cho cả stream rồi coi mọi expiry là peer chết.
Theo dõi heartbeat liveness và control send progress riêng với data health.

## 6. Vòng đời lỗi và data reconnect

Control supervisor giữ vòng đời agent. Data supervisor chỉ giữ data RPC và
data-generation queue; lỗi transient của data không đi qua nhánh `StopAll()`
hiện tại trong main loop.

| Sự kiện | Data/capture | Control/registry |
| --- | --- | --- |
| Data queue đầy, stream vẫn khỏe | Drop batch theo Phase 1/3, đếm metric | Tiếp tục heartbeat/command |
| Data transient disconnect/EOF | Hủy sender/queue generation cũ, vào DATA_DOWN, xin grant mới và reconnect | Control sống; đánh dấu data unavailable, không gọi node-disconnect hook |
| Data down trong recovery window | Capture đang chạy tiếp tục nhưng batch mới bị drop, không tích backlog; báo degraded | Stop/status vẫn xử lý; start mới trả lỗi retryable, chưa tạo capture |
| Data ready trở lại đúng hạn | Queue generation mới; giữ capture generation/sequence của capture còn sống | Báo recovered; không gọi lại OnConnect để tạo capture trùng |
| Hết data recovery timeout | Dừng các source bị ảnh hưởng, báo FAILED/data unavailable | Control vẫn sống để quan sát/stop; không tự restart capture nếu thiếu reconciliation |
| Control disconnect/heartbeat expiry | Dừng capture, cancel mọi data stream/ticket, discard queue theo generation | Unregister đúng owner, kích hoạt recovery theo desired state khi reconnect |
| Auth/protocol/layout lỗi từ data stream đã bind | Không retry như lỗi mạng; báo lỗi terminal và đóng cặp stream/control generation | Giữ nguyên nhân lỗi, không fallback combined/v1 |
| Local encoder lỗi | Fail đúng source theo Phase 3 | Source khác/control tiếp tục |
| Attach stale hoặc ticket sai | Reject stream xin attach; không publish | Không hủy control owner hợp lệ khác |

Reattach sử dụng exponential backoff có jitter/cap, chỉ một retry worker; không
tạo RPC/goroutine không giới hạn. Recovery timeout tính theo một đợt mất data,
không reset chỉ vì đã xin được ticket; chỉ kết thúc khi readiness handshake
hoàn tất. Grant/attach/ready race với control disconnect phải cleanup đúng owner.

Trong DATA_DOWN, reporter cần phân biệt trạng thái này với control unavailable.
Batch mới bị drop phải được application/metrics xử lý như mất data được đo, không
biến mỗi batch thành source error làm hỏng recovery window. Batch chưa gửi bị
discard và batch in-flight không rõ kết quả có metric riêng, không replay tự động.

Sequence tracking phía server thuộc control/capture generation, không reset khi
chỉ data reattach. Source restart có capture generation mới; sequence reset lúc
đó không được gán cho source cũ. Peer legacy giữ semantics legacy.

Data gián đoạn làm recording có khoảng mất dữ liệu: báo chất lượng degraded/
partial cho source/session và persist nguyên nhân. Khi source tiếp tục sau
recovery, gap đã biết không được biến mất khỏi metadata lúc finalize. Không gọi
recording COMPLETED với nghĩa đầy đủ dữ liệu nếu đã biết có drop hoặc in-flight
không xác định; giữ phân biệt kết thúc sạch với tính đầy đủ của capture.

## 7. Stop, drain và thứ tự giữa hai stream

Control status có thể tới trước packet đã gửi trên data stream; gRPC không
đảm bảo thứ tự xuyên hai RPC. `STOPPED` local chỉ xác nhận capture engine đã
dừng, không xác nhận packet cuối đã được server ingest.

Luồng stop sạch:

1. Server gửi stop có command ID và capture generation, ghi trạng thái đang
   dừng nội bộ. Client có thể theo dõi tiến trình; không finalize recorder chỉ
   dựa trên status dừng engine.
2. Agent ngừng capture và đóng admission cho source đó. Xác định ranh giới các
   batch đã nhận vào queue; không nhận thêm batch cùng capture generation.
3. Data sender drain các batch đã nhận trước ranh giới, sau đó gửi SourceBarrier
   có command/capture/data generation và thông tin drop/gap đã biết. Barrier
   được đặt sau batch của source đó; không đi qua priority queue để vượt packet.
4. Server xử lý barrier trong thứ tự data ingress: mọi batch trước barrier đã
   publish vào pipeline trước khi ack. Barrier ack chỉ xác nhận ingest, chưa
   xác nhận fsync hoặc recorder finalize.
5. Server kết hợp local-stop status và barrier tương ứng, drain reorder/recording
   theo lifecycle session hiện tại rồi finalize. Session nhiều source chờ mọi
   source hoặc timeout; dừng một source không đóng nhầm cả session.

Barrier có thể tới trước status; state phải join được hai sự kiện theo command/
capture generation mà không chờ giữ lock. Control handler không block trong lúc
đợi data barrier. Cơ chế này cần thay đổi orchestration stop/session, không chỉ
thêm RPC. Giữ trạng thái public nhất quán; không trả kết quả đã finalize đầy đủ
khi thực tế đang chờ drain.

Deadline stop/drain bao gồm chờ queue và barrier. Nếu data down, queue bị discard,
barrier mất, control mất hoặc hết deadline: dừng chờ có giới hạn, ghi số liệu và
nguyên nhân không hoàn tất drain, finalize partial/error theo recording contract.
Không chờ data reconnect vô hạn để trả stop. Peer combined giữ đường stop cũ,
không gửi barrier mới cho peer chưa quảng bá hỗ trợ.

## 8. Metrics và report

Bổ sung/chuẩn hóa metric có label `mode`, `stream` hoặc nhóm lỗi cố định:

- Control/data connection state, attach failures, reconnects và recovery duration.
- Heartbeat interval, acknowledgement RTT và số lần heartbeat expiry.
- Command queue wait, start/stop result latency và stop/drain duration/timeout.
- Data queue depth/capacity, overflow, DATA_DOWN drops và generation discard.
- Batch encoding, grpc send duration, wire validation errors và bytes/packet.
- Control queue overflow, status delivery failures và control Send stall.
- Số source/session bị degraded/partial do data gap.
- CPU, heap/RSS, goroutines và queue utilization cho cả agent/server.

Thêm heartbeat acknowledgement cho peer hỗ trợ để đo RTT bằng monotonic elapsed
time tại agent. Đo command result latency trên đồng hồ server từ command ID tới
result tương ứng; stop drain báo riêng. Không lấy chênh lệch clock agent/server
làm RTT, không coi `stream.Send` thành công là command đã thực thi.

Không gắn node/session/source ID, command ID, epoch hoặc ticket vào metric label.
Log correlation ID có giới hạn tần suất và không chứa credential. Report text/
JSON và `.prom` snapshot trước/sau; không cần CI/dashboard.

## 9. Kiểm thử bắt buộc

- [ ] Đủ ma trận legacy/Phase 3/Phase 4, auto/combined/strict split và encoding hỗ trợ.
- [ ] Ack selection trước start; start chỉ sau data accepted + ready confirmation.
- [ ] ReadyAck trước start và data admission, kể cả reattach khi capture còn sống.
- [ ] Prepared handshake timeout không leak ticket/state/RPC/goroutine.
- [ ] AgentToken hợp lệ cho hai RPC; ViewerToken và credential không hợp lệ bị từ chối.
- [ ] Data stream sai owner/ticket/epoch và attach replay không publish được packet.
- [ ] Duplicate node/control replacement: epoch cũ không publish hoặc xóa owner mới.
- [ ] Một data stream active; concurrent reattach và stream cũ bị fence đúng lúc.
- [ ] Audience/attachment/boot binding có negative tests; capability Phase 4 chỉ
  single-audience, generation/barrier không giả định namespace global vĩnh viễn.
- [ ] Data Send bị block nhưng heartbeat/stop vẫn có progress và đạt deadline.
- [ ] Capture startup/filter compile chậm không block control receive/heartbeat.
- [ ] Command/status queue đầy có hành vi có giới hạn, không mất stop âm thầm.
- [ ] Data EOF không chạy node-disconnect hook hoặc StopAll ngay lập tức.
- [ ] DATA_DOWN drop được đếm; recovery giữ sequence và không mở capture trùng.
- [ ] Quá recovery timeout fail source; control vẫn nhận stop/status.
- [ ] Control mất/expiry hủy cả cặp stream, ticket và capture generation.
- [ ] Lỗi protocol wire terminal không bị xử lý như retry transient hoặc downgrade.
- [ ] Stop status đến trước/sau barrier đều đúng; queue đầy không làm barrier vượt packet.
- [ ] Multi-source stop, recorder chậm, barrier mất và timeout finalize đúng mức độ đầy đủ.
- [ ] Capture/source generation cũ không gửi status hoặc data ảnh hưởng source mới.
- [ ] Sender local error vẫn cô lập source; drop/in-flight không bị đếm trùng.
- [ ] Race/lifetime tests, leak tests, Linux build và PCAPNG correctness.

## 10. Benchmark, go/no-go và triển khai

### 10.1. Baseline và harness trước tích hợp

Lưu baseline combined với encoding cố định, cùng hardware, AF_PACKET/ring, batch
size, queue size, metrics sampling và resource limit. CPU/profile phải chỉ ra
blocking ở sender, command handler hoặc shared lock; không gán mọi latency cho
gRPC khi thiếu evidence.

Xây harness chặn data Send/receive và làm chậm publish/capture startup có kiểm
soát; phát heartbeat/start/stop đồng thời. Chạy một/nhiều source. Có thể test hai
stream và lifecycle trước khi đưa vào đường capture production.

Trước tích hợp, ghi vào report các ngưỡng và checklist:

- [ ] Baseline control latency dưới tải và nguyên nhân blocking đã đo được.
- [ ] Chốt P99 heartbeat RTT, command queue wait và stop/drain latency mục tiêu.
- [ ] Chốt handshake/recovery/drain timeout và giới hạn queue/RPC/goroutine.
- [ ] Chốt throughput/loss/P99 packet regression tối đa và memory budget.
- [ ] Harness chứng minh split có tiến triển control khi data block, không leak
  hoặc vượt budget và không tạo duplicate capture/publish.
- [ ] Ghi `GO`, `ADJUST` hoặc `NO-GO` kèm evidence. Chưa đạt thì điều chỉnh/hoãn
  integration; profiling hoặc test build đơn lẻ không đủ làm cổng GO.

### 10.2. Kubernetes benchmark và nghiệm thu

Chạy cùng một candidate, lần lượt combined và strict split, cùng codec. Thử tải
nhẹ, step-load tới ngưỡng loss và tải bão hòa; packet 64/512/1500 bytes, một/nhiều
source, một/nhiều subscriber và recorder chậm. Có warm-up, ít nhất ba trial mỗi
cấu hình, không lấy run generator saturated làm kết quả capacity.

Fault injection cần phân biệt: chỉ data RPC, shared TCP connection và toàn server.
Hai stream cùng connection không thể giữ control sống nếu shared TCP bị ngắt;
đánh giá case đó bằng thời gian reconnect/cleanup, không đặt tiêu chí cách ly
không thể đạt. Nếu shared connection contention vẫn làm control trễ quá ngưỡng,
đánh giá connection riêng như một thay đổi có benchmark, binding và rollback
riêng; không thêm nhiều lane để che nút thắt.

Nghiệm thu khi:

- [ ] Control P99 và stop/drain đạt ngưỡng dưới tải/injection đã chốt.
- [ ] Throughput, packet loss và packet latency không regression vượt ngưỡng.
- [ ] Auth, compatibility, fencing, data recovery và rollback đều đạt.
- [ ] Memory/goroutine bounded, hồi phục sau drain/disconnect theo budget.
- [ ] PCAPNG đúng; drop/gap/drain failure được thể hiện trong recording metadata.
- [ ] Report chứa mode/codec, commit, config, scenario, trial count và metric snapshots.

### 10.3. Thứ tự bàn giao và rollout

1. **Baseline/harness:** control timing, blocking profile, fault harness và ngưỡng.
2. **Protocol/lifecycle:** schema, auth routes, binding/fencing, readiness và stop
   barrier; tests trước khi nối production sender. Đi qua cổng go/no-go.
3. **Agent/server integration:** supervisor, queue/command executor riêng, registry
   readiness, recovery/drop policy và recorder stop orchestration.
4. **Vận hành/kiểm chứng:** config/metrics, compatibility, Linux/Kubernetes tests,
   benchmark và tài liệu canary/rollback.

Nâng server trước với split disabled, giữ agent combined. Canary một agent strict
split rồi auto, kiểm tra control latency, data gaps và memory; chỉ mở rộng khi
nghiệm thu đạt. Rollback bằng ép combined hoặc tắt split offer, rollout/reconnect
để chọn lại mode; không chuyển mode giữa capture đang chạy. Rollout có thể mất
packet trong khoảng chuyển connection và phải ghi nhận đúng, không hứa replay.

Chưa chạy runtime/Kubernetes thì chỉ ghi implementation hoàn tất, không đánh dấu
Phase 4 đã nghiệm thu. Không commit/tag hoặc deploy cluster trong công việc viết
plan này; các bước đó thực hiện khi được yêu cầu.

## 11. Nhật ký quyết định

Mục 1–10 là đặc tả hiện hành; nhật ký chỉ giải thích các lựa chọn đã hợp nhất.

| Quyết định | Lý do | Đặc tả |
| --- | --- | --- |
| Giữ Connect, thêm ConnectData; một cặp stream mỗi agent | Additive migration, giới hạn độ phức tạp ban đầu | Mục 1, 3 |
| Stream mode và packet encoding là hai capability riêng | Tách hiệu quả Phase 3 khỏi Phase 4 | Mục 2, 4 |
| Shared ClientConn trước, connection riêng sau nếu cần | Đo đúng lợi ích scheduling và giới hạn shared HTTP/2/TCP | Mục 1, 10 |
| Prepared → attach ack → ReadyConfirm/ReadyAck → active | Đảm bảo start/data admission không vượt readiness xuyên hai stream | Mục 4 |
| Ticket/epoch và một data stream active trong audience Phase 4 | Fence stale/replayed attach; contract scope mở rộng được cho Phase 6 | Mục 4 |
| Data reconnect có recovery window; control tiếp tục | Tránh StopAll chỉ vì data RPC gặp lỗi transient | Mục 6 |
| Giữ sequence qua data reconnect, không replay batch | Không che gap hoặc tạo duplicate khi giao nhận chưa rõ | Mục 6 |
| Stop status kết hợp data barrier và drain deadline | Không finalize trước packet cuối hoặc chờ vô hạn | Mục 7 |
| Codec/local error giữ chính sách Phase 3 | Cô lập source thay vì reconnect cả node | Mục 5, 6 |
| Cổng GO trước tích hợp và nghiệm thu runtime riêng | Không coi hai RPC hoặc build pass là bằng chứng control isolation | Mục 10 |

## 12. Đánh giá plan

Phần này ghi lại kết quả review plan dựa trên code hiện tại. Đây là các nhận định
từ việc đọc code, chưa được xác nhận bằng profiling hoặc benchmark. Mục 1–11 vẫn
là đặc tả hiện hành cho tới khi các đề xuất dưới đây được chốt và hợp nhất.

### 12.1. Điểm mạnh

- Tách stream mode và packet encoding thành hai trục negotiation độc lập, tránh
  đo lẫn hiệu quả Phase 3 và Phase 4.
- Nêu rõ giới hạn của shared `ClientConn`/TCP và không đặt tiêu chí cách ly mà
  kiến trúc không thể đạt.
- Nhận diện đúng rằng `STOPPED` local không xác nhận packet cuối đã được server
  ingest; có data barrier và drain deadline.
- Bảng vòng đời lỗi ở mục 6 phân biệt data down với control down, lỗi terminal
  với lỗi transient.
- Auth cho RPC mới được nêu đúng chỗ: `AuthConfig.tokensForMethod` hiện rơi vào
  nhánh default (admin token) cho method chưa liệt kê, nên agent sẽ không attach
  được nếu quên cập nhật.
- Có cổng GO/ADJUST/NO-GO và nhật ký quyết định ngay từ đầu.

### 12.2. Điểm yếu

1. **[P1] Thiếu nhánh sửa trong combined mode trước khi tách RPC.** Trong code
   hiện tại có ba nguyên nhân làm control trễ:
   - Agent xử lý command đồng bộ trong vòng lặp send của
     `grpcclient.AgentTransport.Connect`. Start command compile filter bằng
     subprocess `dumpcap -ddd` và mở ring, chặn heartbeat và gửi batch.
   - Server gọi `Publish` đồng bộ trong vòng lặp `AgentServer.Connect`; `Publish`
     chờ `pipeline.mu`, lock này bị `emitUntil` giữ suốt fan-out. Command gửi
     xuống agent cũng bị trễ theo.
   - Head-of-line blocking trên một HTTP/2 stream khi server ngừng đọc do
     backpressure. Đây là nguyên nhân duy nhất thực sự cần split.

   Hai nguyên nhân đầu sửa được trong combined mode, nhưng mục 10.3 đặt
   chúng ở bước integration sau protocol split, khiến chúng phụ thuộc split.
2. **[P1] Chưa tính chi phí phát sinh do chính split.** Barrier/drain ở mục 7 chỉ
   cần vì tách stream: ở combined mode, `STOPPED` đi sau batch trên cùng stream
   nên thứ tự đã được đảm bảo. DATA_DOWN, recovery window và ticket fencing cũng
   chỉ xuất hiện vì split. Cổng go/no-go ở mục 10.1 chỉ kiểm tra harness có tiến
   triển control, chưa so lợi ích control latency với toàn bộ chi phí này.
3. **[P2] Handshake có thể dư một round trip.** Luồng grant → attach →
   DataAccepted → ReadyConfirm → ReadyAck chưa chỉ ra race nào cần ReadyConfirm.
   Server có thể gửi ReadyAck trên control ngay sau khi chấp nhận attach, kèm data
   generation; agent xử lý control theo thứ tự nên start vẫn đến sau ReadyAck, và
   agent chỉ mở data admission khi nhận ReadyAck.
4. **[P2] Lỗi hiện có bị gộp vào phạm vi split.**
   - Server chưa có heartbeat expiry: `AgentRegistry` chỉ cập nhật `lastSeenAt`.
     gRPC keepalive cũng chưa được cấu hình.
   - Register trùng node không fence connection cũ: `register()` ghi đè
     `agents[node]`, nhưng vòng lặp Connect cũ vẫn tiếp tục publish packet.

   Đây là lỗi correctness của combined mode hiện tại, không phụ thuộc split.
5. **[P2] Quan hệ với negotiation Phase 3 chưa rõ.** Phase 4 dùng selection
   acknowledgement, Phase 3 cũng định nghĩa message xác nhận protocol. Chưa chốt
   đây là một message mở rộng hay hai message, và ai định nghĩa nó nếu Phase 3 bị
   NO-GO. Thứ tự ack/start có nguy cơ được hiện thực hai lần.
6. **[P3] Khó đọc vì toàn văn xuôi.** Plan có nhiều trạng thái ở cả agent và
   server cùng message xuyên hai stream, nhưng không có sequence diagram hoặc bảng
   state machine. Checklist mục 9 khó ánh xạ vào từng chuyển trạng thái.
7. **[P3] Thứ tự Phase 4/Phase 5 chưa được cân nhắc lại.** Recorder hiện gọi
   `fsync` trong cùng goroutine ghi; storage chậm dẫn tới queue overflow và
   recording `PARTIAL`. Nếu recording là yêu cầu chính, Phase 5 giải quyết rủi ro
   mất dữ liệu cụ thể hơn Phase 4.

### 12.3. Đề xuất

1. **Thêm bước sửa trong combined mode trước cổng GO cho split:**
   - Agent: command executor bất đồng bộ, có giới hạn, thứ tự theo capture source;
     vòng lặp send/heartbeat không chờ capture startup.
   - Server: tách receive/publish khỏi vòng lặp gửi command; không giữ lock
     pipeline trong lúc fan-out.
   - Đo lại control latency dưới tải sau thay đổi này.
2. **Tách lỗi hiện có thành điều kiện tiên quyết, độc lập split:**
   - Heartbeat expiry phía server, kết hợp gRPC keepalive
     (`keepalive.ServerParameters`, `EnforcementPolicy` và client parameters).
   - Fence connection cũ khi register trùng node: connection bị thay thế không
     được publish tiếp và không được unregister owner mới.
3. **Siết cổng GO cho split:** chỉ triển khai split khi, sau bước 1, control P99
   vẫn vượt ngưỡng và profile chứng minh nguyên nhân là head-of-line blocking trên
   stream. Report go/no-go ghi rõ chi phí phát sinh (barrier, DATA_DOWN, fencing,
   orchestration stop) bên cạnh lợi ích đo được.
4. **Rút gọn handshake:** bỏ ReadyConfirm nếu không có race cụ thể; nếu giữ, ghi
   lý do và kịch bản race vào mục 11.
5. **Chốt quan hệ negotiation với Phase 3:** dùng một selection message được mở
   rộng cho cả encoding và stream mode; nếu Phase 3 NO-GO, Phase 4 định nghĩa
   message này với cùng quy tắc thứ tự ack trước start.
6. **Bổ sung sơ đồ:** sequence diagram cho mục 4.1 và mục 7; bảng state machine
   agent (`CONNECTING → PREPARED → READY ⇄ DATA_DOWN → FAILED`) và server; ánh xạ
   checklist mục 9 theo chuyển trạng thái.
7. **Đánh giá lại thứ tự Phase 4/Phase 5** sau khi có số đo control latency và
   recording overflow.

Thứ tự triển khai đề xuất:

1. Baseline và harness (giữ như mục 10.1).
2. Sửa lỗi hiện có (heartbeat expiry, keepalive, fence register trùng) và sửa
   control trong combined mode (command executor bất đồng bộ, tách publish). Đo
   lại.
3. Cổng GO cho split dựa trên evidence head-of-line blocking.
4. Protocol/lifecycle split với handshake rút gọn và barrier.
5. Integration, vận hành và kiểm chứng Kubernetes.
