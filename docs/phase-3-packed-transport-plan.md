# Phase 3 — Packed transport protocol v2

Trạng thái: **đã lên kế hoạch, chưa triển khai**.

Tài liệu này cụ thể hóa Giai đoạn 3 trong
[`performance-roadmap.md`](performance-roadmap.md), dựa trên contract batch của
[`Phase 1`](phase-1-batch-pipeline.md) và capture engine
[`Phase 2`](phase-2-afpacket.md).

## 1. Mục tiêu và phạm vi

Tối ưu đường truyền packet từ agent tới server bằng packed protobuf: một payload
liên tục cho mỗi batch cùng các mảng metadata, thay cho một protobuf object cho
từng packet.

Mục tiêu cần kiểm chứng:

- Giảm allocation/packet và chi phí encode/decode.
- Giảm CPU và GC khi packet rate cao.
- Giữ chính xác payload, timestamp, sequence number và thông tin capture source.
- Hỗ trợ nâng cấp agent/server độc lập và rollback về protocol v1.
- Duy trì bounded queue, giới hạn batch và chính sách drop của Phase 1.

Phạm vi Phase 3 là transport agent → server. API stream server → client,
benchmark client và định dạng PCAPNG tiếp tục sử dụng contract hiện tại.

Các phần ngoài phạm vi:

- Tách control/data stream hoặc thêm data lane: thuộc Phase 4.
- Thay gRPC, thêm compression hoặc xây custom codec.
- Memory pooling có reference counting và vòng đời buffer phức tạp.
- Tối ưu reorder heap, storage hoặc triển khai HA.
- CI và dashboard; kết quả dùng report text/JSON và metric snapshot.

## 2. Hiện trạng, baseline và phạm vi thay đổi

| Vị trí | Hiện trạng | Hướng xử lý |
| --- | --- | --- |
| `grpcclient.Reporter` | Convert domain batch sang protobuf trước khi enqueue | Queue giữ immutable domain batch, convert khi gửi |
| `grpcapi.PacketBatchToProto` | Tạo protobuf object cho mỗi packet | Encoder v2 tạo payload chung và các mảng metadata |
| `grpcapi.PacketBatchFromProto` | Copy payload riêng từng packet | Kiểm chứng ownership rồi bỏ copy trên v1; decoder v2 tham chiếu payload chung |
| `AgentServer.Connect` | Chỉ nhận batch v1 | Nhận v1/v2 theo protocol đã thương lượng |
| Registration | Chưa có capability negotiation | Quảng bá capability và xác nhận lựa chọn protocol |

Trước khi thay transport, lưu benchmark v1 hiện tại, kiểm chứng ownership rồi đo
v1 đã bỏ copy thừa. Bắt buộc xác nhận payload không bị mutate hoặc reuse qua
reorder, subscriber, recorder và nơi gọi converter ở client. Có lifetime test và
race test; không coi race test đơn lẻ là bằng chứng đầy đủ về ownership.

So sánh ba mốc riêng: **v1 hiện tại → v1 tối ưu → v2**. Quyết định tiếp tục v2
dựa trên v1 tối ưu, theo cổng go/no-go ở mục 9. Có thể xây codec và microbenchmark
khi benchmark Phase 2 chưa hoàn tất; tích hợp transport cần baseline và profiling,
còn nghiệm thu end-to-end cần môi trường capture ổn định trên Kubernetes.

Data path mục tiêu:

```text
Capture engine
  → immutable domain batch → kiểm tra metadata/giới hạn
  → bounded outbound queue
  → chọn encoder theo connection
  → gRPC AgentMessage
  → validate/decode
  → domain.PacketBatch
  → sequence tracking → reorder → fan-out/recorder
```

## 3. Schema protobuf

Bổ sung `PackedPacketBatch` trong `api/capmesh/v1/capture.proto`:

| Field | Biểu diễn |
| --- | --- |
| `session_id`, `node_name`, `interface_name` | Một lần mỗi batch |
| `source` | Một `CaptureSource` mỗi batch |
| `timestamp_ns` | `repeated int64` |
| `captured_lengths`, `original_lengths` | `repeated uint32` |
| `link_type` | Một `uint32` cho cả batch |
| `sequence_numbers` | `repeated uint64` |
| `payload` | `bytes` chứa dữ liệu packet liên tiếp |

Schema phải giữ đầy đủ source và sequence number. Numeric repeated fields dùng
packed encoding của proto3. Không truyền mảng offsets; decoder tính vị trí packet
bằng tổng tích lũy captured lengths.

Quy tắc layout:

- Số packet phải dương và bằng độ dài của từng mảng metadata.
- Bắt đầu đọc payload tại vị trí 0; mỗi packet tiến thêm captured length của nó.
- Tổng captured length bằng kích thước payload.
- Không có khoảng trống, vùng chồng lấn hoặc trailing bytes.
- Mọi packet trong batch có cùng link type. Encoder phải kiểm tra invariant này;
  batch hỗn hợp bị từ chối theo mục 5, không lấy link type packet đầu áp dụng
  âm thầm cho toàn batch.
- Packet không bị loại chỉ vì timestamp hoặc sequence không tăng; sequence
  tracking và reorder tiếp tục xử lý các trường hợp đó.

Thêm field `packed_batch` vào `AgentMessage`, capability vào `RegisterAgent` và
message xác nhận protocol vào `AgentCommand`, sử dụng field number còn trống.
Giữ nguyên field number và RPC cũ; không chuyển các field hiện tại sang `oneof`.
Server phải từ chối message chứa đồng thời batch v1 và packed batch.

Regenerate Go bindings qua target `make generate`; không sửa generated code
bằng tay.

## 4. Capability negotiation và tương thích

Cấu hình dự kiến:

```text
CAPMESH_AGENT_TRANSPORT_PROTOCOL=auto  # auto | v1
CAPMESH_SERVER_PACKED_TRANSPORT_ENABLED=true
```

Luồng connection mới:

1. Agent tạo connection generation mới, register node/interface, protocol hỗ trợ
   và giới hạn nhận/gửi cần thiết.
2. Server validate registration và chọn protocol/giới hạn chung. Với peer quảng
   bá capability, server gửi xác nhận đồng bộ **trước `registry.register()`**.
   Gửi thất bại thì kết thúc connection, không register node đó.
3. Sau khi gửi xác nhận, server mới register connection và cho callback
   `OnConnect` enqueue start command. Ack và command dùng cùng một luồng gửi.
4. Agent xử lý xác nhận trước start command, rồi encode batch theo protocol và
   giới hạn đã chọn.
5. Mỗi lần reconnect, hủy connection context cũ, reset lựa chọn về v1 và thương
   lượng lại. Queue/event của generation cũ không được chuyển sang connection mới.

Agent mới mặc định gửi v1 cho tới khi nhận xác nhận v2. Server cũ không gửi xác
nhận thì connection vẫn hoạt động với v1, không chờ handshake vô thời hạn. Server
mới chỉ gửi xác nhận cho agent quảng bá capability, để agent cũ tiếp tục nhận
các command như trước.

Khi agent nhận start command mà chưa có ack, connection được khóa ở v1 cho tới
khi disconnect. Ack muộn, lặp lại hoặc chọn protocol không được agent quảng bá
là lỗi negotiation; không đổi encoding khi capture đã bắt đầu. Khi chưa có ack
hoặc start command từ peer legacy, agent chỉ gửi control message. Sau start
legacy được gửi batch v1; không nhận batch từ source/generation cũ.

Với peer mới, phải hoàn tất negotiation trước start capture; protocol ổn định
trong vòng đời connection. Không đổi encoding của batch đang gửi hoặc tái sử
dụng lựa chọn v2 từ connection cũ.

| Agent | Server | Kết quả |
| --- | --- | --- |
| Cũ | Mới | v1 |
| Mới | Cũ | v1 |
| Mới, `auto` | Mới, bật packed | v2 |
| Mới, ép `v1` | Mới | v1 |
| Mới | Mới, tắt packed | v1 |

Giới hạn được chọn phải nằm trong giới hạn local và giới hạn peer quảng bá,
bao gồm packet count, payload bytes và encoded message bytes. Với peer legacy,
dùng giới hạn tương thích của bản legacy được kiểm thử; không giả định peer đó
đã nhận hoặc hiểu các field negotiation mới.

Thứ tự ack/start phải được đảm bảo bằng cấu trúc trên và kiểm thử với callback
`AgentRegistry.OnConnect` tự gửi start command ngay sau registration.

## 5. Agent sender và ownership

### 5.1. Queue và kiểm tra trước enqueue

- Outbound queue giữ immutable domain batch/status cùng session ID, source ID,
  connection generation và capture generation dùng cho xử lý lỗi/metrics.
- Kiểm tra connection và context trước khi enqueue; thao tác enqueue quyết định
  queue còn chỗ bằng non-blocking send. `len(queue)` chỉ là kiểm tra nhanh.
- Kiểm tra metadata trước enqueue: packet count, captured length bằng độ dài
  data, original length hợp lệ, tổng payload, source identity và link type đồng
  nhất khi dùng v2. Không pack/marshal payload ở bước này.
- Giữ giới hạn số entry và drop khi queue đầy. Queue-full là drop thông thường,
  không làm capture source thất bại.
- `SendBatch()` thành công chỉ có nghĩa queue đã nhận batch, không xác nhận
  encoding, `stream.Send` hoặc server đã nhận thành công.
- Một sender thực hiện encode và `stream.Send`, kiểm tra generation/source state
  trước khi gửi. Disconnect discard entry chưa gửi của generation cũ.
- Payload và packet slices đã enqueue phải immutable tới khi gửi xong/discard.

### 5.2. Lỗi phía sender

| Loại lỗi | Hành vi |
| --- | --- |
| Metadata không hợp lệ trước enqueue | Trả typed error cho source; không enqueue; đếm batch/packet bị loại |
| Queue đầy | Trả queue-full; đếm overflow/drop theo semantics Phase 1; capture tiếp tục |
| Encoding hoặc encoded size không hợp lệ sau enqueue | Không gửi batch; đếm lỗi/drop; phát sự kiện lỗi cho đúng capture source |
| Entry thuộc source đã thất bại | Discard entry; đếm discard; không encode và không phát lỗi source lần nữa |
| Connection/context cũ | Discard entry chưa gửi; đếm discard; không báo lỗi vào source mới |
| `stream.Send` hoặc receive stream thất bại | Kết thúc connection, cleanup/discard và reconnect theo cơ chế hiện tại |

Lỗi metadata/encoding/message size là lỗi xác định của source hoặc cấu hình,
không tự retry cùng batch bằng v1 và không chủ động đóng connection chung để
retry. Source đó chuyển `FAILED`, dừng capture và không gửi thêm batch của lần
capture đã lỗi. Các source khác tiếp tục sử dụng connection.

Application nhận lỗi bất đồng bộ qua một kênh sự kiện có giới hạn cho từng
capture đang hoạt động; khóa định danh gồm session/source và capture/connection
generation. Chỉ giữ lỗi đầu tiên cho mỗi lần capture. Phải đăng ký nơi nhận sự
kiện trước batch đầu tiên, hủy khi source kết thúc và không chặn sender khi báo
lỗi. Không để event của lần capture cũ làm dừng source vừa restart cùng ID.

Handler phía application dừng capture và yêu cầu gửi `CaptureStatus FAILED`.
Status được ưu tiên, có giới hạn và cũng do sender duy nhất gửi; sender không
được gọi hàm enqueue blocking vào chính queue mình đang drain. Đếm drop đúng
một lần giữa reporter, sender và metrics wrapper; báo rõ số entry còn chờ bị
discard vì source đã thất bại.

Lỗi `stream.Send` có thể khiến kết quả giao nhận batch đang gửi không xác định.
Phân biệt batch chưa gửi chắc chắn bị discard với batch in-flight; không ghi
nhận đã được server nhận hoặc tự replay khi chưa có acknowledgement dữ liệu.

### 5.3. Payload arena

Encoder v2 bản đầu copy payload vào một buffer liên tục, cấp phát theo tổng
captured length đã validate. Hoãn fast path tái sử dụng arena AF_PACKET.

Nếu triển khai fast path sau này, cần contract payload/offset tường minh xuyên
suốt capture → domain → queue → sender và test chứng minh mọi packet nằm trong
payload công bố. Cắt theo snaplen trước append chỉ loại bỏ một nguyên nhân
reallocation, không đảm bảo mọi packet dùng chung backing array. Không suy
luận từ địa chỉ slice hoặc coi transport này là end-to-end zero-copy.

## 6. Server decoder và giới hạn

Trước khi publish batch v2, validate:

- Protocol của message phù hợp connection đã thương lượng.
- Batch có số packet hợp lệ, các mảng có cùng độ dài.
- Tổng tích lũy captured lengths không overflow và không vượt payload còn lại.
- Layout liên tục, không chồng lấn hoặc thừa dữ liệu.
- Captured length không lớn hơn original length.
- Link type và metadata cần thiết không bị mất qua encode/decode.
- Số packet, payload bytes và encoded message bytes nằm trong giới hạn.
- Danh tính node nhất quán với agent đã register.

Validation diễn ra sau protobuf unmarshal nhưng trước khi cấp phát domain packet
slices hoặc publish. Giới hạn gRPC receive phải bảo vệ bước nhận/unmarshal;
validation ứng dụng không ngăn được allocation đã xảy ra trong protobuf decoder.

Sai protocol, sai danh tính hoặc sai cấu trúc packed batch thì tăng metric theo
nhóm lỗi, log có giới hạn tần suất và đóng stream với gRPC status rõ ràng. Batch
vượt giới hạn trả `ResourceExhausted`; batch sai cấu trúc trả `InvalidArgument`.
Không publish batch lỗi, không tự fallback v1 và giữ thông tin nguyên nhân qua
reconnect. Việc đóng stream có thể ảnh hưởng mọi source của node; đây là chính
sách đối với lỗi peer nhận qua wire, khác lỗi local có thể cô lập ở mục 5.

Giới hạn payload không đồng nghĩa với giới hạn gRPC message. Chốt packet count,
payload bytes, metadata/source string bounds và encoded message bytes; đặt
gRPC send/receive limit tường minh ở agent/server. Giá trị mặc định phải tương
thích peer legacy được kiểm thử (server hiện tại dùng receive limit 4MiB).

Validate cấu hình khi khởi động bằng upper bound gồm `MaxPackets`, payload và
protobuf envelope cho cả v1/v2. Source metadata phát sinh lúc runtime cũng phải
được validate theo bounds. Sau negotiation, kiểm tra cấu hình source theo giới
hạn peer trước start; cấu hình không đáp ứng thì fail source trước capture.

Không triển khai batch splitting trong Phase 3. Sender kiểm tra `proto.Size`
của toàn bộ `AgentMessage` mỗi batch trước `stream.Send`; vượt limit được xử lý
theo mục 5. Không tăng receive limit âm thầm để bù cấu hình không hợp lệ. Thực thi
giới hạn riêng cho agent ingress; không làm API client cũ bị từ chối dữ liệu vốn
được hỗ trợ khi thay đổi cấu hình dùng chung.

Sau decode, `Packet.Data` có thể là slice tham chiếu payload protobuf. Payload
phải sống tới khi consumer cuối cùng giải phóng batch; không tái sử dụng buffer
trong thời gian đó. Giữ chung logic sequence tracking và publish cho v1/v2.

Một packet còn trong reorder hoặc subscriber queue có thể giữ toàn bộ payload
đầu vào; rebatch có thể giữ nhiều payload khác nhau. Giới hạn payload và queue
entry không tự tạo ra giới hạn memory toàn pipeline.

Chốt memory budget cho agent/server trước thử nghiệm retention, gồm workload,
số source/subscriber, reorder window, queue capacity, peak heap/RSS và thời gian
memory trở lại mức ổn định sau drain. Không tracking reference count. Nếu vượt
budget, đánh giá compact payload một lần tại rebatch trước fan-out, rồi benchmark
lại hoặc giảm giới hạn batch trên cả hai nhánh so sánh. Chưa đạt budget thì
không bật v2 mặc định hoặc đánh dấu nghiệm thu hiệu năng.

## 7. Metrics và report

Bổ sung các tín hiệu có label cardinality thấp:

- Connection đang dùng protocol nào; số lần lựa chọn protocol.
- Batch/packet gửi và nhận theo protocol.
- Thời gian pack và decode theo protocol.
- Số lỗi validation theo nhóm nguyên nhân cố định.
- Lỗi sender trước/sau enqueue, packet/batch bị loại vì encoding, size hoặc
  source đã thất bại; tách khỏi queue overflow và disconnect discard.
- Số source thất bại do sender và lỗi gửi status; in-flight không xác định kết
  quả được tách khỏi batch chưa gửi chắc chắn bị discard.
- Encoded message size được lấy mẫu.

Không gắn session/source ID vào label. Log có thể chứa ID phục vụ truy vết và
phải giới hạn tần suất. Các counter mang tên sent nhưng hiện tính queue acceptance
phải giữ help text rõ ràng; không dùng chúng như xác nhận server đã nhận.

Kiểm tra `proto.Size` mỗi batch phục vụ hard size limit; chỉ cập nhật histogram
encoded size và timing theo sampling khi cần. Không marshal thêm một lần chỉ
để đo. Giữ riêng gRPC send duration và pack/decode duration; không coi thời gian
gửi là toàn bộ latency.

Report gồm text/JSON của benchmark và snapshot `.prom` trước/sau mỗi run.

## 8. Kiểm thử

- [ ] Round-trip giữ chính xác payload và toàn bộ packet/source metadata.
- [ ] Batch một packet, nhiều packet, snaplen nhỏ và payload gần giới hạn.
- [ ] Metadata lệch độ dài, tổng length overflow, payload thừa/thiếu và message vượt limit.
- [ ] Link type cấp batch giữ chính xác; batch hỗn hợp bị từ chối trước enqueue.
- [ ] Upper bound cấu hình, runtime metadata bounds và hard size check cho v1/v2.
- [ ] Fuzz decoder: không panic hoặc publish dữ liệu chưa hợp lệ.
- [ ] Payload vẫn đúng qua reorder, fan-out và recorder sau lần nhận tiếp theo.
- [ ] Đủ năm trường hợp trong ma trận tương thích.
- [ ] Dùng fixture/server/client legacy thực sự để kiểm tra peer cũ.
- [ ] Xác nhận protocol luôn đến trước start command trên connection mới.
- [ ] Reconnect, connection replacement, queue overflow và discard metrics.
- [ ] Lỗi encoding sau enqueue fail đúng source, không reconnect cả node.
- [ ] Source khác tiếp tục gửi; status FAILED không deadlock khi queue đầy.
- [ ] Event/discard generation cũ không ảnh hưởng source restart cùng ID.
- [ ] Drop không bị đếm hai lần; source đã FAILED không tiếp tục gửi entry cũ.
- [ ] Peer gửi packed batch sai bị đóng stream, có metric/log, không tự fallback.
- [ ] Rollback về v1 và phục hồi capture khi kết nối lại.
- [ ] PCAPNG đọc được và metadata không thay đổi.
- [ ] Race test các package bị ảnh hưởng và Linux build agent/server.
- [ ] Ownership v1 qua tất cả nơi gọi converter; payload không đổi qua lần nhận kế tiếp.
- [ ] Stress retention với reorder và consumer chậm; memory hồi phục sau drain.

## 9. Benchmark và tiêu chí nghiệm thu

### 9.1. Baseline và codec benchmark

Lưu kết quả và commit tương ứng cho ba mốc:

1. V1 hiện tại, trước thay đổi ownership/converter.
2. V1 tối ưu, sau kiểm chứng lifetime và bỏ copy payload thừa.
3. V2 dùng encoder copy thông thường, chưa có arena fast path.

Quy đổi từng bước riêng và dùng **v1 tối ưu** làm đối chứng quyết định v2. So sánh
cùng packet data, batch size, giới hạn và sampling; không tính lợi ích bỏ copy
v1 thành lợi ích packed protocol.

- Encode/decode time, `allocs/op`, `B/op`; quy đổi thêm theo packet.
- Encoded message size và tốc độ xử lý packet/byte.
- Đo cả kiểm tra metadata/size, pack, marshal, unmarshal, validation và chuyển
  về domain batch. Báo cáo từng stage và tổng pipeline codec.
- Lấy CPU/heap profile v1 tối ưu dưới tải đại diện, chỉ ra tỷ trọng chi phí
  encode/decode và các nút thắt khác như reorder hoặc fan-out.
- Chạy lặp để ghi nhận biến động; không chỉ đo thao tác tạo struct protobuf.

### 9.2. Checklist go/no-go trước tích hợp transport

Codec và harness có thể làm ngay. Trước tích hợp v2 vào transport production,
phải hoàn tất checklist sau và ghi kết luận cạnh report:

- [ ] Có baseline v1 hiện tại và v1 tối ưu cùng commit/config tái lập được.
- [ ] Lifetime/race tests xác nhận bỏ copy trên v1 là hợp lệ.
- [ ] CPU/heap profile v1 tối ưu cho thấy transport có chi phí đáng để tối ưu.
- [ ] Chốt ngưỡng CPU hoặc allocation cần cải thiện từ biến động baseline,
  **trước khi đánh giá candidate**.
- [ ] V2 cải thiện tổng đường codec so với v1 tối ưu, vượt ngưỡng đã chốt;
  không chỉ cải thiện một stage bằng cách đẩy chi phí sang stage khác.
- [ ] Chốt giới hạn packet/payload/encoded size và cách áp dụng với peer legacy.
- [ ] Chốt memory budget và kịch bản retention, có harness reorder/consumer chậm
  để phát hiện khuếch đại memory trước khi rollout.
- [ ] Ghi quyết định `GO`, `ADJUST` hoặc `NO-GO`, kèm evidence và bước tiếp theo.

Ý nghĩa quyết định:

- **GO:** đủ evidence và đạt ngưỡng codec; tiếp tục tích hợp transport. Đây chưa
  phải nghiệm thu end-to-end hoặc cho phép bật v2 mặc định.
- **ADJUST:** còn biến động lớn, cấu hình/retention chưa phù hợp hoặc thiếu
  evidence; điều chỉnh và đo lại, chưa đi qua cổng tích hợp.
- **NO-GO:** lợi ích không đáng kể hoặc profiling cho thấy nút thắt ở nơi khác;
  giữ kết quả tối ưu v1 và hoãn tích hợp v2.

Thông số phải điền vào report trước phép thử tương ứng; để trống thì chưa thể
đưa ra quyết định đạt cổng hoặc nghiệm thu:

| Nhóm | Nội dung cần chốt |
| --- | --- |
| Codec | Workload, số trial, độ biến động baseline, mức giảm CPU/packet hoặc allocation/packet tối thiểu và giới hạn regression chỉ số còn lại |
| Giới hạn | MaxPackets, payload bytes, encoded bytes, metadata bounds và giới hạn legacy |
| Agent memory | Số source, queue/ring configuration, peak heap/RSS tối đa, thời gian hồi phục sau drain |
| Server memory | Reorder window, source/subscriber count, queue capacity, peak heap/RSS tối đa, thời gian hồi phục sau drain |
| End-to-end | Offered load, loss tối đa, mức regression loss/P99 tối đa, resource limit và tiêu chí generator saturation |

Ngưỡng memory và end-to-end được chốt trước thử nghiệm candidate tương ứng.
Report phải phân biệt ngưỡng đề xuất với giá trị đã đo và quyết định nghiệm thu.

### 9.3. Kubernetes benchmark

Sau tích hợp, chạy cùng một bản candidate, lần lượt ép v1 tối ưu và bật v2.
Giữ nguyên AF_PACKET, ring configuration, batch/queue limits, CPU/memory limit,
node placement và sampling. Việc benchmark Phase 2 chưa hoàn tất không chặn xây
codec; nghiệm thu end-to-end Phase 3 vẫn cần môi trường capture đã xác nhận ổn định.

- Packet size: 64, 512, 1500 bytes và mixed nếu generator hỗ trợ.
- Batch mặc định, batch nhỏ và batch gần giới hạn byte.
- Workload một source, nhiều source; một và nhiều subscriber.
- Chạy warm-up và ít nhất ba trial cho mỗi cấu hình.
- Tăng offered load theo từng bước để tìm giới hạn trước khi loss vượt ngưỡng;
  scenario preset hiện có là điểm bắt đầu, không phải trần packet rate.
- Thu throughput, loss, duplicate, P99 latency, CPU, memory, allocation và GC.
- Loại run bị generator saturation khỏi đánh giá năng lực CapMesh.
- Lưu scenario, version/commit, protocol config và metrics cạnh result JSON.
- Thử subscriber/recorder chậm và giai đoạn drain để đánh giá peak memory,
  retention và thời gian trở về mức ổn định.

Nếu cần bổ sung harness nhiều source hoặc step-load, ghi đó là công việc hỗ trợ
benchmark; giữ nguyên tiêu chí generator saturation và không đổi điều kiện giữa
v1/v2. Nếu compact rebatch hoặc đổi batch limit để đạt memory budget, đo lại
chi phí và report rõ thay đổi đó thay vì cộng lợi ích/lỗ vào packed codec.

### 9.4. Checklist nghiệm thu end-to-end

- [ ] Cổng go/no-go đạt `GO`, lưu đầy đủ evidence.
- [ ] Ma trận tương thích, correctness và rollback đều đạt.
- [ ] Sender lỗi được cô lập đúng source; metrics/drop/status không deadlock hoặc đếm trùng.
- [ ] Tổng đường codec cải thiện theo ngưỡng đã chốt so với v1 tối ưu.
- [ ] Throughput/loss/P99 end-to-end không regression vượt ngưỡng đã chốt;
  không bắt buộc throughput tăng nếu bottleneck nằm ngoài transport.
- [ ] Peak memory và thời gian hồi phục sau drain đạt budget trên cả agent/server.
- [ ] Kết quả encoded size, throughput và latency được báo cáo, kể cả khi không cải thiện.
- [ ] Runtime Linux/Kubernetes và kiểm tra PCAPNG đã hoàn tất trước rollout mặc định.

Nếu chưa chạy runtime/benchmark trên Linux/Kubernetes, chỉ đánh dấu implementation
đã hoàn tất; phần kiểm chứng hiệu năng vẫn để pending.

## 10. Thứ tự triển khai và bàn giao

1. **Baseline và tối ưu v1:** lưu mốc hiện tại, kiểm chứng ownership, bỏ copy
   thừa, chạy tests, baseline và CPU/heap profile v1 tối ưu. Bàn giao report
   phân biệt hai mốc v1.
2. **Schema và codec:** schema không offsets, link type cấp batch, encoder copy
   thông thường, validation, hard size check, round-trip/fuzz tests và codec
   benchmarks. Đi qua cổng go/no-go ở mục 9.2 trước bước 3.
3. **Transport và vận hành:** negotiation, queue, xử lý lỗi source bất đồng bộ,
   sender/receiver, reconnect, compatibility tests, metrics và flags/env.
   Bàn giao cấu hình canary/rollback và giới hạn explicit.
4. **Kiểm chứng và rollout:** workload tải cao/nhiều source, retention, Linux/
   Kubernetes benchmark, kiểm tra PCAPNG; đánh giá mục 9.4 rồi cập nhật roadmap.

Codec/harness có thể làm song song về tiến độ với lấy baseline, nhưng chưa tích
hợp transport khi thiếu evidence tại cổng go/no-go. Chia commit theo các nhóm
trên để review được từng mục đích. Tag release chỉ tạo khi người dùng yêu cầu.

Rollout đề xuất: nâng server trước, giữ v1 trong giai đoạn chuẩn bị; canary một
agent ở `auto` sau khi đạt tiêu chí tương ứng, kiểm tra protocol selection,
source errors và memory, rồi mới mở rộng agent. Tránh bật v2 đồng loạt cho mọi
agent mới khi chưa qua canary.

Rollback bằng ép agent `v1` hoặc tắt packed phía server, restart/rollout thành
phần tương ứng để connection thương lượng lại. Không thay protocol giữa
connection đang hoạt động. Nếu benchmark Linux/Kubernetes còn pending, ghi rõ
implementation đã có nhưng chưa nghiệm thu hiệu năng.

## 11. Nhật ký quyết định

Mục 2–10 là đặc tả triển khai hiện hành. Nhật ký này chỉ giải thích các quyết
định đã được đưa vào đặc tả, không chứa phương án thay thế chưa hợp nhất.

| Quyết định | Lý do | Đặc tả |
| --- | --- | --- |
| Baseline ba mốc; tối ưu ownership v1 trước khi đánh giá v2 | Tránh tính lợi ích bỏ copy thừa cho packed protocol | Mục 2, 9, 10 |
| Bỏ offsets; link type cấp batch có invariant | Giảm metadata mà giữ chính xác packet | Mục 3 |
| Ack in-band trước registry registration; protocol cố định theo connection | Tương thích peer cũ và đảm bảo ack trước start | Mục 4 |
| Encode khi gửi; lỗi local fail đúng source bằng event theo generation | Cô lập lỗi và tránh reconnect cả node hoặc deadlock queue | Mục 5 |
| Chưa splitting; validate cấu hình, metadata và encoded size thực tế | Giữ phạm vi gọn, vẫn bảo vệ hard message limit | Mục 5, 6 |
| Lỗi packed batch qua wire đóng stream, không fallback tự động | Không che lỗi peer/protocol và không publish dữ liệu sai | Mục 6 |
| Retention có budget; compact một lần trước fan-out nếu cần | Kiểm soát memory mà không thêm reference counting | Mục 6, 9 |
| Hoãn arena fast path | Ownership và reallocation cần contract/test riêng | Mục 5.3 |
| GO/ADJUST/NO-GO trước tích hợp; nghiệm thu end-to-end riêng | Chỉ tiếp tục khi có evidence và không coi build/test là số đo hiệu năng | Mục 9, 10 |
