# Nghiệm thu B1 trên Kubernetes

Kiểm tra bộ dữ liệu người chạy bàn giao ngày **05/12/2026** tại
`.cache/cfp-case-b1-evidence`. B1 đã tái lập qua một cặp smoke và ba cặp đo sau
smoke: **8/8 phép đo complete**, trong đó bốn control PASS và bốn fault FAIL
đúng SLO zero-loss. Sáu lượt trong bộ paired-trials được dùng cho bảng chính;
smoke giữ riêng, không cộng thành lần lặp thứ tư.

Thời gian trong bundle: smoke khoảng 23:57–23:59 ngày 04/12; paired-trials từ
23:59 ngày 04/12 đến 00:04 ngày 05/12, giờ Việt Nam. Đây là kiểm tra offline
artifact đã bàn giao, không chạy lại trên cluster hoặc xác nhận trạng thái
cluster hiện tại.

## Cấu hình thực tế

| Tham số | Giá trị |
| --- | --- |
| UDP frame / rate / duration | 512 byte / 1.000 pps / 30 giây; 30.000 write thành công mỗi lượt |
| Warmup / settle / drain / stream-wait | 0 / 2 / 10 / 30 giây |
| Subscriber | Index 0 nhanh; index 1 chậm; hai kết nối gRPC riêng đến cùng IP server Pod |
| Delay mỗi batch gRPC | Control 0; fault 1 giây, chỉ trong pha traffic đo |
| Reorder / snaplen / SLO | 300 ms / 65.535 byte / max loss 0%, fast-subscriber P99 500 ms |
| Receiver buffer yêu cầu / SO_RCVBUF thực tế | 4.194.304 / **425.984 byte**; read delay 0 |
| Placement runner / capture | bchnicom03 / bchnicom04 |
| Server / receiver Pod | capmesh-server-5b68bd58cf-hvfzv / capmesh-benchmark-receiver-58fcff468-54qh4 |
| Recorder | Server có env override CAPMESH_RECORD_DIR rỗng, không có args ghi đè |
| Backend cấu hình | dumpcap strict theo env của DaemonSet trong environment.txt |
| Kubernetes / kernel / runtime | v1.31.14 / 4.18.0-553.el8_10.x86_64 / containerd 1.7.24 |
| Go của benchmark | go1.25.7 linux/amd64 |

Không coi buffer yêu cầu 4 MiB là buffer thực nhận: snapshot socket báo 425.984
byte ở cả sáu lượt paired. PPS thực trong bộ này là 999,961–999,993, không có
lượt generator saturated. P99 tới **subscriber nhanh index 0** là
350,234559–350,329176 ms; không phải P99 ứng dụng hay độ trễ của subscriber chậm.

## Ba cặp sau smoke

Mỗi lượt gửi 30.000 packet, receiver và subscriber 0 đều nhận đủ. Bảng dưới là
subscriber 1; Both bằng cột số nhận, ReceiverOnly bằng cột số thiếu, hai ô
SubscriberOnly và Neither đều zero.

| Lượt | Run ID | Subscriber 1 nhận | ReceiverOnly | Delta drop server | Validity / SLO |
| --- | --- | ---: | ---: | ---: | --- |
| Control 1 | 5334439a | 30.000 | 0 | 0 | complete / PASS |
| B1 1 | 87257dd9 | 11.811 | 18.189 | 18.189 | complete / FAIL |
| Control 2 | 195f8ba5 | 30.000 | 0 | 0 | complete / PASS |
| B1 2 | c3e98a90 | 12.299 | 17.701 | 17.701 | complete / FAIL |
| Control 3 | b0a8c569 | 30.000 | 0 | 0 | complete / PASS |
| B1 3 | a28cf7a1 | 12.365 | 17.635 | 17.635 | complete / FAIL |

Subscriber chậm thiếu **58,7833–60,63%** số gửi; median số thiếu là 17.701/30.000
(59,0033%). Các lượt fault ghi 30 lần chờ đọc và thời điểm bỏ pacing ngay sau
generator kết thúc, trước snapshot sau drain. Stop đều `ok`; cả hai stream đều
EOF bình thường, không early EOF, không timeout/cancel. Không có duplicate hay
out-of-range sequence trong các tập đã kiểm.

Cặp smoke riêng: control d734955c nhận đủ; fault d176a0f0 có subscriber chậm nhận
12.324, ReceiverOnly=17.676 và delta drop server=17.676. Smoke dùng cùng bộ tham
số, cũng replay khớp. Bundle không cung cấp lịch sử những lần thử khác ngoài
hai archive này, nên không suy diễn rằng không từng có thử nghiệm bị loại.

## Kiểm tra bằng chứng

- SHA-256 của hai archive được đối chiếu với artifact-hashes.txt: khớp.
- Replay Python tái tạo đúng **16 bảng 2×2** cùng các ID ví dụ từ bitset của tám
  run; thêm đọc Go ReadResult và tính lại 12 bảng của sáu lượt paired: khớp.
- Raw result khớp dòng CAPMESH_RESULT_JSON trong log. Launcher receiver và tám
  runner đều source=downloaded, hash khớp định danh binary trong summary.
- Trước/sau mỗi lượt, receiver socket có cùng inode và namespace identity,
  queue rỗng; delta socket drop và UDP RcvbufErrors đều known=0.
- Snapshot .prom trước/sau khớp mẫu đầu/cuối trong metrics.json. Mỗi lượt paired
  có 46–48 mẫu: process_start_time_seconds giữ nguyên, counter không giảm,
  subscriber gauge trước/sau=0, có mẫu=2 và không có mẫu vượt 2.
- UID và containerStatuses của server/receiver giữ nguyên giữa snapshot đầu và
  các snapshot sau. Manifest pin gRPC vào đúng IP server Pod đã lấy metrics.
- Bundle có race-test.log Linux ghi PASS cho internal/benchmark và CLI benchmark;
  đây là log người chạy bàn giao, không phải một lần test Linux mới trong đợt audit.

Counter server là **toàn process**, cửa sổ từ trước tạo Job đến sau EOF, bao gồm
startup/settle/drain. Trong bộ này delta khớp số thiếu của bên chậm; không biến
điều đó thành quy tắc rằng hai đại lượng luôn bằng nhau. Sampling inventory và
snapshot session ở các mốc không chứng minh tuyệt đối rằng không có consumer
thoáng qua giữa các mẫu. Điều kiện server dành riêng vẫn cần được người chạy
xác nhận khi chốt bộ dữ liệu chính thức.

Kết luận được hỗ trợ: cùng traffic và session, receiver cùng subscriber nhanh
có đủ sequence nhưng subscriber chậm thiếu sau khi đã bỏ delay, drain và EOF.
Counter subscriber queue drop tăng hỗ trợ điều tra đường phân phối/consumer
chậm, thay vì suy ra receiver hoặc mạng làm mất những sequence đó. Khi đặt cạnh
ca C, hai case dẫn tới hai hướng điều tra khác nhau.

## Định danh và lưu trữ

| Artifact | SHA-256 |
| --- | --- |
| Source archive, theo manifest bàn giao | 8ba2b568f97034e457cb0190099c102a0be77deb892f26c7984ea03af007cbab |
| Binary, theo manifest và launcher logs | 20b9272d3216ea879f11a0e2e51572eea7d8a9fc9621f318bc26ae081f4780ce |
| paired-trials.tar.gz, đã hash lại tại workspace | fd14f7a7d8ad20c046d4808bedfcc77517daaab20dbbb200e0bf9f462c161810 |
| smoke.tar.gz, đã hash lại tại workspace | 54a663b333f5bc8f75543b85984d15d3b357fe07221ac49f190d8b3c3b00ba84 |

Build label b1-validation, source label b1-src-8ba2b568f970. Thư mục server theo
manifest: `/home/vt_admin/quyenhl1/capmesh-b1-setup-tYtaddRd`. Source archive và
file binary không nằm trong bundle local, nên hai hash đó chưa được hash lại
độc lập tại workspace. Giữ hoặc thu thêm hai file này trước khi đóng băng CFP.

[Dữ liệu gốc đã lưu vào project](../benchmarks/results/case-b1-2026-12-05/README.md)
giữ cả smoke và paired, full JSON/bitset, manifests, logs, .prom, chuỗi samples,
pod/deployment snapshots và metadata môi trường. SHA256SUMS bảo vệ bản sao từng
file. [Runbook B1](cfp-2027-case-b1-runbook.md) là hướng dẫn chạy lại.

## Phần tiếp theo

B1 đạt nghiệm thu triển khai với backend dumpcap được cấu hình. Chưa đánh dấu
hoàn thành toàn bộ giai đoạn 3/4: cần gom thêm metrics agent, thống nhất gói
artifact C/B1 và quickstart reviewer. Chưa có đủ CNI/version, MTU/offload,
cấu hình server hiệu lực từ ConfigMap, hash binary server/agent và bằng chứng
engine-selection runtime trong bundle này.

Bộ đo AF_PACKET strict, baseline capture tắt/bật và so sánh backend của giai
đoạn 4 vẫn còn. Bộ paired hiện tại có ba lần lặp hợp lệ, nhưng không thay thế
bộ đo AF_PACKET và không chứng minh lợi thế hiệu năng giữa hai backend. Chưa
có xác nhận reviewer tái lập hoặc bằng chứng recorder/config đã được khôi phục
sau đợt thử; các snapshot sau chỉ mô tả trạng thái trong đợt chạy.
