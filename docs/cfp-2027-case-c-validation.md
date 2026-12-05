# Kiểm chứng ca C: receiver đọc chậm

Ngày 04/12/2026, ca C đã tái lập trên Kubernetes qua **ba cặp đối chứng/đọc chậm**.
Cả sáu phép đo có `validity=complete`, generator không saturated. Subscriber nhận
đủ 10.000 sequence ở mọi lượt; chỉ receiver đọc chậm thiếu packet. Số thiếu khớp
delta drop của đúng socket và `Udp:RcvbufErrors` trong namespace receiver.

## Thay đổi và cấu hình

Benchmark bổ sung `receiver --read-delay`, mặc định bằng không, cùng phép đọc
SO_RCVBUF thực tế, inode socket/namespace, queue và counter Linux. Runner mở
cửa sổ counter sau warmup, trước phát traffic đo; đóng tại snapshot sau drain.
Start và freeze lặp lại giữ nguyên mẫu. Counter không đọc được, đổi identity
hoặc giảm/reset có trạng thái `unknown`; không suy diễn thành zero. Snapshot
vẫn giữ bitset để phân biệt chất lượng phép đo với verdict của SLO.

| Tham số | Đối chứng | Ca C |
| --- | --- | --- |
| Frame / tải / thời gian phát | 512 byte / 1.000 pps / 10 giây | Giống đối chứng |
| Read buffer yêu cầu / thực tế | 32.768 / 65.536 byte | Giống đối chứng |
| Read delay | 0 | 2 ms trước mỗi lần đọc UDP |
| Warmup / settle / drain | 0 / 2 / 2 giây | Giống đối chứng |
| Subscriber / reorder / P99 budget | 1 / 300 ms / 500 ms | Giống đối chứng |
| Max loss | 0% | 0% |
| Receiver / runner node | bchnicom04 / bchnicom03 | Giống đối chứng |
| Capture engine hiệu lực | dumpcap, agent hiện có | Giống đối chứng |

Đối chứng đầu tiên cho thấy buffer nhỏ ở tải smoke chưa gây loss. Vì vậy mới
bật pacing; ba cặp đều giữ nguyên buffer và chỉ đổi tốc độ đọc. Queue bằng zero
ở cả mẫu trước và mẫu sau mỗi lượt. Inode giữ nguyên trong từng cửa sổ; receiver
được rollout giữa cấu hình nên identity khác nhau giữa các lượt là bình thường.
Warmup bằng zero tránh datagram warmup còn xếp hàng trong cửa sổ counter.

## Kết quả thực tế

Mỗi lượt gửi thành công 10.000 packet. Subscriber nhanh nhận đủ 10.000; ô
ReceiverOnly và Neither đều bằng zero. Both bằng số receiver nhận trong bảng.

| Lượt | Run ID | Receiver nhận | SubscriberOnly | Socket drop delta | UDP RcvbufErrors delta | Validity / verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Control 1 | 4fd1d723 | 10.000 | 0 | 0 | 0 | complete / PASS |
| C 1 | ebd6390d | 5.027 | 4.973 | 4.973 | 4.973 | complete / FAIL |
| Control 2 | f6bc0757 | 10.000 | 0 | 0 | 0 | complete / PASS |
| C 2 | d6c8d7bf | 5.027 | 4.973 | 4.973 | 4.973 | complete / FAIL |
| Control 3 | 530ee6c3 | 10.000 | 0 | 0 | 0 | complete / PASS |
| C 3 | 09d040fe | 5.022 | 4.978 | 4.978 | 4.978 | complete / FAIL |

Receiver thiếu 49,73–49,78% ở ca C. P99 tới subscriber nằm trong khoảng
350,337192–350,545365 ms trên sáu lượt, dưới budget đã hiệu chỉnh 500 ms.
Job ca C có trạng thái Failed/Error vì vượt SLO zero-loss; đây là kết quả lỗi
được chủ động tạo ra, không phải lỗi thu thập dữ liệu.

Kết luận vận hành được hỗ trợ: trace ở subscriber có thể thấy đầy đủ datagram
trong khi ứng dụng nhận thiếu do receiver không đọc kịp. Trong lab này, counter
đúng socket tăng khớp tổng số thiếu, nên cần điều tra tốc độ đọc/buffer receiver.
Counter là bằng chứng cấp run, không gán nguyên nhân kernel cho từng sequence.
Counter namespace có phạm vi rộng hơn socket. Kết quả này chưa đo request/response
của ứng dụng và chưa chứng minh lợi thế hiệu năng AF_PACKET so với dumpcap.

## Phiên bản, artifact và chạy lại

| Định danh | Giá trị |
| --- | --- |
| Source archive tại lúc build | cdacc9ae5cd5647ba25cb05aa62487aa8bb991c1f27d7218a185c01e9d33f163 |
| Build label | case-c-validation / case-c-src-cdacc9ae5cd5 |
| Binary SHA-256 | 55e636cc1cafed7d3145ce55d69c61476982fe37b4a559e321a7f95a9ba057df |
| Runtime image giữ nguyên | harbor-registry:8018/mano/cap-mesh-bench:3.0.0 |
| Go Linux | go1.25.7 linux/amd64, vendor, CGO=0 khi build binary |
| Evidence archive SHA-256 | ffea82d1cad9312e800458966935a2273735d5e4df111e6831b599a2148605fe |

Source benchmark đang ở working tree, chưa tạo release tag mới. Source archive
lưu code/tests/script ở thời điểm build; sau đó bổ sung thêm test API, công cụ
replay và tài liệu, không đổi code thực thi của binary đã đo. Launcher receiver
và cả sáu runner đều xác nhận `source=downloaded` với hash trên.

- [Raw result, bitset, counter snapshot, Job manifest và summary](../benchmarks/results/case-c-2026-12-04/README.md).
- [Script chạy ba cặp](../benchmarks/scripts/run-case-c.py) và [replay offline](../benchmarks/scripts/replay-results.py).
- [Lệnh và điều kiện tái lập](../benchmarks/README.md#case-c-receiver-socket-overflow).
- Server giữ source/binary cũ và đầy đủ log/pod details tại `/home/vt_admin/quyenhl1/capmesh-case-c-rsZtNM5L`.
- Bản tải đầy đủ tại workspace: `.cache/cfp-case-c-evidence.tar.gz`; log toàn bộ test Linux bổ sung nằm tại thư mục server trên.

Replay Python độc lập đã dựng lại đúng bốn ô và năm ID ví dụ đầu tiên từ bitset
của cả sáu run. Workspace cũng đọc bằng Go `ReadResult` và tính lại bốn ô: 6/6
khớp. Không sửa hoặc làm tròn raw JSON khi lưu.

Toàn bộ test Go đã qua trên Windows và Linux. Race test benchmark/CLI đã qua
trên cả hai hệ điều hành; `go vet` benchmark/CLI đã qua. Test Linux có kiểm tra
socket UDP loopback thật: buffer đầy làm counter drop tăng. Test API kiểm tra
idempotency, freeze và counter unknown; fixture kiểm tra reset/identity/parser.

Sau thử nghiệm, receiver đã trở lại args ban đầu, delay bằng zero, buffer yêu
cầu mặc định 4 MiB và không còn node selector thử nghiệm. Pod mới Ready 1/1,
tiếp tục dùng binary đã kiểm. Server và bốn agent Running, zero restart trong
đợt này. Ba Job lỗi chủ động được giữ cùng log và TTL 24 giờ.

Ca C đã đạt kiểm chứng triển khai. Giai đoạn 3 vẫn còn B1 và phần gom metrics;
bộ bằng chứng chính thức giai đoạn 4 còn cần khóa phiên bản, metadata môi trường
đầy đủ và reviewer chạy lại trước khi dùng làm số liệu chốt cho CFP.
