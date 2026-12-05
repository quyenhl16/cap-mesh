# Nghiệm thu giai đoạn 2 CFP trên Kubernetes

Ngày chạy 04/12/2026. Kết quả **6/6 lượt PASS**, gồm ba lượt capture tắt và ba lượt capture bật với hai subscriber. Mỗi lượt có validity complete và generator không bị đánh dấu saturated. Phép đối chiếu raw bitset được chạy lại tại workspace sau khi tải artifact từ server.

## Phiên bản và triển khai

| Thành phần | Giá trị đã kiểm |
| --- | --- |
| Server build/điều khiển | BCHNICOM01 |
| Source cập nhật | /home/vt_admin/quyenhl1/capmesh-0.3.1 |
| Go build và race test | go1.25.7 linux/amd64 |
| Source archive SHA-256 | 161f5d62d4cd7d0d18783053f830eb565f3b4742a6cacdaaac5ba95f62bc25ec |
| Build label | phase2-validation, phase2-src-161f5d62d4cd |
| Runtime image hiện có | harbor-registry:8018/mano/cap-mesh-bench:3.0.0 |
| Binary mới | /home/vt_admin/CMMBIN/capmesh-benchmark |
| Binary SHA-256 | dcdbc5ca96dbe7292132246dc69948bd9d952a72b13c0ebbe6f5b64f8a15a4d5 |
| Cơ chế chạy | Launcher source=downloaded ở receiver và cả sáu runner, hash khớp binary build và bản tải HTTP |
| Receiver | capmesh-benchmark-receiver-575fb86546-gv7l7 trên bchnicom04 |
| Runner | bchnicom03 |
| Capture engine hiệu lực | dumpcap, cấu hình trực tiếp trên DaemonSet agent |

Source là working tree giai đoạn 2 chưa gắn release tag riêng. Archive hash và binary hash là định danh cho lần đo này. Các module được build bằng vendor. Race test trên Linux đã qua cho internal/benchmark và cmd/capmesh-benchmark.

Đã thêm cổng TCP 9001 vào Service, cập nhật receiver dùng binary HTTP và probe healthz. Các Job thử nghiệm có manifest riêng trong thư mục bằng chứng. Agent và server tiếp tục chạy, không restart trong đợt này. Tài khoản Kubernetes của vt_admin đọc được trạng thái nhưng thiếu quyền patch Service; các thay đổi được thực hiện bằng quyền root đã được người dùng cấp.

## Cấu hình đo

512 byte, 1.000 pps yêu cầu, phát 10 giây, warm-up 2 giây, settle 2 giây, drain 2 giây. Capture bật dùng reorder 300 ms, budget P99 500 ms và maxLossPercent 0. Capture tắt đặt server thành unreachable.invalid:1 để kiểm tra đường chạy không kết nối CapMesh.

Budget 500 ms là cấu hình hiệu chỉnh mới có chủ đích. Baseline v1 trước đó FAIL vì P99 khoảng 341 ms vượt budget 100 ms trong khi reorder đã là 300 ms. Giữ hai cấu hình và kết quả riêng khi diễn giải.

## Kết quả

| Job | Run ID | Gửi thành công | Receiver đọc | Mỗi subscriber nhận | P99 tới subscriber 1, ms | Validity / verdict |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| capmesh-p2-off-1 | 216aff76 | 10.000 | 10.000 | N/A | N/A | complete / PASS |
| capmesh-p2-on-1 | 61cd89a5 | 10.000 | 10.000 | 10.000 × 2 | 350,122762 | complete / PASS |
| capmesh-p2-off-2 | ac9cba1b | 10.000 | 10.000 | N/A | N/A | complete / PASS |
| capmesh-p2-on-2 | 4a1a1ea7 | 10.000 | 10.000 | 10.000 × 2 | 350,049120 | complete / PASS |
| capmesh-p2-off-3 | 277e9e22 | 10.000 | 10.000 | N/A | N/A | complete / PASS |
| capmesh-p2-on-3 | 1dc71417 | 10.000 | 10.000 | 10.000 × 2 | 349,943849 | complete / PASS |

Ở cả hai subscriber trong cả ba lượt capture bật, bảng raw bitset có Both=10.000, ReceiverOnly=0, SubscriberOnly=0 và Neither=0. Mỗi sequence trong dải gửi thành công đã được so lại từ bitset của receiver và subscriber. PPS thực của sáu lượt nằm trong khoảng 999,87–999,98 pps. Median của ba P99 là 350,049120 ms, min–max 349,943849–350,122762 ms.

## Bằng chứng và khôi phục

Thư mục server giữ source backup, cấu hình trước/sau triển khai, binary, log race, script chạy thử, manifest từng Job, snapshot receiver, full JSON, log launcher và báo cáo tổng hợp:

```text
/home/vt_admin/quyenhl1/capmesh-phase2-validation-GRXs5jlH
```

Artifact đã kéo về workspace ở .cache/cfp-phase2-evidence.tar.gz và giải nén tại .cache/cfp-phase2-evidence. Các file này được giữ local, nằm ngoài Git. Khi chuẩn bị hồ sơ công khai, đóng gói các full JSON và manifest được phép chia sẻ cùng source của lần chạy. Các Job giữ lại 24 giờ; full JSON đã được sao ra filesystem để tránh phụ thuộc vòng đời Pod hoặc snapshot TTL 15 phút của receiver.

File source-before.tar.gz và receiver-before.yaml/service-before.yaml trong thư mục server lưu trạng thái trước thay đổi. receiver-after.json và service-after.json lưu trạng thái đã triển khai. Nếu quay về embedded binary cũ, khôi phục cả manifest receiver phù hợp vì binary cũ thiếu API TCP 9001.

## Kết luận được phép dùng

Ở cấu hình hiệu chỉnh này, benchmark đo được delivery tại ứng dụng và tại hai subscriber, xuất đủ bằng chứng schema v2 và có thể dựng lại bảng từ raw bitset. Điều kiện nghiệm thu tải thấp của giai đoạn 2 đã đạt.

Các lượt này phục vụ kiểm tra đường đo ở 1.000 pps. Capacity, CPU/memory overhead, AF_PACKET so với dumpcap và các ca gây lỗi C/B1 thuộc các thí nghiệm tiếp theo. Runtime image đang chứa embedded benchmark cũ; code giai đoạn 2 được chạy qua hot reload. Khi chốt release, rebuild image để embedded fallback cũng chứa phiên bản mới.
