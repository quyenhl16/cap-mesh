# Lộ trình hoàn thiện bộ hồ sơ CFP CapMesh trước hết ngày 10/12/2026

**Đầu ra ngày 10/12** là bản case study kỹ thuật và hồ sơ CFP tiếng Anh sẵn sàng để tác giả duyệt gửi, kèm code benchmark, dữ liệu gốc, hướng dẫn tái lập và kết quả reviewer chạy lại. Bản case study là tài liệu kỹ thuật làm căn cứ cho proposal. Abstract, outline và bio là các tài liệu dùng khi điền form hội nghị.

Lịch dưới đây thay các mốc nội bộ 14/12, 21/12 và 30/12 của [kế hoạch CFP tổng thể](conference-cfp-2027-plan.md) cho đợt này. Hạn nội bộ là 18:00 ngày 10/12, giờ Việt Nam. Mục tiêu gần là Rejekts. Bộ bằng chứng này cũng dùng được cho một kỳ KubeCon phù hợp sau khi bổ sung pilot.

## 1. Phạm vi và nguồn lực

**Quyết định sau review Rv3, 04/12.** Đợt 10/12 lấy stream gRPC của từng subscriber làm điểm cuối mặc định. Title, abstract và demo dùng đúng điểm cuối này. Chỉ mở rộng sang Wireshark khi bộ dữ liệu stream đã tái lập và chính file dùng trong demo vượt kiểm tra ở mục 4.

Câu hỏi xuyên suốt là **khi receiver và trace thấy hai tập datagram khác nhau, SRE có thể kết luận được gì và nên kiểm tra đâu tiếp theo?** Đơn vị đếm là một sequence duy nhất trong một run UDP tổng hợp. Bản đầu dùng một receiver, một điểm capture ingress và một hoặc hai subscriber. Giữ một binary benchmark, một receiver Deployment, các runner Job ngắn hạn và report Markdown/JSON. Tập trung sửa benchmark, CLI và manifest lab. Tận dụng agent/server, metric và giao thức hiện có.

Kế hoạch giả định một maintainer làm việc cả 05–06/12 (cuối tuần), có cluster Linux/Calico và image registry dùng được từ 04/12, cùng một reviewer có thể chạy lab độc lập ngày 09/12. Ước lượng Rv3 cho danh sách ban đầu là 7–9 ngày công, trong khi lịch này chỉ có bảy ngày lịch kể cả ngày viết bài. Vì vậy **mục tiêu tối thiểu là hoàn thành một case có thể nộp dưới dạng bài 5 phút**. Đích 30 phút phụ thuộc hai case và một đánh đổi đã đo. Nếu chỉ làm ngày hành chính, cần có người thứ hai phụ trách lab/artifact song song hoặc chốt phạm vi một case từ ngày đầu.

| Ưu tiên | Phần phải giao |
| --- | --- |
| Lõi cho mọi hồ sơ | Đối chứng receiver, capture tắt, bảng 2×2 đúng, đọc baseline v1, hiệu chỉnh Kubernetes, ít nhất một case tái lập, report và bản thảo có người kiểm lại |
| Lõi cho bài Wireshark | File PCAPNG từ đúng luồng dùng trong case, reader PCAP/PCAPNG đọc lại theo run/interface, kết quả khớp đối chiếu live. Nếu chỉ xác minh được gRPC, đổi tiêu đề, demo và kết luận sang subscriber stream |
| Đích 30 phút | C (receiver đọc chậm) và B1 (subscriber đọc chậm) dẫn đến hai quyết định điều tra khác nhau, có một đánh đổi delivery/latency hoặc backend được chứng minh qua các lần lặp |
| Mở rộng sau mốc 10/12 | A nếu cần định vị loss trên đường mạng, B2 ring overflow, collector cgroup, P99 request/response, rollout, so sánh nhiều sản phẩm, pilot trên cluster thứ hai |

## 2. Giai đoạn 1 · 04/12 · Chốt phép đo và kiểm tra cluster

**Maintainer.** Từ [hướng dẫn benchmark](../benchmarks/README.md), build hoặc dùng image đã biết commit, chạy Job hiện tại trên cluster, lưu log, node placement, backend thực tế và một kết quả schema v1 làm fixture. Kiểm tra đường tới receiver, TLS/token tới server, quyền đọc metric, khả năng lấy artifact từ volume của lab. Ghi tên người chạy lại, giờ reviewer có thể tham gia và các lệnh tái lập vào runbook nháp. Nếu cluster chưa sẵn sàng, làm fixture và receiver local ngay, đánh dấu kết quả Kubernetes còn thiếu.

**Chốt đáp án trước khi code.** Fixture gửi sequence 0–3, receiver thấy `{0,1}`, subscriber thấy `{0,2}`. Bốn ô “cả hai / chỉ receiver / chỉ subscriber / cả hai thiếu” đều bằng 1, với sequence lần lượt là 0, 1, 2, 3. Chạy lại với một bản trùng sequence 1 ở receiver và sequence 4 ngoài dải. Bốn ô giữ nguyên, hai counter chẩn đoán tăng tương ứng. Đây là dữ liệu kiểm thử. Bảng dùng trong paper phải lấy từ run trên cluster.

**Chuẩn bị môi trường.** Reviewer thử truy cập namespace lab bằng tài khoản của mình, xác nhận Job pull được image và dùng được các Secret TLS/auth đã cấu hình. Kiểm policy áp dụng cho cổng điều khiển dự kiến; thử kết nối TCP từ runner ngay khi Service có cổng này ngày 05/12. Chốt nơi chạy Linux với cgo cho race test. Đặt phần đọc socket/proc trong file `_linux.go`, dùng stub `!linux` trả trạng thái `unknown` cho counter trên Windows. Kiểm tra phép so sequence ở cả hai môi trường.

**Đầu ra cuối ngày.** Fixture, baseline v1, thông tin cluster, nơi lưu kết quả và khung paper gồm câu hỏi, phương pháp, bảng kết quả trống, giới hạn và quyết định vận hành cần kiểm chứng.

## 3. Giai đoạn 2 · 05–06/12 · Hoàn thiện đường đo đầu cuối

Code receiver, bảng 2×2, chế độ capture tắt, trạng thái từng subscriber và summary
v2 đã được triển khai. Kiểm chứng local có UDP và gRPC giả lập, gồm các ca lỗi.
Nghiệm thu Kubernetes ngày 04/12 đạt 6/6 lượt PASS, với ba lượt capture tắt và ba
lượt capture bật có hai subscriber. [Báo cáo và định danh bằng chứng](cfp-2027-stage-2-validation.md).
[Cách chạy và lấy full result](../benchmarks/README.md).

| Ngày | Code cần sửa | Kiểm thử và điều kiện qua |
| --- | --- | --- |
| 05/12 sáng | Trong [receiver](../internal/benchmark/receiver.go) thêm đăng ký run và lấy snapshot qua cổng điều khiển TCP nội bộ. Runner gửi run ID, số sequence dự kiến, chờ xác nhận và ghi instance ID. Giữ UDP port cho traffic. Khai báo cổng trên receiver Deployment và Service. | Đăng ký lặp cùng tham số trả cùng run. Khác tham số, quá số packet cho phép hoặc vượt budget thì từ chối trước khi cấp phát. Restart giữa run làm snapshot mất hiệu lực. |
| 05/12 chiều | Dùng bitset của [analyzer](../internal/benchmark/analyzer.go) và header trong [protocol](../internal/benchmark/protocol.go). Đăng ký cả ID đo và ID warm-up suy ra theo quy ước `runID ^ 0xffffffff`, xử lý xung đột với run còn active. Với limit receiver 128 MiB, bắt đầu smoke bằng ngân sách 32 MiB cho các bitset, tính cả bản snapshot còn giữ. Kiểm headroom dưới tải trước khi chốt mặc định, giới hạn số run và TTL. Phân loại kết quả decode/observe thành đo hợp lệ, warm-up, run lạ, malformed, duplicate, ngoài dải. Chỉ sequence hợp lệ và duy nhất được thêm vào tập. Sau drain, đóng băng snapshot để retry đọc ra cùng kết quả. | Local UDP với datagram trùng, sai run ID, sai header, ngoài dải và đến trễ. Kiểm đọc đồng thời với snapshot bằng race test. Receiver trả bitset có phiên bản, run ID, instance ID và số sequence dự kiến để runner kiểm tra trước khi so. |
| 06/12 sáng | Sửa [runner](../internal/benchmark/runner.go), [CLI](../cmd/capmesh-benchmark/main.go) và [scenario](../internal/benchmark/scenario.go). Thêm chế độ capture tắt có thể chạy khi server không truy cập được. Chế độ bật dùng registration → ready → warm-up → phát → drain → snapshot. Chuẩn hóa tập gửi theo số UDP write thành công. | Chạy capture tắt thành công với địa chỉ server không dùng được. Capture bật giữ hành vi mặc định. Ca lỗi gửi, snapshot khác instance, timeout khi chờ stream hoặc thiếu snapshot phải hiện trạng thái run chưa hoàn tất. |
| 06/12 chiều | Sửa [result](../internal/benchmark/result.go). Giao/các hiệu của tập sequence cho bốn ô theo từng subscriber; xuất count và vài ID ví dụ. Schema mới đọc được v1; `PacketsLost` cũ vẫn là số gửi thành công thiếu ở subscriber đầu tiên. Tách verdict SLO khỏi trạng thái hợp lệ của thí nghiệm gây lỗi. | Fixture 04/12 khớp cả count và ID; tổng bốn ô bằng số gửi thành công. Test rỗng, đầy đủ, sai run, capture tắt, baseline v1 và JSON thiếu trường. Khi capture tắt hoặc dữ liệu lịch sử thiếu receiver, hiển thị N/A. Kiểm giới hạn summary 4096 byte với fixture nhiều subscriber và lỗi dài theo hợp đồng bên dưới. |

**Hợp đồng runner/report cần hoàn thành ngày 06/12**

- Giữ số UDP write thành công khi generator lỗi, join các goroutine trước khi đọc bitset và lưu kết quả quan sát riêng từng subscriber. Ghi EOF và thời điểm kết thúc, lỗi, hủy hoặc timeout cùng trạng thái stop. EOF sớm trước khi hoàn tất run cũng cần đánh dấu. Tách drain trước stop khỏi thời hạn chờ EOF sau stop (hiện cố định 10 giây); cho cấu hình thời hạn sau stop và ghi cả thời gian thực chờ. Deadline phải hủy có giới hạn. Test một stream lỗi trong khi stream khác hoàn tất, timeout khi còn backlog, và lỗi gửi giữa run.
- Sau khi run đã bắt đầu, CLI lưu full result và summary trước khi trả lỗi. Với tập gửi thực và snapshot đúng instance, có thể xuất bốn ô quan sát được tới lúc dừng và gắn `partial` cho stream chưa hoàn tất. Nếu thiếu tập đối chứng, ghi `unknown`. Lưu chẩn đoán của nhánh khỏe; run bị cắt không đủ điều kiện cho kết luận loss B1. Ghi riêng validity, kết quả SLO và lý do kết thúc.
- [ReadResult và compare](../internal/benchmark/result.go) cần đọc v1/v2, giữ tên và nghĩa trường JSON cũ; nhãn CLI ghi “thiếu tại subscriber đầu tiên so với số gửi thành công”. Chỉ so các trường có cùng định nghĩa, điều kiện đo và endpoint. Với v1, chỉ số receiver là N/A. Từ chối phép so yêu cầu hai ngữ nghĩa khác nhau; test cả cặp v1/v2 tương thích và cặp phải từ chối.
- Giữ `--output` cho JSON đầy đủ. Thêm đường xuất summary riêng cho `/dev/termination-log` trong [runner Job](../benchmarks/k8s/runner-job.yaml). Summary dùng JSON hợp lệ gồm run ID, validity, verdict, số subscriber thiếu dữ liệu và tham chiếu tới artifact. Giới hạn độ dài trường biến đổi trước khi encode, giữ chi tiết từng subscriber trong full result. Chuyển [test giới hạn hiện có](../internal/benchmark/result_test.go) sang kiểm đúng bytes summary thực xuất kể cả newline, với 10 subscriber cấu hình, 50 phần tử thống kê và lỗi dài. Test đọc lại full result riêng.

**Mốc chặn cuối 06/12.** Chạy được một lượt tải thấp qua Kubernetes và kiểm tay một tập sequence. Nếu local đúng nhưng cluster còn lỗi, ngày 07/12 dành buổi sáng cho integration và chuyển mục tiêu mặc định sang một case. Nếu bảng fixture sai, sửa phép đo trước khi thu số đưa vào paper.

## 4. Giai đoạn 3 · 07/12 · Chuẩn bị C/B1 và bàn giao artifact

**Cập nhật 04/12:** Ca C đã triển khai và kiểm chứng trên Kubernetes qua ba cặp
đối chứng/receiver đọc chậm. Cả sáu phép đo complete; ca C thiếu 4.973–4.978/10.000
packet ở receiver, subscriber nhận đủ, delta drop đúng socket khớp số thiếu.
Đã lưu raw result/manifest và replay khớp cả bốn ô cùng ID ví dụ.
[Báo cáo ca C](cfp-2027-case-c-validation.md). Trạng thái B1 cập nhật bên dưới;
chưa đánh dấu hoàn thành toàn bộ giai đoạn 3 hoặc nghiệm thu CFP chính thức.

**Cập nhật B1, 05/12:** Đã kiểm tra artifact K8s do người chạy bàn giao: một cặp
smoke và ba cặp paired đều complete, replay đúng cả 16 bảng và ID ví dụ. Trong
ba lượt fault chính, receiver/fast nhận đủ 30.000, slow thiếu 17.635–18.189;
delta drop server khớp số thiếu, control sạch. [Báo cáo B1](cfp-2027-case-b1-validation.md),
[runbook](cfp-2027-case-b1-runbook.md). Bộ này cấu hình dumpcap; còn gom metrics
agent, hoàn thiện provenance/gói reviewer và bộ đo AF_PACKET strict giai đoạn 4.
Chưa coi việc B1 đạt triển khai là hoàn thành nghiệm thu CFP chính thức.

1. **Ca C trước.** Dùng `readBuffer` của receiver, đọc lại `SO_RCVBUF` thực tế sau khi set (giá trị yêu cầu mặc định 4 MiB). Lưu giá trị yêu cầu/thực tế, inode và delta drop đúng socket cùng instance, thêm `Udp:RcvbufErrors` theo network namespace. Thiếu quyền, counter reset hay thay socket ghi `unknown`. Chỉ thêm read delay nếu buffer nhỏ ở tải smoke vẫn chưa gây ra dấu hiệu C.
2. **Ca B1.** Cho một subscriber đọc chậm và giữ một bên nhanh. Bỏ delay trước pha drain, ghi trạng thái stop và kết thúc của từng stream. Preflight xác nhận session, subscriber và consumer khác dùng chung server trong cả cửa sổ đo (kể cả recording). Ưu tiên server lab cô lập; lưu điều kiện này vào report. Counter `capmesh_server_subscriber_drops_total` cộng toàn process. Ngay cả trong run cô lập, dùng tập sequence từng bên để xác định bên nào thiếu.
3. **Artifact và metrics.** Lưu tập sequence đã gửi/nhận, bitset từng subscriber, snapshot receiver, cấu hình, session ID và full report theo run ID. Runner Job có root filesystem read-only, nên mount volume lab ghi được và kiểm cách lấy file sau khi Job kết thúc. Nếu volume chưa sẵn sàng, dùng binary ở máy có đường mạng tới cluster và thư mục local, ghi placement đó vào metadata. Dùng lại hàm so tập ở mục 3 cho chế độ replay từ bitset, số gửi và snapshot đã lưu. Cho reviewer chạy offline để tái tạo bốn ô và ID ví dụ của từng subscriber. Dùng script nhỏ bọc cách lấy metrics trong [runbook](observability.md), ghi run ID, endpoint và timestamp từng lần lấy trước khoảng đo/sau drain. Đánh dấu cửa sổ gồm warm-up hoặc traffic khác nếu có. Chạy thử một lượt capture tắt và một lượt bật, kiểm reviewer lấy được artifact.
4. **Wireshark tùy thời gian sau khi C/B1 và artifact sẵn sàng.** Ưu tiên reader offline dùng thư viện trong [capture adapter](../internal/adapter/capture/dumpcap.go). Đối chiếu run ID, interface, số gửi và snapshot receiver. Runner in session ID khi session sẵn sàng; [client](../cmd/capmesh-client/main.go) có thể subscribe và ghi PCAPNG cho một lượt đọc nhanh riêng. Ghi danh tính client và khoảng thời gian nó đã subscribe. File của client chỉ chứng minh tập nó nhận được. Muốn kết luận về file của chính subscriber B1 thì ghi batch của subscriber đó bằng [writer](../internal/adapter/pcapng/writer.go), kiểm lỗi flush/close, đối chiếu offline/live và kiểm hiệu ứng ghi file ở lượt hiệu chỉnh. Test fixture PCAP, PCAPNG đa interface có sequence trùng giữa hai nguồn, file cụt và snapshot sai run trước khi dùng file cho CFP.

**Kiểm tra khi triển khai.** Chạy test Go thường trên Windows và Linux, race trên Linux có cgo. Kustomization chỉ chứa receiver; kiểm Job riêng trên cluster lab.

```bash
go test ./...
go test -race ./internal/benchmark
kubectl kustomize benchmarks/k8s
kubectl apply --dry-run=server -f benchmarks/k8s/runner-job.yaml
```

**Mốc chặn cuối 07/12.** Reviewer có thể lấy full result, snapshot và bitset từ một run tải thấp để dựng lại bốn ô. Khi còn thiếu thời gian, dành buổi lab cho C và chọn một case chắc chắn; hoãn cả reader và ghi PCAPNG. Minh chứng qua stream đủ cho bài có endpoint là subscriber. Nếu receiver hoặc fixture chưa đạt, sửa phép đối chứng trước khi thu dữ liệu paper.

## 5. Giai đoạn 4 · 08/12 · Chạy lab chính thức

**Chuẩn bị công cụ 05/12:** Có collector provenance/metadata/metrics per-Job,
driver baseline capture tắt/bật và hooks vào C/B1. Collector kiểm hash binary
thật, identity và delta engine strict; dữ liệu thiếu/reset ghi unknown.
[Runbook giai đoạn 4](cfp-2027-stage-4-runbook.md) có lệnh đóng băng/build/hot reload,
smoke, baseline/C/B1, so sánh xen kẽ và checklist bàn giao. Đã kiểm thử local;
chưa chạy bộ mới trên K8s hoặc đánh dấu hoàn thành giai đoạn 4.

Cố định commit/image digest, CNI/kernel, MTU/offload, placement, CPU/memory limit, filter, snaplen, thời gian đo, warm-up, reorder và drain. Lưu backend strict mà agent thực sự chọn. Dùng snapshot metrics sẵn có theo [hướng dẫn observability](observability.md). Mỗi cấu hình dùng làm bằng chứng cần ít nhất ba lần chạy hợp lệ. Giữ cả lượt lỗi, lý do loại và số run hợp lệ trên tổng. Chạy smoke/pilot để chọn tải rồi khóa cấu hình trước các lượt chính thức.

| Thứ tự | Phép thử trên cluster | Dấu hiệu cần kiểm | Bằng chứng đưa vào paper |
| --- | --- | --- | --- |
| 1 | Baseline capture tắt, sau đó bật AF_PACKET strict ở tải bình thường | Receiver theo kịp, generator đạt ít nhất 95% PPS yêu cầu, snapshot hợp lệ. Thử drain dài hơn ở lượt hiệu chỉnh | Bảng môi trường, PPS yêu cầu/thực, delivery receiver. Khi capture bật có thêm bốn ô và P99 gửi → subscriber. |
| 2 | **C**. Chỉ đổi receive buffer hoặc tốc độ đọc receiver; subscriber đọc nhanh | Có sequence tới subscriber mà ứng dụng chưa đọc sau drain. Delta drop của đúng socket tăng trong run, có lượt đối chứng receiver bình thường cùng tải | Số lượng và tỷ lệ “chỉ subscriber”, vài sequence, delta và phạm vi counter, cấu hình buffer thực tế. Counter hỗ trợ giải thích ở cấp run. |
| 3 | **B1**. Hai subscriber trên cùng session. Chạy đối chứng cả hai đọc nhanh, rồi làm chậm một bên | Receiver và subscriber nhanh đều thấy cùng sequence mà subscriber chậm thiếu sau drain. Nếu cuối cùng bắt kịp thì báo backlog/độ trễ. Run timeout không dùng để chứng minh mất vĩnh viễn | Hai bảng 2×2 cho cùng run, tập ID đối chiếu giữa ba bên, delta subscriber drop toàn process và trạng thái kết thúc stream. |
| 4 | Nếu nhắm 30 phút, chạy cặp dumpcap strict và AF_PACKET strict với tải/điểm capture giống nhau, xen kẽ thứ tự | Xác nhận không fallback, lưu delivery và latency cùng số mẫu. Có thể tái dùng lượt AF_PACKET khi điều kiện trùng hoàn toàn và lịch chạy đã định trước | Median và min–max từng backend. Chỉ viết về đánh đổi khi kết quả tái lập và thay đổi lựa chọn vận hành. |

Mỗi lượt lưu trong thư mục theo run ID: cấu hình thực tế, thời gian và node, số UDP write thành công, snapshot receiver gốc, tập sequence từng subscriber, report, metrics trước/sau, trạng thái drain và file capture nếu có. Trong report ghi rõ mẫu số của từng tỷ lệ. Giữ namespace counter, process counter và số quan sát từng sequence ở các cột riêng. Không cộng các counter có phần trùng nhau. Lỗi SLO dự kiến của ca gây lỗi vẫn có thể là dữ liệu hợp lệ khi toàn bộ phép đo đã hoàn tất.

**Bàn giao quickstart.** Maintainer khóa bản tiếng Anh trước 20:00 ngày 08/12 sau khi chốt lệnh lab. Ghi đúng image/commit, đường dẫn artifact, lệnh dựng lại bảng đã đóng băng và lệnh chạy một run mới. Đóng băng ít nhất một bộ artifact mẫu kèm hash. Reviewer kiểm quyền đọc và nhận bản này trước lượt tái lập sáng 09/12.

**Chốt format cuối 08/12.** Bài 30 phút cần hai case tái lập dẫn tới hai quyết định vận hành và một đánh đổi có số đo. Bài 5 phút cần một case vững và đối chứng độc lập. Nếu cả hai đều thiếu bằng chứng, dành sáng 09/12 cho một lần sửa/chạy lại có mục tiêu. Hoãn nộp nếu mốc cuối vẫn chưa đạt. A, B2, HA, CI và dashboard nằm ngoài đường triển khai của tuần này.

## 6. Giai đoạn 5 · 09–10/12 · Từ dữ liệu đến paper và hồ sơ nộp

| Hạn (giờ Việt Nam) | Chủ trì | Việc và đầu ra |
| --- | --- | --- |
| 09/12, 12:00 | Reviewer | Từ quickstart tiếng Anh, chạy lại một case đại diện trên cluster. Đọc lại artifact đã đóng băng và tái tạo chính xác bốn ô, sau đó giải thích một run mới trước khi xem đáp án. Run mới có thể cho số lượng khác. Ghi ID của cả hai và kết luận có tái lập được hay không. |
| 09/12, 18:00 | Maintainer | Khóa commit, manifest, cấu hình, raw data và danh sách run được dùng. Với mỗi câu định viết, ghi run ID, điểm cuối, mẫu số, bảng/file hỗ trợ và giới hạn. Chọn hẳn format 5/30 phút hoặc ghi quyết định hoãn. |
| 10/12, 12:00 | Diễn giả | Hoàn thành case study tiếng Anh: triệu chứng và câu hỏi; related work ngắn; topology/phương pháp; kết quả C/B1 đã kiểm; một quyết định SRE; giới hạn ở UDP có đánh dấu và cách đối chiếu message ID/log trong production. Phân biệt delivery tại receiver, độ trễ tới subscriber và P99 ứng dụng. |
| 10/12, 15:00 | Diễn giả + reviewer | Chốt title, abstract theo giới hạn form của kỳ đích, audience, 3 takeaways, outline đúng thời lượng, bio và demo dự phòng. Reviewer truy ngược từng số trong abstract/paper về raw report. Nếu chỉ đo stream, bỏ kết luận về file Wireshark; nếu chưa đo tài nguyên/độ trễ ứng dụng, bỏ các kết luận đó. |
| **10/12, 18:00** | Maintainer | Bàn giao một gói có bản thảo, CFP text, runbook, manifest/scenario, raw JSON, Markdown report, snapshot, tập sequence từng bên, trace tổng hợp nếu dùng nhánh Wireshark, hash và ghi nhận của reviewer. Ghi trạng thái “sẵn sàng để tác giả gửi” hoặc lý do hoãn. |

### Bảng tối thiểu người đọc cần thấy

| Câu hỏi trong paper | Trường/bằng chứng cần có |
| --- | --- |
| Khi nào người nghe có thể tái lập kết quả? | Phiên bản, topology, tải thực, cấu hình và lệnh chạy từng scenario trên Kubernetes |
| Datagram nào thiếu ở đâu? | Run ID, số gửi thành công, bốn ô, sequence ví dụ, subscriber/interface, số duplicate và tình trạng snapshot/drain |
| Hai lời giải thích có phân biệt được không? | Cặp đối chứng – gây lỗi, counter đúng phạm vi, số lần lặp và khoảng biến thiên, trường hợp câu trả lời còn là “chưa xác định” |
| Nếu dùng Wireshark, file trong demo có phản ánh đúng số liệu? | Hash PCAPNG, tên interface, snapshot tương ứng, lệnh đọc offline và bảng đối chiếu của đúng subscriber đã tạo file |

**Hoàn thành trước hạn** khi reviewer có thể tự chạy lại lab, dựng lại bảng, kiểm được claim chính và tác giả có hồ sơ điền form. Nếu lab bị chặn hoặc bảng đối chứng sai, bàn giao phần đã kiểm cùng danh sách claim bị loại. Khi đó hồ sơ thực nghiệm chưa đạt tiêu chí sẵn sàng nộp.
