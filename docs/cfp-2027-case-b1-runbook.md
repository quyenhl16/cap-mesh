# Hướng dẫn chạy B1 trên Kubernetes

**Trạng thái 05/12/2026:** Đã nhận và kiểm tra bộ B1 trên K8s: một cặp smoke và
ba cặp đối chứng/fault đều đạt tiêu chí triển khai, replay khớp.
[Báo cáo nghiệm thu và giới hạn](cfp-2027-case-b1-validation.md).
Hướng dẫn dưới đây dùng để chạy lại; mỗi đợt mới vẫn cần hiệu chỉnh và kiểm tra
đủ điều kiện. Không dùng fixture/test local làm kết quả thực nghiệm cho CFP.

## 1. Mục tiêu và dấu hiệu cần thấy

Một receiver đọc UDP bình thường, cùng một session ingress và hai subscriber:

- Index **0** đọc nhanh, là subscriber dùng cho các chỉ số latency hiện có.
- Index **1** chờ trước mỗi `Recv()` trong pha phát traffic đo. Đơn vị delay là
  **batch gRPC**, không phải packet. Mỗi subscriber có một kết nối gRPC riêng.
- Ngay sau khi generator kết thúc, runner bỏ delay, đánh thức lần chờ hiện tại,
  rồi mới drain. Sau drain, runner freeze receiver, stop session và chờ EOF.
- Runner không tự bỏ packet để tạo loss. B1 chỉ xuất hiện khi backpressure làm
  queue phía server bị đầy, trong khi receiver và subscriber nhanh vẫn theo kịp.

| Quan sát | Đối chứng | B1 tái hiện thành công |
| --- | --- | --- |
| Receiver unique | Bằng số gửi thành công | Bằng số gửi thành công |
| Subscriber 0 nhanh | Both=N, ba ô còn lại=0 | Both=N, ba ô còn lại=0 |
| Subscriber 1 | Both=N, ba ô còn lại=0 | ReceiverOnly>0; SubscriberOnly=Neither=0 |
| Receiver socket drop delta | known, bằng 0 | known, bằng 0 |
| Server subscriber drop delta | 0 | Dương, trong cửa sổ cùng process |
| Stop / hai stream | ok / EOF bình thường | ok / EOF bình thường |
| Measurement validity | complete | complete |
| CLI verdict | PASS | FAIL vì vượt SLO zero-loss |

Nếu bỏ delay rồi subscriber 1 đọc đủ mọi sequence, đó là buffering/độ trễ, **chưa
tái hiện packet loss B1**. Timeout, cancel, EOF sớm hoặc phép đo partial không
được dùng để kết luận đã tái hiện B1.

## 2. Chuẩn bị môi trường

Các lệnh dưới đây chạy bằng **Bash trên máy Linux quản trị lab**, từ source mới
có B1. Không dùng lại binary ca C hoặc binary embedded của image cũ cho runner B1.
Lab hiện tại dùng source `/home/vt_admin/quyenhl1/capmesh-0.3.1`, Go ở
`/usr/local/go/bin/go`, thư mục HTTP binary `/home/vt_admin/CMMBIN` và URL
`http://192.168.5.90:20200/capmesh-benchmark`.

Cần Python **3.6+**, kubectl, curl, quyền đọc pod/deployment/log, tạo Job và đọc
`pods/proxy` để lấy metrics. Bước chuẩn bị cần quyền sửa receiver và server lab.
Tài khoản vt_admin của lab có thể thiếu quyền ghi Kubernetes; người chạy phải
dùng kubeconfig đủ quyền. Không chép thông tin đăng nhập vào artifact.

Giữ **một server Pod Ready và một receiver Pod Ready**, không rollout trong cả
đợt thử. Dành server riêng cho benchmark; dừng hoặc điều phối consumer/session
khác trước khi bắt đầu. Không có client Wireshark/CLI/recording khác subscribe.
Script sẽ ghim cả hai kết nối gRPC vào **IP của cùng một server Pod**, vẫn xác
thực TLS với tên `capmesh-server`, và lấy metrics từ đúng Pod đó.

**Recorder cần tắt trong cấu hình B1 này.** Manifest mặc định có
`CAPMESH_RECORD_DIR=/app/captures`; recorder cũng là một subscriber. Script chỉ
chấp nhận inventory hai subscriber benchmark. Thay đổi recording phải giống
nhau ở cả đối chứng và ca lỗi; thực hiện trước smoke, không giữa hai lượt.

```bash
cd /home/vt_admin/quyenhl1/capmesh-0.3.1
GO_BIN=/usr/local/go/bin/go
SETUP_DIR=$(mktemp -d /home/vt_admin/quyenhl1/capmesh-b1-setup-XXXXXXXX)
kubectl -n capmesh get deployment capmesh-server -o json > "$SETUP_DIR/server-before.json"
kubectl -n capmesh get deployment capmesh-benchmark-receiver -o json > "$SETUP_DIR/receiver-before.json"
SERVER_REVISION=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["metadata"]["annotations"]["deployment.kubernetes.io/revision"])' "$SETUP_DIR/server-before.json")
printf '%s\n' "$SERVER_REVISION" > "$SETUP_DIR/server-revision-before.txt"

# Chỉ trên server lab đã dành riêng; làm reconnect agent nên cần chờ ổn định.
kubectl -n capmesh set env deployment/capmesh-server CAPMESH_RECORD_DIR=
kubectl -n capmesh rollout status deployment/capmesh-server --timeout=180s
kubectl -n capmesh get pods -o wide
```

Nếu container server có args `--record-dir=/...` rõ ràng thì flag đó ưu tiên hơn
env: cần sửa thành `--record-dir=` ở server lab trước khi chạy. Kiểm tra cả args,
env và ConfigMap hiện có, không đổi các giới hạn queue/batching khác trong smoke
ban đầu. Chờ agent reconnect, server/agent Running và workload capture hoạt động.
Script kiểm tra session đang hoạt động qua `ListSessions` trước create, trước phát
traffic và sau drain. Phiên bản server cần hỗ trợ RPC này.

## 3. Build và hot reload benchmark

Lưu source archive và hash để định danh cả working tree chưa commit. Sau khi tạo
archive, không sửa source thực thi trước build.

```bash
tar --exclude='__pycache__' -czf "$SETUP_DIR/source.tar.gz" \
  cmd/capmesh-benchmark internal/benchmark benchmarks go.mod go.sum
SOURCE_SHA=$(sha256sum "$SETUP_DIR/source.tar.gz" | awk '{print $1}')
SOURCE_LABEL="b1-src-${SOURCE_SHA:0:12}"
printf '%s\n' "$SOURCE_SHA" > "$SETUP_DIR/source.sha256"

GO111MODULE=on GOTOOLCHAIN=local CGO_ENABLED=0 "$GO_BIN" build -mod=vendor -trimpath \
  -ldflags "-s -w -X main.version=b1-validation -X main.gitCommit=$SOURCE_LABEL" \
  -o "$SETUP_DIR/capmesh-benchmark" ./cmd/capmesh-benchmark
"$SETUP_DIR/capmesh-benchmark" version
"$SETUP_DIR/capmesh-benchmark" run --help

cp -p /home/vt_admin/CMMBIN/capmesh-benchmark "$SETUP_DIR/binary-before"
install -m 0755 "$SETUP_DIR/capmesh-benchmark" /home/vt_admin/CMMBIN/capmesh-benchmark.new
mv /home/vt_admin/CMMBIN/capmesh-benchmark.new /home/vt_admin/CMMBIN/capmesh-benchmark
BIN_SHA=$(sha256sum "$SETUP_DIR/capmesh-benchmark" | awk '{print $1}')
BINARY_URL=http://192.168.5.90:20200/capmesh-benchmark
curl -fsS "$BINARY_URL" -o "$SETUP_DIR/served-benchmark"
printf '%s  %s\n' "$BIN_SHA" "$SETUP_DIR/served-benchmark" | sha256sum -c -

# Receiver phải đọc nhanh, dùng buffer bình thường; giữ nguyên image/volume lab.
kubectl -n capmesh patch deployment capmesh-benchmark-receiver --type=strategic -p \
  '{"spec":{"template":{"spec":{"containers":[{"name":"receiver","args":["receiver","--listen=:9000","--control-listen=:9001","--read-buffer=4194304","--read-delay=0s"],"env":[{"name":"CAPMESH_BINARY_URL","value":"http://192.168.5.90:20200/capmesh-benchmark"}]}]}}}}'
kubectl -n capmesh rollout restart deployment/capmesh-benchmark-receiver
kubectl -n capmesh rollout status deployment/capmesh-benchmark-receiver --timeout=180s
kubectl -n capmesh get pods -l app.kubernetes.io/component=receiver -o wide
```

Chọn Pod receiver Ready mới, không phải Pod đang terminating, để xem launcher:
`kubectl -n capmesh logs POD_RECEIVER_MOI --tail=20`. Cần `source=downloaded` và
hash bằng `$BIN_SHA`. HTTP download chỉ xảy ra khi container khởi động. Script
cũng kiểm tra hash ở receiver và từng runner, nên fallback về binary cũ sẽ bị loại.

## 4. Smoke: một cặp đối chứng/B1

Runner cần ở node khác receiver. Các lượt dùng cùng source, image, placement,
resource limits, tải, buffer, reorder và thời gian drain; chỉ delay subscriber
1 thay đổi. Script không patch deployment hay cấu hình server/agent.

```bash
SMOKE_DIR="$SETUP_DIR/smoke"
python3 benchmarks/scripts/run-case-b1.py \
  --output "$SMOKE_DIR" --prefix capmesh-b1-smoke \
  --binary-url "$BINARY_URL" --binary-sha256 "$BIN_SHA" \
  --source-label "$SOURCE_LABEL" --runner-node bchnicom03 \
  --trials 1 --packet-rate 1000 --duration-seconds 30 \
  --slow-delay-ms 1000 --drain-seconds 10 --stream-wait-seconds 30
SMOKE_EXIT=$?
printf 'Smoke exit=%s\n' "$SMOKE_EXIT"
cat "$SMOKE_DIR/summary.md"
python3 benchmarks/scripts/replay-results.py "$SMOKE_DIR"
```

Nếu chạy với `set -e`, cần bắt exit code bằng `if ...; then ...; else ...; fi`
để vẫn đọc được báo cáo khi script trả 2 hoặc 1. Mỗi lần thử dùng output và prefix
mới; script không ghi đè artifact và không xóa Job cũ.

Script lấy metrics qua Kubernetes Pod proxy, không cần Service metrics hay
Prometheus. Nếu gặp Forbidden cho `pods/proxy`, mở terminal khác, port-forward
**đúng server Pod Ready**:

```bash
kubectl -n capmesh get pods -l app.kubernetes.io/name=capmesh-server -o wide
kubectl -n capmesh port-forward pod/POD_SERVER_DA_CHON 19090:19090
```

Sau đó thêm `--metrics-url http://127.0.0.1:19090/metrics` vào lệnh script. Giữ
terminal port-forward mở suốt các lượt; không trỏ URL sang server khác.

### Hiệu chỉnh khi smoke chưa tái hiện

- **Control fail hoặc receiver mất packet:** xử lý môi trường/tải trước. Không
  dùng kết quả đó làm B1. Xem receiver socket stats, generator saturation,
  capture backend thực tế, metric agent và subscriber nhanh.
- **NOT_REPRODUCED, hai subscriber nhận đủ:** tăng thời gian phát trước, ví dụ
  `--duration-seconds 60`, giữ nguyên rate, delay và cấu hình server. Chạy lại
  cả control/fault với prefix/output mới. Sau đó mới cân nhắc delay 2–5 giây
  hoặc tăng tải nếu control vẫn sạch. gRPC buffer và queue server có thể che
  backpressure ở thử nghiệm ngắn; delay mỗi batch không quy đổi cố định ra pps.
- **Subscriber chậm timeout/partial:** tăng drain và stream-wait ở cả hai cấu hình,
  chạy lại. Đây chưa phải bằng chứng packet loss. Delay đã được bỏ trước drain;
  không cần để nó tiếp tục ngủ trong giai đoạn này.
- **Ba subscriber hoặc inventory khác:** kiểm tra recorder, client ngoài và
  continuous capture. Không tự trừ một subscriber khỏi gauge để cho kết quả qua.
- **Metrics thiếu/reset, server/receiver restart hoặc EOF sớm:** giữ raw data và
  đánh dấu phép thử invalid. Script không coi counter thiếu là zero.

Không giảm queue hay đổi backend chỉ ở ca lỗi. Nếu cần khảo sát queue nhỏ, đó là
cặp thí nghiệm mới với queue nhỏ giống nhau ở cả control và fault, kèm config
server, rollout và thời gian ổn định riêng.

## 5. Chạy ba cặp sau khi khóa cấu hình

Ví dụ dưới đây giữ bộ tham số smoke mặc định; nếu đã hiệu chỉnh, thay **cùng một
bộ tham số đã qua smoke**, không lấy các thông số khác nhau cho từng lượt.

```bash
FORMAL_DIR="$SETUP_DIR/paired-trials"
python3 benchmarks/scripts/run-case-b1.py \
  --output "$FORMAL_DIR" --prefix capmesh-b1-paired \
  --binary-url "$BINARY_URL" --binary-sha256 "$BIN_SHA" \
  --source-label "$SOURCE_LABEL" --runner-node bchnicom03 \
  --trials 3 --packet-rate 1000 --duration-seconds 30 \
  --slow-delay-ms 1000 --drain-seconds 10 --stream-wait-seconds 30
RUN_EXIT=$?
printf 'Paired trials exit=%s\n' "$RUN_EXIT"
cat "$FORMAL_DIR/summary.md"
python3 benchmarks/scripts/replay-results.py "$FORMAL_DIR"
```

| Script exit / status | Ý nghĩa |
| --- | --- |
| 0 / B1_REPRODUCED | Tất cả control sạch, mọi fault có ReceiverOnly tại bên chậm và server drop delta dương, các guard qua |
| 2 / NOT_REPRODUCED | Phép đo có thể complete nhưng ít nhất một fault chưa làm subscriber thiếu sequence; cần hiệu chỉnh, không tuyên bố B1 đã thành công |
| 1 / INVALID hoặc exception | Preflight, metrics, inventory, generator, receiver, stream hoặc identity không đạt; đọc lỗi và raw data |

Job fault thường có trạng thái Failed/Error do CLI trả nonzero khi SLO thất bại.
Script vẫn lấy result của Job failed và phân loại bằng evidence. Không đổi
maxLossPercent để ép Job xanh. Nếu script bị ngắt, Job có thể vẫn chạy đến
activeDeadline; xem `kubectl -n capmesh get jobs`, lấy log theo đúng tên trong
manifest và không chạy chồng thử nghiệm mới lên cửa sổ đó.

## 6. Đọc và bàn giao artifact

Thư mục output có `summary.md`, `validation-summary.json` và các file theo Job:

- `*.result.json`: run/session ID, cấu hình pacing, thời điểm bật/bỏ pacing,
  trạng thái stream, số batch/delayed reads, receiver snapshot và bitset mỗi bên.
- `*.before.prom`, `*.after.prom`, `*.metrics.json`: counter process và inventory
  lấy mẫu khoảng một giây/lần, kèm timestamp từng request. Cửa sổ gồm Job startup,
  settle, traffic, drain và EOF; warmup=0.
- `*.manifest.json`, `*.pods.json`, `*.log`, snapshot server/receiver trước/sau:
  binary hash, placement, image, process/container identity và log đầy đủ.

Counter `capmesh_server_subscriber_drops_total` cộng toàn process và đếm packet
trong batch bị bỏ, không có nhãn subscriber/run. Delta dương hỗ trợ giải thích
ở cấp run; bitset mới xác định bên nào thiếu và sequence nào thiếu. Không bắt
buộc delta bằng đúng số ReceiverOnly, không quy nguyên nhân kernel cho từng ID.
Sampling inventory và kiểm tra ListSessions ở các mốc không chứng minh tuyệt
đối rằng không từng có consumer thoáng qua: người chạy phải dành server độc quyền
suốt cửa sổ, lưu cấu hình recorder và điều kiện độc quyền trong báo cáo.

Replay offline dựng lại bốn ô và các ID ví dụ từ raw bitset; cần giữ nguyên các
số nguyên uint64 trong JSON, không roundtrip qua kiểu số dấu phẩy động. Ngoài
thư mục output, bàn giao cả `$SETUP_DIR/source.tar.gz`, hash source/binary,
cấu hình server/agent hiệu lực, CNI/kernel/MTU/offload và ghi chú mọi lần smoke
bị loại. Các metadata môi trường cuối cùng vẫn cần khóa theo giai đoạn 4.

Để đóng gói sau khi chạy, lưu output bên ngoài thư mục đang archive:

```bash
tar -czf "$SETUP_DIR/paired-trials.tar.gz" -C "$FORMAL_DIR" .
sha256sum "$SETUP_DIR/source.tar.gz" "$SETUP_DIR/capmesh-benchmark" \
  "$SETUP_DIR/paired-trials.tar.gz" > "$SETUP_DIR/artifact-hashes.txt"
```

Job giữ TTL 24 giờ, còn file đã lấy về máy quản trị tồn tại độc lập. Nếu lỗi
giữa chừng trước khi script ghi result, lấy `kubectl -n capmesh logs job/TEN_JOB`
và dòng `CAPMESH_RESULT_JSON` trước khi Pod bị xóa.

Sau đợt đo, giữ receiver `--read-delay=0s`. Nếu đã tắt recorder ở bước 2 và muốn
phục hồi server lab, dùng revision đã lưu, khi không có rollout khác cần giữ:

```bash
kubectl -n capmesh rollout undo deployment/capmesh-server --to-revision="$SERVER_REVISION"
kubectl -n capmesh rollout status deployment/capmesh-server --timeout=180s
```

Lệnh này khôi phục Pod template trước khi chuẩn bị B1, không khôi phục memory
session đã mất khi server restart. Không xóa namespace hoặc các Job baseline.

## 7. Chạy bằng binary thay cho Job (tùy chọn)

Trên máy có đường tới receiver và server Pod, dùng binary Linux mới, CA và token
file hợp lệ. Scenario trong repo là B1; đối chứng chỉ override delay thành zero:

```bash
./capmesh-benchmark run --scenario=benchmarks/scenarios/b1.yaml \
  --server=SERVER_POD_IP:18443 --receiver=RECEIVER_POD_IP:9000 \
  --receiver-control=http://RECEIVER_POD_IP:9001 \
  --tls-ca=/path/ca.crt --tls-server-name=capmesh-server --token-file=/path/token \
  --subscriber-read-delay=0s --output=control.json

./capmesh-benchmark run --scenario=benchmarks/scenarios/b1.yaml \
  --server=SERVER_POD_IP:18443 --receiver=RECEIVER_POD_IP:9000 \
  --receiver-control=http://RECEIVER_POD_IP:9001 \
  --tls-ca=/path/ca.crt --tls-server-name=capmesh-server --token-file=/path/token \
  --output=b1.json
```

Hai lệnh này không tự thu metrics, snapshot pod hay inventory liên tục. Người
chạy phải thu trước/sau theo [observability](observability.md), ghi placement
máy chạy và áp dụng cùng tiêu chí nghiệm thu. Không so hiệu năng trực tiếp giữa
lượt binary ngoài cluster và lượt runner Job khác placement.
