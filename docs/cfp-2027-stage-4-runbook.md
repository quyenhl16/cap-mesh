# Giai đoạn 4: metadata, metrics và bộ thử nghiệm chính thức

**Trạng thái 05/12/2026:** script được kiểm thử offline/local; chưa chạy bộ giai
đoạn 4 trên K8s. Kết quả C/B1 dumpcap đã có là bằng chứng triển khai. Bộ này dùng
để khóa môi trường, bổ sung provenance/metrics và thu số AF_PACKET strict.

## 1. Công cụ và phạm vi

| Công cụ | Việc thực hiện |
| --- | --- |
| collect-lab-evidence.py provenance | Copy và hash một source archive cùng binary server/agent/benchmark vào gói bất biến dùng chung |
| collect-lab-evidence.py before/after | Đọc metadata và raw metrics server/agent đúng node capture, tính delta, xuất report.json/report.md và SHA256SUMS |
| run-stage4-baseline.py | Tạo ba cặp Job capture tắt/bật, gắn evidence riêng từng lượt |
| run-case-c.py, run-case-b1.py | Luồng C/B1 hiện có; thêm --provenance và --expected-engine để lấy evidence từng Job |

Collector không patch cluster. Baseline/B1 tạo Job; script C còn rollout receiver
để đổi pacing và khôi phục args/node selector sau thử nghiệm như trước. Bước
chuẩn bị dưới đây do người chạy thực hiện trên **lab dành riêng**, trước mọi
lượt lấy số chính thức. Không đổi cấu hình server/agent trong một lượt.

Máy quản trị Linux cần Bash, Python 3.6+, kubectl, curl, tar, Go phù hợp go.mod.
Quyền collector: get pod/node và DaemonSet kube-system, pods/log nếu dùng driver,
pods/exec và pods/proxy. Driver cần tạo/get Job. Chuẩn bị cần quyền cập nhật
ConfigMap/Deployment/DaemonSet. Collector exec sha256sum, sh, xargs trong container;
agent còn dùng ip và ethtool nếu có. Không cài công cụ hoặc đổi offload tự động.

Chỉ một server Ready, một receiver Ready, một agent Ready trên mỗi node liên
quan; không rollout. Giữ runner khác node receiver. Dừng/điều phối mọi capture
session và consumer khác, kể cả continuous capture; tắt recorder như
[runbook B1](cfp-2027-case-b1-runbook.md#2-chuẩn-bị-môi-trường). Gauge subscriber=0
không tự chứng minh rằng không còn session capture không có subscriber.
Người chạy phải giữ cửa sổ độc quyền; snapshot không chứng minh tuyệt đối điều đó.

## 2. Đóng băng source và binary, chuẩn bị runtime

Ví dụ cho lab hiện tại. Dùng Bash, source mới và thư mục output mới. Thay Go/HTTP
path khi chuyển lab. Lưu bản cấu hình trước thay đổi để có thể phục hồi cuối đợt.

```bash
cd /home/vt_admin/quyenhl1/capmesh-0.3.1
GO_BIN=/usr/local/go/bin/go
ROOT=$(mktemp -d /home/vt_admin/quyenhl1/capmesh-stage4-XXXXXXXX)
mkdir -p "$ROOT/build" "$ROOT/setup" "$ROOT/runs"
kubectl -n capmesh get deployment capmesh-server -o json > "$ROOT/setup/server-before.json"
kubectl -n capmesh get deployment capmesh-benchmark-receiver -o json > "$ROOT/setup/receiver-before.json"
kubectl -n capmesh get daemonset capmesh-agent -o json > "$ROOT/setup/agent-before.json"
kubectl -n capmesh get configmap capmesh-config -o json > "$ROOT/setup/config-before.json"

# Chỉ archive source/build inputs; không đưa .cache hoặc tài liệu truy cập riêng vào gói.
tar --exclude='__pycache__' --exclude='benchmarks/results' -czf "$ROOT/source.tar.gz" \
  api cmd internal vendor benchmarks go.mod go.sum \
  Dockerfile.agent Dockerfile.server Dockerfile.benchmark VERSION
SOURCE_SHA=$(sha256sum "$ROOT/source.tar.gz" | awk '{print $1}')
SOURCE_LABEL="stage4-src-${SOURCE_SHA:0:12}"
for role in server agent benchmark; do
  GO111MODULE=on GOTOOLCHAIN=local CGO_ENABLED=0 "$GO_BIN" build -mod=vendor -trimpath \
    -ldflags='-s -w' -o "$ROOT/build/capmesh-$role" "./cmd/capmesh-$role" || exit 1
done

python3 benchmarks/scripts/collect-lab-evidence.py provenance \
  --output "$ROOT/provenance" --source-label "$SOURCE_LABEL" \
  --source "$ROOT/source.tar.gz" --server "$ROOT/build/capmesh-server" \
  --agent "$ROOT/build/capmesh-agent" --benchmark "$ROOT/build/capmesh-benchmark"
PROVENANCE="$ROOT/provenance/provenance.json"
BIN_SHA=$(sha256sum "$ROOT/provenance/capmesh-benchmark" | awk '{print $1}')
BINARY_URL=http://192.168.5.90:20200/capmesh-benchmark
```

Không sửa source sau archive rồi build một working tree khác. Provenance giữ
file thật, không chỉ hash do người chạy khai báo. Giữ nguyên image trong cả bộ
thử; image tag không thay thế hash executable khi dùng hot reload.

```bash
for role in server agent benchmark; do
  cp -p "/home/vt_admin/CMMBIN/capmesh-$role" "$ROOT/setup/$role-binary-before" 2>/dev/null || true
  install -m 0755 "$ROOT/provenance/capmesh-$role" "/home/vt_admin/CMMBIN/capmesh-$role.new" || exit 1
  mv "/home/vt_admin/CMMBIN/capmesh-$role.new" "/home/vt_admin/CMMBIN/capmesh-$role" || exit 1
  curl -fsS "http://192.168.5.90:20200/capmesh-$role" -o "$ROOT/setup/served-$role" || exit 1
  cmp "$ROOT/provenance/capmesh-$role" "$ROOT/setup/served-$role" || exit 1
done
kubectl -n capmesh patch configmap capmesh-config --type=merge -p \
  '{"data":{"CAPMESH_SERVER_BINARY_URL":"http://192.168.5.90:20200/capmesh-server","CAPMESH_AGENT_BINARY_URL":"http://192.168.5.90:20200/capmesh-agent"}}'
kubectl -n capmesh set env deployment/capmesh-server CAPMESH_RECORD_DIR=
kubectl -n capmesh set env daemonset/capmesh-agent CAPMESH_CAPTURE_ENGINE=afpacket
kubectl -n capmesh set env deployment/capmesh-benchmark-receiver CAPMESH_BINARY_URL="$BINARY_URL"
kubectl -n capmesh patch deployment capmesh-benchmark-receiver --type=strategic -p \
  '{"spec":{"template":{"spec":{"containers":[{"name":"receiver","args":["receiver","--listen=:9000","--control-listen=:9001","--read-buffer=4194304","--read-delay=0s"]}]}}}}'
kubectl -n capmesh rollout restart deployment/capmesh-server daemonset/capmesh-agent deployment/capmesh-benchmark-receiver
kubectl -n capmesh rollout status deployment/capmesh-server --timeout=180s
kubectl -n capmesh rollout status daemonset/capmesh-agent --timeout=180s
kubectl -n capmesh rollout status deployment/capmesh-benchmark-receiver --timeout=180s
kubectl -n capmesh get pods -o wide
```

Đợi server/agent reconnect ổn định. Nếu args server có --record-dir rõ ràng thì
phải sửa thành rỗng ở lab: CLI ưu tiên hơn env. Nếu args agent có --capture-engine
thì cũng phải khớp afpacket; collector kiểm tra giá trị hiệu lực, không chỉ env.
Ảnh runtime cần có launcher compatible; fallback về binary embedded khác hash
provenance sẽ bị chặn. Collector hash `/proc/1/exe`, không hash lại file HTTP và
suy ra đó là executable đã chạy.

## 3. Smoke loại khỏi tập số chính thức

Sau mỗi lần đổi backend/restart agent, thực hiện smoke **không gắn collector**
để xác nhận workload capture/TLS/auth và khởi tạo series engine selection.
CounterVec chưa từng dùng có thể chưa có series; collector không tự coi sample
thiếu là zero. Không bỏ qua guard đó để đưa lượt đầu tiên thiếu baseline vào paper.

```bash
python3 benchmarks/scripts/run-case-b1.py \
  --output "$ROOT/runs/pilot-afpacket" --prefix cm-s4-pilot-af \
  --binary-url "$BINARY_URL" --binary-sha256 "$BIN_SHA" \
  --source-label "$SOURCE_LABEL" --runner-node bchnicom03 \
  --trials 1 --packet-rate 1000 --duration-seconds 10
```

Exit 2 vì fault chưa gây loss vẫn có thể chấp nhận cho **smoke khởi tạo** nếu
control complete/PASS và capture hoạt động; không coi đây là nghiệm thu B1.
Exit 1/INVALID, receiver loss, generator saturated hoặc capture error phải xử lý
trước. Nếu AF_PACKET không mở được socket/ring thì dừng, kiểm quyền và ngân sách
ring; không chuyển auto để lượt thử tự rơi về dumpcap.

## 4. Bộ chính: baseline, C, B1

Ví dụ node capture bchnicom04, runner bchnicom03. Kiểm tra receiver thực sự đang
ở node đó trước baseline/B1; collector sẽ chặn sai placement. Nếu cần pin receiver
thì làm trước smoke và giữ nguyên đến hết block baseline/B1. Tên interface bên
dưới chỉ là ví dụ; thay bằng interface vật lý thật của các node. Có thể lặp
--interface; thiếu interface/tool được ghi unknown, cần bổ sung ở mục 6.

```bash
python3 benchmarks/scripts/run-stage4-baseline.py \
  --output "$ROOT/runs/af-baseline" --prefix cm-s4-af-base \
  --provenance "$PROVENANCE" --binary-url "$BINARY_URL" --expected-engine afpacket \
  --capture-node bchnicom04 --runner-node bchnicom03 --interface ens192 \
  --trials 3 --packet-rate 1000 --duration-seconds 30

python3 benchmarks/scripts/run-case-c.py \
  --output "$ROOT/runs/af-c" --prefix cm-s4-af-c \
  --binary-url "$BINARY_URL" --binary-sha256 "$BIN_SHA" --source-label "$SOURCE_LABEL" \
  --receiver-node bchnicom04 --runner-node bchnicom03 --trials 3 \
  --provenance "$PROVENANCE" --expected-engine afpacket --interface ens192

python3 benchmarks/scripts/run-case-b1.py \
  --output "$ROOT/runs/af-b1" --prefix cm-s4-af-b1 \
  --binary-url "$BINARY_URL" --binary-sha256 "$BIN_SHA" --source-label "$SOURCE_LABEL" \
  --runner-node bchnicom03 --trials 3 --packet-rate 1000 --duration-seconds 30 \
  --slow-delay-ms 1000 --drain-seconds 10 --stream-wait-seconds 30 \
  --provenance "$PROVENANCE" --expected-engine afpacket --interface ens192
```

Chạy tuần tự và kiểm kết quả từng lệnh; không tiếp tục lấy số chính thức khi một
lệnh bị chặn. Mỗi đợt mới dùng output/prefix mới. Baseline có hai subscriber nhanh
khi capture bật; capture tắt không kết nối CapMesh. C dùng một subscriber, 10 giây,
buffer nhỏ giống nhau ở control/fault. B1 dùng hai subscriber, 30 giây, buffer
bình thường. Chỉ so trực tiếp các cấu hình có cùng phương pháp, không so P99 của
hai case khác cấu hình như một cải thiện hiệu năng.

C khôi phục args receiver đã lưu lúc bắt đầu; xác nhận receiver Ready, read-delay=0
và placement bchnicom04 trước B1. C/B1 luôn bỏ pacing trước drain theo cơ chế của
từng case. Giữ cả lượt SLO FAIL dự kiến. Collector không ép case thành PASS;
`VERIFIED` chỉ nói bằng chứng identity/config/counter/backend đạt kiểm tra của
collector, không có nghĩa benchmark không mất packet hoặc hồ sơ CFP đã hoàn tất.

Nếu cần hiệu chỉnh tải/delay/drain thì dùng pilot riêng, khóa lại toàn bộ tham
số rồi chạy lại control/fault. Không sửa giữa ba lần lặp và chọn riêng lượt đẹp.
Tăng drain ở một cặp hiệu chỉnh để kiểm không nhầm backlog thành loss.

## 5. Đối chiếu dumpcap–AF_PACKET nếu nhắm bài 30 phút

Chốt lịch trước, ví dụ ba block: `AF → dumpcap`, `dumpcap → AF`, `AF → dumpcap`.
Mỗi vị trí chạy driver baseline --trials 1, cùng rate/duration/placement/resources.
Sau mỗi lần chuyển engine:

```bash
# ENGINE là afpacket hoặc dumpcap theo lịch; BLOCK là tên duy nhất cho mỗi vị trí.
kubectl -n capmesh set env daemonset/capmesh-agent CAPMESH_CAPTURE_ENGINE="$ENGINE"
kubectl -n capmesh rollout status daemonset/capmesh-agent --timeout=180s
# Chạy pilot riêng như mục 3 với output/prefix mới, không gắn collector.
# Sau pilot và hết mọi session, chạy:
python3 benchmarks/scripts/run-stage4-baseline.py \
  --output "$ROOT/runs/$BLOCK" --prefix "$BLOCK" \
  --provenance "$PROVENANCE" --binary-url "$BINARY_URL" --expected-engine "$ENGINE" \
  --capture-node bchnicom04 --runner-node bchnicom03 --interface ens192 \
  --trials 1 --packet-rate 1000 --duration-seconds 30
```

Chỉ tái dùng các lượt AF đã có khi lịch và điều kiện trùng hoàn toàn; ba lượt AF
chạy liền trước đó không tự biến thành lịch xen kẽ. Không claim backend tốt hơn
khi chênh lệch không tái lập hoặc nằm trong sai số. Báo median và min–max, giữ
delivery receiver, fast-subscriber loss, PPS thực, P99 và số mẫu. Không có collector
CPU ứng dụng trong phạm vi này; process CPU delta gồm cả các pha ngoài traffic đo.

## 6. Đọc report và hoàn thiện metadata thủ công

Mỗi Job có `before/`, `after/`, `state.json`, `report.json`, `report.md` và
SHA256SUMS. C/B1 đặt evidence tại `output/evidence/TEN_JOB`; baseline đặt ngay tại
`output/TEN_JOB`, kèm job.json, runner.log và result.json.

- Pod UID/container ID/restarts, image ID, node, resources; hash executable thật
  server/agent/receiver phải khớp file đã đóng băng. Driver còn đối chiếu hash
  launcher runner. Args/env được lọc theo danh sách cấu hình hiệu năng; field
  không khai báo dùng defaults của binary tương ứng, không tự suy đoán từ ConfigMap.
- Metrics server là process scope, agent là process trên node capture. Raw .prom
  giữ nguyên; delta unknown khi mất sample, đổi identity hoặc counter giảm.
  Không cộng agent packets_dropped và afpacket_socket_drops thành tổng vì có thể
  trùng phạm vi. Namespace/socket counters của receiver cũng giữ riêng.
- Engine proof cần runtime config strict và selection delta dương khi capture
  bật, bằng zero khi capture tắt. Series khác backend/fallback tăng hoặc mất
  baseline đều bị chặn. Family fallback vắng được ghi là không có series quan
  sát, không phải một phép đo zero; strict config và engine selection là các
  bằng chứng độc lập còn lại. Không dùng lịch sử counter tuyệt đối thay delta.
- Kernel/kubelet/runtime lấy từ Node; MTU/host links từ agent hostNetwork. Receiver
  eth0 iflink được đối chiếu ifindex host để lưu tên veth capture khi phân giải được.
  Inventory ảnh DaemonSet kube-system giúp đối chiếu CNI nhưng không thay cấu hình CNI.

Collector `before` trả 0 khi runtime/provenance/strict config/series nền và
subscriber inventory qua; trả 2 nếu thiếu, chưa tạo lượt chính thức. `after` trả
0 với verification VERIFIED, 2 với INCOMPLETE, lỗi thao tác trả 1/exception.
Unknown không được sửa thành zero. Mở `report.md` và trường metadataIssues ngay
cả khi VERIFIED: completeness metadata còn cần reviewer xác nhận thủ công.

Image agent hiện tại có thể **không có ethtool**. Trên từng node liên quan
(server, runner, capture), lưu báo cáo đọc-only ra thư mục `$ROOT/host-reports`,
ví dụ chạy trực tiếp tại node và chuyển file về máy quản trị:

```bash
uname -a
date -u
ip -j -d link show
ip -j route show
ethtool -k TEN_NIC_VAT_LY
chronyc tracking
```

Ghi node/interface, thời gian và exit code nếu lệnh thiếu. Không chạy ethtool -K
để thay offload trong lượt đo. Lưu manifest/version/config CNI hiệu lực từ bộ
cài quản trị, đặc biệt MTU và chế độ dataplane/encapsulation. Interface vật lý có
thể khác tên giữa node; bổ sung đúng tên từng node nếu probe tự động unknown.
Ghi trạng thái đồng bộ clock/offset vì latency gửi→subscriber dùng timestamp ở
hai máy; không kết luận về chênh lệch nhỏ hơn độ bất định clock đã ghi nhận.

Hai snapshot không đồng thời, cửa sổ bao gồm startup/warmup/drain/stop. Bộ chính
để warmup=0. Bộ script không lấy cgroup profiler hay P99 request/response của
ứng dụng và không đủ để tuyên bố resource overhead toàn workload.

Với một Job/run tùy chỉnh, có thể dùng collector trực tiếp thay vì hooks:

```bash
python3 benchmarks/scripts/collect-lab-evidence.py before \
  --output "$ROOT/runs/custom-evidence" --provenance "$PROVENANCE" \
  --capture-node bchnicom04 --runner-node bchnicom03 \
  --expected-engine afpacket --interface ens192
# Chỉ khi before qua: chạy đúng MỘT Job, chờ kết thúc và lấy full result.json.
python3 benchmarks/scripts/collect-lab-evidence.py after \
  --output "$ROOT/runs/custom-evidence" --result /path/to/result.json
```

Thêm --capture-off ở before nếu lượt đó tắt capture. Không bọc cả một bộ nhiều
run vào một delta rồi gán delta cho từng run. Sau after, không ghi đè snapshot;
giữ output lỗi và dùng đường dẫn mới cho lượt chạy lại.

## 7. Nghiệm thu và bàn giao reviewer

Mỗi cấu hình phải có ít nhất ba lượt hợp lệ. Checklist trước khi chốt:

- Baseline complete/PASS, receiver nhận đủ, generator đạt ≥95% PPS, capture-off
  không có selection mới. Capture-on đúng AF_PACKET strict, không fallback.
- C/B1 đạt tiêu chí trong runbook riêng, stream kết thúc đúng, không nhầm timeout
  hoặc backlog thành loss. SLO FAIL dự kiến vẫn có thể là phép đo complete.
- Hash/provenance và metrics per-Job đầy đủ; không đổi process/Pod trong cửa sổ.
  Kết quả liên kết đúng run ID, session ID, node và thời gian.
- Đóng mọi metadataIssues bằng host reports/config được reviewer kiểm, hoặc ghi
  rõ phần thiếu và loại claim cần dữ liệu đó. VERIFIED không thay checklist này.
- Giữ mọi pilot/lượt lỗi và lý do loại. Source/provenance, manifests, raw JSON,
  bitsets, metrics, report và host reports nằm cùng gói reviewer có thể đọc.

Replay không cần cluster:

```bash
# C/B1: chạy riêng từng thư mục chứa các *.result.json.
python3 benchmarks/scripts/replay-results.py "$ROOT/runs/af-c"
python3 benchmarks/scripts/replay-results.py "$ROOT/runs/af-b1"
# Baseline từng capture-on result.json là schema v2 đầy đủ; khi dùng replay script
# hiện tại, copy nguyên byte thành *.result.json vào một thư mục replay riêng.
# Capture-off chỉ có receiver, không có bảng subscriber 2x2.
```

Giữ provenance dùng chung cạnh các thư mục run. SHA256SUMS mỗi lượt bảo vệ các file
trong lượt; khi thêm host reports hoặc đóng gói toàn bộ, tạo thêm manifest hash
toàn gói. Gói archive phải nằm ngoài thư mục đang được archive để không tự cuốn
vào chính nó. Reviewer cần tự replay một artifact đã đóng băng và chạy thêm một
run mới; số lượng run mới có thể khác, kết luận vận hành phải tái lập được.

Cuối đợt, phục hồi URL/config/recording/engine từ bản setup đã lưu theo quy trình
quản trị lab và chờ rollout ổn định. Không xóa namespace hay Job baseline cũ.
Script không tự phục hồi thay đổi thủ công của mục 2 và 5.
