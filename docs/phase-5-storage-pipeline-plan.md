# Phase 5 — Storage pipeline và local spool

Trạng thái: **đã lên kế hoạch, chưa triển khai**.

Tài liệu cụ thể hóa Giai đoạn 5 trong
[`performance-roadmap.md`](performance-roadmap.md), kế thừa batch/ownership của
[`Phase 1`](phase-1-batch-pipeline.md) và đối chiếu với các plan
[`Phase 3`](phase-3-packed-transport-plan.md),
[`Phase 4`](phase-4-control-data-plan.md).

## 1. Mục tiêu, phạm vi và điều kiện đầu vào

Giảm recording queue overflow do write/flush/fsync, quản lý dung lượng local có
giới hạn và khôi phục trạng thái file đúng sau crash. Khi cần lưu dài hạn, upload
segment đã finalize lên S3/MinIO ở background mà không đưa network vào hot path.

Chia thành hai phần có nghiệm thu độc lập:

- **5A — Local recording tối thiểu:** sửa durability/completion, single-owner,
  memory admission, recovery/cleanup an toàn, free-space guard và accounting
  định kỳ; đo rotation/finalize trước khi chọn tuning hoặc finalizer handoff.
- **5B — Archive tùy chọn:** upload worker có giới hạn, manifest upload bền vững,
  retry/idempotency và chính sách local eviction sau upload đã xác minh.

5A không bắt buộc hệ thống disk reservation nguyên tử toàn root, hard spool
quota, manifest phân trang hoặc compaction. Chỉ mở rộng các phần này khi số đo
hoặc yêu cầu vận hành chứng minh cần thiết, với đặc tả/nghiệm thu riêng. Memory
budget/admission vẫn bắt buộc; không nhầm nó với disk reservation đang hoãn.

5A có thể làm trước Phase 3/4 nếu storage là bottleneck. Không đổi packet codec
hoặc stream mode để lấy credit cho storage optimization. 5B chỉ tích hợp khi có
yêu cầu lưu dài hạn, endpoint và storage policy cụ thể; không chặn nghiệm thu 5A
khi archive nằm ngoài phạm vi deployment. Report phải ghi rõ 5A/5B đã đạt gì.

Ngoài phạm vi: packet database, NFS/object-storage direct write, distributed
writer/HA của Phase 6, replay packet đã mất trước recorder, compression, dedup,
custom storage format, UI, CI/dashboard và tối ưu writer workload logs ngoài
những thay đổi cần cho disk accounting/free-space guard chung.

## 2. Hiện trạng và baseline cần đo

| Vị trí | Hiện trạng | Hướng xử lý |
| --- | --- | --- |
| `pcapng.Writer` | Buffer cố định 256KiB; flush theo packet count/thời gian; dựng interface name và kiểm tra clock mỗi packet | Đo buffer và quick win riêng; giữ default/flush contract cho client streaming |
| Recorder startup | `NewWriter(..., 4096, FlushInterval)` | 4096 là số packet flush, không phải byte buffer hoặc snaplen |
| `sessionRecorder.run` | Một goroutine write, rotate, flush và fsync | Đo stall của rotation/finalize; handoff chỉ là candidate có điều kiện |
| Server wiring | Flush 1s, sync 10s hard-code | Expose cấu hình, validate và đo cùng durability budget |
| Segment finalize | Flush → file sync → close → rename | Bổ sung durable directory/manifest ordering, crash tests |
| Completion | Lỗi ghi metadata cuối chỉ được log, có thể vẫn báo `COMPLETED` | Completion phải phụ thuộc checkpoint cuối thành công |
| Recording queue | Subscriber queue 256 batch; rebatch mặc định 256 packet/1MiB | Giới hạn memory bằng byte/retained backing budget và admission |
| Recovery | Desired state riêng; loader xóa stale `.pcapng.part` | Phân loại/quarantine trước cleanup; không âm thầm xóa phần đã ghi |
| Normal quota | Scan dated session directories; kiểm tra admission và manual cleanup | Giữ semantics cũ; thêm accounting nền và runtime free-space guard, không nhận là hard quota |
| Continuous | Xóa oldest finalized segment theo max-session-size | Retention phải biết archive state và upload lease nếu bật 5B |
| Workload logs | Writer riêng, cùng record root/filesystem | Account chung và giữ headroom; không claim PCAP guard kiểm soát mọi writer |
| Deployment | Local PV, một replica, memory limit 512Mi | Xác minh disk thực tế, buffer/queue memory budget và single-writer mount |

Đo write/flush/fsync/rotation latency, syscall/write size, CPU, allocations, heap/
RSS, page-cache pressure, recording overflow, disk utilization và live-stream
latency dưới tải đại diện. Có cả một và nhiều session đồng thời.

Rotation hiện tuần tự finalize → prune → ghi toàn bộ metadata → mở segment mới.
Đây là ứng viên bottleneck, chưa phải kết luận profiling. Ước lượng số finalize/s
bằng encoded recording bytes/s chia segment size thực tế, không dùng link speed
thay ingest. Chỉ khi thực ghi gần 125 MB/s với segment 10MiB mới xấp xỉ 12 lần/s;
periodic sync 10s không phải nguồn fsync duy nhất.

Queue 256 batch chỉ chứa khoảng 0,65s ở 100kpps nếu mỗi batch đủ 256 packet;
timeout/multi-source có thể tạo batch nhỏ hơn và giảm khoảng đệm này. Payload
queue có thể gần 256MiB ở cấu hình batch 1MiB, chưa tính overhead/backing retained.
Recorder queue chính là một subscriber queue; không cộng nó thêm lần nữa. Đây
là sizing scenario, không phải kết quả đo RSS hay bảo đảm batch luôn đạt trần.

Không mặc định NVMe có sẵn chỉ vì PV là local. Ghi nhận device, filesystem,
mount options, available bytes/inodes và resource limits của pod/node trong
report. Không dùng tmpfs cho benchmark durability hoặc coi PVC capacity khai
báo là hard quota filesystem đã được enforce.

## 3. Kiến trúc và ownership

```text
Immutable packet batches
  → bounded recording queue
  → single writer + configurable PCAPNG buffer
  → active .part segment
  → durable finalize + manifest (inline mặc định; bounded handoff nếu đạt gate)
  → local retention/cleanup
  → bounded archive workers (nếu bật 5B)
  → verified remote object → local eviction nếu policy cho phép
```

Mỗi active segment chỉ có một owner thực hiện write/flush/sync/close. Không đẩy
`fsync` sang goroutine tùy ý trong khi goroutine khác rotate/close cùng file.
Chuyển giao ownership file đã seal/flush là hợp lệ; không đồng nghĩa cho phép
hai goroutine cùng thao tác file. Handoff được đặc tả tại mục 4, mặc định tắt
cho tới khi correctness tests và benchmark chứng minh có lợi.
Upload chỉ đọc immutable finalized segment; không giữ packet payload trong RAM
để đợi network. Recorder tiếp tục dùng loss-aware subscription và không chặn
ingest/live subscriber khi storage không theo kịp.

Chốt memory budget trước rollout: base server/reorder/live subscribers + active
writer buffers + recording retained payload/metadata + finalizer buffers/descriptors +
upload buffers + runtime headroom phải nằm trong pod limit, hiện là 512Mi.
Admission phải cấp budget trước khi tạo recording; queue có entry cap và byte/
retained-backing cap. Không chỉ giảm entry cap hoặc tăng memory limit để che stall.
Phải kiểm soát cả live subscriber/reorder retention, không chỉ recorder.

Với shared payload, cùng backing allocation chỉ tính một lần trong tổng physical
budget nhưng giữ sống tới khi consumer cuối release. Khi Phase 3 v2 bật, một slice
nhỏ có thể pin cả arena: đo retention amplification = retained backing bytes /
live referenced payload bytes (khi mẫu số > 0), tính cả metadata/ref overhead và
arena bị pin ngoài recording batch. Chốt cách charge theo backing identity/refcount
hoặc upper bound bảo thủ từ codec/source batch limits; không chỉ cộng len(Data).
Admission bảo thủ có thể charge trùng giữa consumer để an toàn nhưng report phải
phân biệt reserved budget với measured heap/RSS. Nếu chưa chứng minh upper bound
cho cấu hình codec/queue thì không nhận thêm recording. Vượt queue budget áp dụng
loss-aware PARTIAL; vượt admission budget từ chối recording mới, giữ capture/live.

Manifest là nguồn sự thật cho segment lifecycle; queue uploader trong RAM chỉ
chứa ID/path/size/state version. Wakeup enqueue đầy không làm mất job: worker
scan lại durable pending state theo lịch có giới hạn. Không scan toàn disk,
gọi object storage hoặc giữ storage lock dài trên đường xử lý từng packet.

5A giữ JSON checkpoint đơn giản nếu còn trong metadata byte/segment-count budget
đã chốt; đo kích thước, allocations và rewrite latency trước khi đổi cấu trúc.
Khoảng 1.000 segment chỉ là sizing theo mặc định 10GiB/10MiB, không phải giới hạn
chung: max-session-size=0 và các cấu hình khác cần metadata cap riêng. Vượt cap
thì stop recording có lý do rõ ràng, không prune file chưa eligible để ép vừa.
Unlimited capture bytes không cam kết unlimited metadata memory. Hoãn phân trang/
compaction tới khi có evidence. Nếu bật 5B, job state có thể persist theo segment
và scan/index có giới hạn; không gom toàn bộ lịch sử remote vào JSON/RAM của 5A.

## 4. Buffer, rotation và fsync trong 5A

Expose option recorder riêng, giữ behavior client streaming hiện tại:

```text
CAPMESH_RECORD_WRITE_BUFFER_SIZE=1MiB    # candidate; so với baseline 256KiB
CAPMESH_RECORD_FLUSH_MAX_PACKETS=4096
CAPMESH_RECORD_FLUSH_INTERVAL=1s
CAPMESH_RECORD_SYNC_INTERVAL=10s
```

Thử buffer 256KiB, 1MiB và 4MiB; không tăng buffer mặc định trước khi có số đo.
Giới hạn tổng writer buffer memory và số recorder active. Validate duration,
buffer size, segment size và resource budget khi khởi động; preserve semantics
các cấu hình cũ, bao gồm rotation disabled cho normal capture nếu vẫn hỗ trợ.

- `Flush`: đẩy user-space buffer vào OS, chưa xác nhận bền trên storage.
- `Sync`: flush trước, gọi file sync theo lịch; ghi nhận offset/thời điểm sync
  thành công và lag thực tế. Tick 10s không có nghĩa dữ liệu luôn bền trong 10s
  nếu writer đang bị block ở I/O hoặc queue đang backlog.
- `Finalize`: luôn flush/sync file thành công trước công bố finalized, dù lần
  periodic sync gần nhất vừa chạy.
- Rotation giữa batch vẫn theo packet boundary. Account encoded PCAPNG bytes,
  bao gồm header, interface blocks, padding và bytes còn trong buffer.
- Chốt segment size là ngưỡng rotation, cho phép overshoot có upper bound một
  packet encoded và header cần thiết. Headroom phải tính upper bound này;
  segment-size=10MiB không được hiểu là mọi file tuyệt đối nhỏ hơn 10MiB.

Giữ max-session-size theo semantics hiện tại và report encoded overshoot có giới
hạn; không tách packet để ép vừa quota. Free-space guard là best-effort, không
hứa reject chính xác mọi write sẽ vượt physical budget (mục 6). Flush threshold
theo packet và flush interval có thể làm buffer lớn ít hiệu quả; benchmark phải
đo số lần/bytes thực sự ghi.

Không giảm tần suất sync trong candidate rồi gán throughput tăng cho buffer.
Nếu thay durability policy, report nó là phép thử riêng với recovery-point
budget được chốt trước. Không mặc định asynchronous fsync là cải thiện an toàn.

**Candidate bounded finalizer handoff, chỉ chọn khi số đo ủng hộ:**

1. Writer seal segment ở packet boundary, flush user-space buffers rồi chuyển
   duy nhất file handle cùng immutable descriptor/snapshot cho finalizer. Writer
   bỏ mọi reference có thể write/flush/sync/close file đó, sau đó mở segment mới.
2. Một finalizer tuần tự mỗi recorder thực hiện sync → close → rename → directory
   sync → manifest commit theo sequence. Số finalizer toàn server bị chặn bởi
   admission/global concurrency budget; không spawn goroutine mỗi rotation.
3. Queue có count cap (candidate 1–2 segment), encoded-byte cap và FD budget,
   tính cả file đang finalize và active file. Pending `.part` đã flush vẫn có thể
   nằm ở page cache; bounded queue không chứng minh durable hoặc giới hạn toàn
   bộ dirty pages của node. Periodic sync của active file vẫn do writer sở hữu.
4. Queue đầy chỉ được chờ/backpressure trong recorder với deadline đã chốt,
   không giữ ingest/fanout/global lock. Hết deadline hoặc subscription overflow
   thì stop recorder/PARTIAL, không drop descriptor, mở thêm segment vô hạn hoặc
   báo COMPLETED. Chuyển ownership chỉ xảy ra khi enqueue thành công; file seal
   nhưng chưa enqueue vẫn do writer giữ để finalize inline hoặc giữ cho recovery
   khi lỗi/deadline, không bỏ handle. Các file đã giao vẫn phải xử lý/reconcile.
5. Finalizer là owner duy nhất của ordered segment commits; writer gửi snapshot,
   không cùng mutate manifest hoặc giữ lock qua I/O. Lỗi finalize/checkpoint được
   báo về recorder để dừng input/handoff mới; giữ error và file còn lại cho recovery,
   không vượt qua sequence lỗi rồi công bố recording hoàn chỉnh.
6. Graceful stop đóng input, flush/seal file cuối, drain pending finalizers rồi
   commit metadata cuối. Deadline/failure làm kết quả PARTIAL/FAILED phù hợp,
   không giả định context cancel ngắt được fsync. Crash trước/sau handoff đều
   reconcile được từ files/checkpoint; cleanup không xóa active/pending-finalize.

Accounting session/rotation phải tính cả committed + pending-finalize + active
encoded bytes (và buffered bytes), mỗi byte một lần. Không dùng riêng manifest
committed để kiểm tra max-session-size vì finalizer có thể chậm. Counter input
và commit được tách rõ với acknowledgement theo sequence; continuous prune chỉ
xét committed eligible files và không đụng pending để mở thêm capacity.

Handoff chỉ hấp thụ finalize latency nếu disk còn capacity; không tăng được
sustained throughput vượt disk. So sánh cả throughput, peak memory/FD, queue wait,
durability lag và recovery. Tăng rotation size làm thay đổi finalize frequency/
durability thực tế, nên là candidate riêng, không gán lợi ích đó cho handoff.

Quick win PCAPNG là candidate riêng sau baseline: cache interface display name/
lookup theo batch (vẫn kiểm tra link type và xử lý rotation); giảm clock checks
nếu vẫn giữ packet-count/time flush bound và client streaming latency. Batch dài
không được bỏ qua flush deadline chỉ vì đã kiểm tra lúc đầu batch.

## 5. Durability, manifest và recovery

### 5.1. Lifecycle segment

| State | Ý nghĩa và quyền thao tác |
| --- | --- |
| WRITING | `.part` đang được writer sở hữu; không upload/retention-delete |
| FINALIZE_PENDING | Nếu bật handoff: file đã seal/flush, finalizer sở hữu; chưa durable/publish, không cleanup/upload |
| FINALIZED_LOCAL | File đã flush/sync/close/rename và manifest đã commit bền |
| UPLOAD_PENDING / UPLOADING | Archive bật; giữ local file và lease, không cleanup |
| REMOTE_VERIFIED | Remote size/checksum đúng; kết quả đã persist local |
| DELETE_PENDING / LOCAL_EVICTED | Policy cho phép xóa; có durable intent và kết quả |
| QUARANTINED / ERROR | File/state không rõ hoặc I/O lỗi; không tự upload/xóa |

5A dùng WRITING, FINALIZE_PENDING nếu bật handoff, FINALIZED_LOCAL,
QUARANTINED/ERROR và các state cleanup tương ứng; không đánh dấu file là uploaded
khi archive tắt. Segment state khác với
recording status (`COMPLETED`, `PARTIAL`, `TRUNCATED`, `FAILED`) và desired capture
state. Upload thành công không chứng minh capture không mất packet.

### 5.2. Thứ tự finalize và checkpoint

1. Ghi file `.part` với segment ID duy nhất, không overwrite tên đã có.
2. Flush, sync file, close; lỗi thì giữ trạng thái error/partial, không publish
   finalized hoặc enqueue archive.
3. Rename trong cùng filesystem tới tên cuối; sync parent directory trên Linux
   để làm bền directory entry.
4. Persist manifest bằng temp file → file sync → atomic rename/replace → sync
   parent directory. Không remove bản tốt trước rồi mới rename bản mới.
5. Chỉ sau manifest commit mới coi segment đủ điều kiện retention/upload.

Nếu bật handoff, thứ tự này vẫn giữ nguyên cho mỗi file; active segment mới
không có nghĩa segment cũ đã durable. Chỉ công bố recording `COMPLETED` sau input
drain, mọi finalize và checkpoint cuối thành công. Lỗi checkpoint cuối phải đi
vào final status/API/metrics (FAILED hoặc PARTIAL theo quality), không chỉ log rồi
vẫn tăng completed{status="COMPLETED"} như code hiện tại.

Helper durable metadata dùng chung cho manifest và recovery desired state,
version/generation rõ ràng. Hỗ trợ production Linux; platform test khác phải
phân biệt unsupported durability với success, không bỏ qua lỗi sync âm thầm.

Nếu manifest commit lỗi sau file rename, không xóa finalized file để che lỗi.
Recovery phải reconcile orphan file với manifest theo segment ID, kiểm tra
PCAPNG và adopt/quarantine, không upload hai lần hoặc suy metadata chỉ từ mtime.

### 5.3. Recovery và migration

- Có exclusive spool-writer ownership cho record root. Một replica/RWO PVC không
  đủ chống hai pod cùng node trong RollingUpdate; dùng Linux `flock` giữ suốt vòng
  đời process trên root và `strategy: Recreate` cho server Deployment. Pod thứ hai
  phải fail startup rõ ràng nếu root có owner; Recreate không thay process lock.
- Khôi phục desired state độc lập runtime recording/upload state. User stop đã
  persist thì không resume vì thấy file pending; quota-stop recorder không tự
  biến desired capture state thành STOPPED nếu policy là giữ live stream.
- `.part` cũ được inspect/quarantine, giữ byte size và nguyên nhân trong catalog.
  5A chưa tự salvage/truncate PCAPNG tail; không rename file chưa validate thành
  capture hoàn chỉnh. Quarantine vẫn tính disk usage, chỉ xóa theo cleanup policy rõ ràng.
- Upload job in-flight trước crash trở lại pending/reconcile; delete intent được
  reconcile theo file tồn tại/thực tế, không double-count bytes.
- Metadata cũ và finalized files cũ được import vào manifest version mới mà giữ
  session/run/sequence và quality đã biết. Không overwrite file cũ hoặc tự backfill
  archive toàn bộ lịch sử khi vừa bật 5B; backfill cần thao tác riêng có dry-run.
- Test shutdown graceful và SIGKILL riêng. Shutdown có thời hạn chờ writer/worker;
  không hứa context cancel có thể ngắt syscall write/fsync bị block trong kernel.
  Hết grace period thì startup sau phải reconcile trạng thái chưa hoàn tất.

Process-crash recovery không đồng nghĩa chống mọi power-loss. Report nêu rõ
filesystem/device contract đã thử, sync failure và dữ liệu chưa được sync;
không tuyên bố zero loss khi mất node/local PV.

## 6. Capacity guard, accounting và retention

### 6.1. Accounting thống nhất

Giữ `record-max-session-size` và `record-max-normal-total-size` theo semantics
hiện tại, kể cả tính chất admission-only của normal-total; không gọi chúng là
hard runtime root quota. 5A thêm `statfs` free bytes/inodes guard, headroom và
accounting định kỳ cho toàn root: normal, continuous, workload logs, active/
pending-finalize `.part`, finalized, quarantine, upload-pending và metadata.

| Cấu hình dự kiến của 5A | Contract |
| --- | --- |
| `CAPMESH_RECORD_MIN_FREE_BYTES` / `CAPMESH_RECORD_MIN_FREE_INODES` | Headroom theo filesystem; chốt giá trị trước rollout, giữ chỗ cho finalize/error metadata |
| `CAPMESH_RECORD_MAX_SPOOL_SIZE` | Ngưỡng stop best-effort theo accounting nếu cấu hình; không phải hard quota hay PVC capacity |
| Guard/accounting interval và max staleness | Chốt cùng burst/writer concurrency; fail closed với recording nếu không đọc được/stale quá hạn |

Kiểm tra khi admission/open/rotate và trước batch/flush theo guard contract;
cache statfs có max staleness để không syscall mỗi packet. Background scanner
có giới hạn, không scan toàn cây hoặc giữ global lock qua I/O trên hot path.
Headroom phải tính peak encoded rate × detection/stop delay, concurrent writers,
pending-finalize, encoded overshoot và metadata growth; đo thực tế và ghi assumptions.
Workload logs/external writers phải được tính vào sizing/accounting; policy lỗi
của log writer vẫn phải rõ, không claim PCAP guard điều khiển mọi writer khác.

Statfs/accounting chỉ là snapshot: nhiều writer có thể cùng vượt ngưỡng giữa hai
lần check; external growth có thể dùng hết headroom. ENOSPC/EDQUOT/inode exhaustion
vẫn là lỗi bắt buộc xử lý an toàn. PV capacity không thay filesystem quota. Guard
cố giữ chỗ commit error/recovery nhưng không thể bảo đảm còn chỗ khi disk đã đầy;
report/log và startup reconciliation phải xử lý cả checkpoint lỗi do ENOSPC.

**Hoãn disk reservation nguyên tử toàn root.** Chỉ bổ sung nếu guard không đạt
SLO hoặc có yêu cầu hard budget; khi đó cần đặc tả upper bound trước write,
atomic admission cho mọi writer (kể cả logs), reconcile và fault tests riêng.
Không tuyên bố 5A chống mọi overrun hoặc có hard quota bằng periodic scan.

### 6.2. Chính sách khi hết budget

Chính sách mặc định khi guard/ngưỡng spool phát hiện thiếu chỗ là **stop recording, giữ live
stream**. Ghi recorder status/error và quality rõ ràng, persist lý do chặn
recording để restart không lặp lại create/fail vô hạn. Recorder không tự resume
trên cùng generation nếu chưa có explicit restart/reconciliation policy.

Normal session chạm max-session-size giữ kết quả `TRUNCATED` hiện tại. Continuous
chỉ xóa oldest eligible finalized segment theo rolling policy đã cấu hình.
Nếu bật archive, segment pending/uploading chưa đủ điều kiện xóa; hết chỗ mà
không còn file eligible thì stop recording, không ghi đè pending segment.

5A triển khai default trên và giữ rolling/manual cleanup cũ với guard mới.
Tự động dừng toàn session hoặc auto-delete normal recordings là policy bổ sung,
chỉ triển khai khi có yêu cầu cụ thể; không gom mọi lựa chọn roadmap vào bản đầu.

### 6.3. Quyền xóa và concurrency

Mọi đường xóa phải dùng cùng eligibility/lease check: normal cleanup RPC,
continuous prune, startup recovery cleanup và local eviction sau upload.

- Không xóa active/pending-finalize `.part`, file đang upload/read có lease, file quarantine chưa
  được operator/policy cho phép hoặc file ngoài record root.
- 5B chỉ cho local eviction sau REMOTE_VERIFIED đã persist và retention policy
  cho phép. Object upload response đơn lẻ không đủ làm bằng chứng để xóa.
- Normal cleanup giữ kiểm tra active/recoverable session, desired state và path/
  symlink guard; archive state là điều kiện bổ sung, không thay thế guard cũ.
- Continuous có thể prune finalized segment của job còn chạy theo rolling policy,
  nhưng không được xóa recovery/control metadata của active job.
- Cleanup có dry-run, danh sách file/bytes/lý do bỏ qua và audit log có giới hạn.
  Retention local và retention remote là hai policy riêng.

Delete dùng durable intent rồi unlink/directory sync và commit kết quả; crash
ở giữa được reconcile. Segment remote bị xóa ngoài CapMesh sau local eviction
là rủi ro của remote retention policy; không coi historical verification là đảm
bảo remote tồn tại vĩnh viễn. Tự xóa object remote chưa thuộc 5B bản đầu.

## 7. Archive S3/MinIO tùy chọn trong 5B

### 7.1. Dependency và cấu hình

Giữ archive disabled mặc định. Khi được yêu cầu, chọn một S3-compatible Go SDK,
pin version, vendor và kiểm tra static Linux build; không thêm CLI subprocess
hoặc shell vào distroless server image để upload.

| Cấu hình dự kiến | Contract |
| --- | --- |
| `CAPMESH_ARCHIVE_ENABLED=false` | Tắt thì không cần credential hoặc gọi endpoint |
| Endpoint/bucket/prefix/region | Validate khi bật, giới hạn prefix cho deployment |
| TLS/CA và credential provider | Dùng Secret/identity phù hợp môi trường, không log credential |
| `CAPMESH_ARCHIVE_WORKERS=1` | Worker concurrency bounded, tăng sau benchmark |
| Upload timeout/backoff/rate limit | Có deadline, jitter/cap và bandwidth/I/O budget |
| Local retention sau verified upload | Giữ/xóa theo tuổi/quota đã cấu hình, không xóa mặc định |

Không tạo bucket hoặc sửa bucket lifecycle/permission tự động trong code capture.
Thiếu credential/quyền/endpoint là trạng thái archive lỗi rõ ràng; local recording
tiếp tục khi còn budget. Dữ liệu có thể nhạy cảm; quyền upload/read và credential
phải theo deployment hiện hữu, không tái sử dụng bearer token gRPC làm S3 key.

### 7.2. Upload lifecycle và idempotency

1. Writer finalize segment và persist pending manifest. Ghi checksum của byte
   content finalized; tính streaming/bounded, không load cả segment vào RAM.
2. Worker lấy lease của segment, đọc file immutable và upload streaming có rate
   limit. Key gồm recording/run/segment ID ổn định và content identity để retry
   không tạo object ngẫu nhiên mới hoặc overwrite recording khác.
3. Khi timeout hoặc kết quả upload không rõ, probe đúng key và verify size cùng
   checksum bằng capability của backend trước khi retry. Không coi ETag luôn là
   MD5, đặc biệt với multipart; checksum mismatch là lỗi, không được xác nhận.
4. Persist REMOTE_VERIFIED cùng key, checksum, size và version nếu có. Chỉ khi
   checkpoint này bền, local retention mới có thể xét xóa theo policy.
5. Lỗi network/5xx retry bounded concurrency/backoff; lỗi auth/config/mismatch
   chuyển trạng thái lỗi có thể quan sát và không retry nóng vô hạn.

Verification dùng checksum do backend thực sự validate cho object content hoặc
đọc lại object streaming để hash khi backend không hỗ trợ. Metadata checksum
do client tự gắn và size đúng chưa đủ chứng minh content đúng; không nâng state
lên REMOTE_VERIFIED chỉ dựa vào hai giá trị đó.

Chọn single PUT trước nếu segment nằm trong giới hạn backend đã kiểm chứng.
Multipart chỉ thêm khi segment size yêu cầu, có giới hạn RAM, abort/reconcile
orphan upload; không để multipart là dependency mặc định của 5A.

Upload retry là at-least-once attempt với cùng object identity, không phải
exactly-once network operation. Duplicate worker/job sau crash không được xóa
local file hoặc ghi kết quả của manifest generation khác.

Closed `.partial.pcapng` chỉ được archive khi validate đọc được và giữ quality
PARTIAL trong manifest/object metadata; không upload `.part` đang mở hoặc
quarantine chưa kiểm tra. Upload không thay đổi chất lượng capture.

### 7.3. Upload backlog và outage

Worker queue trong RAM chỉ giữ descriptor có giới hạn; backlog đầy đủ nằm ở
durable manifest/local files. Retry scan có giới hạn, fairness giữa session và
không giữ recorder/storage lock khi gọi network.

Ước lượng nhu cầu disk theo encoded ingest bytes/s × outage window cộng active
segments, headroom và dữ liệu retained. Khi upload sustained chậm hơn ingest,
backlog vẫn tăng; buffer, worker count hoặc S3 không làm disk vô hạn. Khi chạm
budget, áp dụng mục 6; pending segment không được hy sinh âm thầm để giữ capture.

## 8. Failure policy, recording quality và stop

| Tình huống | Hành vi |
| --- | --- |
| Recording queue overflow | Finalize PARTIAL theo contract hiện tại, export drop; live stream tiếp tục |
| Slow write/sync | Đo stall/unsynced lag; queue có memory budget; không chặn subscriber khác |
| Finalizer queue đầy nếu bật handoff | Chờ có deadline trong recorder; hết deadline thì PARTIAL, giữ pending files, không mở queue vô hạn |
| Admission memory budget không đủ | Từ chối recording mới, không cấp queue/buffer vượt budget; live capture không bị dừng vì recorder |
| Guard/ngưỡng spool phát hiện thiếu chỗ | Stop recording/giữ live; persist blocked reason nếu còn ghi được, không hứa zero overrun |
| Write/flush/sync/rename/manifest lỗi | Không báo finalized thành công; giữ file/error và reconcile sau restart |
| Checkpoint cuối lỗi | Final status/API/metrics không được báo COMPLETED; log và recovery vẫn nhận diện file chưa commit |
| Archive timeout/network outage | Retry nền, giữ local pending, capacity guard tiếp tục chạy |
| Archive auth/checksum lỗi | Báo error, dừng retry nóng; không xóa local file |
| Cleanup/lease conflict | Skip và report; không unlink file đang có owner |
| SIGKILL/node unavailable | Recovery theo manifest/file thực tế; không replay packet đã mất |

Tách recording completion, capture completeness và archive progress. File được
flush/finalize thành công vẫn có thể PARTIAL vì input drop/drain failure; archive
verified chỉ chứng minh object đúng content local. Giữ format/catalog hiện tại
đọc được, bổ sung schema/version và trường quality/error/archive có kế hoạch
compatibility; không đổi ý nghĩa `COMPLETED` âm thầm.

Correct graceful stop là điều kiện nghiệm thu correctness độc lập Phase 4:
agent producer phải dừng/drain và server không `CloseSession()` trước khi nhận
hết phần input đã cam kết hoặc hết deadline. Combined stream ordering một mình
không đảm bảo điều đó. Khi Phase 4 split đã có thì dùng barrier contract; nếu
chưa có, sửa stop/drain combined hoặc báo partial khi không chứng minh được
input đã hết. Không gọi local finalize là bằng chứng capture đầy đủ.

## 9. Metrics và report

Tái sử dụng recording metrics hiện có, chuẩn hóa để phân biệt:

- Encoded bytes accepted vào writer, bytes flushed và finalized bytes; không
  coi buffered bytes là durable bytes.
- Write/flush/sync/finalize duration, error theo stage, segment sizes và queue
  overflow; rotation count/time gồm prune + metadata + open, manifest bytes/
  rewrite latency; sync-success time/offset, unsynced bytes/age và schedule lag.
- Nếu thử handoff: finalize queue count/bytes, wait/age, in-flight files/FDs,
  failure/timeout và drain duration; tính durability lag cả active lẫn pending files.
- Root accounted usage, sample age, free bytes/inodes, headroom, pending/quarantine
  bytes; memory admitted budget/retained backing, writer buffers và stop reason.
  Không đặt tên metric best-effort usage thành hard reserved disk bytes.
- Cleanup candidate/deleted/skipped/failures theo nhóm lý do cố định.
- Nếu bật 5B: pending jobs/bytes/oldest age, workers, upload throughput/duration,
  retry/backoff/auth/checksum errors, verified bytes và local evictions.
- Process CPU, heap/RSS, goroutine cùng disk latency/utilization và page-cache
  pressure của môi trường thử nghiệm.

Không dùng session ID/path/object key làm label. Log truy vết có rate limit và
không chứa secret. Report text/JSON và snapshot `.prom` trước/sau; có encoding,
stream mode, durability configuration và storage/device information.
Report ghi batch occupancy, codec/retention model, guard/headroom, metadata caps,
inline/handoff mode và finalize queue caps để tái lập. Không bắt buộc CI/dashboard.

## 10. Kiểm thử, benchmark và cổng nghiệm thu

### 10.1. Correctness và fault tests

- [ ] PCAPNG round-trip giữ packet/interface/timestamp; rotation giữa batch đúng.
- [ ] Buffer size recorder thay đổi không làm client streaming tăng latency/buffer.
- [ ] Encoded accounting gồm buffered bytes/header/overshoot; không double-count disk usage.
- [ ] Memory admission/byte queue caps giữ budget với nhiều session, subscriber và Phase 3 arena nếu bật.
- [ ] Guard phát hiện ngưỡng trong staleness/stop budget đã chốt; test concurrent logs/external growth và race còn lại, không assert hard quota.
- [ ] Metadata count/byte cap: max-session-size=0, nhiều segment/interface và continuous dài hạn không gây unbounded RAM.
- [ ] Fsync chậm, short write, ENOSPC/EDQUOT, permission/I/O/rename/manifest errors.
- [ ] Không công bố finalized/verified sau sync/checkpoint failure.
- [ ] Checkpoint cuối lỗi không còn báo COMPLETED trong API/status/metrics; giữ evidence phục hồi.
- [ ] Crash tại mỗi ranh giới flush/sync/rename/directory sync/manifest commit.
- [ ] Metadata cũ/import, orphan finalized, stale `.part`, quarantine và recovery desired state.
- [ ] Normal cleanup, continuous prune và startup cleanup cùng bảo vệ upload lease/pending state.
- [ ] Symlink/path escape và file ngoài root không bị cleanup/upload.
- [ ] Stop/drain input và slow recorder không tạo false COMPLETED.
- [ ] Hai pod/process cùng root bị fence; rolling restart không có hai writer.
- [ ] Nếu thử handoff: ownership không overlap, sequence/manifest không race, count/byte/FD cap gồm active + queued + in-flight.
- [ ] Nếu thử handoff: session accounting gồm committed/pending/active, không vượt max-session-size ngoài encoded overshoot đã chốt vì commit chậm.
- [ ] Nếu thử handoff: queue đầy, fsync treo/chậm/lỗi, stop deadline và crash tại seal/enqueue/commit không mất descriptor hoặc false COMPLETED.
- [ ] Nếu thử handoff: pending-finalize không bị prune/cleanup/upload; recovery nhận mọi `.part`/orphan sau crash.
- [ ] Quick win PCAPNG nếu chọn: name/link-type/rotation đúng, time flush bound giữ nguyên với batch dài và idle/client streaming.
- [ ] Nếu bật 5B: retry cùng key, ambiguous response, checksum mismatch, auth failure và worker restart.
- [ ] Nếu bật 5B: upload thành công rồi crash trước checkpoint; delete rồi crash trước commit.
- [ ] Nếu bật 5B: outage kéo dài tới quota, pending không bị rolling/manual cleanup xóa.
- [ ] Race/lifetime/leak tests; Linux static build với dependency vendored.

### 10.2. Baseline và go/no-go cho 5A

1. Lưu baseline nguyên trạng trước tuning: buffer 256KiB, flush max 4096 packet/1s,
   sync 10s, segment 10MiB và queues/config thực tế. Không gộp quick win vào baseline.
   Sau correctness/memory fixes đo lại control baseline để tách ảnh hưởng của fixes
   khỏi tuning. Cả hai có một/nhiều session và concurrent workload logs.
2. Chốt offered load, recording-loss budget, live P99, P99 write/sync/finalize,
   peak CPU/memory/FD, guard response và durability/unsynced lag trước candidate.
   Đo frequency/tail của inline rotation cùng prune/metadata/open; batch occupancy
   và time-to-overflow thực tế. Không kết luận bottleneck từ link speed hay defaults.
3. Nếu finalize stall đóng góp đáng kể vào overflow/SLO: thử bounded handoff tại
   segment size cũ. Nếu không có evidence hoặc disk đã bão hòa, giữ inline và ghi
   handoff deferred/NO-GO. Sau đó thử rotation size riêng, rồi buffer 1/4MiB và
   PCAPNG name/clock quick win riêng. Mỗi candidate chỉ đổi một yếu tố; giữ codec,
   capture, stream mode, disk, load và queue budget cố định. Rotation size thay đổi
   finalize-induced sync frequency nên report durability thực tế riêng, không chỉ
   giữ periodic sync 10s rồi coi mọi recovery-point budget giống nhau.
4. Đo đủ write → flush → sync → finalize/recovery; không chỉ benchmark buffered
   Write vào RAM hoặc `/dev/null`. Có long run lớn hơn RAM để thấy sustained
   storage throughput thay vì chỉ hấp thụ vào page cache.
5. Ghi `GO`, `ADJUST` hoặc `NO-GO`: có lợi vượt biến động trial hoặc đạt recording
   SLO còn thiếu, đồng thời không regression durability, memory và live stream.

Correctness/memory/guard/recovery fixes có thể bàn giao độc lập dù tuning NO-GO.
Nếu bottleneck là sustained disk throughput thì giữ cấu hình an toàn, đổi
provisioning hoặc offered load; không hứa tuning phần mềm sẽ vượt năng lực disk.

### 10.3. Cổng riêng cho 5B

- [ ] Có yêu cầu archive, endpoint/bucket/credential và remote retention policy.
- [ ] Chốt outage window, pending-byte/disk budget, upload bandwidth/concurrency.
- [ ] Verify checksum và idempotency được kiểm thử với backend thực tế.
- [ ] Reconcile crash/delete/upload, pending guard và manual cleanup đều đạt.
- [ ] Upload không làm local recording/live SLO vượt ngưỡng khi cạnh tranh disk/network.
- [ ] Chốt `GO/ADJUST/NO-GO` trước bật archive trong production.

Không có nhu cầu hoặc backend để kiểm chứng thì 5B giữ deferred, không thêm SDK
hoặc credential requirement vào deployment local-only.

### 10.4. Kubernetes acceptance

Một server pod trên local PV, benchmark bằng binary/Job hiện tại; không cần pod
thường trực mới. Nếu thử MinIO thì dùng deployment test riêng hoặc endpoint có
sẵn, không coi nó là dependency bắt buộc của CapMesh local-only.

- Warm-up và ít nhất ba trial; 64/512/1500-byte packets, workload dài hạn, nhiều
  session, fan-out, recorder/log contention và fault injection có kiểm soát.
- Loại generator-saturated runs khỏi capacity assessment. Báo tốc độ encoded
  disk bytes/s thực tế và recording packet loss, không chỉ throughput subscriber.
- Memory trong limit đã cấp; capacity guard giữ headroom theo contract; overflow có metadata
  chính xác; peak usage và recovery sau drain đạt budget. Test guard response
  bằng accounting/statfs có timestamp, report overrun/race thay vì claim hard quota.
- Thử pod restart/SIGKILL trên test data; nghiệm thu power-loss cần môi trường
  riêng và contract thiết bị, không suy từ SIGKILL.
- Lưu commit/config/scenario/device/trials, loss/P99, sync lag và metadata recovery.

5A đạt khi local correctness/durability/memory/capacity guard và SLO đã chốt đều pass:

- [ ] Single-owner + `Recreate`/root lock; checkpoint cuối và input drain không false COMPLETED.
- [ ] Memory/metadata limits và guard staleness/headroom/stop policy được cấu hình, kiểm thử; không claim hard disk quota.
- [ ] Recovery/import/quarantine/delete intent và eligibility guard đạt; pending files không bị xóa âm thầm.
- [ ] Mỗi tuning candidate có GO/ADJUST/NO-GO; handoff chỉ bật khi ownership/failure/drain tests và SLO pass.

5B đạt riêng khi archive lifecycle và backend acceptance pass. Chưa chạy runtime thì
chỉ ghi implementation complete, chưa nghiệm thu hiệu năng/durability.

## 11. Thứ tự bàn giao và rollout

### 11.1. Thứ tự triển khai

1. **Correctness/memory trước tuning:** giữ số đo nguyên trạng làm reference;
   atomic/durable metadata/recovery, completion lỗi đúng, input stop/drain,
   `Recreate` + root `flock`, admission/queue memory bounds và fault harness.
   Các fix này không phải chờ chứng minh bottleneck storage.
2. **Control baseline:** thêm stage metrics tối thiểu, đo lại sau fixes; chốt
   durability/SLO/resource budget, rotation/finalize stall và batch occupancy.
3. **5A performance có điều kiện:** handoff nếu có evidence → rotation size →
   buffer → PCAPNG quick win; đo riêng từng candidate và giữ inline nếu handoff
   không đạt gate. Tách commit correctness khỏi tuning.
4. **5A capacity/recovery và vận hành:** free-space/inode guard, accounting nền,
   headroom/stop policy, metadata cap, quarantine/import/delete intent và cleanup
   guard. ConfigMap/resource validation, disk instructions và catalog compatibility;
   không rollout rộng trước khi các guard và cổng 5A đạt. Disk reservation/phân trang
   chỉ mở scope riêng khi có evidence, không là dependency nghiệm thu 5A.
5. **5B nếu được chọn:** SDK/ports, durable upload state, workers/checksum,
   guarded local eviction, endpoint fault tests và cổng backend acceptance.
6. **Rollout:** canary local-only trước; archive enabled riêng sau khi 5A ổn định,
   đo cạnh tranh upload/write, rồi mới mở rộng workload.

Giữ flags cũ và default chưa chứng minh an toàn. Rollback buffer/config bằng
rollout có graceful shutdown. Metadata/manifest mới phải có phương án đọc/import
bởi phiên bản rollback hoặc giữ compatibility sidecar file; không hứa rollback
binary mù nếu phiên bản cũ có thể xóa pending upload/quarantine. Deployment
preflight kiểm tra schema/version và chỉ cho downgrade sau migration/backup
được kiểm chứng; không giả định binary cũ sẽ hiểu hoặc tôn trọng marker mới.

Archive disabled chỉ dừng job mới/worker theo shutdown policy, không xóa manifest
pending hoặc tự chuyển các file đó thành local-deletable. Unlink local/remote là
không thể undo bằng Git/config rollback; dry-run và policy phải có trước khi bật
eviction. User có thể giữ toàn bộ local files khi tắt archive để điều tra.

Tài liệu plan không tự triển khai, tạo bucket, xóa recording hoặc commit/tag.

## 12. Nhật ký quyết định sau review

Các kết luận review đã hợp nhất vào mục 1–11; bảng này ghi rationale, không phải
một đặc tả song song. Chưa có profiling/benchmark xác nhận lợi ích tuning.

| Quyết định | Lý do và hiệu chỉnh nhận xét reviewer | Đặc tả |
| --- | --- | --- |
| Giữ 5A bắt buộc, 5B tùy chọn | Local-only không phụ thuộc SDK/credential/backend archive | Mục 1, 7, 10 |
| Sửa atomic metadata và completion trước tuning | Recovery/rolling metadata đang remove trước rename; lỗi checkpoint cuối không được chỉ log rồi báo COMPLETED | Mục 2, 5, 8 |
| `Recreate` + root `flock` | Một replica/RWO không ngăn hai process cùng node; cả deployment lẫn process ownership đều cần | Mục 5, 10 |
| Đo rotation/finalize trước buffer | Inline finalize chặn writer nhưng chưa chứng minh là bottleneck chính; tính từ encoded bytes/batch occupancy thực tế | Mục 2, 9, 10 |
| Single-owner cho phép bounded handoff | Không có concurrent write/sync/close cùng file; mặc định inline, chỉ chọn handoff nếu evidence và tests đạt | Mục 3–5, 8, 10 |
| Memory admission/queue budget gồm Phase 3 retention | Recorder queue chính là subscriber queue; shared backing không cộng chồng physical bytes, nhưng slice nhỏ có thể pin cả arena | Mục 2, 3, 9, 10 |
| Guard + accounting trước hard disk reservation | Chấp nhận race/overrun có report; statfs/headroom không bảo đảm hard root quota hoặc còn chỗ ghi metadata khi ENOSPC | Mục 6, 8, 10 |
| Hoãn phân trang/compaction | Khoảng 1.000 segment chỉ là mặc định, không phải bound; 5A giữ JSON có metadata cap và đo rewrite cost | Mục 3, 10 |
| Quick win đo riêng, không sửa baseline | Name/clock optimization phải giữ link-type, rotation và flush deadline/client latency | Mục 4, 10 |
| Quarantine/import/delete intent và cleanup guard vẫn giữ | Không xóa stale/pending-finalize/upload-pending âm thầm; crash cần reconcile được | Mục 5, 6, 10 |
| Verify/persist upload trước eviction | Retry cùng object identity, không lấy ETag/client metadata làm bằng chứng content | Mục 7 |
| Input drain độc lập Phase 4; gate 5A/5B riêng | Finalize/upload không chứng minh input đầy đủ; correctness và tuning có thể bàn giao độc lập | Mục 8, 10, 11 |
