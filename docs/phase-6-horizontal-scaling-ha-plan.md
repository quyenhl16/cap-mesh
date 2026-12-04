# Phase 6 — Horizontal scaling và HA

Trạng thái: **đã hợp nhất review lần đầu, chưa triển khai; chờ review lại**.

Tài liệu cụ thể hóa Giai đoạn 6 trong
[`performance-roadmap.md`](performance-roadmap.md), kế thừa ownership/batch của
[`Phase 1`](phase-1-batch-pipeline.md), transport của
[`Phase 3`](phase-3-packed-transport-plan.md), lifecycle/control-data của
[`Phase 4`](phase-4-control-data-plan.md) và durability/archive của
[`Phase 5`](phase-5-storage-pipeline-plan.md).

Các lựa chọn dưới đây là đặc tả đề xuất cho review, không mô tả capability đã có
trong binary. Việc viết plan không tự thêm dependency, deploy, migrate, commit/tag
hoặc thay đổi dữ liệu recording.

## 1. Mục tiêu, phạm vi và cổng đầu vào

Tăng tổng capacity bằng cách phân phối nhiều session giữa các ingest; giữ một
owner duy nhất cho mỗi session và khôi phục desired state sau lỗi. Một session
nhiều node vẫn đi về một ingest; không hứa tăng trần của một session bằng scale-out.

Chia hai cổng độc lập, không dùng kết quả scaling để tuyên bố đã có HA:

- **6A0 — Harness trước scale-out:** một control writer, một ingest, PostgreSQL,
  durable intent/idempotency, online attach authorization và đo overhead. Đây là
  milestone con của 6A, không phải một phase mới hoặc HA.
- **6A — Scale-out có kiểm soát:** giữ một control writer, thêm nhiều ingest,
  agent/client routing, stable assignment, planned drain và restart cùng node có
  proof hợp lệ. Không tự takeover owner mất liên lạc chỉ bằng heartbeat timeout.
- **6B — HA có giới hạn mất dữ liệu:** control active/standby, dependency HA,
  owner recovery và external fencing đã kiểm chứng. Chưa làm active-active control
  hoặc cross-replica command dispatch. Recording HA yêu cầu Phase 5B; không hứa
  replay/zero-loss hoặc seamless live stream.

Điều kiện trước integration:

- Baseline pipeline, capture và codec đang dùng đã được kiểm thử. Phase 3 v2 không
  bắt buộc nếu v1 đạt SLO; không đổi codec để lấy credit cho Phase 6.
- Phải có independent control/data lifecycle và stop/drain/generation correctness.
  Phase 4 triển khai cùng-instance nhưng contract có audience/attachment scope;
  multi-owner supervisor là extension Phase 6, không chỉ đổi địa chỉ ConnectData.
- Phase 5A durability, memory/capacity guard và single-root ownership đạt nghiệm
  thu. Phase 5B chỉ bắt buộc khi claim recording tồn tại sau mất local PV/node.
- Chốt session/source/connection/FD/memory limits và SLO trước benchmark.

**Cổng định lượng trước integration 6A:** report phải có workload mix thực tế,
`C1` = capacity một server lớn nhất vẫn đạt loss/P99/durability/memory SLO,
`D` = tải yêu cầu của nhiều session đồng thời theo cùng mix, và headroom `h` đã
chốt theo burst/recovery. Nhu cầu scaling phải được chứng minh bằng
`D > C1 × (1 - h)` hoặc giới hạn số session/admission đã đo, kèm capacity budget
của từng session: session lớn hơn trần một ingest không được giải quyết bằng 6A.
Không tự chọn X% hoặc chỉ cộng Gbit/s của workload khác mix để qua gate. Ghi GO/
ADJUST/NO-GO trước integration; vẫn có thể viết schema/harness khi gate chưa GO.
Phase 2 capture benchmark, Phase 4 lifecycle và Phase 5A acceptance phải có evidence
cho baseline sử dụng; không coi các plan đang tồn tại là implementation hoàn tất.

Các invariant dùng xuyên schema/tests:

| ID | Invariant |
| --- | --- |
| I1 | Một session chỉ có một active ingest owner; replacement cần fence proof |
| I2 | Desired/spec revision và acknowledged STOP không bị stale work ghi đè; TTL không reset |
| I3 | Durable intent trước side effect; retry không mở source trùng hoặc hồi sinh START cũ |
| I4 | Authenticated node + audience/boot/epoch/attachment đúng mới được publish |
| I5 | Queue/channel/ring/FD/admission bounded; owner chậm không chặn owner khác/control |
| I6 | Gap/unknown data và durability/HA scope được report đúng; không false COMPLETED |
| I7 | Local recovery/upload/cleanup không vượt quyền epoch hoặc xóa pending evidence |
| I8 | Một control writer có durable term; cache/DB outage có freshness bound, không tự cấp authority |

Ngoài phạm vi bản đầu: active-active cùng session, sharding một session, packet
qua database/message broker, packet replay, exactly-once delivery, cross-region,
autoscaler tự động, seamless rebalance, UI, CI/dashboard và hệ PostgreSQL HA tự xây.
Workload log capture chưa hỗ trợ clustered trong bản đầu, xem mục 8; không âm thầm
nhân singleton job theo số replica.

## 2. Hiện trạng repo và baseline

| Vị trí | Hiện trạng | Thay đổi cần có |
| --- | --- | --- |
| `cmd/capmesh-server/main.go` | Một process wire session, registry, packet pipeline, recorder và client API | Tách role nhưng tái sử dụng application pipeline, không fork hai bản logic |
| `adapter/memory/session_repository.go` | Map trong RAM; update không có revision/CAS | External repository, transaction và versioned updates |
| `application/session/service.go` | Create mở pipeline/recorder rồi gửi start; TTL timer và workload reconcile nằm local | Persist intent trước side effect; owner-only reconciler, TTL tuyệt đối và idempotency |
| `grpcserver/registry.go` | Registry/command channel theo node trong một process | Durable control generation, connection directory và command outbox |
| `grpcserver/agent_server.go` | Connect vừa nhận packet/status vừa gửi command | Control vào control role; data đi trực tiếp owner ingest |
| `grpcserver/capture_server.go` | StreamPackets subscribe pipeline local; catalog scan disk local | Resolve owner; stream direct, catalog/location có trạng thái availability |
| `cmd/capmesh-agent/main.go` | Một server address, một reporter; disconnect gọi StopAll | Control supervisor riêng, data channel pool theo ingest và source/session isolation |
| `application/continuous/service.go` | Một continuous capture singleton trong RAM | Singleton có unique constraint/desired state toàn cluster, vẫn chỉ một session owner |
| `application/logcapture/service.go` | Một log job local với Kubernetes streams và recovery riêng | Clustered mode fail rõ ràng cho log feature chưa hỗ trợ |
| Recording recovery | Desired state/file metadata local | DB là authority khi clustered; file local là recovery evidence, không tự resume |
| Deployment | Một server replica, một captures PVC, TCP readiness | Control Deployment và ingest StatefulSet với PVC riêng; application readiness |

Auth hiện tại nhận `SharedToken` ở mọi role và default RPC branch nhận Shared/
AdminToken; `authorize` còn bypass khi auth config trống. Đây là compatibility
policy của standalone, không phải isolation đủ cho RPC nội bộ clustered. Mục 6
quy định mandatory identity/auth và unknown-method deny trước role dispatch.
Client hiện dùng ClusterIP/port-forward; bản 6A chốt client chạy trong cluster
hoặc có network route trực tiếp tới từng ingest, không hứa một port-forward đủ.

Lưu baseline một server trên cùng codec/capture, recording/durability policy,
fan-out, workload và resource limits. Đo CPU, heap/RSS, loss/P99, disk/network,
source startup, stop/drain và session creation rate. Không mặc định server đang
bị CPU bottleneck; DB/control/agent fan-out có thể là giới hạn mới.

## 3. Kiến trúc và lựa chọn nền tảng

```text
Client CRUD / resolve ──> Control service (một active writer)
                              │
Agent control streams ────────┤──> PostgreSQL: intent, owner, revisions, outbox
                              │
Agent data ──────────────> Ingest A / Ingest B / ... <── Client live stream
                              │
                         local PVC riêng
                              │ Phase 5B nếu bật
                         Object storage
```

Chọn **PostgreSQL làm authority duy nhất cho control state**, không triển khai
Redis backend song song trong phase này. Driver/version chọn và pin/vendor khi
implementation, không thêm SDK trong công việc viết plan. Transaction/row lock
phục vụ CAS/claim, không phải lock giữ suốt thời gian capture. Xem
[PostgreSQL row-level locking](https://www.postgresql.org/docs/current/explicit-locking.html#LOCKING-ROWS).

Chọn **direct routing** cho agent data và client live stream; control không proxy
packet. Control là API facade/control scheduler, ingest chạy owner-local packet
pipeline/recorder và workload source reconciliation. Không forward batch qua
control, PostgreSQL hoặc ingest trung gian. Packet owner là một ingest, không phải
control replica đang giữ stream của agent.

6A0/6A dùng một active control; `Recreate` cùng một DB writer lock/term ngăn overlap
process trong restart. DB lock chỉ giữ trên connection coordinator chuyên dụng;
không giữ transaction qua network/disk. Mọi mutation kiểm tra durable control term
trong transaction ngắn. Lock/connection mất thì không dispatch intent/grant mới;
không dùng connection pool khác để tiếp tục mutate với term cũ. Standby 6B chỉ
active sau acquire writer lock và tăng term; ingest ownership không tự đổi khi
control term đổi. Active-active control/cross-replica dispatch giữ deferred.

Ingest gửi metadata/heartbeat qua authenticated internal API của active control;
control thực hiện DB CAS. 6A không cấp DSN hay quyền DB writer trực tiếp cho ingest.
RPC mất kết nối không làm intent thành công giả; local Phase 5 evidence vẫn giữ.

Tiếp tục dùng binary server với role dự kiến `standalone | control | ingest`;
standalone mặc định giữ hành vi cũ. Clustered roles yêu cầu cấu hình explicit,
không fallback về memory repository hoặc combined endpoint nếu DB/route lỗi.
Control role không mount captures PVC. API public và RPC nội bộ có auth allowlist
riêng; không expose internal mutation bằng token Viewer.

Đề xuất port/adapters: `ControlStateStore`, `OwnerCoordinator`, `CommandOutbox`,
`RouteResolver`, `FencingProvider`; PostgreSQL adapter chỉ chứa metadata. Pipeline
ingest giữ hot path local; không query DB hoặc gọi control trên từng packet/batch.

## 4. State model, idempotency và control reconciliation

### 4.1. Durable records

| Record | Trường/constraint chính | Milestone |
| --- | --- | --- |
| Cluster/control authority | cluster/schema, active control boot, increasing term + writer lock | 6A0; 6B thêm standby/promotion tests |
| Session spec | ID, targets/filter/snaplen, mode, expires_at, desired, spec revision | 6A0 |
| Session ownership | session unique, owner member/boot, epoch, state, route revision, fence evidence; không lease per-session | 6A0; 6A thêm nhiều member |
| Runtime summary | observed revision/epoch, readiness, quality/gap/error, run ID; CAS | 6A0 |
| Ingest membership | stable member/boot, endpoint, admission capacity, draining, heartbeat/freshness | 6A0; 6B thêm failure-domain automation |
| Agent connection | node/boot identity, durable control generation/term, liveness | 6A0, vẫn cần qua restart của một control |
| Commands/outbox | command/source ID, generation/revision/epoch, hash, durable delivery/result | 6A0; không cross-replica routing |
| Idempotency | principal + operation + request key unique, hash/result/session ID | 6A0 |
| Recording summary | run/epoch/segment/location/quality, verified remote reference; không payload | 6A local; 6B remote recovery nếu claim recording HA |
| External fence evidence | target boot/scope/provider result, audit/verification | 6B automatic; 6A operator/manual hoặc local restart proof |

Session row/tombstone giữ epoch không tái sử dụng. Ghi desired và observed state
riêng; owner stale không được update đè STOPPED hoặc spec mới. Update phải match
`cluster_id`, owner boot/epoch và expected revision trong transaction; không dùng
repository Update ghi đè toàn struct như map hiện tại.

DB primary là nguồn thời gian cho membership/expiry decisions; local monotonic
timers cho freshness watchdog và đo duration. Đọc ownership authoritative từ primary,
không route/takeover từ replica/cache eventual. DB restore làm lùi epoch/revision
phải fence toàn bộ runtime cũ và cấp cluster incarnation mới trước resume; không
coi restore backup là ordinary restart.

### 4.2. Create, stop và retry

1. Create có idempotency key do client tạo trước request; transaction tạo session
   ID/spec, chọn/reserve owner đủ budget và tạo outbox intent. Chỉ commit thành
   công mới được chuẩn bị runtime/start capture. Retry cùng key/hash trả cùng ID;
   key trùng nhưng payload khác trả conflict. Chốt retention của dedupe records,
   không retry mù sau cửa sổ idempotency đã hết.
2. Owner prepare pipeline/recorder và readiness trước source start. Runtime chưa
   sẵn sàng thì status STARTING, không trả RUNNING chỉ vì đã gửi command vào queue.
   Nếu startup lỗi, persist FAILED/quality; chỉ release reservation đúng epoch sau
   quiesce/proof. Chưa dừng được runtime thì giữ WAIT_FENCE, không giải phóng giả.
3. Stop transaction đổi desired STOPPED/tăng revision và tạo outbox trong cùng
   commit. Trả trạng thái STOPPING/operation ID khi còn drain; result cuối chỉ
   STOPPED/completed khi orchestration đạt contract. Mất response không làm undo
   stop, lệnh retry không tạo session mới hoặc resume RUNNING.
4. TTL là `expires_at` tuyệt đối persist từ create. Reconciler thực hiện expiry
   idempotent sau restart; không reset TTL khi đổi owner hoặc dựa riêng time.AfterFunc.

Một active control scan durable work có bounded transaction/claim và retry. Không giữ DB
transaction/row lock qua gRPC, capture startup hoặc disk I/O. Outbox là at-least-once:
agent/ingest dedupe theo command ID + generation/revision; retry không mở source
trùng. Command đã lỗi thời không được start sau stop revision mới hơn. Duplicate
result/cleanup không sửa runtime owner mới. Persist intent/result quan trọng,
không ghi per-packet progress vào DB.

`LISTEN/NOTIFY` nếu dùng chỉ đánh thức scanner; durable rows + bounded polling
vẫn bảo đảm reconcile khi miss/reconnect. Không đặt token hay packet vào NOTIFY;
[NOTIFY](https://www.postgresql.org/docs/current/sql-notify.html) là tín hiệu thay
đổi, không thay outbox/reconciliation.

### 4.3. DDL nháp và transaction boundaries để review race

Đây là schema skeleton để review uniqueness/CAS, không phải migration đã chạy.
Spec/evidence/payload có byte limits tại API; SQL constraint không tự chứng minh
fence, auth hoặc bounded JSON. Schema triển khai phải bổ sung các index/constraint
cho artifact/attachment ở dưới và integration tests trước nhận workload.

```sql
CREATE TABLE cluster_authority (
  cluster_id text PRIMARY KEY,
  schema_version integer NOT NULL,
  control_term bigint NOT NULL CHECK (control_term > 0),
  active_control_boot uuid NOT NULL
);

CREATE TABLE ingest_members (
  cluster_id text NOT NULL REFERENCES cluster_authority(cluster_id),
  member_id text NOT NULL,
  boot_id uuid NOT NULL,
  state text NOT NULL CHECK (state IN ('PROBING','READY','DRAINING','SUSPECT','RETIRED')),
  endpoint text NOT NULL,
  heartbeat_at timestamptz NOT NULL,
  capacity_units bigint NOT NULL CHECK (capacity_units >= 0),
  reserved_units bigint NOT NULL CHECK (reserved_units >= 0 AND reserved_units <= capacity_units),
  PRIMARY KEY (cluster_id, member_id)
);

CREATE TABLE sessions (
  cluster_id text NOT NULL REFERENCES cluster_authority(cluster_id),
  session_id text NOT NULL,
  mode text NOT NULL CHECK (mode IN ('normal','continuous')),
  spec jsonb NOT NULL,
  spec_revision bigint NOT NULL CHECK (spec_revision > 0),
  desired_state text NOT NULL CHECK (desired_state IN ('RUNNING','STOPPED')),
  expires_at timestamptz,
  owner_member text,
  owner_boot uuid,
  owner_epoch bigint NOT NULL DEFAULT 0 CHECK (owner_epoch >= 0),
  owner_state text NOT NULL CHECK (owner_state IN
    ('UNASSIGNED','PREPARING','ACTIVE','DRAINING','SUSPECT','WAIT_FENCE','FENCED','STOPPING','STOPPED')),
  route_revision bigint NOT NULL DEFAULT 0 CHECK (route_revision >= 0),
  reserved_units bigint NOT NULL DEFAULT 0 CHECK (reserved_units >= 0),
  PRIMARY KEY (cluster_id, session_id),
  FOREIGN KEY (cluster_id, owner_member) REFERENCES ingest_members(cluster_id, member_id),
  CHECK ((owner_member IS NULL) = (owner_boot IS NULL)),
  CHECK (owner_member IS NOT NULL OR reserved_units = 0)
);

CREATE UNIQUE INDEX one_active_continuous ON sessions(cluster_id)
  WHERE mode = 'continuous' AND
    (desired_state = 'RUNNING' OR owner_state NOT IN ('STOPPED','FENCED'));
CREATE INDEX session_expiry ON sessions(cluster_id, expires_at)
  WHERE desired_state = 'RUNNING' AND expires_at IS NOT NULL;
CREATE INDEX sessions_by_owner ON sessions(cluster_id, owner_member, owner_boot, owner_state);

CREATE TABLE request_dedupe (
  cluster_id text NOT NULL,
  principal_id text NOT NULL,
  operation text NOT NULL,
  request_key text NOT NULL,
  request_hash bytea NOT NULL,
  session_id text NOT NULL,
  result jsonb NOT NULL,
  PRIMARY KEY (cluster_id, principal_id, operation, request_key),
  FOREIGN KEY (cluster_id, session_id) REFERENCES sessions(cluster_id, session_id)
);

CREATE TABLE command_outbox (
  cluster_id text NOT NULL,
  command_id uuid NOT NULL,
  session_id text NOT NULL,
  source_id text NOT NULL,
  action text NOT NULL,
  spec_revision bigint NOT NULL,
  owner_epoch bigint NOT NULL,
  control_generation bigint NOT NULL,
  capture_generation uuid NOT NULL,
  payload_hash bytea NOT NULL,
  payload jsonb NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING','SENT','ACKED','SUPERSEDED','ERROR')),
  next_attempt_at timestamptz NOT NULL,
  PRIMARY KEY (cluster_id, command_id),
  FOREIGN KEY (cluster_id, session_id) REFERENCES sessions(cluster_id, session_id),
  UNIQUE (cluster_id, session_id, source_id, action, spec_revision,
          owner_epoch, control_generation, capture_generation)
);
CREATE INDEX outbox_due ON command_outbox(cluster_id, next_attempt_at)
  WHERE state IN ('PENDING','SENT');
```

Migration còn phải có: node-control-generation row unique `(cluster,node)` với
monotonic generation/term; attach-ID hash unique + expiry + consumed attachment ID
(không lưu raw bearer ID trong log); immutable fence evidence unique ID gắn target
member/boot/session epoch/scope; recording summary unique `(cluster,session,run,
owner_epoch,segment_id)`; observed status CAS theo spec/epoch. Session tombstone,
dedupe và evidence không GC trước retention/recovery window đã chốt. Prototype
`capacity_units` là sizing class để review ledger; actual memory/source/FD budgets
cần typed dimensions hoặc conservative sizing được test, không lấy unit làm byte RAM.

Các transaction dưới đây cùng lock/check `cluster_authority` đúng active boot/term
và dùng lock order thống nhất. Không Send/Recv/write/fsync trong transaction:

| Operation | Atomic boundary và CAS bắt buộc |
| --- | --- |
| Create | Dedupe key/hash → session/spec → member admission ledger/assignment → PREPARE outbox → durable result; conflict/retry đọc cùng result |
| Claim/replace | Lock member/session, check expected spec/epoch, member boot READY/fresh, desired RUNNING/TTL; owner UNASSIGNED hoặc FENCED có proof scope đúng; tăng epoch/route và charge capacity một lần |
| Activate | `UPDATE ... WHERE owner_epoch=:e AND owner_boot=:b AND spec_revision=:r AND desired_state='RUNNING' AND owner_state='PREPARING'` + check TTL, member boot, primary term; 0 rows thì quiesce runtime đã prepare, không send START |
| Stop/expire | Lock session, tăng spec revision/desired STOPPED, outbox STOP + supersede stale START trong cùng commit; dedupe Stop không tăng revision vô hạn |
| Ack/release | Check old boot/epoch/generation + fence evidence; FENCED và release ledger một lần; duplicate ack không decrement lần hai hoặc đụng charge owner mới |
| Runtime/catalog update | Đúng spec/owner epoch/boot, expected status version và state được phép; stale result là reject, không full-struct overwrite |
| Attach consume | ID/hash, peer identity, audience/boot/source/generation/spec/TTL hợp lệ; CAS unconsumed → attachment ID, retry cùng stream identity nhận cùng result, stream khác reject |

Ambiguous commit phải resolve bằng durable operation/dedupe ID trước side effect.
Grant đã consume nhưng stream chưa ready có handshake timeout/revoke, không đổi
source thành RUNNING. Capacity release chỉ sau quiesce/proof; old boot không được
overwrite member row và mất ledger khi còn session charged. Schema/SQL thực tế
phải có tests interleaving/rollback/deadlock và query limits; bảng này không thay
code review migration.

### 4.4. Sequence rút gọn

```text
CREATE: client(key) -> control DB commit(spec + assignment + outbox + result)
        -> ingest Prepare -> ready CAS -> control issues attach ID
        -> agent Attach -> ingest online Authorize/Consume -> ReadyAck
        -> source Start -> data to owner; errors/retry keep same operation identity

STOP:   client -> control DB commit(STOPPED revision + stop intent)
        -> agent stop + data barrier -> ingest reorder/recorder drain
        -> finalize/checkpoint + quiesce ack -> control final observed result
        (timeout/error => partial/unknown, chưa quiesce thì chưa release owner)

MOVE:   DRAIN/WAIT_FENCE -> revoke/quiesce hoặc verified external/local proof
        -> DB persist proof + FENCED/release -> reread desired/TTL
        -> claim epoch+1 -> Prepare/attach/start như CREATE; client reconnect/gap
```

Owner ready CAS chỉ cho phép cấp attach/start intent, chưa tự đánh dấu capture
RUNNING trước source result. Races STOP sau ready nhưng trước START vẫn bị spec/
generation guard và reconciliation xử lý, không coi diagram là atomic xuyên RPC.

## 5. Placement, ownership và fencing

### 5.1. Capacity-first placement và stable assignment

Chọn capacity-first trên member eligible/fresh: loại candidate không đủ hard
admission budget (memory, session/source slots, disk guard), rồi xếp theo peak
normalized reserved capacity của các chiều đã có sizing model. Hash session/member
chỉ làm deterministic tie-break, không làm authority/routing. Sizing class cho
session phải được chốt từ workload baseline; nếu không biết offered load thì chỉ
claim các chiều có upper bound, không coi CPU sample là dự báo throughput.

Hash chỉ chọn owner ban đầu; route đã persist mới là authority. Add/remove member
không tự remap session đang RUNNING. Bản đầu không auto-rebalance; scale-up phục
vụ session mới, scale-down cần drain/migration explicit. Recheck member boot/state/
freshness và reserve trong transaction, ingest kiểm tra lại khi prepare. Admission
CAS quyết định cuối; stale score không tạo hai owner. Hết capacity thì reject có
lý do. Đo skew/elephant sessions, không hứa scoring luôn thắng hashing khi tải chưa biết.

Mỗi process ingest có boot UUID mới kể cả cùng StatefulSet ordinal/PVC; grant
của boot cũ không dùng lại. Một owner được chọn là PREPARING, chỉ thành ACTIVE sau
pipeline/recorder ready và admission thành công. Multi-node session phải gom mọi
source về owner này; không hash riêng node/interface.

### 5.2. Membership liveness, authority freshness và fencing

Một heartbeat/expiry theo ingest member, update CAS đúng boot; không renew lease
theo từng session. Membership expiry chỉ loại khỏi placement/mark suspect, không
tự xóa assignment hoặc cấp epoch mới. Session giữ owner epoch tới khi revoke/fence;
boot/epoch đã terminal không được heartbeat hay reconnect làm hồi sinh.

**Chọn outage policy có giới hạn, chưa chọn fail-open vô hạn:** DB/query lỗi ngắn
không dừng mọi capture ngay. Ngừng create/start/attach/grant/placement và canonical
metadata mutations cần DB; existing authorized streams/capture được tiếp tục trong
`authority-stale-timeout` đã chốt từ lần xác nhận primary-backed state cuối. Cached
heartbeat/NOTIFY không reset đồng hồ này. Local TTL và stop đã biết vẫn được thực
thi; giữ Phase 5 checkpoints và bounded backlog khi DB chưa ghi được summary.

Hết freshness deadline thì đóng data admission/publication và stop/drain nguồn bị
ảnh hưởng, giữ quality partial/unknown và reconcile khi DB lại sẵn sàng. Control
gửi authority-stale/deadline độc lập transport heartbeat để agent/ingest cùng thực
thi; nếu control stream mất thì áp dụng Phase 4 control-loss policy, không được
dùng DB grace để nới heartbeat expiry. Query timeout, member expiry và authority
freshness là ba budget riêng. DB khôi phục phải reread desired/term/epoch trước
resume/start mới; không auto replay queue hay hồi sinh STOPPED.

Đây là trade-off availability/revocation được benchmark, không phải điều kiện đủ
takeover và cũng không mâu thuẫn external fence. Future fail-open profile phải có
review lifecycle/TTL/revocation riêng. Shutdown có deadline; context cancel không
bảo đảm ngắt được fsync/Send đang block.

**Heartbeat/authority timeout không chứng minh process cũ đã dừng.** Pod NotReady,
xóa Pod object, đổi Service endpoint hay epoch mới trong DB
không tự fence một process bị network partition/SIGSTOP. Vì không query authority
trên hot path, không claim tuyệt đối single publisher chỉ bằng cached epoch/clock.

Chọn safety-first: trước ACTIVE epoch mới, bắt buộc evidence phù hợp phạm vi:

- **Cooperative revoke:** owner cũ đóng admission, dừng mọi producer/publication,
  drain/cancel stream và các writer/finalizer có thể side-effect, chuyển terminal
  FENCED không đảo ngược; gửi ack đúng boot/epoch. Ack được persist/CAS trước release.
  Chưa join được task/fsync/Send thì chưa đủ điều kiện ack.
- **Local restart proof có điều kiện (6A):** cùng kernel/node và cùng root/lock
  inode trên filesystem đã kiểm chứng; mọi boot giữ `flock` độc quyền từ trước
  publish/write tới sau quiesce cuối cùng, không unlink/recreate lock, không close/
  unlock sớm hoặc có publisher ngoài lifecycle đó. Boot mới lấy lock và báo evidence
  bound old/new boot, node identity, root/inode; control kiểm tra và CAS từng session
  trước cấp epoch. Lock chỉ chứng minh exclusivity trong contract này, không chứng
  minh process chết: có thể unlock/close FD khi process còn sống. Xem
  [Linux flock(2)](https://man7.org/linux/man-pages/man2/flock.2.html).
  Nếu khác node/kernel/root, record-only không có lifetime guard, thiếu proof hoặc
  lock không lấy được thì không dùng shortcut; giữ WAIT_FENCE. Bản đầu chỉ tự recovery
  cùng member/root đã test, không tự move session sang ingest khác bằng local lock.
  Ingest live-only muốn bật shortcut vẫn phải có lifetime root guard trước publish;
  một lock chỉ tồn tại khi recorder mở file không đáp ứng invariant I1.
- **External fence:** provider/operator có evidence termination/isolation thực sự
  của process/node cũ trong failure domain đã chốt. Với node partition, chỉ delete
  pod hoặc reschedule không đủ; cần node/power/network fence kiểm chứng chặn mọi
  đường packet/client và quyền side-effect liên quan. Evidence có target boot,
  scope, request ID và audit; không tự cấp quyền node-admin cho control.

`node.kubernetes.io/out-of-service` **không phải fence proof**. Kubernetes yêu cầu
xác minh node đã shutdown/power-off trước khi thêm taint; taint hỗ trợ pod/volume
recovery sau bước đó, không làm process partition ngừng chạy. Runbook: verify/fence
thực sự → lưu evidence → taint/recover nếu phù hợp → cấp owner mới. Local PV vẫn
không tự chuyển data qua node. Xem
[non-graceful node shutdown](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/#non-graceful-node-shutdown-handling).

Không có evidence thì giữ WAIT_FENCE, không start owner mới dù timeout đã hết.
6A cho phép operator fence có kiểm chứng; 6B chỉ claim tự phục hồi cho failure
matrix mà provider thực sự hỗ trợ. Không có provider thì HA auto-takeover vẫn
deferred, không ghi GO chỉ vì SIGKILL happy path pass. Chấp nhận mất availability
để tránh split-brain; RTO có thể không hữu hạn khi fence không thực hiện được.

### 5.3. State transitions và handoff

| Từ → tới | Điều kiện/hành động |
| --- | --- |
| UNASSIGNED → PREPARING(e) | Transaction reserve capacity/epoch; không gửi packet trước readiness |
| PREPARING → ACTIVE | Owner ready, spec/epoch vẫn khớp, grant source/client được cấp |
| ACTIVE → DRAINING | Persist intent drain; ngừng admit session/source mới, stop/drain source hiện có |
| DRAINING → FENCED | Runtime cũ quiesced, final metadata/quality và revoke evidence đã lưu |
| ACTIVE/PREPARING → SUSPECT → WAIT_FENCE | Member/control mất freshness; không tạo replacement active |
| WAIT_FENCE → FENCED | Cooperative ack, local restart proof đủ điều kiện hoặc external fence đã persist |
| FENCED → PREPARING(e+1) | Desired vẫn RUNNING, chưa TTL-expire; owner mới có capacity |
| Bất kỳ → STOPPING/STOPPED | Stop revision thắng; timeout/error giữ quality, không tự failover để resume |

Planned migration cũng dùng stop/drain/fence rồi cấp epoch mới, có gap và client
reconnect; chưa làm live handoff. Các source nhận capture generation mới, sequence
không nối giả qua restart. Retry cuối cùng luôn đọc lại desired/spec revision.
Crash giữa quiesce, ack và commit phải replay idempotent; owner cũ restart không
tự restore local RUNNING nếu DB không còn cấp quyền.

## 6. Agent/client routing, protocol và bảo mật

### 6.1. Agent control và data tới nhiều owner

Agent duy trì một control stream active tới control service; data channel pool
key theo ingest member + boot UUID. Nhiều session cùng owner dùng chung channel/
data stream có session/source attachments, không mở một TCP connection mỗi source.
Một agent có thể gửi các session khác nhau tới nhiều owner đồng thời. Đây là
extension có capability mới, không giả định Phase 4 ticket cùng-instance đã đủ.

Luồng start:

1. Active control register xác thực node/boot identity; CAS cấp durable control
   generation gắn writer term, vẫn cần dù chỉ một control. Khi thay connection,
   revoke generation cũ và
   fence attachment/command cũ trước start cho cùng source. Nếu chưa đồng bộ được
   với ingest liên quan thì source chưa READY, không mở capture kép.
2. Owner chuẩn bị pipeline/recorder, báo ready đúng session/spec/owner epoch.
   Control persist command rồi cấp route + opaque one-time attach ID có expiry.
3. Ingest nhận attach từ authenticated node, gọi active control một lần để
   authorize/consume attach ID. Transaction bind cluster/session/source, node/
   agent boot, control term/generation, owner member/boot/epoch, capture generation,
   audience, expiry/nonce và negotiated capabilities; kiểm tra desired RUNNING,
   revision, TTL và owner ready. Ingest đối chiếu mTLS peer và local owner gate.
   ID/state được lưu bền trước cấp; parallel consume chỉ một attachment thắng.
4. Agent dial advertised owner qua TLS, attach rồi nhận ready ack đúng grant;
   chỉ sau ready mới start source/data admission. Start command retry dùng cùng
   command/generation, không mở capture mới. Ingest không lấy session ID tự khai
   làm bằng chứng được phép publish.
5. Ingest giữ attachment map có giới hạn. Validate session/source/node/generation
   và quyền publish trong cùng local admission gate phối hợp revoke; không check
   epoch rồi unlock để publish vào runtime đã bị thay thế. Không query DB mỗi batch.

6A0/6A dùng **online authorization**, không đồng thời triển khai signed offline
grant và signing-key service. Timeout/response mơ hồ không consume ID lần hai để
mở hai stream: ingest cấp stream identity nội bộ (không tin ID do agent tự khai),
retry gắn attachment ID/stream generation trả cùng kết quả hoặc
revoke cấp ID mới; không mở data trước ReadyAck. Reconcile/watch có periodic
rescan và freshness policy mục 5.2; không DB call mỗi batch. ID cũ/replay/old boot
bị reject. Signed grants chỉ là extension sau nếu handshake profiling chứng minh
cần, có review auth/revocation/key lifecycle riêng; không là dependency 6B.

Clustered mode yêu cầu authenticated node identity (chọn mTLS certificate SAN
bind node ID) và service identity cho control↔ingest. PKI/Secret provisioning là
đầu vào deployment, không tự cấp CA/node-admin. Clustered startup từ chối thiếu
auth/identity hoặc dùng `SharedToken`; map explicit từng RPC/role, unknown method
deny trước nhánh authorize bypass khi config trống. Public Admin/Viewer token
không authorize internal RPC chỉ vì là admin. Có negative tests cho mọi RPC mới.
Standalone giữ compatibility SharedToken cũ bằng mode explicit, không gọi đây là
security isolation tương đương clustered; unknown RPC vẫn phải deny.

Agent giới hạn số owner connections, attachments và tổng queued retained bytes
toàn process, cùng ring budget/capture limits. Có fairness theo owner/session;
owner A chậm không dùng hết queue/FD hoặc chặn control và owner B. DATA_DOWN chỉ
tác động source của owner đó; batch drop/generation discard được đếm, không spool
packet vô hạn và không dùng StopAll vì một ingest reconnect.

Control disconnect/expiry vẫn dừng source theo contract an toàn của Phase 4;
không mặc định data tiếp tục vô hạn khi không còn control authority. Control
reconnect dùng generation mới, reconcile và attach lại có thể gây gap. Như vậy
HA control bản đầu là khôi phục điều khiển, không phải uninterrupted capture.

### 6.2. Client resolve và live stream

Control giữ Create/Get/List/Stop API; bổ sung capability/versioned route resolve
trả session state, route revision, owner endpoint/boot/epoch và trạng thái retry.
Create không cần trả live-ready trước owner readiness. Client resolve xong mở
StreamPackets trực tiếp owner, request/response bind đúng epoch. Non-owner trả
structured stale-route/Unavailable, không auto tạo pipeline hoặc proxy vòng lặp.

Client resolve lại với backoff/jitter bounded khi owner/epoch đổi. Existing live
stream kết thúc hoặc báo generation boundary; không ghép hai stream như thể
không có gap và không tự ghi đè file PCAPNG đã tạo. Nếu CLI hỗ trợ nối output,
phải validate PCAPNG sections/interface mapping và persist gap/epoch evidence;
bản đầu có thể kết thúc stream và yêu cầu lệnh capture mới thay vì hứa seamless.

**6A chốt client chạy trong cluster hoặc có route TLS tới từng ingest.** Một
port-forward duy nhất tới control không hỗ trợ live stream direct; CLI kiểm tra
reachability và báo lỗi/hướng dẫn chạy client Job/in-cluster trước tạo session
khi biết endpoint không đáp ứng. Benchmark client/receiver theo cùng topology.
6B chưa tự bổ sung proxy; nếu cần workstation chỉ một endpoint, đó là gate mở
scope client-only gateway với auth/backpressure/bandwidth benchmark riêng. Agent
data vẫn direct; chưa claim giữ nguyên UX port-forward của standalone.

Advertised endpoint phải client/agent reach được, nằm trong allowlist network/
DNS/port và TLS SAN hợp lệ. Địa chỉ do authenticated ingest đăng ký và control
validate, không nhận arbitrary redirect URL. Client không forward bearer token
tới host ngoài trust scope; network policy và cert không thay app authorization.
Ingest reauthorize Viewer/Admin cho live session, không chỉ tin resolve response.

Một active control dispatch durable outbox tới registry local đúng term/generation;
chưa có cross-replica forward/broadcast. 6B standby không giữ agent control stream
và không dispatch. Sau promotion, node reconnect và cấp generation mới trước
reconcile; stale term không tạo intent/attach mới, result cũ bị CAS reject. Control
Service chỉ expose active writer, gRPC không tự chuyển stream đang mở sang standby.

### 6.3. Compatibility

| Mode/peer | Hành vi |
| --- | --- |
| Standalone với peer cũ | Giữ API/codec đã hỗ trợ; không yêu cầu PostgreSQL |
| Cluster-aware agent/client với cluster | Explicit capability, direct owner route, fencing/generation mới |
| Agent legacy/Phase 4 chỉ hỗ trợ cùng-instance binding | Reject clustered attach trước capture, không fallback combined |
| Client không hỗ trợ clustered route/idempotency | Reject operation cần capability trước tạo side effect; không trả địa chỉ không dùng được rồi tạo session ngầm |
| v1/v2 packet encoding | Giữ negotiation riêng; chỉ chọn tổ hợp đã implemented/test, không bắt buộc v2 |

Giữ field numbers/RPC cũ; thêm schema mới và regenerate bằng `make generate`.
Mỗi RPC mới có size/auth/rate limit. Cluster protocol version được validate trước
join; mixed versions chỉ trong ma trận rollout đã test. Không expose split/cluster
capability cho peer chưa hỗ trợ rồi kỳ vọng retry sẽ tự tương thích.

## 7. Failure policy, failover và giới hạn HA

| Sự kiện | Hành vi và bằng chứng cần có |
| --- | --- |
| Ingest SIGKILL/process crash, restart cùng node/root | Local restart proof mục 5.2 + DB CAS nếu đủ điều kiện; không bắt operator cho happy path đã kiểm chứng, không auto Restore thiếu proof |
| Ingest network partition/SIGSTOP | Existing runtime chịu freshness budget; replacement WAIT_FENCE, timeout/taint không phải proof |
| DB unavailable/query timeout | Không intent/grant/placement mới; stream hiện tại tiếp tục trong authority-stale budget, sau đó stop/drain; không fail-open vô hạn/fallback RAM |
| PostgreSQL request commit timeout | Kết quả không rõ: query lại idempotency/owner/outbox theo primary; không cấp epoch/start lần hai vì assume rollback |
| Active control chết | 6A đợi restart cùng writer gate; 6B standby acquire DB writer lock/tăng term trước ready; agent reconnect generation mới, owner không tự đổi, có gap |
| Desired STOPPED/TTL hết trong failover | Không resume nguồn packet; epoch mới nếu cần chỉ phục vụ cleanup/reconcile có kiểm soát |
| Ingest trở lại với local PVC cũ | Boot mới đăng ký, không auto Restore mọi file RUNNING; reconcile artifact theo epoch rồi quarantine/adopt theo policy |
| Disk đầy/chậm | Phase 5 guard: stop recording/giữ live theo policy; không chuyển owner tự động để che disk error |
| Object storage outage | Bounded upload retry/local backlog; guard có thể stop recording; không xóa pending để giữ HA illusion |
| Stale client/agent route | Reject stale epoch/boot, resolve/reattach có backoff; không forward packet tới owner mới |
| Fence provider lỗi/không chứng minh được isolation | WAIT_FENCE + cảnh báo; không báo failover thành công hoặc lặp takeover |

6B phải chốt RTO riêng cho control API, source data recovery và client reconnect;
đo từ failure injection tới ready/data thật, không dừng đồng hồ ở DB owner update.
Failover time gồm detection + fence + allocation/prepare + grant/attach + capture
startup. Không lấy member expiry/freshness timeout làm RTO hoặc đặt ngưỡng nhỏ hơn fence thực tế.

Chốt loss/RPO riêng:

- **Control state:** acknowledged desired state/epoch không được rollback sau DB
  failover. DB HA phải có durability/promotion contract đáp ứng điều này và fence
  primary cũ; chỉ thêm read replica không đủ. Nếu restore/async failover có thể mất
  commit, ngừng cluster và làm incarnation recovery, không tự resume ownership.
- **Live packet:** chưa có replay/ack từng batch; packet trong NIC/ring/RAM/queue/
  stream và lúc restart có thể mất. Sequence reset theo capture generation; unknown
  in-flight phải báo unknown, không suy loss chính xác từ counter đã mất cùng node.
- **Recording local:** file sync không cứu được local PV mất; chưa-upload có thể
  mất dù finalize thành công. File chỉ trong local catalog không phải HA copy.
- **Recording remote:** chỉ segment checksum-verified và durable indexed mới nằm
  trong recovery guarantee, trong phạm vi durability/retention backend đã chốt.
  Upload backlog và active segment là exposure; outage không có finite bound nếu
  không stop recording theo budget. Không gọi remote upload là zero packet loss.

PostgreSQL HA dùng dịch vụ/operator do môi trường cung cấp, không tự xây consensus
trong CapMesh. Synchronous/asynchronous replication có durability trade-off cần
kiểm chứng với topology thực tế; xem
[PostgreSQL standby và synchronous replication](https://www.postgresql.org/docs/current/warm-standby.html).
Single PostgreSQL/MinIO pod trong test không chứng minh dependency HA.

## 8. Recording, catalog và phạm vi feature

Mỗi ingest giữ spool/PVC riêng, exclusive root lock theo Phase 5. Không mount chung
một root cho mọi ingest và không bỏ flock để scale. Prefix/path/object key gồm
cluster/session/run/owner epoch/segment identity; boot/epoch cũ không overwrite
artifact owner mới. Fsync/upload request đã in-flight có thể hoàn thành muộn;
ghi canonical catalog phải CAS đúng authority, không chỉ dựa object key khác nhau.

DB giữ desired state và canonical recording summary/location; manifest local giữ
durability evidence của artifact. Upload/reconcile công bố verified record bằng
conditional transaction đúng epoch/state. Stale owner upload hoàn tất chỉ tạo
orphan candidate, không ghi đè quality/metadata hoặc xóa file owner mới. Sau fence,
recovery worker có authorization riêng có thể verify/adopt artifact epoch cũ,
không được đánh dấu session cũ là đầy đủ nếu đã có gap. Không cần load cả PCAP vào DB.

Khi mất node/PVC, catalog vẫn giữ remote references đã index; local-only location
báo UNAVAILABLE/LOST theo evidence, không chuyển size thành 0 hay tự kết luận đã xóa.
Verified object chưa index trước crash phải reconcile được theo Phase 5 manifest/
stable identity; không hứa discovery tức thời nếu local evidence cũng mất. Remote
index/checkpoint retention và backup là dependency của recording recovery.

List/catalog toàn cluster lấy paginated summaries, có freshness/location và partial
availability. Cleanup là admin operation có operation ID, dry-run và kết quả từng
owner; không atomic all-or-nothing. Ingest đang unavailable hoặc owner/epoch đổi
thì skip/retry có lý do, không xóa remote/local qua stale path. Mọi đường xóa tiếp
tục dùng Phase 5 eligibility/lease/delete-intent guard; normal manual cleanup không
xóa active/recoverable/pending-finalize/upload-pending artifact.

Quota/free-space là **per ingest filesystem**, không tự trở thành hard quota toàn
cluster. Clustered mode phải hiển thị quota scope/config rõ ràng; nhân replica có
thể tăng tổng retained capacity, không giữ nguyên ý nghĩa một root 50GiB. Tổng
usage có partial/stale flags khi thiếu ingest; chưa thêm distributed disk reservation
hay giả vờ cộng PVC requests là capacity vật lý dùng được. Placement kiểm tra
memory/disk admission của candidate nhưng ingest vẫn kiểm tra lại khi prepare.

Continuous capture giữ singleton **toàn cluster** bằng durable unique active slot,
không một singleton mỗi control/ingest. Start/stop/get map cùng session ID/owner;
multi-node continuous vẫn chịu trần một ingest. Following workload reconciliation
chỉ owner hiện tại thực hiện; source revision/status không từ owner cũ ghi đè.

Workload log capture tạm **unsupported trong clustered mode**: API start trả
FailedPrecondition rõ ràng, không tự chạy một job trên mỗi replica; get/list chỉ
đọc trạng thái migration/history nếu có. Migration preflight chặn khi log job
local còn RUNNING, operator phải stop/drain trước. Standalone vẫn hỗ trợ như cũ.
Muốn HA log capture cần plan resource ownership/log-source dedupe riêng; không
tuyên bố Phase 6 bản đầu có đầy đủ feature parity hoặc log replay.

## 9. Kubernetes, cấu hình và observability

### 9.1. Topology triển khai

| Profile | Control | Ingest | State/storage | Benchmark |
| --- | --- | --- | --- | --- |
| 6A0 harness | 1 active control, Recreate + writer gate | 1 ingest/PVC riêng | PostgreSQL endpoint | Đo overhead trước scale-out |
| 6A tối thiểu | 1 active control | 2 StatefulSet replicas, PVC riêng | PostgreSQL endpoint; object storage tùy recording policy | Binary/Job, client trong cluster/reachable owners |
| 6B HA | >=2 control, active/standby tách failure domain | >=2 ingest ở failure domain phù hợp, có spare capacity | External PostgreSQL HA + recording object storage HA nếu claim recording HA + fence provider | Job/binary + fault harness/operator, không dashboard |

Hai ingest không bảo đảm chịu mất một ingest nếu tổng tải đã dùng hết capacity;
nghiệm thu N-1 phải reserve headroom và thử placement sau failure. Pod count của
database/object storage/fencing do topology môi trường quyết định, không ghi số
pod trên là toàn bộ dependency HA. Agent tiếp tục DaemonSet hiện tại.

Control Service là entrypoint discovery/CRUD. Ingest dùng endpoint riêng ổn định
(StatefulSet DNS/headless Service hoặc địa chỉ routable được quản lý), không để
LB ngẫu nhiên phân tán data/client stream sai owner. Ordinal ổn định không thay
boot identity. PVC local có node affinity; không hứa reschedule sẽ mang data qua node.

Readiness phân biệt process healthy, DB/schema/identity sẵn sàng, writer term/admission
và draining. Ingest DRAINING vẫn phục vụ session cũ qua endpoint direct trong lúc
không nhận placement mới; cấu hình discovery phải giữ khả năng reach owner đó,
không chỉ remove endpoint rồi hy vọng stream sẽ migrate. Liveness không restart
loop vì DB outage. PDB/anti-affinity/topology spread chỉ hỗ trợ rollout/availability,
không phải fencing hoặc bằng chứng single owner.

Scale-down phải mark member DRAINING, ngừng placement, chờ session kết thúc hoặc
migrate bằng mục 5, rồi mới giảm replicas. StatefulSet scale-down thuần/HPA chưa
được hỗ trợ bản đầu. Shutdown grace gồm stop/drain/finalize; hết hạn báo partial,
takeover vẫn phải qua fence proof. PVC không tự delete sau scale-down/uninstall.

RBAC tách ServiceAccount theo role:

| Role | Quyền cần | Quyền không cấp bản đầu |
| --- | --- | --- |
| Control | Peer identity/auth, DB role metadata; membership trong DB, không cần list toàn Kubernetes chỉ để routing | pods/log, exec, node patch/taint/delete/power operations |
| Ingest | Workload resolver get/list/watch pods và deployments/statefulsets/replicasets; Calico WorkloadEndpoint nếu cấu hình sử dụng | pods/log khi log capture unsupported, exec, Secret wildcard, node-admin |
| Agent | Node/interface resolution như baseline, scope theo identity khi có thể | DB credentials, cluster-wide write |
| Fence operator/provider 6B | Permission riêng theo provider/runbook được duyệt, có audit | Không nhúng node-admin vào control/ingest |

Scope namespace/workload theo deployment; cập nhật resources/verbs theo API mà
resolver thực tế dùng và test deny. Control không tự resolve workload bằng quyền
ingest; endpoint/progress summaries đi qua authenticated internal API. Volume/
credential/Secret delivery không đòi app có quyền đọc mọi Secret qua API.

### 9.2. Cấu hình dự kiến

```text
CAPMESH_SERVER_ROLE=standalone           # standalone | control | ingest
CAPMESH_CLUSTER_ID=<explicit-id>
CAPMESH_CONTROL_ADDRESS=<control-service>
CAPMESH_CONTROL_STORE_DSN=<Secret-reference>
CAPMESH_INGEST_MEMBER_ID=<stable-member-id>
CAPMESH_INGEST_ADVERTISE_ADDRESS=<reachable-tls-endpoint>
CAPMESH_MEMBER_HEARTBEAT_INTERVAL=10s    # candidate; liveness theo ingest, không per-session
CAPMESH_MEMBER_EXPIRY=30s               # candidate; không cho phép takeover
CAPMESH_AUTHORITY_STALE_TIMEOUT=60s     # candidate; independent DB/control authority freshness
CAPMESH_AUTOMATIC_FAILOVER=false        # bật chỉ khi fence provider + cổng 6B đạt
```

Thêm explicit limits cho sessions/sources, admitted memory, data owner channels,
FDs, DB pool/query timeout, outbox rate/batch size, attach-ID lifetime, watch staleness,
drain/fence deadline và retries. Chốt safety margins từ DB/network/runtime stall
measurements; không dùng timeout đơn lẻ làm bằng chứng không split-brain. DSN/cert
qua Secret, không log; configure TLS/database role least privilege và NetworkPolicy.

Member/command traffic có pool/rate budget để list/catalog/create burst không làm
starve authority checks. Membership write QPS theo ingest count/heartbeat interval;
session reconciliation, node liveness, intent/status/index changes có budget riêng,
không còn một timer renew mỗi session. Index/retention cho outbox/dedupe/old summaries và paginated
scan phải bounded; NOTIFY không thay durable backlog. DB outage không tạo goroutine/
retry storm hoặc hardcoded fallback sang local recovery.

### 9.3. Metrics và report

- Membership eligible/draining, session count theo ownership state; placement
  rejection/load skew, admitted memory và per-target ingest utilization.
- DB query/transaction latency, errors, pool wait, member/authority freshness; outbox depth/
  oldest age, command retry/dedupe và stale-result reject.
- Owner prepare/drain/fence duration, WAIT_FENCE age, failover stage durations,
  stale epoch/grant rejects, source/client reattach và known/unknown gaps.
- Agent connections/attachments/queued retained bytes toàn process và theo nhóm
  trạng thái; client route lookup latency/stale route/reconnect counts.
- Phase 5 write/sync/finalize/upload/pending bytes, quality, disk guard; CPU/RSS,
  FD/goroutine, network/disk và DB resource usage của toàn topology.

Không dùng session/node/source/command ID, epoch, ticket hoặc boot UUID làm metric
label. Phân biệt ingest bằng scrape target metadata thay label động cho mỗi session.
Audit log có correlation ID và rate limit, không chứa packet/credential. Report
text/JSON + `.prom` snapshot, không cần CI/dashboard; lưu failure timestamps,
topology/placement map có giới hạn, config/commit và SLO đã chốt.

## 10. Kiểm thử, benchmark và checklist go/no-go

### 10.1. Correctness và fault harness theo invariant

| Cổng | Invariant | Checklist bắt buộc |
| --- | --- | --- |
| 6A0 | I8 | Hai process control boot cùng lúc chỉ một writer; stale term/lock loss không mutate hoặc cấp attach mới, restart không fallback RAM |
| 6A0 | I2, I3 | Retry cùng key/hash một session; conflict hash reject; crash/ambiguous commit giữa persist/send/result không duplicate source hoặc mất stop |
| 6A0 | I2, I3 | Late START sau STOP, stale result/cleanup, TTL expiry qua restart và generation replacement không hồi sinh nguồn cũ |
| 6A0 | I4 | Missing auth/SharedToken/Admin-as-internal/unknown RPC deny; node giả, audience/boot/epoch/source sai hoặc attach replay không publish |
| 6A0 | I1, I4 | Online attach consume retry/timeout, ready/revoke race, queued task và local publish gate cùng giữ quyền đúng attachment |
| 6A0 | I8, I6 | DB lỗi dưới/trên authority-stale deadline; transport heartbeat/cached response không reset freshness; TTL/stop đã biết vẫn chạy; mất control áp dụng Phase 4 |
| 6A0 | I1, I6 | Cooperative revoke chỉ ack sau quiesce; fsync/Send treo hoặc barrier timeout không release owner/báo COMPLETED giả |
| 6A | I1, I5 | Nhiều session/source/node chỉ một owner; admission/release race không charge hai lần hoặc leak ledger khi owner boot đổi |
| 6A | I5 | Ingest A blocked/full/down không block B/control; tổng ring/queue/arena/channel/FD bounded, reconnect không leak |
| 6A | I1, I7 | Local restart proof cùng kernel/root/inode đạt; unlock sớm, thay inode, publisher ngoài guard, root khác hoặc live-only thiếu guard đều reject shortcut |
| 6A | I1 | Ingest SIGSTOP/partition quá member expiry chưa proof vẫn WAIT_FENCE; taint/delete pod không cho ACTIVE mới |
| 6A | I2, I6 | Planned drain/move + multi-source stop + client reconnect giữ generation/PCAPNG/quality đúng, không nối giả sequence |
| 6A | I7 | Old boot/PVC không auto Restore; late upload/status/cleanup không sửa canonical state; catalog unavailable/dry-run/pending guard đúng |
| 6A | I2, I7 | Continuous singleton toàn cluster; owner-only workload follow, log unsupported không mở log streams hoặc grant pods/log ngầm |
| 6A | I4, I5 | Client in-cluster reach từng ingest/TLS đúng; outside-cluster port-forward-only báo unsupported, không redirect token ra trust scope |
| 6A | I1–I8 | Standalone compatibility, schema/mode mismatch fail trước side effect; race/lifetime/static Linux/vendor/migration và bounded JSON/outbox tests |
| 6B | I8 | Active control chết rồi standby promote đúng writer lock/term; stale control không dispatch intent mới, không cần cross-replica forwarding |
| 6B | I1, I8 | Paused/partitioned control còn giữ DB lock: chưa lấy quyền thì standby không active; provider/DB-session recovery cần evidence/permission riêng |
| 6B | I1, I6 | External fence timeout/wrong target/duplicate proof không activate replacement; process/node/power/partition failure matrix thử trên provider thật |
| 6B | I2, I8 | DB primary loss/promotion/ambiguous commit/backup rollback không mất acknowledged STOP hoặc tái sử dụng epoch/term |
| 6B | I6, I7 | Nếu claim recording HA: mất local PV phục hồi verified remote index/quality; remote outage giữ backlog/guard, không xóa pending |

Safety oracle quan sát command acceptance, publish/live delivery, writer và
canonical commit theo boot/epoch, không chỉ một DB ownership row. Lưu timeline
prepare/revoke/proof/activation và late work; mock clock/fence chỉ đủ unit tests,
không thay provider thật. Failure injection ở test environment với quyền explicit,
không tự tắt node hoặc force detach production.

### 10.2. Benchmark scale-out cho 6A

Chạy ít nhất ba cấu hình tách biệt:

| Run | Mục đích |
| --- | --- |
| Standalone một server | Reference pipeline trước overhead control/database/routing |
| Một control + một ingest + external state | Đo overhead phân tách với cùng per-ingest workload/resources |
| Cùng control/state + hai rồi ba ingest nếu có | Đo total capacity và load skew khi tăng session, không tăng một session |

Chạy hai cách so sánh: giữ resource mỗi ingest để đo lợi ích thêm tài nguyên,
và giữ tổng resource budget khi môi trường cho phép để đo hiệu quả phân phối.
Report cả control/DB/agent/network/storage cost, không gọi throughput tăng khi
nhân pod là cải thiện per-core. Baseline codec/capture/stream/recording/fan-out,
sync/rotation, node class và sampling phải giữ cố định giữa các run tương ứng.

Workloads gồm packet 64/512/1500 bytes; một session lớn để chứng minh trần single
owner; nhiều session nhỏ/cùng cỡ; skew/elephant session; nhiều session cùng agent;
nhiều node/session, fan-out và recording/archive on/off tách riêng. Có create/stop
churn/TTL, source churn và long-run lớn hơn page cache khi đo storage. Warm-up,
ít nhất ba trial/case, tăng load tới loss/SLO threshold rồi thử overload recovery.

Generator/receiver có thể dùng nhiều binary/Job độc lập nếu một pod bão hòa; không
đặt cố định một benchmark pod rồi coi nó đo được mọi quy mô. Benchmark hiện tại
là reference end-to-end: trước integration kiểm tra nó có tạo session/resolve
owner đúng hay cần thêm orchestrator workload dùng public API. Không viết benchmark
gắn internal pipeline/candidate schema; version report và lưu seed/session mix.

Chốt trước test: throughput/loss và live P99, create/start/stop/drain P99, overhead
standalone→one-ingest, aggregate scaling efficiency mục tiêu, load-skew bound,
DB QPS/latency, memory/FD và admission rejection SLO. Loại run generator/receiver/
DB bị giới hạn ngoài kịch bản dự kiến khỏi ingest capacity conclusion, nhưng vẫn
report chúng là system bottleneck; không giấu failure để chọn trial đẹp.

6A **GO** khi:

- [ ] Correctness/compatibility/memory/storage tests đạt và report tái lập được.
- [ ] Nhiều session phân phối đúng owner, scale-up không tự move active sessions;
  planned scale-down/drain đạt contract, excess capacity bị reject rõ ràng.
- [ ] Tổng capacity tăng theo ngưỡng đã chốt hoặc đạt capacity/SLO còn thiếu; chi
  phí control/DB/agent và one-ingest overhead nằm trong budget.
- [ ] Một session không được báo scaling tuyến tính; skew/capacity rejection và
  per-ingest disk/network limits được hiển thị đúng.
- [ ] Partition không kích hoạt unsafe takeover; WAIT_FENCE và quality/gap rõ ràng.

Không đạt thì ADJUST hoặc NO-GO cho distributed rollout; external store correctness
fix có thể bàn giao riêng. Build/unit tests không đủ đánh dấu 6A runtime acceptance.

### 10.3. Cổng HA riêng cho 6B

Trước bật automatic failover:

- [ ] Có failure matrix và fence provider thực tế: process crash, node mất nguồn,
  network partition, delayed I/O, paused process; case chưa hỗ trợ giữ WAIT_FENCE.
- [ ] External PostgreSQL HA chứng minh không rollback acknowledged control
  commits/epochs trong promotion được hỗ trợ; old primary được fence.
- [ ] Control active/standby acquire writer lock/tăng term, readiness/endpoint
  switch và generation recovery đạt; paused coordinator/DB session chưa nhả lock
  không bị standby bỏ qua. Provider xử lý case này có proof/quyền riêng đã thử.
- [ ] >=2 control và ingest ở failure domain phù hợp; N-1 spare capacity đủ cho
  session bị ảnh hưởng, connection/memory/FD budgets của agent vẫn đạt.
- [ ] Nếu claim recording HA: Phase 5B/backend durability/retention và durable
  catalog/index recovery đạt; test mất local PV, không chỉ restart pod cùng disk.
- [ ] Chốt/đo control/source/client RTO, recording exposure/loss budget và unknown
  data window. Provider không sẵn sàng thì không có finite takeover RTO guarantee.
- [ ] Planned rollout và unplanned fault không duplicate owner/source, không
  resume STOPPED/TTL-expired và không false COMPLETED; stale boot không revive.
- [ ] Dependency outage/overload, retry storm, fence failure và recovery operator
  runbook được thử; no-quorum/unsafe DB restore dừng an toàn.
- [ ] Report GO/ADJUST/NO-GO riêng từng failure case và cả profile; không gom test
  process SIGKILL pass thành bằng chứng node/partition HA.

Không có môi trường/provider/DB HA để xác minh thì 6B giữ **deferred/not accepted**.
6A accepted không đồng nghĩa toàn Phase 6 đã hoàn thành; báo rõ capabilities và
failure modes đã nghiệm thu. Không cam kết zero loss hoặc exactly-once capture.

## 11. Thứ tự bàn giao, migration và rollback

### 11.1. Milestone/PR và dependency

| PR/milestone | Phụ thuộc | Bàn giao và cổng | Công sức tương đối |
| --- | --- | --- | --- |
| P0 — Baseline/entry gate | Phase 2 runtime và Phase 4/5A acceptance cho baseline đã chọn | C1/D/headroom/workload mix, SLO và GO/ADJUST/NO-GO | Vừa; phụ thuộc môi trường |
| P1 — State/authority harness | Contract Phase 4 audience; P0 chưa GO vẫn viết harness được | DDL/migrations, one-writer term, CAS/idempotency/outbox; tests I1–I3/I8 | Lớn |
| P2 — 6A0 role/attach | P1 + baseline lifecycle correctness | Một control/ingest, online authorization, mandatory identity/default-deny, client in-cluster; overhead report | Lớn |
| P3 — Multi-owner 6A | P2 + entry gate GO | Agent pool/fairness, capacity-first placement/ledger, planned drain, local-restart proof; I1/I4/I5 | Lớn |
| P4 — Storage/ops 6A | P3 + Phase 5A | Catalog/recovery/continuous singleton, unsupported logs, scoped RBAC, ConfigMap/PVC/health/runbooks | Lớn |
| P5 — 6A acceptance | P0–P4 | Kubernetes benchmark, soak/fault tests, migration/rollback rehearsal; capability report | Vừa–lớn; phụ thuộc test lab |
| P6 — 6B riêng | 6A accepted + provider/DB HA/PKI đầu vào | Active/standby, verified external fence, N-1 và failure matrix, remote recovery nếu claim recording HA | Lớn; phải sizing lại |

Nhãn công sức là tương đối, không phải cam kết ngày công. Sau prototype P1/P2,
estimate theo code thực tế và môi trường; chia PR nhỏ hơn theo schema/adapter/
protocol/agent/client nếu cần. Không gộp đổi capture engine/codec/durability policy
vào canary Phase 6. Signed offline grant, cross-replica dispatch và live gateway
không nằm trong các milestone mặc định.

### 11.2. Rollout và rollback

- Schema additive/versioned, migration có backup/preflight và tool explicit;
  không mọi replica cùng tự migrate lúc boot. Incompatible schema fail startup.
- Canary cluster profile trên test data/agent nodes riêng trước. Upgrade client/
  agent capability và identity provisioning trước chuyển endpoint; giữ standalone
  deployment chưa chuyển workload để rollback có kiểm soát, không hai hệ capture
  cùng session/record root.
- Migration standalone: inventory/backup metadata, stop/drain session và log jobs,
  fence runtime/auto-restore cũ rồi import ID/desired/TTL/recording evidence bằng
  thao tác explicit. Desired RUNNING chỉ resume sau khi authority cũ đã ngừng và
  ownership mới cấp đúng epoch; không scan local `.json` rồi start trên mọi ingest.
- Existing local recordings không tự có HA copy sau import; báo location/local-only.
  Không mount cùng PVC vào old standalone và clustered ingest để thử migration.
- Rollback distributed profile không phải đổi env về standalone giữa capture.
  Stop/drain/fence owners, tắt automatic failover, export/checkpoint state và
  chọn một authority thay thế trước route agent/client lại. DB đã persist STOPPED
  không được binary cũ bỏ qua để restore local RUNNING.
- Binary rollback cần ma trận schema/protocol đã test; không downgrade epoch/
  cluster identity hoặc xóa DB/PVC/object để làm startup pass. File đã unlink,
  packet đã mất và remote eviction không undo được bằng Git rollback.
- Đánh dấu riêng implementation complete, 6A accepted, 6B accepted/deferred và
  các giới hạn feature. Chưa chạy k8s/runtime thì không đánh dấu Phase 6 complete.

### 11.3. Nhật ký quyết định sau review

Mục 1–11 là đặc tả thống nhất; mục 12 theo dõi các gate còn phải chốt trước code/
rollout, mục 13 lưu kết quả hợp nhất chứ không là thiết kế song song.

| Quyết định | Lý do | Đặc tả |
| --- | --- | --- |
| Cổng C1/D/headroom; 6A0 trước 6A, 6B riêng | Chứng minh workload nhiều session và đo overhead trước scale-out | Mục 1, 10, 11 |
| Một active control writer; 6B active/standby | Giảm phạm vi, vẫn cần term/durable generation/idempotency qua restart | Mục 3, 4, 6 |
| PostgreSQL metadata-only + durable outbox từ 6A0 | Một control vẫn có crash giữa intent/send/result; không được hoãn correctness tới multi-control | Mục 4 |
| Capacity-first, hash tie-break; DB giữ assignment | Không rebalance ngầm hoặc coi hashing là authority; không claim thắng skew khi chưa đo | Mục 5 |
| Member heartbeat, không lease mỗi session | Giảm periodic writes; liveness không tự cho quyền takeover | Mục 5, 9 |
| DB lỗi ngắn có bounded existing-stream grace | Không dừng ngay nhưng cũng không fail-open vô hạn; giữ TTL/control-loss/revocation contract | Mục 5–7 |
| Online attach authorization; hoãn signed grant | Chọn một đường authorization chính, không thêm signing-key lifecycle trước evidence | Mục 6 |
| Node/service mTLS và clustered default-deny | SharedToken/no-auth/unknown-method fallback không đủ cho internal isolation | Mục 6, 9 |
| Local lock proof có lifetime/scope, taint không phải fence | Không suy process chết từ flock hoặc node đã off từ taint | Mục 5 |
| Client direct in-cluster/reachable-owner profile | Không claim một port-forward đủ; gateway cần scope/benchmark riêng | Mục 6 |
| Spool riêng, global continuous slot, log cluster deferred | Không duplicate singleton/job hoặc bỏ cleanup/upload authority | Mục 8 |
| SQL boundaries + invariant/test/PR mapping | Cho reviewer kiểm tra race và người triển khai chia task | Mục 1, 4, 10, 11 |

## 12. Quyết định còn phải chốt và checklist review lại

### 12.1. Các gate mở, không phải lựa chọn thiết kế bị bỏ ngỏ

| ID | Cần chốt | Owner/điều kiện đóng gate | Chặn bước nào |
| --- | --- | --- | --- |
| Q1 | C1, D, headroom h, session mix và SLO cụ thể | Maintainer + benchmark report baseline/trial variance | Integration 6A; không chặn harness |
| Q2 | Session sizing classes và memory/source/FD dimensions, admission caps | Prototype P1/P2 + workload measurements | Multi-owner acceptance |
| Q3 | Member heartbeat/expiry, authority-stale/query/control-loss budgets | Fault harness DB/network stall; TTL/known-stop tests | Runtime canary, không lấy candidate values làm accepted default |
| Q4 | PKI issuer, node/service SAN identity, Secret/cert rotation và role mapping | Deployment owner cung cấp/test credential scopes | Clustered attach/start |
| Q5 | Client/agent network và ingest TLS SAN/endpoint reachability | In-cluster Job/real client trial; port-forward-only chưa được hỗ trợ | Live-routing acceptance |
| Q6 | Lock implementation/root inode/lifetime guard, live-only scope, node identity proof | Linux same-node restart tests; fail case phải WAIT_FENCE | Auto local restart, không chặn manual-proof scale-out |
| Q7 | Fence provider + evidence API/permission, paused-control DB lock recovery, failure matrix | Platform owner, quyền được duyệt và test lab; không tự cấp node-admin | Automatic failover/6B |
| Q8 | PostgreSQL version/driver/schema migration, dedupe/metadata retention và DB HA promotion contract | Adapter prototype + dependency operator tests/backup rehearsal | P1 schema acceptance; HA contract chặn 6B |
| Q9 | Recording HA backend/index retention và RPO/exposure | Phase 5B/backend acceptance + mất PVC test | Chỉ recording HA, không local-only 6A |

Defaults thiết kế đã chọn: PostgreSQL, một active control, online attach, member
liveness + bounded authority grace, capacity-first placement, direct client profile
và no lease-only takeover. Đổi các mặc định này phải có decision entry và update
invariants/tests, không coi Q1–Q9 là quyền implement bất kỳ alternative nào.

### 12.2. Checklist dành cho reviewer

- [ ] I1–I8 và SQL/transaction boundaries có đủ chống stale work/ambiguous commit?
- [ ] Local lock proof và cooperative quiesce có bao phủ mọi publisher/writer,
  late callback và live-only path? Taint không bị dùng thay power/process proof?
- [ ] DB grace/control-loss/TTL/known stop có cùng semantics ở agent/control/ingest?
- [ ] Online attach consume retry và generation/revoke gate có race mở hai source?
- [ ] 6A0/6A đủ nhỏ; 6B active/standby có dependency/failure case nào chưa ghi rõ?
- [ ] Agent/CLI trong network thực, RBAC, mandatory auth và resource budgets đã kiểm chứng?
- [ ] Benchmark có tách overhead/scaling/skew/N-1 và cost toàn topology?
- [ ] Migration/rollback/old local recovery có làm mất STOP hoặc sai authority không?

## 13. Kết quả hợp nhất review lần đầu

Nhận xét reviewer đã được đối chiếu code và hợp nhất vào mục 1–11. Bảng này giữ
rationale và các hiệu chỉnh an toàn, không phải findings còn đứng ngoài đặc tả.

| Nhóm nhận xét | Kết luận hợp nhất |
| --- | --- |
| Thiếu entry gate; 6A quá lớn | Tiếp nhận: C1/D/headroom gate, 6A0, một writer, milestone/test theo invariant |
| Per-session lease/DB outage | Chuyển member liveness; giữ bounded existing-stream grace. Không nhận fail-open vô hạn hay kết luận self-fencing luôn vô ích |
| Nhiều control/outbox | Hoãn cross-replica dispatch; 6B active/standby. Durable outbox, term/generation và idempotency vẫn từ 6A0 |
| Signed grant + online checks | 6A chọn online attach với opaque ID, hoãn offline signature/key service; vẫn giữ identity/freshness/revoke checks |
| Flock chứng minh process đã chết | Hiệu chỉnh: chỉ là local exclusivity proof dưới lifetime/inode/kernel contract, không tự chứng minh death hoặc fence node khác |
| Taint out-of-service là external fence | Không tiếp nhận: verify/fence shutdown thực sự trước, taint chỉ phục vụ recovery sau proof; thiếu proof giữ WAIT_FENCE |
| Phase 4 chưa multi-owner | Thêm audience/attachment extension contract tối thiểu; Phase 4 vẫn một audience, Phase 6 triển khai pool |
| Client reach/RBAC/auth | Chốt in-cluster/reachable-owner profile; RBAC theo role; mandatory auth/default-deny, không SharedToken clustered |
| Hash placement/roadmap | Chuyển capacity-first + hash tie-break, stable DB assignment; đồng bộ roadmap, không claim scoring luôn tốt hơn khi chưa đo |
| Thiếu DDL/sequence/open questions/PR | Thêm schema skeleton, atomic boundaries, sequences, gate Q1–Q9 và PR dependency; state transition table cũ vẫn được giữ |
