# CapMesh — kế hoạch chuẩn bị CFP 2027

Phạm vi chuẩn bị Rejekts đã chốt sau review Rv3 ngày 04/12/2026. Các phép đo bên dưới là công việc dự kiến. Kết quả lab quyết định nội dung abstract và thời lượng bài.

## 1. Chọn câu hỏi cho bài nói

**Khi một packet biến mất khỏi Wireshark, làm sao SRE biết ứng dụng có thực sự mất packet đó?** Người nghe mục tiêu là kỹ sư platform/SRE biết đọc PCAP nhưng phải điều tra nhiều Pod và nhiều điểm capture. Họ cần một phép đối chiếu có thể dùng với công cụ của chính họ.

| Hướng khả thi | Giá trị với người nghe | Quyết định đề xuất |
| --- | --- | --- |
| Phân biệt packet thiếu ở ứng dụng với packet thiếu ở bản capture | Cùng một triệu chứng trong trace có thể dẫn đến hai quyết định vận hành khác nhau. Có thể kiểm tra kết luận bằng receiver độc lập | Bài chính cho Rejekts. Tên tạm **Where Did the Packets Go? Measuring Capture Loss on Kubernetes** |
| Theo dõi một Deployment qua rollout từ veth của Pod đến uplink | Minh họa khi nào một lần truyền xuất hiện ở hai interface và khi nào Pod mới chưa được capture | Hướng thứ hai cho KubeCon nếu đo được khoảng trống quan sát qua rollout, có trace minh họa và bài học bổ sung |
| So sánh dumpcap với AF_PACKET/TPACKET_V3 | Giúp chọn backend và ngân sách tài nguyên cho node | Dùng làm một thí nghiệm trong bài. Chỉ mở rộng thành bài riêng khi số liệu cho thấy một đánh đổi có ý nghĩa cho operator |

Inspektor Gadget đã demo capture gắn metadata Kubernetes và mở trực tiếp trong Wireshark. Điểm nhóm cần đóng góp là phương pháp kiểm chứng một kết luận từ trace, kèm trường hợp phương pháp chỉ trả lời được “chưa đủ dữ liệu”. Điều này phù hợp với các tiêu chí nội dung, góc nhìn mới, giá trị cho cộng đồng và kinh nghiệm diễn giả của KubeCon. [Demo của Inspektor Gadget](https://inspektor-gadget.io/blog/2025/12/tcpdump/) · [Hướng dẫn reviewer KubeCon](https://events.linuxfoundation.org/kubecon-cloudnativecon-europe/program/submission-reviewer-guidelines/)

### 1.1. Related work và câu hỏi đối chiếu

| Dự án | Khả năng đã được dự án mô tả | Câu hỏi có thể đối chiếu với CapMesh |
| --- | --- | --- |
| Capper | Gateway gộp kết quả từ nhiều capture server qua gRPC và stream về client. Hỗ trợ nhiều Pod, nhiều interface và đầu ra PCAPNG. [Capper](https://github.com/chancez/capper) | Khi đọc trace đã gộp, người điều tra nhận biết nguồn của từng quan sát bằng cách nào? |
| KubeSkoop | Agent bắt đồng thời ở nhiều Pod/node. Người dùng có thể chọn cả node đang chạy Pod rồi tải kết quả khi task hoàn thành. [Packet Capturing](https://kubeskoop.io/docs/guide/packet-capturing) | Khi cùng một datagram xuất hiện ở Pod và uplink, cần giữ thông tin gì để nhận ra hai lần quan sát của cùng một lần gửi? |
| Inspektor Gadget | Gadget tcpdump xuất PCAPNG có metadata Kubernetes và hỗ trợ live capture trong Wireshark. [Demo chính thức](https://inspektor-gadget.io/blog/2025/12/tcpdump/) | Khi Deployment rollout, metadata trong trace giúp gắn packet với Pod cũ hoặc mới như thế nào? |
| Microsoft Retina | Retina Capture tạo Job trên từng node liên quan. Plugin Linux `dropreason` cung cấp counter theo nguyên nhân tại các hook kernel được hỗ trợ. [Capture](https://retina.sh/docs/Captures/overview/) · [dropreason](https://retina.sh/docs/Metrics/plugins/Linux/dropreason/) | Trong ca gây loss ở mục 4, counter nào cho biết kernel đã drop traffic? Đối chiếu với sequence ở receiver và trace để xác định điều có thể kết luận cho từng datagram. |
| ksniff | Plugin kubectl dùng tcpdump trên Pod được chọn và chuyển packet tới Wireshark hoặc ghi file. [ksniff](https://github.com/eldadru/ksniff) | Với một Pod, người dùng công cụ khác có lặp lại được phép đối chiếu giữa receiver và trace không? |
| Kubeshark | Cho phép truy xuất PCAP theo thời gian, node và workload để điều tra sau sự cố. [Kubeshark](https://github.com/kubeshark/kubeshark) | Sau khi session kết thúc, người điều tra cần biết gì về nguồn và khoảng thời gian được ghi để diễn giải một packet thiếu? |
| Calico Enterprise / Calico Cloud | Chọn workload endpoint theo selector, lưu PCAP và mở bằng Wireshark. [Calico Enterprise](https://docs.tigera.io/calico-enterprise/latest/observability/packetcapture) · [Calico Cloud](https://docs.tigera.io/calico-cloud/observability/packetcapture) | Với cùng workload Calico, quan sát thêm uplink ở node giúp thu hẹp vị trí mất packet trong trường hợp nào? |

Nếu có thời gian cho một phép đối chiếu ngoài CapMesh, ưu tiên **ksniff** sau khi receiver ở mục 3 ghi được sequence. Chạy hai lượt trên cùng Pod, cùng hướng ingress, filter, snaplen, tải và thời gian drain. Với mỗi lượt, so tập sequence trong trace với tập receiver đọc được của chính run đó. Nếu lab đã có **Retina**, có thể bổ sung delta counter tại hook tương ứng với lỗi đã gây. Đây là tín hiệu tổng hợp trong cửa sổ đo. Bất kỳ nhận xét nào về độ đầy đủ của trace hoặc chi phí capture trong CFP cần nêu phiên bản, cấu hình và số liệu thực nghiệm.

## 2. Chọn kỳ hội nghị

| Kỳ | Cửa sổ đã kiểm tra ngày 04/12/2026 | Cách dùng kết quả |
| --- | --- | --- |
| Cloud Native Rejekts EU, Barcelona | CFP 07/12/2026–03/01/2027. Nhận đề xuất mới, có slot 5 và 30 phút | Mục tiêu gần nhất. Chọn độ dài theo kết quả ở mục 5. [CFP Rejekts](https://cloud-native.rejekts.io/#call_for_participation) |
| KubeCon + CloudNativeCon Europe 2027 | CFP chính đã đóng | Dùng rubric để phản biện bản thảo. [CFP Europe](https://events.linuxfoundation.org/kubecon-cloudnativecon-europe/program/cfp/) |
| Open Nexus China, có KubeCon + CloudNativeCon, Shanghai | Lịch Linux Foundation ghi hạn 10/01/2027 | Lựa chọn gần nếu diễn giả đi được và form có track phù hợp. Kiểm tra điều kiện nộp, ngôn ngữ và quy định về bài trùng trước khi quyết định. [Lịch Linux Foundation](https://events.linuxfoundation.org/about/calendar/) |
| KubeCon Japan hoặc North America 2027 | Sự kiện lần lượt vào tháng 8 và tháng 11. Lịch hiện ghi chi tiết CFP sẽ công bố sau | Mục tiêu cho bản có pilot hoặc kết quả tái lập độc lập. Kiểm tra CFP đúng kỳ hằng tháng và cập nhật mốc nội bộ khi công bố. [Lịch Linux Foundation](https://events.linuxfoundation.org/about/calendar/) |

## 3. Phạm vi kỹ thuật

CapMesh đã resolve workload qua owner chain và Pod UID, giữ nguồn của từng quan sát trong PCAPNG, cho phép ép backend capture, và có benchmark chạy bằng một binary ở hai vai trò. Phase 2 còn chờ benchmark trên cluster. Phase 3–6 là thiết kế cho các bước sau. [Workload capture](calico-workload-capture.md) · [Benchmark](../benchmarks/README.md) · [Roadmap](performance-roadmap.md)

**P0 — receiver làm điểm đối chứng độc lập.** Trước khi phát traffic, runner đăng ký run ID và số sequence dự kiến, chờ receiver sẵn sàng. Receiver dùng lại bitset cấp phát trước của `NewSequenceAnalyzer` (10 triệu sequence cần khoảng 1,25 MB mỗi tập), giới hạn tổng byte, số run đồng thời và thời gian giữ. Giữ run ID warm-up riêng đã có trong runner. Đếm riêng duplicate, sequence ngoài phạm vi và datagram sai định dạng. Sau drain, chốt snapshot theo run và instance của receiver. Snapshot thiếu hoặc receiver restart giữa chừng làm kết quả đối chiếu thành `unknown`. [Receiver](../internal/benchmark/receiver.go) · [Analyzer](../internal/benchmark/analyzer.go) · [Runner](../internal/benchmark/runner.go)

**P0 — report Markdown và JSON cho một lần chạy.** Trong tập sequence gửi thành công, đối chiếu từng sequence ở receiver và subscriber cho một nguồn ingress. Xuất số lượng của bốn ô dưới đây cùng vài sequence ví dụ. Tổng bốn ô phải bằng số sequence gửi thành công. Một ca kiểm tra cần cho hai đầu thấy cùng số lượng nhưng thiếu hai sequence khác nhau. Lưu bitset hoặc trace chi tiết riêng khi cần tái kiểm. Giữ phần tóm tắt trong giới hạn termination message của Job. Với chế độ capture tắt, chỉ báo kết quả gửi và nhận ở ứng dụng, đánh dấu cột subscriber là không áp dụng. [Giới hạn report của Job](../internal/benchmark/result_test.go)

**Ý nghĩa của số liệu và baseline cũ.** Trong một run hoàn tất, `[0, Packets)` gồm các sequence có UDP write thành công. Để kết luận datagram đã rời host cần quan sát thêm trên đường mạng. Với schema v1, `PacketsLost` và `LossPercent` biểu thị số lượng và tỷ lệ sequence gửi thành công nhưng subscriber đầu tiên thiếu. Report và lệnh compare phải ghi rõ nghĩa này, tiếp tục đọc baseline Phase 0/1 và hiển thị `N/A` khi file cũ thiếu dữ liệu receiver. Các ô 2×2 có trường riêng. [Generator](../internal/benchmark/generator.go) · [Report và compare](../internal/benchmark/result.go)

**Reader offline cho bài Wireshark.** Runner hiện phân tích stream gRPC. Phạm vi lõi cho bài Wireshark gồm một chế độ đọc file PCAP/PCAPNG chứa traffic UDP đã đánh dấu. Đầu vào gồm file của đúng subscriber, interface cần xét nếu file có nhiều nguồn, run ID, số gửi thành công và snapshot receiver cùng run. Trả cùng bảng 2×2 như phép đo live. Nghiệm thu với file có sequence biết trước, sau đó dùng chính file mở trong demo. Người nghe có thể áp dụng cách đọc này cho file từ tcpdump hoặc ksniff. [Mã đọc hai định dạng trong repo](../internal/adapter/capture/dumpcap.go)

**Thứ tự triển khai với một maintainer.** Ước lượng ban đầu của Rv3 là 7–9 ngày công cho cả danh sách đề xuất, gồm cả thay đổi server. Chốt lại ước lượng sau lượt đo đầu tiên.

1. Bổ sung đường đăng ký run và lấy snapshot của receiver vào binary và manifest. Thêm chế độ capture tắt chạy ngay cả khi thiếu kết nối CapMesh. Chốt phép so tập, report và khả năng đọc baseline cũ. Giới hạn phần JSON tóm tắt của Job ở 4096 byte.
2. Kiểm lượt ingress tải thấp và reader offline. Lưu riêng dữ liệu chi tiết để người thứ hai dựng lại được bảng.
3. Cho phép làm chậm một subscriber trong runner. Với C, thử `readBuffer` có sẵn trước, chỉ thêm độ trễ vòng đọc khi cần. Dùng tập sequence riêng của từng subscriber để phân tích B1. Xem xét marker gap hoặc counter mới ở server trong vòng sản phẩm sau lab nếu người vận hành cần chẩn đoán từng session.

| Receiver ứng dụng | Subscriber | Có thể kết luận cho một sequence đã gửi |
| --- | --- | --- |
| Có | Có | Cả hai quan sát được |
| Có | Thiếu | Ứng dụng nhận được. Bản capture phía subscriber thiếu packet trong cửa sổ đo |
| Thiếu | Có | Packet đến điểm capture. Kiểm tra tiếp đường từ điểm capture tới socket và khả năng receiver đọc kịp |
| Thiếu | Thiếu | Hai đầu quan sát đều thiếu. Muốn quy nguyên nhân cần thêm bằng chứng tại điểm gây lỗi hoặc một điểm đo độc lập |

**Bằng chứng chẩn đoán kèm bảng 2×2.** Ghi delta trong cửa sổ đo, phạm vi và đơn vị của từng counter. Lưu mốc sau drain để bắt các batch hoặc thống kê công bố muộn. Dùng `unknown` khi counter thiếu, reset hoặc điểm đo bị thay thế.

| Điểm quan sát | Cách đọc trong report |
| --- | --- |
| Socket UDP của receiver | Ưu tiên delta drop của đúng socket qua inode và snapshot khi socket còn mở. `Udp:RcvbufErrors` ở mức network namespace bổ sung bằng chứng về áp lực bộ đệm. |
| AF_PACKET socket | Dùng metric `tp_drops` do adapter thu thập. Counter riêng và counter drop tổng có phần trùng nhau. Tăng trong run cho biết socket đã drop, còn sequence cụ thể cần đối chiếu ở hai đầu. |
| Agent và server | Outbound queue đầy, packet được reporter nhận và batch đến server là các sự kiện khác nhau. Ghi riêng sequence gap nội bộ và sequence do generator gắn vào payload. Server vẫn đưa packet bị đánh dấu `late` vào heap. |
| Subscriber | Tách tập sequence cho từng subscriber và interface. Counter drop toàn process chỉ hỗ trợ khoanh vùng trong run cô lập. Khi trace thiếu và các counter quan sát được đều bằng 0, ghi “chưa định vị được”, kiểm lại filter, readiness, drain và trạng thái stream. |

Nguồn để kiểm tra ngữ nghĩa counter khi triển khai. [Observability](observability.md) · [AF_PACKET adapter](../internal/adapter/capture/afpacket_linux.go) · [Server reorder](../internal/application/stream/service.go)

**P1 — biến kết quả thành tính năng khi có người dùng.** Nếu pilot cho thấy operator cần đánh giá file sau khi session kết thúc, thiết kế session quality report kèm recording với danh sách nguồn, thời gian hoạt động, gap đã biết, truncation và trạng thái hoàn tất. Báo cáo này cần dữ liệu theo session/source. Thống kê sequence đầu cuối chỉ khả dụng cho traffic benchmark có đánh dấu. Nếu rollout là vấn đề chính, ưu tiên timeline Pod UID và thời điểm nguồn thực sự bắt đầu capture.

**Ảnh hưởng lên roadmap.** Dùng thí nghiệm để nghiệm thu phần đã đo của Phase 2. Chỉ kéo hạng mục từ Phase 3–5 vào khi số liệu chỉ ra nghẽn transport hoặc lỗi recording làm sai kết luận. Quyết định đầu tư vào eBPF, AF_XDP hoặc HA cần yêu cầu riêng về filter, packet rate hoặc số session đồng thời.

## 4. Thiết kế thí nghiệm

| Phép thử | Giữ cố định hoặc thay đổi | Đầu ra cần lưu |
| --- | --- | --- |
| Hiệu chỉnh | Một receiver, một capture ingress, tải thấp, traffic tổng hợp. Cho drain đủ lâu rồi đối chiếu sequence | Một run dễ kiểm bằng tay. Tăng drain và kiểm tra số thiếu có đổi. Xác minh receiver và generator theo kịp |
| So sánh backend | Giữ cố định image/commit, placement, CNI, resource limits, tải, filter và snaplen. Chạy capture tắt, dumpcap strict và AF_PACKET strict | Đối chiếu delivery ở receiver, cùng delivery và P99 tới subscriber khi bật capture. Chỉ trình bày đánh đổi nếu các số đo lặp lại dẫn đến một lựa chọn vận hành cụ thể. Cặp 64/512 byte ở cùng PPS thuộc phép đo mở rộng. |
| C — receiver đọc không kịp | Giảm receive buffer hoặc làm chậm vòng đọc UDP trong một run riêng. Giữ subscriber đọc nhanh | Sau drain, tìm sequence subscriber thấy và receiver thiếu, cùng delta drop ở socket receiver. Báo các ô khác nếu cùng xuất hiện. |
| B1 — subscriber chậm | Giữ receiver bình thường, làm chậm một subscriber và giữ một subscriber đọc nhanh | Tìm sequence receiver và subscriber nhanh đều thấy nhưng subscriber chậm thiếu. Kiểm tra delta drop và drain đến khi stream kết thúc trọn vẹn. Nếu subscriber bắt kịp, báo độ trễ quan sát được. |
| A — mất trước điểm capture (khi lab sẵn sàng) | Trong network namespace Pod gửi của lab, có thể dùng rule iptables chọn mỗi gói thứ N của luồng UDP thử nghiệm. Cô lập traffic đo khỏi warm-up và traffic điều khiển. Ghi vị trí rule và node thực tế ở hai đầu | Lưu delta counter của rule, lượt đối chứng và tập sequence thiếu ở cả hai đầu. Counter xác nhận số lần drop trong cửa sổ đo. Quy nguyên nhân cho một sequence cụ thể cần thêm bằng chứng. |
| B2 — ring quá tải (mở rộng) | Chạy AF_PACKET strict, thay từng biến như kích thước ring hoặc CPU limit của agent. Giữ receiver và subscriber đọc kịp | Xác nhận `tp_drops` tăng và đối chiếu sequence. Chỉ quy nguyên nhân cho biến đã cô lập khi lần đối chứng tái lập được khác biệt. |
| Mở rộng — tác động lên ứng dụng | Nếu muốn đưa claim về độ trễ ứng dụng, chạy probe request/response độc lập cùng tải ở ba chế độ capture | Throughput và P99 của ứng dụng so với capture tắt. Benchmark UDP một chiều hiện chỉ đủ cho claim về delivery và capture latency |

Mỗi cấu hình lấy ít nhất ba lần chạy hợp lệ sau warm-up, xen kẽ thứ tự backend. Lưu tất cả lần chạy cùng commit, manifest, kernel, CNI, MTU/offload, topology, filter và resource limits. Report median và khoảng min–max. Đánh dấu run generator đạt dưới 95% rate yêu cầu theo quy ước benchmark hiện tại. Nếu receiver quá tải hoặc biến thiên ngang mức chênh lệch, thu hẹp kết luận và giữ dữ liệu thô. CLI/Job và file kết quả đủ cho vòng này.

Khi so backend, lưu topology thực tế, cấu hình GRO/GSO/TSO, MTU, socket buffer và giới hạn kernel liên quan. Dùng hai worker cho phép thử cần đi qua uplink, xác nhận đường đi thực tế. Ghi giá trị buffer yêu cầu và giá trị quan sát được của từng backend. Adapter dumpcap hiện dùng mặc định cho buffer. [Dumpcap adapter](../internal/adapter/capture/dumpcap.go) · [Scenario 64 byte](../benchmarks/scenarios/small-packets.yaml)

Ở vòng mở rộng sau Rejekts, nếu có quyền đọc cgroup v2, lấy snapshot đúng cgroup agent (gồm dumpcap con) và server sau warm-up, cuối khoảng phát, rồi sau drain nếu cần tính công xử lý backlog. Báo delta `cpu.stat` gồm usage, user, system, số kỳ và thời gian bị throttle khi có. CPU user/system là số tổng của cgroup. Ghi `memory.current`, các trường anon/file của `memory.stat` tại thời điểm lấy mẫu và ring bytes ở cột riêng. Nếu thiếu quyền hoặc thiếu trường, ghi rõ giới hạn của nhận xét về tài nguyên. [Linux cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html)

**Mở rộng cho KubeCon — rollout.** Tạo scenario riêng với `Follow=true` và giới hạn Pod đủ cho Pod cũ/mới cùng tồn tại. Giữ Pod UID, nguồn và sequence trên từng điểm. Dùng cùng đồng hồ monotonic trên node để đo từ lúc phát hiện Pod đến lúc nguồn capture sẵn sàng nếu cả hai mốc đo được tại đó. Nếu các mốc nằm trên hai node, báo sai số đồng hồ hoặc chỉ dùng tập sequence. Với traffic đánh dấu, ước lượng thời gian mất quan sát ban đầu bằng `max(0, t_capture_ready - t_first_reference_packet)` khi hai mốc có cùng cơ sở thời gian. Đối chiếu các sequence uplink thấy và veth thiếu để kiểm chứng uplink có bù được khoảng đó trên topology đã thử hay không. [Workload capture](calico-workload-capture.md) · [Session reconcile](../internal/application/session/service.go)

## 5. Lịch thực hiện và quyết định nộp

Giả định nhóm có một cluster Linux/Calico để chạy lab, một maintainer làm benchmark và một người đọc lại kết quả. Người phụ trách/hạn dưới đây là đề xuất nội bộ.

| Thời gian | Người phụ trách | Đầu ra để reviewer kiểm tra |
| --- | --- | --- |
| 04–07/12 | Maintainer + reviewer | Chốt audience, topology, bảng diễn giải và khả năng tham dự. Nháp trước khung abstract gồm triệu chứng, người nghe và phép đối chiếu. Để mở số liệu và kết luận. |
| 08–14/12 | Maintainer | Chốt snapshot, chế độ capture tắt và lượt hiệu chỉnh tải thấp. **Ngày 14/12**, bảng 2×2 phải đúng cả khi hai đầu thấy cùng số lượng nhưng thiếu hai sequence khác nhau. Nếu chưa đạt, tập trung sửa phép đo trước khi xét thời lượng bài. |
| 15–21/12 | Người chạy lab | Kiểm file của luồng dùng trong demo. Sau hiệu chỉnh, chạy C rồi B1. Thêm A khi xác nhận được điểm gây loss và topology. Lưu report, cấu hình, trace và số đo backend. **Ngày 21/12**, chọn bài 30 phút, 5 phút hoặc hoãn theo tiêu chí dưới đây. |
| 22–27/12 | Reviewer + diễn giả | Reviewer chạy lại lab bằng quickstart tiếng Anh, giải thích một trace trước khi xem đáp án. Ghi lại chỗ suy luận sai hoặc chưa đủ dữ liệu |
| 28–30/12 | Diễn giả | Chốt abstract tiếng Anh sau vòng tái kiểm, bỏ các kết luận thiếu bằng chứng. Kiểm tra bio và link trước mục tiêu nộp nội bộ ngày 30/12. |
| Tháng 1–3/2027 | Maintainer + người dùng thử | Nếu tiếp tục hướng KubeCon, tìm một team chạy lại trên cluster thứ hai hoặc cung cấp ca điều tra được phép chia sẻ. Ghi cả trường hợp phương pháp thất bại và mở rộng theo bằng chứng |

**Tiêu chí quyết định ngày 21/12.** Nếu đến mốc này chỉ kiểm chứng được stream gRPC, thu hẹp tiêu đề, abstract và demo vào điểm quan sát đó. Bài Wireshark cần kết quả đọc lại file. B2, collector cgroup, probe ứng dụng và rollout thuộc vòng mở rộng.

- **Rejekts 30 phút** khi tái lập được ít nhất hai ca trong A, B1, C dẫn đến hai quyết định điều tra khác nhau, có đối chứng receiver và một đánh đổi đã đo. Chọn hai ca có bằng chứng rõ nhất. Outline gồm 4 phút cho triệu chứng, 6 phút cho phép đo, 12 phút đọc hai kết quả, 5 phút áp dụng vào production và giới hạn, 3 phút hỏi đáp.
- **Rejekts 5 phút** khi một ca có bằng chứng vững. Ví dụ với B1, chỉ dùng kết quả sau khi đối chiếu được cùng sequence tại receiver và hai subscriber. Kết thúc bằng quyết định SRE có thể áp dụng.
- **KubeCon** khi đã có bằng chứng bổ sung làm thay đổi hoặc củng cố hướng dẫn cho operator, chẳng hạn pilot trên cluster thứ hai cho thấy ngưỡng quá tải phụ thuộc packet size và giới hạn CPU. Ghi rõ môi trường và khác biệt so với bản Rejekts nếu đã trình bày. Chọn track theo CFP của kỳ đích.
- **Hoãn đề tài đo loss** nếu receiver chưa kiểm chứng độc lập hoặc lỗi chưa tái lập được. Chỉ chuyển sang chủ đề Pod churn khi đã có trace chứng minh khoảng trống quan sát ở lần rollout thực tế trong lab.

## 6. Gói CFP và câu hỏi cho reviewer

Diễn giả chuẩn bị title, abstract tiếng Anh kể lại một quyết định điều tra, đối tượng người nghe, ba điều học được và bio gắn với phần việc trực tiếp thực hiện. Ba điều người nghe mang về là chọn đúng điểm đối chứng, đọc bảng packet thiếu và chọn bước kiểm tra tiếp theo khi bằng chứng còn thiếu. Đính kèm hướng dẫn chạy lab và dùng reader với capture/snapshot mẫu, kết quả thô, một report dễ đọc và demo ngắn có bản ghi dự phòng. Dùng traffic tổng hợp khi chia sẻ PCAP. Trước khi phát hành bộ lab công khai, chốt license và quyền chia sẻ dữ liệu. Gắn nhãn lab hoặc pilot đúng với nguồn số liệu.

**Viết abstract từ kết quả.** Mở bằng triệu chứng người trực gặp, nêu điểm đối chứng, chọn một kết quả đã lặp lại kèm cấu hình và kết thúc bằng quyết định mà bằng chứng đó cho phép. Dùng “subscriber stream” cho phép đo gRPC; dùng “PCAPNG” hoặc “Wireshark” khi đã đọc lại file. Nếu đưa P99 ứng dụng vào abstract, dẫn kết quả probe request/response cùng workload. Với số liệu triển khai trong lab, nêu rõ phạm vi Linux/CNI đã thử.

**Áp dụng khi traffic production thiếu sequence của lab**

| Bằng chứng SRE có | Mức kết luận có thể đưa ra |
| --- | --- |
| Message/transaction ID xuất hiện trong trace và log receiver | Có thể đối chiếu từng message nếu log ghi ở đúng bước “đã nhận” hoặc “đã xử lý”. Xét retry và độ đầy đủ của log khi ID vắng mặt. |
| TCP sequence, ACK và retransmission | Khoanh vùng dải byte và trạng thái nhận ở TCP. Dùng log hoặc phản hồi ứng dụng để xác nhận request đã được xử lý. |
| Counter socket, UDP `RcvbufErrors`, AF_PACKET `tp_drops` | Khoanh vùng áp lực trong cửa sổ đo theo socket, network namespace hoặc capture socket. Khi thiếu ID tương quan, giữ kết luận ở mức cửa sổ đo. |

1. Một SRE dùng công cụ capture khác có thể lặp lại phép đối chiếu nào sau bài nói?
2. Có trường hợp nào bảng kết quả đang quy nhầm lỗi receiver, filter hoặc thời gian drain thành network loss?
3. Phần nào đã có số liệu đủ để ghi vào abstract? Phần nào chỉ nên xuất hiện như một câu hỏi mở?
4. Với cluster, thời gian và người review hiện có, nên chốt bài 30 phút, lightning talk hay dành thêm một vòng pilot cho KubeCon?
