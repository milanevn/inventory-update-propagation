# Thiết kế hệ thống

Tài liệu này mô tả thiết kế của hệ thống. Thay đổi thiết kế được cập nhật vào đây trong cùng Pull Request với code.

## 1. Bài toán và phạm vi

Client thực hiện các thao tác quản lý sản phẩm, nhập kho, xuất kho và tồn kho trên node S1. Cập nhật được lan truyền từ S1 sang S2 **ngay lập tức** và sang S3 **sau n giây**. Từ S2, cập nhật được lan truyền sang S4 **sau mỗi n lần cập nhật**; giá trị n có thể thay đổi. Hệ thống phải phục hồi được khi dữ liệu tại một node bị tổn hại.

| ID | Yêu cầu |
|---|---|
| FR-01 | Tạo sản phẩm, nhập kho, xuất kho (số lượng dương), truy vấn tồn kho; tồn kho không bao giờ âm. |
| FR-02 | Chỉ primary (mặc định S1) nhận thao tác ghi. Dữ liệu nghiệp vụ, operation log và kết quả chống trùng request được ghi nguyên tử; operation log đồng thời là hàng chờ gửi cho replica. |
| FR-03 | S1 → S2 không có độ trễ chủ động; client không chờ ACK của S2. |
| FR-04 | S1 → S3 chỉ gửi **sau tối thiểu** n giây kể từ khi commit. |
| FR-05 | S2 → S4 chỉ gửi khi đủ n cập nhật liên tục mới. Retry không được tính là cập nhật; phần còn lại ít hơn n tiếp tục chờ. |
| FR-06 | `delaySeconds` và `batchSize` là hai tham số độc lập, đổi được khi đang chạy. |
| FR-07 | Mỗi replica phục vụ truy vấn đọc, kèm node ID và vị trí đã áp dụng; dữ liệu có thể chưa mới nhất. |
| FR-08 | Có retry, chống trùng, phát hiện thiếu sự kiện (gap), lấy bù và phục hồi dữ liệu. |
| FR-09 | Khi primary gặp sự cố, người vận hành dùng một lệnh promote để đưa node còn hoạt động có dữ liệu mới nhất lên làm primary. Mỗi epoch chỉ có một primary và chỉ lịch sử của epoch mới nhất được giữ lại: replica từ chối sự kiện của epoch cũ; ghi mà primary cũ nhận khi bị cô lập bị loại bỏ và được liệt kê là đã mất. |
| FR-10 | Cùng một mã nguồn chạy được 4 node trên một máy hoặc trên 4 máy vật lý. |

**Ngoài phạm vi:** failover tự động, đồng thuận Raft/Paxos, nhiều node ghi, replication có sẵn của PostgreSQL, snapshot, sharding, message broker, Kubernetes, giao diện web, TLS cho gRPC, Docker, chạy cụm trên Linux hoặc macOS.

**Cách hiểu đề bài:**

| Vấn đề | Quyết định |
|---|---|
| S1 có chờ ACK của S2 trước khi trả kết quả cho client không? | Không |
| Client có được đọc tại replica không? | Có, ở mọi node, kèm `node_id` và `last_applied_seq`. Chỉ primary nhận ghi |
| `delaySeconds` và `batchSize` có dùng chung một giá trị n không? | Không; mặc định 5 giây và 3 sự kiện |
| Cái gì tính là một cập nhật đối với S4? | Mỗi sự kiện nghiệp vụ đã commit, kể cả tạo sản phẩm. Lệnh bị từ chối không tạo sự kiện; sự kiện hệ thống không được tính |
| Có failover tự động không? | Không. Hệ thống không phân biệt được node chết hẳn với node chỉ mất mạng, nên promote luôn do người vận hành kích hoạt |
| Phục hồi dữ liệu bị tổn hại thế nào? | Replay operation log từ node nguồn; không dùng snapshot |
| Có cam kết không mất dữ liệu (RPO) không? | Không. Ghi chưa kịp nhân bản trước khi primary sập có thể mất, và được liệt kê khi primary cũ quay lại |

## 2. Thuật ngữ

| Thuật ngữ | Nghĩa |
|---|---|
| Primary / replica | Primary là node duy nhất nhận ghi (mặc định S1). Replica nhận sự kiện từ nguồn của nó và chỉ phục vụ đọc |
| Sự kiện | Một thay đổi đã commit tại primary, lưu trong `operation_log`; có `event_id` (UUID) và cặp `(epoch, seq)` |
| Sự kiện nghiệp vụ / hệ thống | Nghiệp vụ: `CREATE_PRODUCT`, `STOCK_IN`, `STOCK_OUT`. Hệ thống: `POLICY_CHANGE` (đổi chính sách), `EPOCH_START` (bắt đầu epoch sau promote) |
| `seq` | Số thứ tự sự kiện do primary cấp, liên tục trên toàn bộ lịch sử, kể cả qua các lần promote |
| `epoch` | Nhiệm kỳ của primary; bắt đầu từ 1 (S1). Mỗi lần promote, ứng viên lấy epoch mới lớn hơn mọi epoch nó biết và cấp riêng theo node (mục 6 "Promote"), nên hai node không bao giờ dùng chung một epoch |
| Con trỏ của đích | `last_acked_seq` của một node đích trong `replication_progress`: vị trí trong `operation_log` mà đích đã xác nhận. Bên gửi gửi các sự kiện có `seq` lớn hơn con trỏ |
| ACK | Replica xác nhận đã áp dụng; `last_applied_seq` trong phản hồi xác nhận mọi sự kiện có `seq` nhỏ hơn hoặc bằng nó |
| Nguồn của replica | Node gửi sự kiện cho replica đó: S2, S3 nhận từ primary; S4 nhận từ S2 (xem mục 4) |
| Lô | n sự kiện nghiệp vụ liên tục gửi cho S4 trong một lần |

## 3. Kiến trúc

```text
Client CLI ──gRPC──> S1 PRIMARY ──ngay lập tức──> S2 REPLICA ──mỗi n cập nhật──> S4 REPLICA
                         └──────── sau n giây ─────────> S3 REPLICA
```

- Mỗi node là một JVM độc lập với một PostgreSQL riêng; cả bốn node dùng chung một mã nguồn. Vai trò, cổng, cơ sở dữ liệu và địa chỉ peer lấy từ cấu hình.
- Client và các node khác không truy cập trực tiếp cơ sở dữ liệu của một node.
- Replication được xây dựng trong ứng dụng; không dùng replication có sẵn của PostgreSQL.

| Module | Trách nhiệm |
|---|---|
| `contracts` | Hợp đồng gRPC (`inventory.proto`), nguồn chuẩn của giao thức |
| `common-domain` | Sự kiện domain và port (`ReplicationTransport`), không phụ thuộc gRPC |
| `node-server` | Server của S1..S4 |
| `cli-client` | Client dòng lệnh |
| `desktop-ui` | Cửa sổ desktop JavaFX, hai chế độ: cụm (4 node cạnh nhau, nhập/xuất kho, đổi chính sách, Promote) và node (chỉ xem một node) |

Package trong `node-server` (`edu.inventory.node.*`); mỗi package tự quản lý repository JDBC của mình:

| Package | Trách nhiệm |
|---|---|
| `config` | Cấu hình node |
| `grpc` | Vòng đời gRPC server và các adapter; không chứa SQL hay quy tắc nghiệp vụ. Mọi bean `BindableService` được đăng ký tự động |
| `core` | Phần bền dùng chung của node: dòng `node_state` (khóa `SELECT ... FOR UPDATE`, cấp `seq` ở primary, tiến độ áp dụng ở replica, vai trò và trạng thái bền) và ghi `operation_log`; chuyển đổi sự kiện ↔ JSON ↔ `ReplicationEvent` (`EventCodec`) và áp dụng một sự kiện (`EventApplier`, mục "Định dạng JSON"). Các hàm của luồng ghi chạy trong transaction của nơi gọi (`inventory`, `replication`, `recovery`), không tự mở transaction; riêng bước lưu vai trò lúc khởi động lần đầu tự mở transaction. Chỉ primary cấp được `seq`, chỉ replica ghi nhận được tiến độ áp dụng, và chỉ sau khi sự kiện đã có trong `operation_log` |
| `inventory` | Nghiệp vụ và transaction ghi tại primary |
| `replication` | Gửi sự kiện theo con trỏ của từng đích, áp dụng có thứ tự, ACK, retry, lấy bù |
| `policy` | Ba chính sách lan truyền và thay đổi chính sách |
| `recovery` | Phục hồi dữ liệu, kiểm tra bất biến, promote, quyết định chuyển trạng thái node (`QUARANTINED`, `RESTORING`) |

### Mô hình dữ liệu

Mọi node có cùng schema, quản lý bằng migration Flyway trong `node-server/src/main/resources/db/migration`. Migration đã phát hành không được sửa; mọi thay đổi là một migration mới. Migration V3 xóa `outbox` và `replication_batch` của V1/V2: hàng chờ gửi là `operation_log`, biên lô S4 tính từ log (quyết định 17).

| Bảng | Nội dung |
|---|---|
| `products`, `stock_in`, `stock_out` | Sản phẩm và phiếu nhập/xuất. `voucher_no` do primary sinh: `IN-<epoch>-<seq>`, `OUT-<epoch>-<seq>` |
| `inventory` | Tồn kho hiện tại của mỗi sản phẩm (`CHECK quantity >= 0`) |
| `node_state` | Một dòng: `role`, `epoch`, `last_issued_seq`, `last_applied_seq`, trạng thái node. Được khóa để tuần tự hóa thứ tự ghi. `last_applied_seq` là tiến độ của node; ở primary nó luôn bằng `last_issued_seq`. `role` được lấy từ `NODE_ROLE` ở lần khởi động đầu tiên (cơ sở dữ liệu mới), riêng `PRIMARY` chỉ khi cụm mới tinh (mục 6 "Khởi động an toàn"); sau đó `node_state` là nguồn sự thật, promote và tự hạ vai trò đổi `role` tại đây |
| `operation_log` | Mọi sự kiện (`seq` duy nhất, `UNIQUE(epoch, seq)`), kèm `request_id`, `schema_version` và `committed_at` (thời điểm node ghi dòng này, theo đồng hồ của chính node đó: primary lúc commit lệnh, replica lúc áp dụng sự kiện; `ReplicationEvent` không mang thời gian của primary. `NOT NULL`, do ứng dụng ghi từ `Clock` chứ không lấy mặc định của cơ sở dữ liệu). Giữ vĩnh viễn; đồng thời là hàng chờ gửi cho mọi đích |
| `replication_progress` | Mỗi node đích (`peer_id`) một dòng: con trỏ `last_acked_seq` (nguồn sự thật về ACK) và trạng thái retry `retry_count`, `next_retry_at`, `last_error`. Không lưu riêng tiến độ của bên nhận: `last_applied_seq` trong `ApplyReply` hoặc `GetStatus` chỉ dùng để dời con trỏ |
| `processed_requests` | Nội dung request và kết quả theo `request_id`; `event_id` để trống với lệnh bị từ chối |
| `replication_policy` | Một dòng: `delaySeconds` (0..3600, mặc định 5), `batchSize` (1..100, mặc định 3) và version cấu hình |
| `epoch_history` | `epoch`, `start_seq`, `node_id`, nguồn của S4; dựng từ các sự kiện `EPOCH_START`. Epoch 1 không có dòng: bắt đầu từ `seq` 1, nguồn của S4 là S2 |

### Định dạng JSON

Các cột JSON (`jsonb`) dùng định dạng `schema_version = 1`, tên trường kiểu camelCase, bỏ trường rỗng. Mọi node tạo và đọc JSON qua cùng một lớp chuyển đổi trong package `core` (`EventCodec`, Jackson với cấu hình cố định); không dựng JSON bằng SQL. Hai bản JSON được so bằng phép so `jsonb`, không so chuỗi.

| Sự kiện | `operation_log.payload` | `processed_requests.request_payload` | `processed_requests.response_payload` |
|---|---|---|---|
| `CREATE_PRODUCT` | `{"productCode", "productName", "unit"}` | `{"operation": "CREATE_PRODUCT", "productCode", "productName", "unit"}` | `{"committed": true, "eventId", "epoch", "seq"}` |
| `STOCK_IN` | `{"productCode", "quantity", "voucherNo"}`, `voucherNo = IN-<epoch>-<seq>` | `{"operation": "STOCK_IN", "productCode", "quantity"}` | `{"committed": true, "eventId", "epoch", "seq", "voucherNo"}` |
| `STOCK_OUT` | như `STOCK_IN`, `voucherNo = OUT-<epoch>-<seq>` | `{"operation": "STOCK_OUT", "productCode", "quantity"}` | như `STOCK_IN` |
| `POLICY_CHANGE` | `{"parameter": "DELAY_SECONDS" \| "BATCH_SIZE", "newValue", "configurationVersion"}` | `{"operation": "POLICY_CHANGE", "parameter", "newValue"}`, khóa là `admin_request_id` | `{"accepted": true, "configurationVersion"}` |
| `EPOCH_START` | `{"primaryNodeId", "s4SourceNodeId"}` | không có dòng | không có dòng |

- `request_payload` chỉ giữ các trường của thao tác (ví dụ nhập kho không có `productName`) nên replica dựng lại được đúng bản primary đã lưu từ `ReplicationEvent`; vì vậy sau promote, gửi lại cùng `request_id` vẫn nhận kết quả cũ (T23). `voucherNo` do primary sinh nên không nằm trong `request_payload`.
- Lệnh bị từ chối chỉ có ở primary, không có sự kiện: `response_payload` là `{"committed": false, "code": "<mã gRPC>", "message"}`.
- Áp dụng một sự kiện (bảng nghiệp vụ hoặc `replication_policy`, `epoch_history`; dòng `operation_log`; dòng `processed_requests`) do `EventApplier` trong package `core` làm, trong transaction của nơi gọi; primary, replica và replay cùng dùng. Sự kiện không áp dụng được vào dữ liệu hiện có (sản phẩm đã có hoặc chưa có, không đủ tồn kho) thì không ghi gì; ở replica điều này nghĩa là dữ liệu đã lệch nguồn.

## 4. Luồng xử lý

Một lệnh ghi đi qua hệ thống như sau:

1. CLI tìm primary (gọi `GetStatus` các node, chọn node `PRIMARY` có epoch cao nhất) và gửi `ExecuteCommand` kèm `request_id`. Có hai node `PRIMARY` cùng epoch cao nhất thì CLI báo lỗi và không gửi gì. Lỗi `UNAVAILABLE` hoặc `DEADLINE_EXCEEDED` thì CLI tìm lại primary và gửi lại với cùng `request_id`, tối đa 3 lần (chờ 500 ms, rồi 1 giây); lệnh đã commit được trả lại kết quả cũ (bước 3 của "Ghi tại primary"). Riêng `create`, `stock-in`, `stock-out` có tùy chọn `--node`: CLI gửi thẳng tới node được chỉ định, không tìm primary, để kiểm tra node không phải primary từ chối ghi (T01, T22).
2. Primary ghi dữ liệu và sự kiện (`operation_log`) trong một transaction, rồi trả kết quả cho client. Client không chờ replica.
3. Worker gửi sự kiện cho S2 ngay sau commit, cho S3 khi các sự kiện đến hạn. Worker tra cứu policy tương ứng với từng đích thông qua `ReplicationPolicyRegistry`. Nếu tìm thấy policy, worker gọi `ReplicationPolicy.selectBatch(afterSeq, candidates, now)` bằng con trỏ đã ACK, danh sách sự kiện ứng viên và thời gian từ `Clock` để lấy danh sách sự kiện cần gửi; nếu đích không có chính sách thì worker không gửi.
4. S2 áp dụng sự kiện vào dữ liệu và `operation_log` của mình, rồi trả ACK.
5. Khi sau con trỏ của S4 có đủ n sự kiện nghiệp vụ, worker của S2 gửi cả lô cho S4.

### Ghi tại primary

1. Kiểm tra định dạng request trước khi khóa (mục 5, "Lệnh ghi"). Request sai định dạng trả `INVALID_ARGUMENT` và không được lưu vào `processed_requests`.
2. Khóa `node_state` (`SELECT ... FOR UPDATE`) để tuần tự hóa thứ tự ghi. Trên dòng vừa khóa, từ chối nếu node đang `QUARANTINED`, `RESTORING` (`UNAVAILABLE`, kiểm trước, vì trạng thái này áp dụng cho mọi RPC trừ `GetStatus` bất kể vai trò), rồi nếu node không phải primary (`FAILED_PRECONDITION`). Kiểm tra sau khi khóa nên một lần promote hay tự hạ vai trò chạy đồng thời không lọt qua được; lệnh bị từ chối ở bước này không được lưu.
3. Kiểm tra `request_id` trong cùng khóa: đã xử lý với cùng nội dung thì trả lại kết quả cũ; khác nội dung thì `INVALID_ARGUMENT`.
4. Kiểm tra lệnh với dữ liệu hiện có, trong cùng khóa (sản phẩm đã có, chưa có, đủ tồn kho, nhập kho không làm tồn vượt giới hạn `BIGINT`). Lệnh bị từ chối chỉ lưu kết quả vào `processed_requests` rồi commit: không cấp `seq`, không tạo sự kiện.
5. Cấp `seq = last_issued_seq + 1` trong cùng khóa, nên rollback không tạo khoảng trống; `last_issued_seq` và `last_applied_seq` cùng tăng.
6. Áp dụng sự kiện bằng `EventApplier` (mục 3): dữ liệu nghiệp vụ (xuất kho vẫn dùng `UPDATE` có điều kiện `quantity >= số lượng xuất` làm lớp chặn cuối), `operation_log` (kèm `committed_at`), `processed_requests`; commit. Không ghi gì riêng cho từng đích. Trong transaction, phát tín hiệu `EventsCommitted` (package `core`, kèm `seq` vừa cấp); worker gửi nhận tín hiệu này sau khi commit (`@TransactionalEventListener(phase = AFTER_COMMIT)`), nên transaction bị rollback không đánh thức worker.

### Ba chính sách lan truyền

| Chính sách | Đích | Quy tắc |
|---|---|---|
| Ngay lập tức | S2 | Gửi ngay sau commit: các sự kiện liên tục sau con trỏ của S2. |
| Trễ n giây | S3 | Chỉ gửi phần đầu liên tục của các sự kiện sau con trỏ của S3 có `committed_at + n ≤ now`, so trên đồng hồ của chính node gửi; n là `delaySeconds` có hiệu lực tại sự kiện đó. Không lưu lịch gửi: sau khi khởi động lại, điều kiện được tính lại từ log. Sau promote, sự kiện primary mới nhận từ primary cũ có `committed_at` là lúc nó áp dụng, muộn hơn lúc commit gốc, nên S3 vẫn nhận trễ ít nhất n giây. |
| Theo lô n | S4 | Mỗi lô gồm đúng n sự kiện nghiệp vụ liên tục, bắt đầu ngay sau lô trước và kết thúc tại sự kiện nghiệp vụ thứ n; sự kiện hệ thống nằm trong khoảng đó đi cùng lô nhưng không tính vào n. n là `batchSize` có hiệu lực tại sự kiện nghiệp vụ đầu tiên của lô; `POLICY_CHANGE` nằm giữa một lô đang gom chỉ áp dụng từ lô sau. Khi batch đã được chọn và đang gửi, nội dung batch giữ nguyên dù policy đổi trong lúc transport đang xử lý lời gọi. Cả lô được gửi trong một lần gọi `ApplyEvents` và S4 áp dụng cả lô trong một transaction, nên S4 không bao giờ ở trạng thái nửa lô. Không xả lô theo thời gian. Biên lô tính từ `operation_log` và con trỏ của S4, nên retry luôn gửi lại đúng lô cũ. S4 bắt kịp hoặc replay cũng chỉ đến hết lô đầy đủ cuối cùng; phần lẻ tiếp tục chờ. |

`UpdatePolicy` được gửi tới primary và tạo sự kiện `POLICY_CHANGE`, nên mọi node có cùng cấu hình. Khi startup check chưa mở `StartupGate`, lời gọi trả `UNAVAILABLE` ngay sau khi khóa trạng thái node, không ghi sự kiện/yêu cầu đã xử lý hay phát `EventsCommitted`. Giá trị hợp lệ: `delaySeconds` 0..3600, `batchSize` 1..100; ngoài khoảng trả `INVALID_ARGUMENT`. `configurationVersion` tăng một sau mỗi cập nhật được chấp nhận; `admin_request_id` được lưu trong `processed_requests`, retry cùng ID và payload trả lại kết quả cũ, còn cùng ID với payload khác bị từ chối bằng `INVALID_ARGUMENT`. ID sai định dạng, loại policy không xác định và giá trị ngoài khoảng cũng trả `INVALID_ARGUMENT`; lỗi dữ liệu kết quả đã lưu sai định dạng là lỗi nội bộ (`INTERNAL`). Giá trị mới chỉ áp dụng cho sự kiện mới (tuyến S3) và từ lô kế tiếp (tuyến S4); batch đã được chọn và đang gửi giữ nguyên thành phần/kích thước cũ.

Khi giảm `delaySeconds` lúc hệ thống đang chạy, sự kiện mới có thể đủ hạn trước sự kiện cũ đang chờ. S3 vẫn chỉ gửi phần đầu dài nhất liên tục theo `seq` mà mọi sự kiện đều đủ hạn (`committed_at + delaySeconds ≤ now`). Vì vậy sự kiện mới đã đủ hạn không được vượt qua sự kiện cũ chưa đủ hạn; không bỏ qua `seq`.

**Tuyến lan truyền:**

- Mỗi replica giữ nguyên chính sách nhận: S2 ngay, S3 trễ n giây, S4 theo lô. Primary cũ sau khi quay lại nhận ngay.
- Primary gửi trực tiếp cho mọi node còn lại, trừ S4 khi S4 đang nhận qua S2.
- Nguồn của S4 được xác định khi promote, ghi trong `EPOCH_START` và cố định trong suốt epoch: là S2 nếu lúc promote S2 còn hoạt động (là replica hoặc chính là primary mới), ngược lại là primary mới. Ở epoch 1, nguồn của S4 là S2.
- Nguồn của S4 sập giữa epoch thì S4 chờ; nguồn không tự thay đổi.
- Khi trở thành nguồn của một replica (sau promote), node gọi `GetStatus` của replica đó và đặt con trỏ `= min(last_applied_seq, start_seq − 1)`, với `start_seq` là `seq` của `EPOCH_START` của epoch hiện tại. Nhờ vậy replica luôn nhận lại `EPOCH_START`: nếu nó đang giữ sự kiện của primary cũ tại `seq` đó (ghi đã mất), nội dung khác nhau sinh `CONFLICT` và node được phục hồi bằng replay thay vì lệch dữ liệu âm thầm. Việc đặt con trỏ này làm một lần cho mỗi đích trong một epoch: nguồn khởi động lại trong cùng epoch mà con trỏ đã `≥ start_seq` (đích đã ACK `EPOCH_START`) thì giữ nguyên con trỏ. Không hỏi được `GetStatus` thì thử lại theo backoff như khi gửi lỗi.

| Tình huống | Tuyến |
|---|---|
| Bình thường (S1 là primary) | S1 → S2 ngay; S1 → S3 trễ n giây; S2 → S4 theo lô |
| S2 được promote | S2 → S3 trễ n giây; S2 → S4 theo lô |
| S3 được promote, S2 còn hoạt động | S3 → S2 ngay; S2 → S4 theo lô |
| S3 được promote (S1, S2 sập) | S3 → S4 theo lô |
| S4 được promote (S1, S2 sập) | S4 → S3 trễ n giây |

Node quay lại sau khi đã có promote (S1, hoặc S2 khi không còn là nguồn của S4) nhận ngay từ primary.

### Áp dụng tại replica

1. Kiểm tra **epoch của bên gửi** (`EventBatch.epoch`): nhỏ hơn epoch node đang biết thì từ chối cả lô (`STALE_EPOCH`); lớn hơn thì node ghi nhận epoch mới. Sự kiện bên trong lô có thể thuộc epoch cũ (lịch sử trước promote) và vẫn hợp lệ. Lô sai định dạng trả `INVALID_ARGUMENT`, không đổi trạng thái: lô rỗng, `seq` không liên tục tăng dần, trùng `event_id` trong lô, epoch của một sự kiện lớn hơn epoch của bên gửi hoặc giảm dần theo `seq`.
2. Khóa `node_state`, so `seq` của sự kiện với tiến độ hiện tại:
   - đã có: `DUPLICATE`, hoặc `CONFLICT` nếu nội dung khác (so sánh trực tiếp các trường của sự kiện); `CONFLICT` đưa node sang `QUARANTINED`;
   - nhảy cóc: `GAP_DETECTED`, trạng thái không đổi;
   - lô có cả phần đã có và phần mới: so từng sự kiện đã có; có một sự kiện khác nội dung thì trả `CONFLICT` cho cả lô và không áp dụng gì; còn lại bỏ qua phần đã có, áp dụng phần mới và trả `APPLIED`; cả lô đều đã có thì `DUPLICATE`;
   - đúng thứ tự: áp dụng nghiệp vụ, ghi log (`committed_at` theo đồng hồ của replica) và `processed_requests`, tăng `last_applied_seq`. Node là nguồn của S4 không ghi gì thêm: worker tuyến S4 đọc thẳng `operation_log` của node theo con trỏ của S4;
   - dữ liệu đã lệch nguồn cũng trả `CONFLICT` cho cả lô, không áp dụng gì và đưa node sang `QUARANTINED`: một sự kiện mới mang `event_id` đã có ở `seq` khác, hoặc không áp dụng được vào dữ liệu hiện có (mục 3, "Định dạng JSON"). Trường hợp sau làm rollback cả lô, rồi `QUARANTINED` được ghi trong một transaction riêng.
3. Trong transaction, phát `EventsCommitted` (kèm `seq` cuối vừa áp dụng) như ở "Ghi tại primary", để worker của các đích mà node này là nguồn (tuyến S4 khi node là S2) được đánh thức sau commit. Commit, rồi trả `ApplyReply` kèm `last_applied_seq` hiện tại.

Replica chuyển tiếp nguyên vẹn `event_id` và `(epoch, seq)` gốc. Mọi node lưu đầy đủ operation log và `processed_requests`, nên node nào được promote cũng giữ được khả năng chống trùng request.

### Giao nhận và retry

- At-least-once kết hợp áp dụng idempotent; không có exactly-once. `event_id` giữ nguyên qua mọi lần retry; thứ tự áp dụng là thứ tự `seq`, không theo timestamp.
- Worker gửi được đánh thức bằng tín hiệu trong JVM sau mỗi commit (`EventsCommitted`, mục "Ghi tại primary"), kèm polling dự phòng mỗi 500 ms. Mỗi đích có luồng gửi riêng, nên một đích chậm hoặc không tới được (chờ hết deadline) không làm trễ đích khác. Tuyến S2, S3: mỗi lần gọi `ApplyEvents` gửi tối đa 100 sự kiện liên tục; worker tự cắt phần chính sách chọn về giới hạn này. Tuyến S4: mỗi lần gọi là đúng một lô; khi có sự kiện hệ thống xen giữa, lô có thể vượt 100 sự kiện.
- Chỉ `APPLIED` hoặc `DUPLICATE` mới là ACK; gRPC `OK` không đồng nghĩa với đã áp dụng. ACK cộng dồn chỉ là dời con trỏ: `replication_progress.last_acked_seq = min(last_applied_seq trong phản hồi, seq lớn nhất vừa gửi)`.
- Khi timeout hoặc `UNAVAILABLE`: không dời con trỏ, retry với exponential backoff (bắt đầu 500 ms, nhân đôi, tối đa 30 giây, jitter ±20%). Nhịp thử lại chỉ do worker quyết định: gửi lỗi `UNAVAILABLE` thì transport reset backoff kết nối lại của channel gRPC tới đích đó, nên đích sống lại được gửi ngay ở lần thử kế tiếp thay vì chờ backoff riêng của gRPC (tới khoảng 120 giây). Trạng thái retry lưu trong `replication_progress`. Node gửi crash giữa lúc gửi thì khởi động lại gửi tiếp từ con trỏ; bên nhận áp dụng idempotent nên không trùng. Sự kiện mới (`EventsCommitted`) và polling chỉ đánh thức worker, không rút ngắn backoff: đích có `next_retry_at` chưa tới vẫn được bỏ qua cho tới hạn (quyết định 19). Gửi thành công thì xóa `retry_count`, `next_retry_at`.
- **Lấy bù do bên gửi chủ động.** Nhận `GAP_DETECTED` thì bên gửi đặt con trỏ về `last_applied_seq` mà bên nhận báo và gửi tiếp; `operation_log` giữ vĩnh viễn nên luôn còn dữ liệu để gửi lại, kể cả khi tiến độ bên nhận thấp hơn phần đã ACK (bên nhận bị lùi). Replica khởi động lại cũng được bắt kịp theo cách này, không tự kéo. `FetchEvents` chỉ dùng để replay toàn bộ khi phục hồi (mục 6).
- Bên gửi đang rảnh (con trỏ đã bằng tiến độ của chính nó) hỏi `GetStatus` của đích mỗi 5 giây; đích `READY` có `last_applied_seq` nhỏ hơn con trỏ (bị lùi, ví dụ khôi phục từ bản sao lưu) thì con trỏ được đặt về giá trị đó và gửi bù ngay, không chờ lệnh ghi mới.
- Nhận `CONFLICT`: bên gửi ngừng gửi cho node đó và ghi log lỗi; node nhận đã chuyển sang `QUARANTINED`. Trong lúc dừng, bên gửi hỏi `GetStatus` của node đó mỗi 5 giây; khi node về `READY` sau replay, con trỏ được đặt bằng `last_applied_seq` của node và gửi tiếp.
- Nhận `STALE_EPOCH`: bên gửi thuộc epoch cũ; nếu là primary thì tự chuyển sang replica (mục 6). Cho tới khi chuyển xong, đích đó được thử lại theo backoff như khi gửi lỗi. Thấy epoch cao hơn qua `GetStatus` hoặc `FetchEvents` cũng báo để node tự chuyển như vậy; nếu thấy qua `GetStatus` lúc đặt con trỏ đầu epoch thì đích đó cũng được thử lại theo backoff.

## 5. Giao thức

Nguồn chuẩn: [`inventory.proto`](../contracts/src/main/proto/inventory.proto), package `inventory.v1`. Các trường không còn dùng (`event_hash`, `snapshot_required`, `CommandRequest.voucher_no`, `PolicyUpdateRequest.route_id`) được đánh dấu `reserved`. Hợp đồng hiện tại là bản v2 nhưng vẫn giữ package `inventory.v1`: chưa có client nào ngoài repo, nên trường bị bỏ được `reserved` thay vì đổi tên package.

| Service | RPC | Mục đích | Cần token |
|---|---|---|---|
| `InventoryService` | `ExecuteCommand` | Tạo sản phẩm, nhập, xuất; chỉ primary nhận | Không |
| | `GetInventory`, `ListInventory` | Tồn kho một sản phẩm hoặc toàn bộ, ở mọi node, kèm `node_id`, `epoch`, `last_applied_seq` | Không |
| `ReplicationService` | `ApplyEvents` | Gửi các sự kiện liên tục (tối đa 100; tuyến S4 là nguyên một lô) kèm epoch của bên gửi; trả `ApplyCode` và `last_applied_seq` | Có |
| | `FetchEvents` | Lấy các sự kiện sau `after_seq`, `limit` 1..500; dùng khi replay để phục hồi | Có |
| `NodeService` | `GetStatus` | Vai trò, epoch, tiến độ, trạng thái node, cùng `delay_seconds` và `batch_size` đang có hiệu lực trên node (chỉ để hiển thị) | Không |
| | `UpdatePolicy` | Đổi `delaySeconds` hoặc `batchSize`; tạo `POLICY_CHANGE` | Có |
| | `Promote` | Đưa node lên primary; nhận `expected_epoch`, trả `new_epoch`, `start_seq`, nguồn của S4 | Có |

**Xác thực:** token dùng chung trong metadata `authorization: Bearer <token>`, đọc từ biến môi trường `CLUSTER_TOKEN`, kiểm tra bằng `ServerInterceptor` trên các RPC cột "Cần token" ghi "Có"; thiếu token, sai token hoặc không có tiền tố `Bearer ` thì trả `UNAUTHENTICATED` và service không chạy. Node gửi token khi gọi mọi RPC tới peer; CLI gửi token trong mọi lệnh.

- `CLUSTER_TOKEN` chưa đặt thì dùng giá trị mặc định `local_only_change_me` (trong `application.yml`, `run-local.ps1`, `run-node.ps1` và CLI), chỉ dùng cho cụm cục bộ. Node chạy với giá trị mặc định thì ghi cảnh báo khi khởi động. Triển khai thật phải đặt cùng một giá trị ở cả 4 node và máy chạy CLI.
- Node không khởi động khi token nhận được rỗng (chỉ xảy ra khi chạy thẳng `java -jar` với biến rỗng hoặc `--cluster.auth.token=`; script và CLI coi biến rỗng như chưa đặt) hoặc chứa ký tự ngoài ASCII in được (0x20–0x7E), vì header gRPC không mang được ký tự đó. CLI gặp token như vậy thì lệnh gọi node trả `INVALID_ARGUMENT`, các lệnh không gọi node (`help`) vẫn chạy.
- Interceptor chạy trước service, nên node `QUARANTINED` hoặc `RESTORING` nhận RPC cần token mà thiếu hoặc sai token thì trả `UNAUTHENTICATED`, không phải `UNAVAILABLE`.

| Mã gRPC | Khi nào |
|---|---|
| `INVALID_ARGUMENT` | Request sai định dạng (lệnh ghi: xem "Lệnh ghi" bên dưới); giá trị chính sách ngoài khoảng cho phép; `request_id` dùng lại với nội dung khác; lô `ApplyEvents` sai định dạng (mục 4, "Áp dụng tại replica") |
| `NOT_FOUND` | Nhập, xuất hoặc truy vấn sản phẩm chưa có |
| `ALREADY_EXISTS` | Tạo sản phẩm đã có |
| `FAILED_PRECONDITION` | Không đủ tồn kho; nhập kho làm tồn vượt giới hạn; node không phải primary; `ApplyEvents` tới node đang là primary khi epoch bên gửi không cũ hơn epoch của node; `FetchEvents` có epoch mới hơn epoch của node trả lời (node đó là primary cũ); điều kiện promote không thỏa |
| `UNAUTHENTICATED` | Thiếu hoặc sai token trên RPC cần token; được kiểm trước mọi mã khác, kể cả `UNAVAILABLE` |
| `UNAVAILABLE` | Không kết nối được peer; cơ sở dữ liệu của node không khả dụng (chờ tối đa `DB_CONNECTION_TIMEOUT_MS`, mặc định 2000 ms); node đang `QUARANTINED` hoặc `RESTORING` (trừ `GetStatus`) |
| `DEADLINE_EXCEEDED` | Hết thời gian chờ |

| `ApplyCode` | Nghĩa |
|---|---|
| `APPLIED` | Đã áp dụng (phần đầu lô đã có cùng nội dung thì được bỏ qua) |
| `DUPLICATE` | Cả lô đã có, cùng nội dung; tính là ACK |
| `CONFLICT` | Có `seq` đã có nhưng nội dung khác, hoặc dữ liệu bên nhận đã lệch nguồn (`event_id` đã có ở `seq` khác, sự kiện không áp dụng được vào dữ liệu hiện có); không áp dụng sự kiện nào của lô, bên nhận chuyển sang `QUARANTINED` |
| `GAP_DETECTED` | Thiếu sự kiện phía trước; bên gửi gửi lại từ `last_applied_seq + 1` |
| `STALE_EPOCH` | Bên gửi thuộc epoch cũ |

**Lệnh ghi (`ExecuteCommand`):**

- Request sai định dạng trả `INVALID_ARGUMENT`, được kiểm trước khi khóa và không được lưu: `request_id` không phải UUID dạng chuẩn 8-4-4-4-12 hex; `operation` không phải `CREATE_PRODUCT`, `STOCK_IN`, `STOCK_OUT`; `product_code` (và với tạo sản phẩm là `product_name`, `unit`) rỗng hoặc chỉ có khoảng trắng; nhập, xuất có `quantity ≤ 0`; có trường không thuộc thao tác (ví dụ `product_name` khi nhập kho, `quantity` khi tạo sản phẩm); `product_code` dài quá 64, `product_name` quá 200, `unit` quá 32 ký tự (đếm theo code point như `VARCHAR` của PostgreSQL); chuỗi chứa ký tự U+0000 (PostgreSQL không lưu được). `GetInventory` kiểm `product_code` theo cùng quy tắc.
- Lệnh thành công trả `CommandReply` với `committed = true`. Lệnh bị từ chối khi kiểm tra với dữ liệu (`ALREADY_EXISTS`, `NOT_FOUND`, `FAILED_PRECONDITION` khi không đủ tồn kho hoặc nhập kho làm tồn vượt giới hạn) trả lỗi gRPC với mã đó, sau khi kết quả đã được commit vào `processed_requests`. `CommandReply` không dùng `committed = false`.

**Idempotency phía client:** mỗi lệnh kèm `request_id`; gửi lại cùng `request_id` nhận lại kết quả đã lưu, kể cả lệnh bị từ chối khi kiểm tra với dữ liệu. Request sai định dạng và lệnh gửi tới node không phải primary không được lưu, nên gửi lại sẽ được xét lại từ đầu. Kết quả từ chối không có sự kiện nên chỉ nằm ở primary đã xử lý: sau promote, gửi lại lệnh đó tới primary mới được xét lại với dữ liệu lúc đó và có thể thành công (mục 8); lệnh đã thành công thì vẫn được nhận ra nhờ `processed_requests` đi cùng sự kiện (T23).

**Deadline:** `GetStatus` 3 giây; mọi RPC còn lại (`ExecuteCommand`, `GetInventory`, `ListInventory`, `ApplyEvents`, `FetchEvents`, `UpdatePolicy`, `Promote`) 5 giây.

**Log:** mỗi node mang nhãn `[inventory-node-Sx]`. Log replication có `node_id`, `epoch`, dải `seq`, `event_id`, `request_id`, `retry_count`.

## 6. Sự cố và phục hồi

| Sự cố | Xử lý |
|---|---|
| Timeout hoặc mất ACK | Bên nhận có thể đã commit; retry với cùng `event_id`, áp dụng idempotent nên không nhân đôi. |
| S3 hoặc S4 sập | Hệ thống chạy bình thường; sự kiện cho node đó vẫn nằm trong `operation_log`, con trỏ của node đứng yên. Khi node quay lại, nguồn gửi tiếp từ con trỏ. |
| S2 sập | Primary vẫn nhận ghi; S3 vẫn được cập nhật. S4 dừng nhận cho đến khi S2 quay lại. |
| Primary crash, dữ liệu còn nguyên, chưa promote | Khởi động lại; worker gửi tiếp từ con trỏ của từng đích. |
| Chỉ S1 sập | Promote thủ công node mới nhất trong S2, S3, S4. |
| S1 và S2 cùng sập | Promote thủ công node mới nhất trong S3, S4. |
| Primary cũ quay lại sau khi đã promote | Tự chuyển thành replica, liệt kê cập nhật đã mất, đồng bộ lại. |
| Primary mất cơ sở dữ liệu rồi khởi động lại | Không tự làm primary với `seq` 0 (mục "Khởi động an toàn"); vào `REPLICA` + `RESTORING`, replay sau khi người vận hành đã promote node khác. |
| Dữ liệu replica bị tổn hại | Cách ly và phục hồi bằng replay. |

### Promote

Người vận hành chạy lệnh `promote` của CLI sau khi xác nhận primary đã sập. CLI làm bước 1, 2 và 5; node ứng viên kiểm tra lại bước 1, 2 rồi làm bước 3, 4 khi nhận `NodeService.Promote`.

1. **Kiểm tra an toàn:** còn primary đang phục vụ thì từ chối promote. Primary đang phục vụ là node trả lời `GetStatus` với `role = PRIMARY`, trạng thái `READY` và epoch không thấp hơn epoch của node nào trả lời. Primary ở `QUARANTINED`, `RESTORING` hoặc có epoch thấp hơn không chặn promote: nó không nhận ghi, không gửi sự kiện, và epoch mới sẽ loại nó (quyết định 20).
2. **Chọn ứng viên:** trong các node `REPLICA` đang `READY`, chọn node có `(epoch, last_applied_seq)` cao nhất. Bằng nhau thì ưu tiên S2, rồi S3, rồi S4. Node `PRIMARY` cũ không còn phục vụ không phải ứng viên (nó không nhận `Promote`); nếu nó có tiến độ cao hơn thì sự kiện của nó bị bỏ lại và CLI in cảnh báo. Ứng viên tự kiểm tra lại bằng `GetStatus` các peer và trả `FAILED_PRECONDITION` nếu có peer `REPLICA` đang `READY` với `(epoch, last_applied_seq)` cao hơn, nên gọi `Promote` thẳng vào node cũ hơn ít khi làm mất lịch sử; peer `PRIMARY` cũ hoặc peer không `READY` ở phía trước chỉ được ghi cảnh báo. Kiểm tra này chạy trước transaction của bước 3 và bỏ qua peer không trả lời; epoch `mod 4` và epoch cao hơn thắng mới là rào chắn cuối.
3. **Fencing bằng epoch và chuyển vai trò, trong một transaction:** ứng viên chọn epoch mới là số nhỏ nhất lớn hơn mọi epoch nó biết (của chính nó và của các peer trả lời `GetStatus`) và có `epoch mod 4` bằng số thứ tự của node (S1 = 1, S2 = 2, S3 = 3, S4 = 0), nên hai node không bao giờ dùng chung một epoch. Ứng viên đặt `role = PRIMARY`, epoch mới, `last_issued_seq = last_applied_seq`, rồi mới cấp `start_seq = last_applied_seq + 1` cho sự kiện `EPOCH_START` (epoch, node, nguồn của S4) và áp dụng nó như mọi sự kiện. Mọi RPC ghi và RPC replication kiểm tra epoch: lệnh ghi tới node không còn là primary trả `FAILED_PRECONDITION`, lô từ bên gửi có epoch cũ trả `STALE_EPOCH`.
4. **Nhận ghi:** sau khi commit, ứng viên nhận ghi với `seq` tiếp nối. Mỗi nguồn của epoch mới hỏi `GetStatus` các replica mình phụ trách rồi gửi tiếp (mục 4, tuyến lan truyền).
5. **Báo cáo:** in primary mới, epoch mới, `start_seq` và `seq` cao nhất của từng node.

Phải chọn node mới nhất vì chỉ node đó giữ được nhiều lịch sử nhất. Ví dụ S1 ở `seq` 105, S2 ở 104, S3 ở 100: promote S3 sẽ ghi đè các cập nhật 101–104 mà S2 đã có; promote S2 chỉ mất cập nhật 105, vốn chưa đến được node nào.

### Khởi động an toàn

Node vừa khởi động chưa nhận ghi hay sự kiện cho tới khi kiểm tra xong: `ExecuteCommand`, `ApplyEvents`, `FetchEvents`, `UpdatePolicy`, `Promote` trả `UNAVAILABLE`; `GetStatus` vẫn trả lời. Node cũng không gửi sự kiện đi (không có đích nào), kể cả khi đã lưu `PRIMARY`: primary cũ chưa đối chiếu epoch với peer có thể đẩy sự kiện của epoch đã bị thay cho replica chưa biết epoch mới. Cờ "đang kiểm tra" chỉ giữ trong bộ nhớ, không lưu vào `node_state`: mỗi lần tiến trình khởi động là kiểm tra lại từ đầu, nên crash giữa chừng không để lại cờ cũ.

1. **Cơ sở dữ liệu mới với `NODE_ROLE = PRIMARY`:** chỉ làm primary khi mọi peer trả lời `GetStatus` và đều có `last_applied_seq = 0` (cụm mới tinh). Chưa liên lạc được đủ peer thì chờ và thử lại. Có peer đã có dữ liệu thì node vào `REPLICA` + `RESTORING` và replay sau khi có primary (mục "Phục hồi dữ liệu").
2. **Node đã lưu `role = PRIMARY` khởi động lại:** hỏi `GetStatus` các peer. Có peer báo epoch lớn hơn epoch của node thì chuyển sang `REPLICA` và làm theo mục "Primary cũ quay lại". Không có thì tiếp tục làm primary; nếu còn node khác lưu `PRIMARY` với epoch nhỏ hơn, node đó tự hạ khi thấy epoch này (kể cả khi hai node khởi động cùng lúc). Chưa liên lạc được peer nào thì chờ và thử lại.
3. **Replica:** như mục "Kích hoạt và tiếp tục replay".

Integration test chạy một node không có peer tắt bước kiểm tra này bằng cấu hình (mặc định bật); test riêng của bước kiểm tra thì bật lại.

### Primary cũ quay lại

1. Khi khởi động, node làm theo mục "Khởi động an toàn" bước 2 và không nhận ghi. Primary đang chạy mà nhận `STALE_EPOCH` hoặc thấy epoch cao hơn cũng tự chuyển ngay (trường hợp chỉ mất mạng trong lúc promote).
2. Các sự kiện của node có `seq ≥ start_seq` của epoch kế tiếp sau epoch của node trong `epoch_history` của primary mới bị loại bỏ, ghi log và in ra như **danh sách cập nhật đã mất**.
3. Node xóa dữ liệu, replay từ primary mới, rồi nhận theo chính sách "ngay lập tức".

### Phục hồi dữ liệu

| Tình huống | Phát hiện | Phục hồi |
|---|---|---|
| Mất cơ sở dữ liệu của replica | Node khởi động với `last_applied_seq = 0`, giống một node mới | Tạo cơ sở dữ liệu mới (Flyway), rồi replay toàn bộ operation log từ primary qua `FetchEvents` theo các bước bên dưới |
| Dữ liệu replica bị sửa sai | Kiểm tra bất biến khi khởi động và mỗi 30 giây: tồn kho = tổng nhập − tổng xuất, và không âm | Cách ly node, xóa dữ liệu, replay toàn bộ log, kiểm tra lại |
| Crash hoặc mất mạng | Bên nhận trả `GAP_DETECTED` hoặc nguồn chưa nhận được ACK | Nguồn gửi lại từ `last_applied_seq + 1` |

Replay giữ chính sách nhận của từng node: nguồn trả cho `FetchEvents` đúng phần mà chính sách của node yêu cầu chọn (như khi gửi); node chưa có chính sách thì không nhận gì. Chính sách được áp dụng lặp trên phần còn lại của trang, nên mọi lô S4 đầy đủ trong trang đều được trả. Khi chính sách giữ lại một phần, `high_watermark_seq` là `seq` cuối được trả (hoặc `after_seq`); riêng khi trang đã đủ `limit` và có sự kiện được trả, phần bị giữ có thể nối tiếp sau trang, nên `high_watermark_seq` là tiến độ của node để node yêu cầu hỏi tiếp. Riêng S4, replay chỉ đến hết lô đầy đủ cuối cùng; phần lẻ tiếp tục chờ theo chính sách lô. Riêng S3, replay vẫn giữ độ trễ (FR-04): `FetchEvents` gửi S3 chỉ trả các sự kiện có `committed_at + n ≤ now` theo đồng hồ của nguồn, với n là `delaySeconds` có hiệu lực tại sự kiện đó; phần chưa đủ hạn được nguồn gửi tiếp như bình thường khi đến hạn.

**Kích hoạt và tiếp tục replay:**

1. Replica khởi động với `last_applied_seq = 0` tự vào `RESTORING` (không chặn khởi động tiến trình để `GetStatus` vẫn trả `RESTORING`), hỏi `GetStatus` các peer cho tới khi tìm được primary đang phục vụ (`PRIMARY`, `READY`, `epoch ≥ epoch` của node), rồi replay qua `FetchEvents`. Node có cơ sở dữ liệu mới với `NODE_ROLE = PRIMARY` làm theo mục "Khởi động an toàn". Primary không tự replay.
2. Bắt đầu phục hồi (cả khi bị cách ly `QUARANTINED` liên lạc được primary): trong cùng một transaction, xóa dữ liệu của các bảng `processed_requests`, `operation_log`, `stock_in`, `stock_out`, `inventory`, `products`, `replication_progress` (con trỏ của các đích mà node này làm nguồn; sau phục hồi hỏi lại `GetStatus`) và `epoch_history` (theo thứ tự khóa ngoại; `outbox` và `replication_batch` đã bỏ ở V3), giữ nguyên `epoch` trong `node_state`, đặt `role = REPLICA`, `last_issued_seq = 0`, `last_applied_seq = 0` và `status = RESTORING`.
3. Mỗi lô `FetchEvents` được áp dụng như tại replica (mục 4): theo thứ tự `seq`, trong transaction, tăng `last_applied_seq`.
4. Replay bị gián đoạn (crash, mất kết nối tới primary): node khởi động lại vẫn ở `RESTORING` và tiếp tục từ `last_applied_seq + 1`. Dữ liệu đã replay là một tiền tố hợp lệ của lịch sử nên không cần xóa lại.
5. Replay xong và kiểm tra bất biến đạt thì về `READY`; từ đó nguồn gửi tiếp như bình thường.

**Trạng thái node:**

| Trạng thái | Khi nào | Phục vụ đọc | Được làm ứng viên promote |
|---|---|---|---|
| `READY` | Hoạt động bình thường | Có (dữ liệu có thể chưa mới nhất) | Có |
| `QUARANTINED` | Kiểm tra bất biến thất bại, nhận `CONFLICT`, hoặc primary cũ tự hạ thành replica khi khởi động hoặc khi đang chạy mà thấy epoch cao hơn (mục "Khởi động an toàn", "Primary cũ quay lại") | Không (`UNAVAILABLE`) | Không |
| `RESTORING` | Đang xóa dữ liệu và replay; lưu bền trong `node_state` | Không (`UNAVAILABLE`) | Không |

Chuyển trạng thái: `READY → QUARANTINED → RESTORING → READY`. Replica ở `QUARANTINED` tự chuyển sang `RESTORING` và replay khi liên lạc được primary; primary ở `QUARANTINED` không tự replay (không có nguồn), người vận hành promote node khác. Node chỉ về `READY` khi replay xong và kiểm tra bất biến đạt; thất bại thì quay lại `QUARANTINED`. `GetStatus` luôn trả lời ở mọi trạng thái để người vận hành và CLI biết trạng thái node.

## 7. Quyết định kỹ thuật

Quyết định mới được bổ sung vào bảng này qua Pull Request.

| # | Quyết định | Lý do và đánh đổi |
|---|---|---|
| 1 | Java 21, Spring Boot non-web, gRPC/Protobuf, Spring JDBC + Flyway; mỗi node một PostgreSQL | Hợp đồng rõ ràng, làm song song được. Không chọn RMI (phụ thuộc Java serialization), TCP thuần (tự xây framing), REST (ngoài phạm vi), Kafka (thay mất phần replication cần tự làm) |
| 2 | Một node ghi; trả kết quả sau commit cục bộ; không chờ ACK replica; at-least-once + áp dụng idempotent | Đúng đề bài. Replica có thể trả dữ liệu cũ; không có nhất quán mạnh |
| 3 | Promote thủ công node mới nhất, fencing bằng epoch cấp riêng theo node (`epoch mod 4` = số thứ tự node, giống số ballot của Paxos); không failover tự động | Không có hai lịch sử song song: hai node không dùng chung epoch, replica từ chối epoch cũ, ghi mà primary cũ nhận khi bị cô lập bị loại bỏ. Đổi lại hệ thống ngừng nhận ghi từ lúc primary sập đến khi promote |
| 4 | Một mã nguồn cho 4 node trên một máy và 4 máy vật lý; địa chỉ peer lấy từ cấu hình | Triển khai vật lý cần kiểm tra bind IP, firewall, cấu hình peer |
| 5 | Phục hồi bằng replay operation log, không snapshot | Đủ cho khối lượng dữ liệu đồ án; operation log giữ vĩnh viễn trên mọi node |
| 6 | Phiên bản chỉ khai báo trong `pom.xml` và Maven Wrapper, thư viện có trong BOM không ghi version riêng; không nâng Spring Boot, gRPC, Protobuf trong dự án; không dùng Lombok; định dạng theo `.editorconfig` | Mọi máy và CI build cùng một bộ phiên bản |
| 7 | Xác thực RPC nội bộ bằng token dùng chung, không mTLS | Không phải quản lý chứng chỉ, không đổi `.proto`. Token truyền plaintext nên chỉ triển khai trong LAN tin cậy |
| 8 | JVM node do script khởi động dùng `-XX:TieredStopAtLevel=1 -XX:+UseSerialGC -Xms64m -Xmx256m -Dlogging.charset.console=UTF-8 -Dstdout.encoding=UTF-8 -Dstderr.encoding=UTF-8`; test và CI giữ mặc định | Cụm khởi động nhanh gấp khoảng hai lần; hiệu năng đỉnh thấp hơn, không ảnh hưởng ở quy mô đồ án. Đầu ra UTF-8 để tiếng Việt trong log đọc được: log đi qua Logback, Spring Boot mã hóa theo `logging.charset.console`, mặc định là bảng mã của console nếu có (Windows: bảng mã hệ thống, ví dụ `windows-1258`, nên `run-node.ps1` in sai chữ), không có console thì theo `Charset.defaultCharset()` (UTF-8 trên JDK 21, nên `logs\sN.log` của `run-local.ps1` đã là UTF-8). `stdout.encoding`, `stderr.encoding` chỉ áp dụng cho chữ in ngoài Logback (mặc định cũng là bảng mã hệ thống) |
| 9 | Có hai client: CLI (đường chính, các kịch bản nghiệm thu chạy bằng CLI) và cửa sổ desktop JavaFX (`desktop-ui`) để demo; không làm TLS. Chỉ hỗ trợ Windows: script PowerShell, PostgreSQL cài trực tiếp, không dùng Docker | Cửa sổ desktop cho người không quen terminal. Chế độ cụm (máy người trình bày) thấy 4 node cạnh nhau và ghi qua primary; chế độ node (`UI_MODE=node`, `LOCAL_NODE`, mở bằng `run-node.ps1 -Ui`) chỉ xem node của máy đó, không có nút ghi hay Promote, nên khi chạy 4 máy mỗi máy tự hiện dữ liệu của chính nó. Cửa sổ không có nút tạo từng sản phẩm: lần nhập kho đầu của một sản phẩm trong danh mục mẫu tự gửi thêm lệnh tạo (thành hai sự kiện, cùng tính vào lô S4); nút "Nạp sản phẩm mẫu" làm việc đó cho cả danh mục qua primary. Nhật ký lan truyền đọc từ file log của node (`NODE_LOG_DIR`), không qua gRPC: cửa sổ nhận ra đúng hai dòng log INFO `APPLIED source=… seq=a..b applied_count=…` (bên nhận) và `acked destination=… code=… seq=a..b` (bên gửi) của package `replication`, nên đổi câu chữ hai dòng này phải sửa `ReplicationLogParser` cùng lúc; dòng khác bị bỏ qua. Cửa sổ chỉ gọi lại các RPC sẵn có; thay đổi duy nhất ở hợp đồng là hai trường chỉ-đọc `delay_seconds` và `batch_size` trong `NodeStatusReply` để hiển thị chính sách, không đổi schema hay hành vi node. Cả nhóm dùng Windows nên chỉ bảo trì một bộ script. CI vẫn build trên Linux bằng Maven Wrapper. Đổi lại: thêm OpenJFX (không có trong BOM Spring Boot nên ghi version riêng) và một bản sao nhỏ của logic chọn primary và chọn ứng viên promote của CLI; cửa sổ không có test giao diện tự động |
| 10 | Tuyến lan truyền xác định khi promote và cố định trong epoch; primary thấy epoch cao hơn thì tự hạ vai trò | Mọi node biết cùng một tuyến, không đổi qua lại. Nguồn của S4 sập thì S4 phải chờ |
| 11 | Đổi chính sách và bắt đầu epoch là sự kiện hệ thống trong operation log, không tính vào n của lô S4 | Một cơ chế nhân bản cho cả dữ liệu và cấu hình; logic chia lô phải bỏ qua sự kiện hệ thống |
| 12 | ACK cộng dồn theo `last_applied_seq`; con trỏ trong `replication_progress` là nguồn sự thật | Mất một ACK không gây gửi lại kéo dài; ghi nhận ACK chỉ là cập nhật một dòng |
| 13 | Kiểm tra epoch theo bên gửi (`EventBatch.epoch`), không theo từng sự kiện | Replica nhận đủ lịch sử trước promote từ nguồn mới; primary cũ bị chặn ngay ở mức lô |
| 14 | Lấy bù do bên gửi chủ động: đặt con trỏ về `last_applied_seq` mà bên nhận báo; nguồn mới hỏi `GetStatus` để đặt con trỏ; `FetchEvents` chỉ dùng để replay khi phục hồi | Một cơ chế lấy bù duy nhất. `operation_log` giữ vĩnh viễn nên luôn gửi lại được, kể cả khi bên nhận bị lùi tiến độ |
| 15 | Lô S4 gửi nguyên lô trong một lần gọi `ApplyEvents` và áp dụng trong một transaction; giới hạn 100 sự kiện mỗi lần gọi chỉ áp dụng cho tuyến S2, S3 | S4 không bao giờ ở trạng thái nửa lô, retry đơn giản. Một lần gọi có thể vượt 100 sự kiện khi có sự kiện hệ thống xen giữa; sự kiện nhỏ nên không đáng kể |
| 16 | Replica có `last_applied_seq = 0` tự replay trước khi `READY`; `RESTORING` lưu bền, replay bị gián đoạn tiếp tục từ `last_applied_seq + 1` | Node mất dữ liệu được dựng lại bằng `FetchEvents` trước khi nhận sự kiện mới, thay vì chờ nguồn gửi lại toàn bộ lịch sử. Replay nhiều lần không trùng vì áp dụng theo `seq` trong transaction. Node chờ ở `RESTORING` khi chưa liên lạc được primary |
| 17 | Gửi theo con trỏ của từng đích trên `operation_log` (log shipping), không dùng outbox từng sự kiện | Cùng mô hình replication log của PostgreSQL (LSN), Kafka (offset) và Raft (`nextIndex`); khớp giao thức ghi từ xa dựa trên bản chính và khôi phục theo nhật trình thao tác. Ít bảng, đổi nguồn chỉ là đặt lại con trỏ, crash không để lại trạng thái treo. Đổi lại: độ trễ S3 và biên lô S4 phải tính từ log thay vì lưu sẵn, cần cột `committed_at` |
| 18 | Không dùng bỏ phiếu đa số. Thay vào đó: node khởi động lại với `role = PRIMARY` tự hạ khi có peer báo epoch lớn hơn; node có cơ sở dữ liệu mới chỉ làm primary khi mọi peer đều ở `seq` 0; replica ở `QUARANTINED` tự replay | Giống failover thủ công của PostgreSQL: primary cũ không tự quay lại, node trống không tự làm primary (Patroni, Kafka cũng chặn). So epoch cho kết quả xác định cả khi nhiều node cùng khởi động. Bỏ phiếu đa số (Raft) cần 3/4 node nên không promote được khi S1 và S2 cùng sập (T14), cần thêm lưu phiếu, heartbeat, lease và đổi `.proto`. Đổi lại: primary cũ chỉ mất mạng vẫn có thể nhận ghi trong lúc bị cô lập (được liệt kê là đã mất); khởi tạo cụm mới phải bật đủ 4 node; trường hợp epoch chưa ai biết ở mục 8 |
| 19 | Có sự kiện mới không làm thử lại ngay đích đang chờ backoff; chỉ gửi thành công mới xóa backoff | Lỗi timeout, `UNAVAILABLE` nằm ở đích, sự kiện mới không làm đích sống lại. Lần thử sớm vẫn phải gửi lại từ con trỏ nên không gửi được gì khác, chỉ thêm lời gọi hỏng, WARN và giữ luồng của đích tới hết deadline. Không ảnh hưởng S3 (hạn tính theo `committed_at`) và S4 (retry không tính là cập nhật, FR-05). Đổi lại: đích sống lại có thể chờ tới mức trần backoff (30 giây, cộng jitter) mới bắt kịp |
| 20 | Promote bị chặn bởi primary đang phục vụ (`PRIMARY`, `READY`, epoch cao nhất trong các node trả lời), không phải bởi vai trò lưu trong cơ sở dữ liệu; node ứng viên tự kiểm tra lại độ mới của peer `REPLICA` đang `READY` | Điều kiện an toàn là node còn nhận ghi được hay không. Primary `QUARANTINED` trả `UNAVAILABLE` và không gửi sự kiện, nên không có gì để bảo vệ; chặn promote vì nó thì cụm kẹt vì chỉ người vận hành mới thoát được. Epoch mới là rào chắn: node cũ bị loại khi quay lại (quyết định 18). Không đổi `.proto` hay schema. Đổi lại: thêm một điều kiện phải kiểm ở cả CLI lẫn node; primary bị cô lập vẫn giữ `role = PRIMARY` với epoch cũ tới khi thấy epoch cao hơn (qua `STALE_EPOCH`, `GetStatus`, `FetchEvents` hoặc `ApplyEvents`) hoặc tới khi khởi động lại; primary đang kiểm tra lúc khởi động báo `READY` (cổng khởi động nằm trong bộ nhớ, `GetStatus` trả trạng thái đã lưu) nên tạm chặn promote (hướng thận trọng); primary `QUARANTINED` có `last_applied_seq` cao hơn ứng viên bị bỏ qua nên các sự kiện chưa nhân bản của nó mất, CLI in cảnh báo kèm `(epoch, seq)` của node đó và node ứng viên ghi WARN vào log; primary cũ còn `READY` với epoch thấp hơn vẫn ack ghi tới khi tự hạ vai trò, các ghi đó bị replica từ chối bằng `STALE_EPOCH` (như quyết định 18); hai lệnh `promote` chạy gần nhau mà thấy cụm khác nhau (hai người vận hành, mạng chập chờn, chạy lại sau timeout) có thể tạm sinh hai primary, epoch khác nhau nên bên thấp bị loại khi hai bên gặp nhau, vận hành chỉ chạy một `promote` một lúc và kiểm tra `status` trước khi chạy lại |

## 8. Hạn chế đã biết

| Hạn chế | Ghi chú |
|---|---|
| Không có nhất quán mạnh | Replica có thể trả dữ liệu cũ; S4 có thể giữ phần sự kiện chưa đủ lô vô thời hạn |
| Epoch của một lần promote chưa ai biết | Node được promote rồi sập trước khi node nào nhận được epoch mới của nó, sau đó lại có một lần promote khác với epoch nhỏ hơn: khi quay lại, node này có epoch lớn nhất nên được giữ làm primary. Người vận hành xóa dữ liệu của node đó trước khi chạy lại để nó vào như node mới (mục 6 "Khởi động an toàn" bước 1) |
| Không cam kết không mất dữ liệu | Ghi chưa kịp nhân bản trước khi primary sập sẽ mất; chúng được liệt kê khi primary cũ quay lại. Ghi đã ack cũng mất trong hai cửa sổ: primary cũ còn `READY` ở epoch thấp nhận ghi cho tới khi tự hạ vai trò, và hai lệnh `promote` cạnh tranh tạo hai primary tạm thời; replica từ chối các ghi đó bằng `STALE_EPOCH` (quyết định 18, 20) |
| Ngừng nhận ghi khi primary sập | Kéo dài đến khi người vận hành chạy `promote` |
| Token truyền plaintext | Chỉ triển khai trong LAN tin cậy; không mở cổng PostgreSQL ra mạng |
| Nguồn của S4 sập giữa epoch thì S4 dừng nhận | Chờ nguồn quay lại hoặc lần promote tiếp theo |
| Kết quả lệnh bị từ chối chỉ lưu ở primary | Sau promote, gửi lại lệnh đó sẽ được xét lại từ đầu |
