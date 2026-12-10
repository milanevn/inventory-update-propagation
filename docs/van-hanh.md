# Vận hành

## 1. Cài đặt

| Thành phần | Phiên bản | Ghi chú |
|---|---|---|
| JDK | 21 | Nếu đặt `JAVA_HOME` thì phải trỏ tới JDK 21 |
| PostgreSQL | 16.x | Bản *binaries* ZIP của EDB (không cần quyền Administrator, không tạo Windows service) hoặc bộ cài chính thức |
| Maven | — | Không cần cài; dùng Maven Wrapper (`mvnw.cmd`, `./mvnw`) |

Script tìm thư mục `bin` của PostgreSQL theo thứ tự: biến `PG_BIN`, `PATH`, rồi `%ProgramFiles%\PostgreSQL\16\bin`. Để đặt `PG_BIN` cố định:

```powershell
[Environment]::SetEnvironmentVariable('PG_BIN', '<thư mục PostgreSQL>\bin', 'User')
```

Sau khi cài, chạy `.\scripts\doctor.ps1`. Script kiểm tra JDK, PostgreSQL, các instance, cổng mạng, artifact build và cấu hình Git, rồi chỉ cách khắc phục từng mục chưa đạt.

## 2. Vận hành cụm cục bộ

Lần chạy đầu tiên: xem [Bắt đầu nhanh](../README.md#bắt-đầu-nhanh) trong README.

| Việc | Lệnh |
|---|---|
| Chạy lại cụm ở lần sau | `.\scripts\local-pg.ps1 start`, rồi `.\scripts\run-local.ps1` |
| Xem trạng thái | `.\scripts\cluster-status.ps1` |
| Xem log | `logs\s1.log` … `logs\s4.log` |
| Dừng một node (giả lập crash) | `.\scripts\stop-local.ps1 -Node S2` |
| Chạy lại một node | `.\scripts\run-local.ps1 -Node S2` |
| Dừng cơ sở dữ liệu của một node | `.\scripts\local-pg.ps1 stop -Node S2` |
| Dừng cả cụm | `.\scripts\stop-local.ps1`, rồi `.\scripts\local-pg.ps1 stop` |
| Xóa dữ liệu và bắt đầu lại | `.\scripts\stop-local.ps1`, `.\scripts\local-pg.ps1 reset -Force`, `.\scripts\run-local.ps1` |

Dữ liệu PostgreSQL nằm ở `%LOCALAPPDATA%\inventory-replication\pg`.

Trong đầu ra của `cluster-status.ps1`, `lag = issued` của primary `− applied` của node: S3 có thể lệch do độ trễ `delaySeconds`, S4 có thể lệch tối đa một lô chưa đủ (`batchSize`), còn `lag=stale` nghĩa là lịch sử của node đã rẽ nhánh so với primary hiện tại (cần xóa ghi đã mất và replay).

## 3. Cấu hình

| Node | Vai trò mặc định | Cổng gRPC | Cổng PostgreSQL |
|---|---|---|---|
| S1 | PRIMARY | 9101 | 5541 |
| S2, S3, S4 | REPLICA | 9102, 9103, 9104 | 5542, 5543, 5544 |
| TEST | Chỉ cho integration test | — | 5549 |

Biến môi trường của node (mặc định trong `node-server/src/main/resources/application.yml`):

| Biến | Ý nghĩa | Mặc định |
|---|---|---|
| `NODE_ID` | Định danh node | `S1` |
| `NODE_ROLE` | Vai trò ban đầu, `PRIMARY` hoặc `REPLICA`; chỉ dùng khi cơ sở dữ liệu của node còn mới. `PRIMARY` chỉ có hiệu lực khi cụm mới tinh: mọi peer trả lời và đều ở `seq` 0; có peer đã có dữ liệu thì node vào `REPLICA` + `RESTORING` (thiết kế mục 6 "Khởi động an toàn"). Sau đó vai trò lưu trong `node_state` | `PRIMARY` |
| `GRPC_PORT` | Cổng gRPC, bind trên mọi interface | `9101` |
| `STARTUP_CHECK_ENABLED` | Bật bước kiểm tra khi khởi động (thiết kế mục 6 "Khởi động an toàn"): tới khi kiểm tra xong, `ExecuteCommand`, `UpdatePolicy`, `ApplyEvents` và `FetchEvents` trả `UNAVAILABLE`, node không gửi sự kiện đi, `GetStatus` vẫn trả lời. Integration test chạy một node không có peer đặt `false` | `true` |
| `DB_HOST`, `DB_PORT`, `DB_NAME` | Cơ sở dữ liệu của node | `localhost`, `5541`, `inventory` |
| `DB_USER`, `DB_PASSWORD` | Tài khoản cơ sở dữ liệu | `inventory` / `local_only_change_me` (chỉ dùng cục bộ) |
| `DB_CONNECTION_TIMEOUT_MS` | Thời gian chờ lấy kết nối | `2000` |
| `PEER_S1` … `PEER_S4` | Địa chỉ `host:port` của các node | `localhost:9101` … `localhost:9104` |
| `CLUSTER_TOKEN` | Token dùng chung cho RPC nội bộ (thiết kế, quyết định 7). Chưa được kiểm tra: xác thực chưa được triển khai | — |

CLI (`cli-client.jar`) cũng đọc `PEER_S1` … `PEER_S4` để biết địa chỉ các node.

`local-pg.ps1` dùng thêm `PG_BIN`, `INVENTORY_PG_DATA` (thư mục dữ liệu) và `DB_PASSWORD`.

Integration test đọc `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_NAME`, `TEST_DB_USER`, `TEST_DB_PASSWORD`; mặc định trỏ tới instance TEST (`localhost:5549`, database và tài khoản `inventory`, mật khẩu như mặc định của `DB_PASSWORD`). Nếu đặt `DB_PASSWORD` khác khi chạy `local-pg.ps1 init` thì đặt `TEST_DB_PASSWORD` cùng giá trị.

## 4. Script

| Script | Chức năng |
|---|---|
| `doctor.ps1` | Kiểm tra môi trường; chỉ đọc |
| `local-pg.ps1 init\|start\|stop\|status [-Node S1..S4\|TEST]` | Quản lý các PostgreSQL instance độc lập |
| `local-pg.ps1 reset\|destroy [-Node …] [-Force]` | `reset`: xóa và tạo lại database (Flyway migrate lại khi node khởi động). `destroy`: xóa cả thư mục dữ liệu |
| `run-local.ps1 [-Node Sx] [-NoWait] [-TimeoutSec 90]` | Chạy node ở nền (node đang chạy thì không chạy lại), rồi hỏi `GetStatus` (qua `cli-client.jar`) mọi node được chọn, kể cả node đã chạy sẵn, tới khi node trả `status=READY`. Node đang `RESTORING` hoặc `QUARANTINED` được in ra và script tiếp tục chờ; hết thời gian chờ mà còn node chưa `READY`, hoặc node không lên được, thì in trạng thái hoặc nguyên nhân và trả mã lỗi 1. `READY` ở đây là `status` của `GetStatus`, chưa chắc node đã nhận ghi: khi kiểm tra khởi động còn chờ peer, lệnh ghi vẫn trả `UNAVAILABLE` (xem dòng `startup check not finished` ở [mục 7](#7-lỗi-thường-gặp)) |
| `stop-local.ps1 [-Node Sx]` | Dừng node. Trên Windows tương đương crash: shutdown hook không chạy |
| `run-node.ps1 -Id Sx` | Chạy một node ở foreground (dùng khi triển khai nhiều máy); `Ctrl+C` để dừng có kiểm soát |
| `cluster-status.ps1 [host:port …]` | Chạy lệnh `status` của CLI (`GetStatus`); mặc định hỏi 4 node cục bộ |

Các script chạy node đặt sẵn tùy chọn JVM khởi động nhanh và đầu ra UTF-8 (quyết định 8 trong [thiet-ke.md](thiet-ke.md#7-quyết-định-kỹ-thuật)); mở `logs\sN.log` bằng trình soạn thảo đọc UTF-8, hoặc `Get-Content logs\s1.log -Encoding UTF8`.

## 5. Triển khai trên 4 máy

Mỗi máy chạy một node và một PostgreSQL. PostgreSQL chỉ lắng nghe trên `localhost`; chỉ cổng gRPC được mở ra mạng LAN. gRPC truyền plaintext, nên chỉ triển khai trong mạng LAN tin cậy.

1. **Trên mỗi máy:** checkout cùng một commit, chạy `.\mvnw.cmd -B -ntp clean install`, cài PostgreSQL 16 và khởi tạo instance của node đó, ví dụ `.\scripts\local-pg.ps1 init -Node S2`.
2. **Mở cổng gRPC trên firewall** (cần quyền Administrator, mạng ở chế độ *Private*; gỡ bằng `Remove-NetFirewallRule` khi xong):

   ```powershell
   New-NetFirewallRule -DisplayName "inventory-node S2 gRPC" -Direction Inbound -Protocol TCP -LocalPort 9102 -Action Allow -Profile Private
   ```

3. **Khởi động** theo thứ tự S4, S3, S2, S1, với địa chỉ peer qua biến môi trường:

   ```powershell
   $env:PEER_S1 = '<ip-s1>:9101'
   $env:PEER_S2 = '<ip-s2>:9102'
   $env:PEER_S3 = '<ip-s3>:9103'
   $env:PEER_S4 = '<ip-s4>:9104'
   .\scripts\run-node.ps1 -Id S2
   ```

4. **Kiểm tra** từ máy client: `.\scripts\cluster-status.ps1 <ip-s1>:9101 <ip-s2>:9102 <ip-s3>:9103 <ip-s4>:9104`. Node trả lời qua `localhost` trên chính máy đó nhưng không trả lời từ máy khác thì nguyên nhân là firewall.

## 6. Quy trình xử lý sự cố

Các bước người vận hành thực hiện khi cụm gặp sự cố. Cơ chế phía sau mỗi quy trình được mô tả ở [thiết kế, mục 6](thiet-ke.md#6-sự-cố-và-phục-hồi). Mọi lệnh dùng CLI (cú pháp đầy đủ: `java -jar cli-client/target/cli-client.jar --help`, ví dụ ở [README](../README.md#sử-dụng)); dưới đây viết tắt là `cli`. Server hiện đã cài `GetStatus`, `UpdatePolicy`, `ExecuteCommand`, `GetInventory`, `ListInventory`, `ApplyEvents`, `FetchEvents`, `Promote`, và worker gửi theo con trỏ có retry backoff lưu bền, lấy bù khi thiếu sự kiện/lùi tiến độ và chọn đích theo `epoch_history`. Worker chọn policy qua `ReplicationPolicyRegistry`: S1 → S2 gửi ngay; S1 → S3 gửi sau `delaySeconds` (mặc định 5 giây); S2 → S4 gửi theo lô đủ `batchSize` sự kiện nghiệp vụ.

| Việc | Lệnh |
|---|---|
| Trạng thái, vai trò, epoch, `seq` và độ trễ của từng node | `cli status` |
| Tồn kho trên từng node (so dữ liệu giữa các node) | `cli inventory [<mã sản phẩm>]`, một node: thêm `--node S3` |
| Gửi lại một lệnh ghi chưa rõ kết quả | Chạy lại đúng lệnh đó, thêm `--request-id <uuid>` đã in ra |

### 6.1. S1 sập

1. `cli status` (hoặc `.\scripts\cluster-status.ps1`): xác nhận S1 không còn trả lời (`UNAVAILABLE`) và xem ứng viên (`REPLICA` đang `READY`) có `(epoch, applied)` cao nhất (bằng nhau thì S2, rồi S3, rồi S4).
2. `cli promote`. CLI từ chối nếu còn primary đang phục vụ (node `PRIMARY`, `READY`, epoch cao nhất trong các node trả lời `GetStatus`); primary đang `QUARANTINED` hoặc `RESTORING` không chặn, nhưng sự kiện chưa nhân bản của nó sẽ bị bỏ lại và CLI in cảnh báo. Nếu không, CLI chọn ứng viên trong các node `REPLICA` đang `READY` (node `PRIMARY` cũ không còn phục vụ không được chọn; nếu nó có tiến độ cao hơn, CLI in cảnh báo như trên), in lý do chọn, gửi `NodeService.Promote` kèm `expected_epoch`, rồi in primary mới, epoch mới (`epoch mod 4` theo node: `S2 = 2`, `S3 = 3`, `S4 = 0`, `S1 = 1`), `start_seq`, nguồn của S4 và `seq` của từng node (thiết kế: [Promote](thiet-ke.md#promote)). Chỉ chạy một `promote` một lúc, xem `status` trước khi chạy lại.
3. Kiểm tra lại bằng `cli status` (hoặc `.\scripts\cluster-status.ps1`): ứng viên chuyển sang `role=PRIMARY` ở epoch mới và `issued` / `applied` tăng thêm `1` cho sự kiện `EPOCH_START`. Lệnh ghi sau đó tự tìm primary mới; không cần đổi gì ở CLI.

### 6.2. S1 và S2 cùng sập

1. Xác nhận S1 và S2 không còn phục vụ bằng `.\scripts\cluster-status.ps1` hoặc `cli status`. `UNAVAILABLE` ở S1/S2 là trạng thái dự kiến; nếu một node còn trả lời `PRIMARY READY`, không chạy promote.
2. Kiểm tra S3 và S4 đều trả lời `READY`, vai trò `REPLICA`. Đọc tuple từ từng cơ sở dữ liệu để đối chiếu với `cli status` (S3 dùng cổng 5543, S4 cổng 5544):

   ```powershell
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT role, status, epoch, last_applied_seq FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT role, status, epoch, last_applied_seq FROM node_state WHERE singleton = TRUE"
   ```

   Chỉ xét node `READY REPLICA`; so sánh `epoch` trước rồi `last_applied_seq`. Nếu hai tuple bằng nhau, S3 được ưu tiên. Không promote nếu S3 và S4 đều không sẵn sàng hoặc không xác định được trạng thái của chúng.
3. Trước khi promote, kiểm tra dấu hiệu history divergence: `cli status` không được báo S3/S4 `QUARANTINED`; xem các dòng cuối ở hai operation log để xác nhận các seq chung cùng event id. Thay `localhost` bằng máy DB tương ứng khi PostgreSQL không chạy trên máy quản trị:

   ```powershell
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT seq, event_id, epoch, operation_type FROM operation_log ORDER BY seq DESC LIMIT 10"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT seq, event_id, epoch, operation_type FROM operation_log ORDER BY seq DESC LIMIT 10"
   ```

   Chênh `last_applied_seq` đơn thuần là lag, không tự ý sửa con trỏ. Event khác nhau tại cùng `seq`, hoặc `CONFLICT`/`QUARANTINED`, cần dừng xử lý promote theo quy trình lệch dữ liệu ở mục 6.4 và đối chiếu [cơ chế ApplyEvents](thiet-ke.md#áp-dụng-tại-replica); không bỏ qua kiểm tra.
4. Chạy `cli promote`. CLI tự chọn ứng viên READY mới nhất theo tuple, gửi `expected_epoch`, rồi hiển thị kết quả. Không chạy nhiều lệnh promote đồng thời; sau timeout xem `cli status` trước khi thử lại.
5. Xác nhận trạng thái:

   ```powershell
   .\scripts\cluster-status.ps1
   cli status
   ```

   Chỉ một node đang trả lời `GetStatus` được là primary mới ở epoch cao nhất; node còn lại phải là replica. Database của S1/S2 đã dừng có thể còn lưu `role=PRIMARY` cũ, nên xác nhận chúng vẫn `UNAVAILABLE` và epoch thấp hơn; không nhầm bản ghi bền của node đã sập với primary đang phục vụ. Đối chiếu epoch/role đã lưu trên cả bốn DB để chắc chắn không có hai primary cùng epoch:

   ```powershell
   psql -h localhost -p 5541 -U inventory -d inventory -c "SELECT 'S1' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5542 -U inventory -d inventory -c "SELECT 'S2' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT 'S3' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT 'S4' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   ```

   Xem tuyến được ghi khi promote và con trỏ gửi:

   ```powershell
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history ORDER BY epoch DESC LIMIT 1; SELECT peer_id, epoch, last_acked_seq FROM replication_progress ORDER BY peer_id"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history ORDER BY epoch DESC LIMIT 1; SELECT peer_id, epoch, last_acked_seq FROM replication_progress ORDER BY peer_id"
   ```

   Nếu S3 được promote, S3 là `PRIMARY`, S4 là `REPLICA` và nguồn S4 trong `epoch_history` là S3; worker gửi nguyên lô theo `batchSize` lịch sử. Nếu S4 được promote, S4 là `PRIMARY`, S3 là `REPLICA`, nguồn S4 là S4; S3 nhận theo `delaySeconds` lịch sử. Dùng `cli create` / `cli stock-in` để ghi thử qua primary, rồi `cli inventory` để đối chiếu dữ liệu sau khi worker bắt kịp. Với S4→S3, chờ ít nhất delay đang hiệu lực; S3→S4 cần đủ số event nghiệp vụ của một lô.
6. Khi promote bị từ chối, giữ nguyên dữ liệu và chạy lại `cli status`; xác minh primary cũ thật sự không phục vụ, tuple ứng viên, trạng thái `READY` và lịch sử trước khi quyết định bước tiếp. Nếu hai PRIMARY cùng epoch được báo, ngừng gửi ghi, giữ nguyên hai cơ sở dữ liệu và điều tra log/epoch; không sửa epoch bằng SQL. Nếu tuyến không tiến triển, kiểm tra trạng thái replica, `replication_progress.last_acked_seq`, log node và tuyến `epoch_history`; sau khi khắc phục kết nối, worker tiếp tục từ con trỏ bền. Nếu divergence được phát hiện, node nhận sẽ chuyển `QUARANTINED` và nguồn ngừng gửi; dùng quy trình replay/phục hồi ở mục 6.4, không xóa hoặc nhảy qua event.

### 6.3. Primary cũ quay lại

Khởi động lại node như bình thường; node tự chuyển thành replica, in danh sách cập nhật đã mất và đồng bộ lại (thiết kế: [Primary cũ quay lại](thiet-ke.md#primary-cũ-quay-lại)).

### 6.4. Replica hỏng hoặc mất dữ liệu

Node bị cách ly khi kiểm tra bất biến thất bại; phục hồi bằng replay operation log (thiết kế: [Phục hồi dữ liệu](thiet-ke.md#phục-hồi-dữ-liệu)).

### 6.5. Đổi `delaySeconds` hoặc `batchSize` khi đang chạy

Các lệnh đã có trong CLI và tự tìm primary qua `GetStatus`:

```powershell
java -jar cli-client/target/cli-client.jar set-delay 5
java -jar cli-client/target/cli-client.jar set-batch 10
```

Ví dụ đổi delay từ 30 xuống 5 giây: `cli set-delay 5`. Ví dụ đổi cỡ lô: `cli set-batch 10`. CLI in `request_id` và `configuration_version`; lưu `request_id` nếu cần gửi lại, có thể thêm `--request-id <uuid>` vào đúng lệnh trên. Cùng ID và cùng nội dung trả kết quả đã lưu, không tạo sự kiện thứ hai. Policy mới chỉ áp dụng theo lịch sử từ các sự kiện sau `POLICY_CHANGE`; batch S4 đã chọn và đang gửi giữ nguyên các thành viên theo cỡ lô cũ, batch tiếp theo mới dùng `batchSize` mới.

Kiểm tra cấu hình đang có hiệu lực và phiên bản trên từng node bằng PostgreSQL (S1..S4 lần lượt dùng cổng 5541..5544):

```powershell
psql -h localhost -p 5541 -U inventory -d inventory -c "SELECT config_version, delay_seconds, batch_size FROM replication_policy WHERE singleton = TRUE"
psql -h localhost -p 5541 -U inventory -d inventory -c "SELECT seq, payload FROM operation_log WHERE operation_type = 'POLICY_CHANGE' ORDER BY seq DESC LIMIT 5"
```

Chạy lại hai lệnh trên với cổng 5542, 5543 và 5544. `POLICY_CHANGE` được lan truyền theo policy riêng: S1/S2 có thể nhận trước, S3 nhận sau delay và S4 nhận khi đủ batch sự kiện nghiệp vụ. Vì vậy version trên S3/S4 có thể thấp hơn tạm thời; ví dụ S1/S2 ở version 4 trong khi S4 còn version 1 là bình thường khi batch chưa đủ. Đối chiếu lại sau khi các tuyến bắt kịp thay vì yêu cầu cả bốn node cùng version ngay lập tức. Khi giảm delay, S3 vẫn giữ thứ tự `seq`: sự kiện mới đã đủ hạn sẽ chờ sự kiện cũ nếu sự kiện cũ chưa đủ hạn.

Lỗi `INVALID_ARGUMENT` biểu thị giá trị ngoài khoảng (delay 0..3600, batch 1..100), `policy_type` không xác định, `admin_request_id` sai định dạng hoặc ID đã dùng với nội dung khác. `FAILED_PRECONDITION` biểu thị node nhận lệnh không phải primary; gửi lại lệnh tới primary hiện tại (CLI thường tự tìm primary). `UNAVAILABLE` biểu thị startup check chưa mở `StartupGate`, node chưa `READY` hoặc database không truy cập được; kiểm tra `cli status`, PostgreSQL và tiến trình phục hồi. Thiết kế: [Ba chính sách lan truyền](thiet-ke.md#ba-chính-sách-lan-truyền).

## 7. Lỗi thường gặp

| Triệu chứng | Nguyên nhân và cách khắc phục |
|---|---|
| `Unable to clean up temporary proto file directory`, thiếu class `*Grpc`, hoặc `Proto path element is not a directory` | Một tiến trình khác (IDE hoặc lệnh Maven khác) đang build vào `contracts/target`. Không chạy đồng thời hai lệnh Maven; trong VS Code, chấp nhận cập nhật cấu hình project khi được hỏi. |
| IDE không nhận diện `NodeServiceGrpc` | Stub chỉ được sinh bởi Maven: chạy `mvnw clean install`, rồi *Java: Clean Java Language Server Workspace*. |
| `clean` không xóa được file `.jar` | Node đang dùng file jar; chạy `stop-local.ps1` trước khi build. |
| Node dừng ngay, log có `Connection to localhost:554x refused` | PostgreSQL của node chưa chạy: `local-pg.ps1 status`, rồi `start`. |
| `FlywayValidateException`, `checksum mismatch` hoặc `Detected applied migration not resolved locally` | Database cục bộ chứa migration từ nhánh khác: làm theo dòng "Xóa dữ liệu và bắt đầu lại" ở mục 2. |
| Node dừng, log có `OutOfMemoryError: Java heap space` | Script giới hạn heap ở `-Xmx256m`. Tăng giá trị trong `run-local.ps1`, `run-node.ps1` và cập nhật quyết định 8. |
| `Cannot bind gRPC port 910x` | Cổng đã bị chiếm; `doctor.ps1` chỉ ra tiến trình đang giữ cổng. |
| Lệnh ghi nhận `UNAVAILABLE` kèm `startup check not finished`, log node có `startup check waiting for peers` | Node đang chờ peer trả lời `GetStatus` (thiết kế mục 6 "Khởi động an toàn"). Chạy các node còn lại (`run-local.ps1`); node có cơ sở dữ liệu mới hoặc node lưu `PRIMARY` chạy một mình (`run-local.ps1 -Node S1`) sẽ chờ mãi, đây là hành vi đúng. Trong lúc chờ, `GetStatus` vẫn trả `status=READY` (và `role=PRIMARY` nếu đã lưu), nên `cluster-status.ps1` và `run-local.ps1` vẫn báo `READY`; xem log node để biết bước kiểm tra đã xong chưa (`startup check done`). |
| Sau khi xóa dữ liệu một node, node lên `REPLICA` + `RESTORING` thay vì `PRIMARY` | Peer còn dữ liệu nên node không tự làm primary với `seq` 0. Muốn cụm mới tinh thì xóa dữ liệu cả 4 node (dòng "Xóa dữ liệu và bắt đầu lại" ở mục 2). |
| Log build có `INTEGRATION TESTS SKIPPED` | Instance TEST chưa chạy: `.\scripts\local-pg.ps1 start -Node TEST`. |
| Cảnh báo `flyway-community-db-support … 401` hoặc `Mockito is currently self-attaching` | Không ảnh hưởng; bỏ qua. |
