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
| Cắt mạng từ một node tới peer (giả lập mất mạng) | `.\scripts\fault.ps1 cut -Node S1 -Peers S2`; nối lại: `.\scripts\fault.ps1 heal -Node S1` |
| Chạy một kịch bản nghiệm thu và thu bằng chứng | `.\scripts\e2e.ps1 T08` (xem [mục 4](#4-script)) |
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
| `STARTUP_CHECK_ENABLED` | Bật bước kiểm tra khi khởi động (thiết kế mục 6 "Khởi động an toàn"): tới khi kiểm tra xong, `ExecuteCommand`, `UpdatePolicy`, `Promote`, `ApplyEvents` và `FetchEvents` trả `UNAVAILABLE`, node không gửi sự kiện đi, `GetStatus` vẫn trả lời. Integration test chạy một node không có peer đặt `false` | `true` |
| `DB_HOST`, `DB_PORT`, `DB_NAME` | Cơ sở dữ liệu của node | `localhost`, `5541`, `inventory` |
| `DB_USER`, `DB_PASSWORD` | Tài khoản cơ sở dữ liệu | `inventory` / `local_only_change_me` (chỉ dùng cục bộ) |
| `DB_CONNECTION_TIMEOUT_MS` | Thời gian chờ lấy kết nối | `2000` |
| `PEER_S1` … `PEER_S4` | Địa chỉ `host:port` của các node | `localhost:9101` … `localhost:9104` |
| `NODE_LOG_DIR` | Chỉ cho cửa sổ desktop: thư mục chứa `s1.log` … `s4.log` để đọc nhật ký lan truyền. `run-node.ps1` cũng dùng biến này để đặt file log của node | `logs` |
| `UI_MODE`, `LOCAL_NODE` | Chỉ cho cửa sổ desktop: `UI_MODE=cluster` (mặc định) là cửa sổ điều khiển cả 4 node; `UI_MODE=node` cần `LOCAL_NODE=S1..S4` và chỉ hỏi node đó, không ghi được. `run-ui.ps1 -Node Sx` và `run-node.ps1 -Ui` đặt hai biến này, không cần đặt tay | `cluster` |
| `CLUSTER_TOKEN` | Token dùng chung cho RPC nội bộ (thiết kế mục 5, quyết định 7). Node kiểm `authorization: Bearer <token>` trên `ApplyEvents`, `FetchEvents`, `UpdatePolicy`, `Promote`, thiếu hoặc sai thì trả `UNAUTHENTICATED`; `InventoryService` và `GetStatus` không cần token. Node gửi token khi gọi peer, CLI gửi khi gọi node. Mọi node và CLI phải dùng cùng giá trị. Biến chưa đặt thì node dùng giá trị mặc định (`application.yml`) và ghi cảnh báo `CLUSTER_TOKEN is the local default`; `run-local.ps1`, `run-node.ps1` và CLI coi biến rỗng như chưa đặt. Node chỉ từ chối khởi động khi chạy thẳng `java -jar` với token rỗng (biến rỗng hoặc `--cluster.auth.token=`), hoặc token chứa ký tự ngoài ASCII in được | `local_only_change_me` (chỉ dùng cục bộ) |

Cửa sổ desktop (`run-ui.ps1`) đọc cùng `PEER_S1` … `PEER_S4` và `CLUSTER_TOKEN` như CLI; chế độ node chỉ dùng địa chỉ của node cục bộ.

Nhật ký lan truyền trong cửa sổ desktop lấy từ file log của node, không qua gRPC: cửa sổ điều khiển theo dõi `s1.log` … `s4.log`, cửa sổ node chỉ theo dõi file của node đó. Thư mục log là `NODE_LOG_DIR` (mặc định `logs`; `run-ui.ps1` đặt thành `logs` của repo). `run-local.ps1` đã ghi log ra thư mục này; `run-node.ps1` đặt `NODE_LOG_DIR` và `LOGGING_FILE_NAME` (`<NODE_LOG_DIR>\sN.log`, luôn theo `-Id` của lần chạy) để node chạy foreground cũng ghi file, rồi trả hai biến về giá trị cũ khi node dừng; `run-ui.ps1` cũng trả lại các biến nó đặt khi cửa sổ đóng. Giờ hiển thị là giờ của chính node ghi dòng log; độ chậm giữa hai node chỉ đáng tin khi cùng một máy (hoặc đồng hồ các máy được đồng bộ), vì mỗi file log mang giờ của máy chạy node.

CLI (`cli-client.jar`) cũng đọc `PEER_S1` … `PEER_S4` để biết địa chỉ các node, và `CLUSTER_TOKEN` cho `promote`, `set-delay`, `set-batch`.

`local-pg.ps1` dùng thêm `PG_BIN`, `INVENTORY_PG_DATA` (thư mục dữ liệu) và `DB_PASSWORD`.

Integration test đọc `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_NAME`, `TEST_DB_USER`, `TEST_DB_PASSWORD`; mặc định trỏ tới instance TEST (`localhost:5549`, database và tài khoản `inventory`, mật khẩu như mặc định của `DB_PASSWORD`). Nếu đặt `DB_PASSWORD` khác khi chạy `local-pg.ps1 init` thì đặt `TEST_DB_PASSWORD` cùng giá trị.

## 4. Script

| Script | Chức năng |
|---|---|
| `doctor.ps1` | Kiểm tra môi trường; chỉ đọc |
| `run-ui.ps1` | Mở cửa sổ desktop JavaFX (cần build trước: `.\mvnw.cmd -B -ntp clean install`, và cụm đang chạy). Không có `-Node`: cửa sổ điều khiển. Bốn thẻ S1..S4 (vai trò, epoch, seq, độ trễ so với primary) và bảng tồn kho của cả 4 node tự làm mới 1,5 giây một lần; ô cam là node chưa có số liệu giống primary. Chọn sản phẩm từ danh mục mẫu văn phòng phẩm rồi nhập, xuất kho (gửi tới primary, retry như CLI; không có nút tạo từng sản phẩm: lần nhập đầu của một sản phẩm tự gửi thêm lệnh tạo; nút "Nạp sản phẩm mẫu" tạo rồi nhập 50 cho mỗi sản phẩm của danh mục còn thiếu, qua primary, nên có đủ `seq` và lan truyền như lệnh thường), đặt `delaySeconds` S3 và `batchSize` S4, và nút Promote (chỉ chạy khi primary không còn phục vụ, có hộp thoại xác nhận). Cửa sổ không giữ trạng thái nào; không dừng hay khởi động node. Có `-Node Sx`: cửa sổ chỉ xem của node đó (một thẻ, một cột tồn kho, không có nút ghi hay Promote) |
| `local-pg.ps1 init\|start\|stop\|status [-Node S1..S4\|TEST]` | Quản lý các PostgreSQL instance độc lập |
| `local-pg.ps1 reset\|destroy [-Node …] [-Force]` | `reset`: xóa và tạo lại database (Flyway migrate lại khi node khởi động). `destroy`: xóa cả thư mục dữ liệu |
| `run-local.ps1 [-Node Sx] [-NoWait] [-TimeoutSec 90] [-GrpcPort n]` | Chạy node ở nền (node đang chạy thì không chạy lại), rồi hỏi `GetStatus` (qua `cli-client.jar`) mọi node được chọn, kể cả node đã chạy sẵn, tới khi node trả `status=READY`. Node đang `RESTORING` hoặc `QUARANTINED` được in ra và script tiếp tục chờ; hết thời gian chờ mà còn node chưa `READY`, hoặc node không lên được, thì in trạng thái hoặc nguyên nhân và trả mã lỗi 1. `READY` ở đây là `status` của `GetStatus`, chưa chắc node đã nhận ghi: khi kiểm tra khởi động còn chờ peer, lệnh ghi vẫn trả `UNAVAILABLE` (xem dòng `startup check not finished` ở [mục 7](#7-lỗi-thường-gặp)). `-GrpcPort` (cần `-Node`) chạy node ở cổng gRPC khác cổng mặc định; `PEER_S1` … `PEER_S4` đặt trong console được truyền cho node và được in ra khi khởi động |
| `stop-local.ps1 [-Node Sx]` | Dừng node. Trên Windows tương đương crash: shutdown hook không chạy |
| `run-node.ps1 -Id Sx [-Ui]` | Chạy một node ở foreground (dùng khi triển khai nhiều máy); `Ctrl+C` để dừng có kiểm soát. `-Ui` mở thêm cửa sổ chỉ xem của node này (tiến trình riêng, tự đóng khi node dừng; cần `desktop-ui` đã build và máy có màn hình, thiếu jar thì node vẫn chạy kèm cảnh báo) |
| `cluster-status.ps1 [host:port …]` | Chạy lệnh `status` của CLI (`GetStatus`); mặc định hỏi 4 node cục bộ |
| `fault.ps1 stop-node\|start-node\|stop-db\|start-db -Node Sx` | Chèn lỗi vào cụm cục bộ: dừng node (như crash), dừng PostgreSQL của node, và bật lại. `start-node` chờ node `READY` rồi chờ tới dòng `startup check done` trong `logs\sN.log`, tức node đã nhận ghi và sự kiện |
| `fault.ps1 cut -Node Sx -Peers Sy[,Sz] [-GrpcPort n] [-DeadPort 9199]`, `fault.ps1 heal -Node Sx` | Cắt mạng từ `Sx` tới các peer: firewall Windows không chặn được `localhost`, nên node được chạy lại với `PEER_Sy` trỏ tới cổng không có ai nghe (`-DeadPort`). Chỉ chặn chiều `Sx` gọi peer; thêm `-GrpcPort` thì node phục vụ ở cổng khác nên peer và CLI cũng không gọi được nó (cô lập hai chiều), client biết cổng mới vẫn gọi được. Node chạy lại nên làm lại kiểm tra khởi động: primary chỉ nhận ghi khi còn ít nhất một peer trả lời, và `cut`/`heal` cũng chờ `startup check done` như `start-node` (cắt primary khỏi mọi peer thì lệnh báo lỗi sau `-TimeoutSec`). Lỗi đang chèn được ghi vào `logs\sN.fault` trước khi động tới node và chỉ xóa khi `heal` thành công; `heal` chạy lại node với peer và cổng mặc định |
| `e2e.ps1 <Txx> [-Node S3\|S4] [-T26Branch Any\|StepDown] [-TimeoutSec 60] [-ConfirmReset]` | Chạy một kịch bản nghiệm thu trên cụm cục bộ đang chạy (S1 là primary, cả 4 node `READY`). Có T08, T09, T10, T12, T13, T15, T16, T21, T22, T24, T25, T26; cách tạo lỗi của từng kịch bản ghi ở phần chú thích đầu `e2e.ps1`. T10 cần chính sách theo lô của S4 có `batchSize >= 2` (mặc định 3); nhỏ hơn thì script dừng và báo lỗi. In mỗi kiểm tra một dòng `PASS`/`FAIL`, gỡ lỗi đã chèn kể cả khi thất bại; mã thoát 0 khi mọi kiểm tra đạt, 1 khi có lỗi, 2 khi thiếu `-ConfirmReset`. Đầu ra lưu ở `logs\e2e\<Txx>-<thời gian>.txt` (dòng đầu ghi commit git và SHA256 của script), log node chép kèm bên cạnh. **T13, T15, T22, T24, T25, T26 xóa và tạo lại cơ sở dữ liệu S1..S4 của cụm dev khi kết thúc; T12 xóa cơ sở dữ liệu S3.** Các kịch bản này chỉ chạy khi có `-ConfirmReset`. Script chỉ đụng cổng 5541..5544, không bao giờ đụng TEST 5549 |

Các script chạy node đặt sẵn tùy chọn JVM khởi động nhanh và đầu ra UTF-8 (quyết định 8 trong [thiet-ke.md](thiet-ke.md#7-quyết-định-kỹ-thuật)); mở `logs\sN.log` bằng trình soạn thảo đọc UTF-8, hoặc `Get-Content logs\s1.log -Encoding UTF8`.

## 5. Triển khai trên 4 máy

Mỗi máy chạy một node và một PostgreSQL. PostgreSQL chỉ lắng nghe trên `localhost`; chỉ cổng gRPC được mở ra mạng LAN. gRPC truyền plaintext, nên chỉ triển khai trong mạng LAN tin cậy. Máy chạy CLI có thể là một trong 4 máy hoặc máy thứ năm trong cùng mạng.

| Máy | Node | Cổng gRPC mở ra LAN | PostgreSQL (chỉ `localhost`) |
|---|---|---|---|
| Máy 1 | S1 (primary ban đầu) | 9101 | 5541 |
| Máy 2, 3, 4 | S2, S3, S4 | 9102, 9103, 9104 | 5542, 5543, 5544 |

1. **Chuẩn bị trên mỗi máy:** cài JDK 21 và PostgreSQL 16 ([mục 1](#1-cài-đặt)), checkout **cùng một commit**, chạy `.\mvnw.cmd -B -ntp clean install`, rồi khởi tạo và bật instance của node trên máy đó:

   ```powershell
   .\scripts\local-pg.ps1 init -Node S2
   .\scripts\local-pg.ps1 start -Node S2
   ```

   Cơ sở dữ liệu của cả 4 node phải còn mới (chưa từng chạy node, hoặc đã `local-pg.ps1 reset -Node Sx`): S1 chỉ lên `PRIMARY` khi mọi peer trả lời và đều ở `seq` 0 ([mục 3](#3-cấu-hình), biến `NODE_ROLE`).
2. **Ghi lại địa chỉ IP** của từng máy (`ipconfig`, dòng `IPv4 Address` của card mạng đang nối LAN) và gửi cho cả nhóm. Mạng phải ở chế độ *Private*; kiểm tra bằng `Get-NetConnectionProfile`, đổi bằng `Set-NetConnectionProfile -InterfaceAlias '<ten card>' -NetworkCategory Private` (cần quyền Administrator).
3. **Mở cổng gRPC trên firewall** của máy chạy node (cần quyền Administrator):

   ```powershell
   New-NetFirewallRule -DisplayName "inventory-node S2 gRPC" -Direction Inbound -Protocol TCP -LocalPort 9102 -Action Allow -Profile Private
   ```

   Không mở cổng PostgreSQL. Gỡ quy tắc khi xong: `Remove-NetFirewallRule -DisplayName "inventory-node S2 gRPC"`.
4. **Thống nhất token dùng chung.** Một người tạo token, ví dụ `[guid]::NewGuid().ToString('N')`, rồi gửi riêng cho các máy (không commit, không dán vào kênh công khai). Token chỉ gồm ký tự ASCII in được. Cả 4 máy và máy chạy CLI đặt cùng giá trị; khác token thì RPC nội bộ (gửi sự kiện, replay, `promote`, `set-delay`, `set-batch`) bị từ chối `UNAUTHENTICATED`.
5. **Khởi động** theo thứ tự S4, S3, S2, rồi S1 sau cùng, mỗi node trong một console riêng. Trên **mọi** máy (4 máy chạy node và máy chạy CLI), console phải đặt token và địa chỉ của **cả 4** node `PEER_S1` … `PEER_S4`, kể cả node của chính máy; thiếu một biến thì biến đó lấy mặc định `localhost` và máy không gọi được node tương ứng. Thay `<ip-sN>` bằng IP ở bước 2:

   ```powershell
   $env:CLUSTER_TOKEN = '<token-chung-cua-nhom>'
   $env:PEER_S1 = '<ip-s1>:9101'
   $env:PEER_S2 = '<ip-s2>:9102'
   $env:PEER_S3 = '<ip-s3>:9103'
   $env:PEER_S4 = '<ip-s4>:9104'
   .\scripts\run-node.ps1 -Id S2 -Ui
   ```

   `run-node.ps1` in lại `PEER_S1` … `PEER_S4` khi khởi động; dòng nào ghi `(default from application.yml)` là quên đặt biến. Log hiện trong console và được ghi cả vào `logs\sN.log` (thư mục là `NODE_LOG_DIR` nếu đã đặt), file mà cửa sổ `-Ui` đọc để hiện nhật ký lan truyền. Node đã nhận ghi và sự kiện khi console có dòng `startup check done`; còn `startup check waiting for peers` thì peer chưa lên hoặc chưa gọi được (xem bước 6). S1 khởi động sau cùng để lúc nó kiểm tra, cả ba replica đã trả lời.
6. **Kiểm tra kết nối** từ một máy bất kỳ tới từng node: `Test-NetConnection <ip-s2> -Port 9102` phải có `TcpTestSucceeded : True`. Node trả lời qua `localhost` trên chính máy đó nhưng không trả lời từ máy khác thì nguyên nhân là firewall hoặc mạng chưa ở chế độ *Private*. Nhiều mạng Wi-Fi công cộng hoặc của trường chặn kết nối giữa các máy; khi đó dùng router hoặc điểm phát Wi-Fi riêng.
7. **Kiểm tra cụm** từ máy chạy CLI, trong console đã đặt `CLUSTER_TOKEN` và `PEER_S1` … `PEER_S4` như bước 5:

   ```powershell
   .\scripts\cluster-status.ps1 <ip-s1>:9101 <ip-s2>:9102 <ip-s3>:9103 <ip-s4>:9104
   java -jar cli-client\target\cli-client.jar create P001 "But bi" cay
   java -jar cli-client\target\cli-client.jar stock-in P001 10
   java -jar cli-client\target\cli-client.jar inventory P001
   ```

   Cả 4 node `READY`, S1 `PRIMARY`; sau `stock-in`, `inventory` cho thấy S2 có ngay, S3 có sau `delaySeconds`, S4 có khi đủ `batchSize` lệnh. Các lệnh khác của CLI dùng như trên cụm cục bộ, CLI tìm node theo `PEER_S1` … `PEER_S4`.
8. **Chèn lỗi bằng tay:** `fault.ps1` và `e2e.ps1` chỉ dùng cho cụm trên một máy. Trên 4 máy: đóng console hoặc `Stop-Process` tiến trình `java` của node để giả lập crash (`Ctrl+C` là dừng có kiểm soát); rút cáp mạng hoặc tắt Wi-Fi của máy để cắt node khỏi cụm (cả hai chiều). Không dùng cách tắt quy tắc firewall: cách này chỉ chặn chiều vào, và kết nối gRPC đang mở có thể vẫn chạy tiếp; xử lý sự cố theo [mục 6](#6-quy-trình-xử-lý-sự-cố). Muốn chạy lại một node thì mở console mới, đặt lại biến như bước 5.
9. **Dọn dẹp:** dừng node (`Ctrl+C`), `.\scripts\local-pg.ps1 stop -Node Sx`, gỡ quy tắc firewall ở bước 3. Muốn chạy lại từ đầu với cụm mới tinh thì `local-pg.ps1 reset -Node Sx -Force` trên cả 4 máy.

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

Làm các kiểm tra an toàn chung ở [mục 6.1](#61-s1-sập): xác nhận S1/S2 không còn primary phục vụ và S3/S4 sẵn sàng. Với S1/S2 đã dừng, `UNAVAILABLE` là trạng thái dự kiến.

1. Đọc tuple của S3 và S4 để đối chiếu với `cli status` (S3 dùng cổng 5543, S4 cổng 5544):

   ```powershell
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT role, status, epoch, last_applied_seq FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT role, status, epoch, last_applied_seq FROM node_state WHERE singleton = TRUE"
   ```

   Chỉ xét node `READY REPLICA`; so sánh `epoch` trước rồi `last_applied_seq`. Nếu hai tuple bằng nhau, S3 được ưu tiên. Không promote nếu S3 và S4 đều không sẵn sàng hoặc không xác định được trạng thái.
2. Xem các dòng cuối ở operation log của S3/S4 để xác nhận các seq chung cùng event id. Thay `localhost` bằng máy DB tương ứng khi PostgreSQL không chạy trên máy quản trị:

   ```powershell
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT seq, event_id, epoch, operation_type FROM operation_log ORDER BY seq DESC LIMIT 10"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT seq, event_id, epoch, operation_type FROM operation_log ORDER BY seq DESC LIMIT 10"
   ```

   Chênh `last_applied_seq` đơn thuần là lag, không tự ý sửa con trỏ. Event khác nhau tại cùng `seq`, hoặc `CONFLICT`/`QUARANTINED`, cần dừng và xử lý theo [cơ chế ApplyEvents](thiet-ke.md#áp-dụng-tại-replica); không bỏ qua kiểm tra.
3. Chạy `cli promote`. CLI tự chọn ứng viên READY mới nhất theo tuple và gửi `expected_epoch`. Không chạy nhiều lệnh promote đồng thời; sau timeout xem `cli status` trước khi thử lại.
4. Kiểm tra trạng thái node sau Promote bằng `.\scripts\cluster-status.ps1` và `cli status`. S1/S2 sẽ tiếp tục báo `UNAVAILABLE`; S3/S4 phải cho thấy chỉ một primary mới ở epoch cao nhất và node còn lại là replica. DB của node đã dừng có thể vẫn lưu vai trò cũ; đối chiếu epoch/role đã lưu trên cả bốn DB để bảo đảm không có hai PRIMARY cùng epoch:

   ```powershell
   psql -h localhost -p 5541 -U inventory -d inventory -c "SELECT 'S1' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5542 -U inventory -d inventory -c "SELECT 'S2' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT 'S3' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT 'S4' AS node, role, epoch FROM node_state WHERE singleton = TRUE"
   ```

5. Xác nhận tuyến trong `epoch_history` và con trỏ bền của worker trên S3/S4. `replication_progress` chỉ có cursor và retry state; các cột `epoch`, `last_applied_seq` không tồn tại:

   ```powershell
   psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history ORDER BY epoch DESC LIMIT 1; SELECT peer_id, last_acked_seq, retry_count, next_retry_at, last_error FROM replication_progress ORDER BY peer_id"
   psql -h localhost -p 5544 -U inventory -d inventory -c "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history ORDER BY epoch DESC LIMIT 1; SELECT peer_id, last_acked_seq, retry_count, next_retry_at, last_error FROM replication_progress ORDER BY peer_id"
   ```

   Nếu S3 được promote, tuyến mới là S3 → S4 theo batch với `batchSize` trong policy history. Nếu S4 được promote, tuyến mới là S4 → S3 delayed theo `delaySeconds` trong policy history. Ghi thử bằng `cli create` / `cli stock-in`, rồi dùng `cli inventory` xác nhận dữ liệu sau khi replica bắt kịp.
6. Xử lý lỗi:

   - **Không có ứng viên an toàn hoặc Promote thất bại:** giữ nguyên dữ liệu; kiểm tra lại trạng thái, tuple, epoch và history rồi mới thử lại.
   - **Hai PRIMARY cùng epoch:** dừng gửi ghi, giữ nguyên DB và điều tra trạng thái/log; không sửa epoch bằng SQL.
   - **History divergence:** node nhận vào `QUARANTINED`, nguồn dừng gửi; phục hồi theo mục 6.4, không nhảy qua hoặc xóa event.
   - **Tuyến mới không tiến triển hoặc replica chưa bắt kịp:** kiểm tra trạng thái replica, `replication_progress.last_acked_seq`, `epoch_history` và log node. Sau khi khôi phục kết nối, worker tiếp tục từ cursor bền. S4 → S3 cần chờ đủ `delaySeconds`; S3 → S4 cần đủ số event nghiệp vụ của một batch.

### 6.3. Primary cũ quay lại

Sau khi cụm đã `promote` một node khác lên primary ở epoch mới (ví dụ `S2` ở epoch `2`, hoặc `S3` ở epoch `3`), primary cũ (ví dụ `S1` ở epoch `1`) quay lại theo hai tình huống (thiết kế: [Primary cũ quay lại](thiet-ke.md#primary-cũ-quay-lại)):

1. **Khởi động lại sau khi sập:** chạy lại node như bình thường bằng `.\scripts\run-local.ps1 -Node S1` (hoặc `.\scripts\run-node.ps1 -Id S1` trên nhiều máy). Bước khởi động an toàn (`StartupCheck`) hỏi `GetStatus` các peer; thấy peer ở epoch lớn hơn, node tự chuyển `role = REPLICA`, `status = QUARANTINED` trước khi mở nhận ghi.
2. **Đang chạy và chỉ mất mạng trong lúc promote:** khi mạng thông lại, ngay khi node nhận `STALE_EPOCH` hoặc thấy epoch cao hơn qua `ApplyEvents` / `GetStatus` / `FetchEvents`, node tự hạ ngay về `REPLICA` (`QUARANTINED`) và ngừng nhận ghi.

Ngay sau khi tự hạ vai trò, worker phục hồi (`ReplayWorker`) liên lạc primary mới qua `FetchEvents`, tìm `start_seq` của epoch kế tiếp sau epoch cũ trong lịch sử `EPOCH_START` của primary mới, **ghi log danh sách cập nhật đã mất (`LOST UPDATES` / `LOST UPDATE`) trước khi xóa dữ liệu**, rồi xóa sạch dữ liệu cũ, chuyển `RESTORING`, replay toàn bộ qua `ReplayService`, kiểm tra bất biến và trở về `REPLICA` + `READY` (với `S1`/`S2`, nhận cập nhật mới theo chính sách ngay lập tức).

Kiểm tra danh sách cập nhật đã mất và xác nhận node đã đồng bộ xong:

```powershell
Get-Content logs\s1.log -Encoding UTF8 | Select-String 'stepping down|LOST UPDATE|old-primary|recovery completed'
java -jar cli-client/target/cli-client.jar status
java -jar cli-client/target/cli-client.jar inventory
psql -h localhost -p 5541 -U inventory -d inventory -c "SELECT role, epoch, last_issued_seq, last_applied_seq, status FROM node_state"
psql -h localhost -p 5541 -U inventory -d inventory -c "SELECT epoch, start_seq, node_id, s4_source_node FROM epoch_history ORDER BY epoch"
```

Kết quả mong đợi: `cli status` báo `S1` có `role=REPLICA`, `epoch` khớp primary mới, `status=READY`; tồn kho `cli inventory` trên `S1` khớp primary mới (không còn các ghi cục bộ bị cô lập); lệnh ghi gửi thẳng tới `S1` bị từ chối bằng `FAILED_PRECONDITION`, còn lệnh ghi gửi qua CLI tới primary mới lan truyền ngay về `S1`.

> **Lưu ý khi primary cũ là S3 hoặc S4:** `FetchEvents` vẫn áp chính sách nhận của node yêu cầu (thiết kế mục 6), nên sự kiện `EPOCH_START` của epoch mới có thể tạm bị giữ lại — S3 chờ đủ `delaySeconds`, còn S4 chờ đủ `batchSize` cập nhật nghiệp vụ. Trong lúc chưa nhận được `EPOCH_START` của epoch kế tiếp, node giữ nguyên trạng thái `QUARANTINED` và không xóa dữ liệu cục bộ. Riêng với S4, nếu sau promote cụm không phát sinh đủ cập nhật nghiệp vụ để hoàn thành lô, S4 có thể chờ vô thời hạn cho tới khi đủ lô (hoặc giảm `batchSize` qua `cli set-batch` theo mục `6.5`).

### 6.4. Replica hỏng hoặc mất dữ liệu

Node tự phát hiện và phục hồi ở nền khi thuộc vai trò `REPLICA`, không cần lệnh phục hồi thủ công trên server (thiết kế: [Phục hồi dữ liệu](thiet-ke.md#phục-hồi-dữ-liệu)):

- **Trường hợp 1 — Mất cơ sở dữ liệu replica (ví dụ S3):** xóa và tạo lại cơ sở dữ liệu trắng (`Flyway` tự migrate khi node khởi động), hoặc mô phỏng bằng script:

  ```powershell
  .\scripts\stop-local.ps1 -Node S3
  .\scripts\local-pg.ps1 reset -Node S3 -Force
  .\scripts\run-local.ps1 -Node S3
  ```

  Node khởi động ở `REPLICA` + `RESTORING` (`last_applied_seq = 0`) mà không chặn cổng gRPC; trong lúc chưa liên lạc được primary, `GetStatus` trả `RESTORING`, còn đọc tồn kho (`cli inventory --node S3`) và `Promote` bị từ chối với `UNAVAILABLE`. Khi liên lạc được primary đang phục vụ (`PRIMARY`, `READY`), node tự replay từ `seq = 1` qua `FetchEvents`. Nếu dừng giữa lúc đang replay (`.\scripts\stop-local.ps1 -Node S3`), lần khởi động lại sau (`.\scripts\run-local.ps1 -Node S3`) giữ nguyên `RESTORING` và tiếp tục từ `last_applied_seq + 1`. Riêng S3 chỉ replay các sự kiện đã qua `delaySeconds` (`committed_at + n <= now`), còn S4 chỉ replay tới hết lô đầy đủ cuối cùng; phần còn lại được nguồn gửi tiếp bình thường sau khi node về `READY`.
- **Trường hợp 2 — Dữ liệu replica bị sai hoặc nhận `CONFLICT`:** kiểm tra bất biến lúc khởi động và định kỳ mỗi 30 giây (hoặc `ApplyEvents` trả `CONFLICT`) chuyển node sang `QUARANTINED`. Khi liên lạc được primary đang phục vụ, replica tự chuyển `QUARANTINED -> RESTORING`, xóa sạch dữ liệu các bảng phục hồi trong một transaction, replay toàn bộ qua `FetchEvents`, kiểm tra lại bất biến rồi mới về `READY`. (Nếu node đang là `PRIMARY` bị `QUARANTINED`, node không tự replay: dùng `cli promote` theo mục `6.1` trước, hoặc xem [mục 8 thiết kế](thiet-ke.md#8-hạn-chế-đã-biết).)

Kiểm tra tiến trình và kết quả phục hồi:

```powershell
java -jar cli-client/target/cli-client.jar status
java -jar cli-client/target/cli-client.jar inventory --node S3
psql -h localhost -p 5543 -U inventory -d inventory -c "SELECT role, epoch, last_issued_seq, last_applied_seq, status FROM node_state"
Get-Content logs\s3.log -Encoding UTF8 | Select-String 'RESTORING|QUARANTINED|replay|READY'
```

Node phục hồi xong khi `cli status` (hoặc `.\scripts\cluster-status.ps1`) báo `status=READY`, đọc `cli inventory --node S3` khớp dữ liệu với primary (sau khi hết độ trễ S3 hoặc đủ lô S4), và `node_state` có `role = REPLICA`, `status = READY`.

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
| Replica không bắt kịp, log node gửi có `UNAUTHENTICATED`, log node nhận có `UNAUTHENTICATED method=... reason=wrong token`; hoặc `promote`, `set-delay`, `set-batch` của CLI trả `UNAUTHENTICATED` | Các node (hoặc CLI) dùng `CLUSTER_TOKEN` khác nhau: đặt cùng một giá trị ở mọi console chạy node và CLI, rồi chạy lại node ([mục 3](#3-cấu-hình)). |
| `Cannot bind gRPC port 910x` | Cổng đã bị chiếm; `doctor.ps1` chỉ ra tiến trình đang giữ cổng. |
| Lệnh ghi nhận `UNAVAILABLE` kèm `startup check not finished`, log node có `startup check waiting for peers` | Node đang chờ peer trả lời `GetStatus` (thiết kế mục 6 "Khởi động an toàn"). Chạy các node còn lại (`run-local.ps1`); node có cơ sở dữ liệu mới hoặc node lưu `PRIMARY` chạy một mình (`run-local.ps1 -Node S1`) sẽ chờ mãi, đây là hành vi đúng. Trong lúc chờ, `GetStatus` vẫn trả `status=READY` (và `role=PRIMARY` nếu đã lưu), nên `cluster-status.ps1` và `run-local.ps1` vẫn báo `READY`; xem log node để biết bước kiểm tra đã xong chưa (`startup check done`). |
| Sau khi xóa dữ liệu một node, node lên `REPLICA` + `RESTORING` thay vì `PRIMARY` | Peer còn dữ liệu nên node không tự làm primary với `seq` 0. Muốn cụm mới tinh thì xóa dữ liệu cả 4 node (dòng "Xóa dữ liệu và bắt đầu lại" ở mục 2). |
| Log build có `INTEGRATION TESTS SKIPPED` | Instance TEST chưa chạy: `.\scripts\local-pg.ps1 start -Node TEST`. |
| Cảnh báo `flyway-community-db-support … 401` hoặc `Mockito is currently self-attaching` | Không ảnh hưởng; bỏ qua. |
