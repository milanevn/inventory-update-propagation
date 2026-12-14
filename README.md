# Inventory Update Propagation

[![CI](https://github.com/milanevn/inventory-update-propagation/actions/workflows/ci.yml/badge.svg)](https://github.com/milanevn/inventory-update-propagation/actions/workflows/ci.yml)
![Java 21](https://img.shields.io/badge/Java-21-blue)
![PostgreSQL 16](https://img.shields.io/badge/PostgreSQL-16-336791)

Hệ thống quản lý kho phân tán gồm bốn node, với cơ chế replication tự xây dựng ở tầng ứng dụng: một node ghi, ba chính sách lan truyền, promote thủ công khi primary sập và phục hồi dữ liệu bằng replay.

## Tổng quan

```text
Client ──gRPC──> S1 PRIMARY ──ngay lập tức──> S2 REPLICA ──mỗi n cập nhật──> S4 REPLICA
                     └──────── sau n giây ─────────> S3 REPLICA
```

- **Một node ghi.** Chỉ primary nhận lệnh nhập, xuất kho; dữ liệu và operation log được ghi trong cùng một transaction; operation log đồng thời là hàng chờ gửi, mỗi replica có một con trỏ đến vị trí đã nhận. Mọi node đều phục vụ đọc.
- **Ba chính sách lan truyền:** S2 nhận ngay sau commit, S3 nhận sau tối thiểu n giây, S4 nhận theo lô đủ n cập nhật. Hai tham số đổi được khi hệ thống đang chạy.
- **Giao nhận an toàn khi có lỗi:** at-least-once kết hợp áp dụng idempotent, sắp thứ tự theo `(epoch, seq)`, phát hiện trùng và thiếu sự kiện, tự lấy bù.
- **Thay thế primary có kiểm soát:** lệnh `promote` đưa node có dữ liệu mới nhất lên làm primary; fencing bằng epoch bảo đảm chỉ lịch sử của primary mới được giữ lại, ghi mà primary cũ nhận khi bị cô lập được liệt kê là đã mất.
- **Phục hồi bằng replay:** node có dữ liệu hỏng được dựng lại từ operation log.

Thiết kế chi tiết: [docs/thiet-ke.md](docs/thiet-ke.md).

**Tình trạng triển khai:** các chức năng của thiết kế đã được cài và có test: ghi nguyên tử tại primary (`InventoryService.ExecuteCommand`, chống trùng request), đọc ở mọi node, `ReplicationService` (`ApplyEvents`, `FetchEvents`), worker gửi theo con trỏ từng đích với retry backoff lưu bền, lấy bù khi thiếu sự kiện, ba chính sách lan truyền (S2 ngay, S3 trễ `delaySeconds`, S4 theo lô `batchSize`) và đổi tham số khi đang chạy qua `UpdatePolicy`. Phần phục hồi gồm khởi động an toàn, kiểm tra bất biến tồn kho lúc khởi động và định kỳ, phục hồi replica bằng replay `FetchEvents`, `NodeService.Promote` thủ công kèm `epoch` và xử lý primary cũ quay lại (tự hạ vai trò, liệt kê cập nhật mất). RPC giữa các node xác thực bằng `CLUSTER_TOKEN`. Không có failover tự động: promote luôn do người vận hành thực hiện. Kiểm chứng trên 4 máy thật trong LAN (T17) chưa chạy; trạng thái từng kịch bản nghiệm thu nằm ở database Kịch bản nghiệm thu, không ghi lại ở đây.

## Yêu cầu

- JDK 21
- PostgreSQL 16 ([cách cài](docs/van-hanh.md#1-cài-đặt))
- Windows 10/11 với PowerShell 5.1+

Không cần cài Maven; repository có kèm Maven Wrapper.

## Bắt đầu nhanh

```powershell
git clone https://github.com/milanevn/inventory-update-propagation.git
cd inventory-update-propagation

.\scripts\local-pg.ps1 init          # tạo PostgreSQL cho S1..S4 (5541..5544) và TEST (5549)
.\scripts\doctor.ps1                 # kiểm tra môi trường, không được có dòng FAIL
.\mvnw.cmd -B -ntp clean install     # build, unit test và integration test
.\scripts\run-local.ps1              # chạy S1..S4, chờ đến khi GetStatus trả status=READY (chưa chắc đã nhận ghi, xem docs/van-hanh.md mục 4)
.\scripts\cluster-status.ps1         # xem trạng thái các node
```

Kết quả mong đợi:

```text
localhost:9101 -> node=S1 role=PRIMARY epoch=1 issued=0 applied=0 lag=0 status=READY
localhost:9102 -> node=S2 role=REPLICA epoch=1 issued=0 applied=0 lag=0 status=READY
...
```

Dừng cụm: `.\scripts\stop-local.ps1`, rồi `.\scripts\local-pg.ps1 stop`.

## Sử dụng

S1..S4 lắng nghe gRPC trên cổng 9101..9104; S1 là primary mặc định. Mọi thao tác dùng client dòng lệnh (sau khi build):

```powershell
$cli = 'cli-client/target/cli-client.jar'
java -jar $cli --help                          # liệt kê các lệnh
java -jar $cli status                          # trạng thái S1..S4 và độ trễ so với primary
java -jar $cli create P-01 "But bi" hop        # tạo sản phẩm
java -jar $cli stock-in P-01 10                # nhập kho
java -jar $cli stock-out P-01 3                # xuất kho
java -jar $cli inventory P-01                  # tồn kho của P-01 trên từng node
java -jar $cli inventory --node S3             # toàn bộ tồn kho trên S3
java -jar $cli set-delay 10                    # delaySeconds của tuyến S3
java -jar $cli set-batch 5                     # batchSize của tuyến S4
java -jar $cli promote                         # đưa node mới nhất lên primary khi primary đã sập
```

- Lệnh ghi (`create`, `stock-in`, `stock-out`, `set-delay`, `set-batch`) tự tìm primary qua `GetStatus` và tự sinh `request_id`, in ra trước khi gửi. Khi node không trả lời hoặc hết thời gian chờ, CLI gửi lại với cùng `request_id` tối đa 3 lần. Muốn tự gửi lại một lệnh, thêm `--request-id <uuid>` đã in ra.
- Hai node cùng là `PRIMARY` trong cùng epoch: CLI báo lỗi và không gửi lệnh ghi.
- `create`, `stock-in`, `stock-out` nhận thêm `--node S2` (hoặc `host:port`): gửi thẳng tới node đó, không tìm primary, để kiểm tra node không phải primary từ chối ghi (`FAILED_PRECONDITION`).
- Địa chỉ node lấy từ `PEER_S1` … `PEER_S4` (mặc định `localhost:9101` … `localhost:9104`). `status` nhận thêm danh sách `host:port` nếu muốn hỏi node khác.
- Mã thoát: `0` thành công, `1` lỗi (kể cả khi có node không trả lời), `2` sai cú pháp.

Hiện `status`, `create`, `stock-in`, `stock-out`, `inventory`, `set-delay`, `set-batch`, `promote` đã chạy với server (xem "Tình trạng triển khai").

Cổng, biến môi trường, quản lý cụm, triển khai trên 4 máy và quy trình xử lý sự cố: [docs/van-hanh.md](docs/van-hanh.md).

## Phát triển

```powershell
.\mvnw.cmd -B -ntp clean verify      # build và chạy toàn bộ test
```

Integration test chạy trên PostgreSQL thật ở instance TEST (cổng 5549); khởi động bằng `.\scripts\local-pg.ps1 start -Node TEST`. Quy trình nhánh, Pull Request, quy ước code và cách chạy từng test: [CONTRIBUTING.md](CONTRIBUTING.md).

## Cấu trúc thư mục

| Thư mục | Nội dung |
|---|---|
| `contracts/` | Hợp đồng gRPC (`.proto`) và stub Java sinh tự động |
| `common-domain/` | Sự kiện domain và port, không phụ thuộc gRPC |
| `node-server/` | Server dùng chung cho S1..S4: gRPC, nghiệp vụ, replication, phục hồi, migration Flyway |
| `cli-client/` | Client dòng lệnh |
| `scripts/` | Script quản lý PostgreSQL, chạy và dừng node, kiểm tra môi trường |

## Tài liệu

| Tài liệu | Đọc khi |
|---|---|
| [docs/thiet-ke.md](docs/thiet-ke.md) | Cần hiểu hệ thống: yêu cầu, kiến trúc, luồng xử lý, giao thức, sự cố và phục hồi, quyết định kỹ thuật |
| [docs/van-hanh.md](docs/van-hanh.md) | Cần cài đặt, chạy cụm, cấu hình, triển khai 4 máy, xử lý sự cố |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Bắt đầu viết code: nhánh, Pull Request, quy ước code, viết và chạy test |

## Công nghệ

Java 21 · Spring Boot (non-web) · gRPC + Protocol Buffers · PostgreSQL 16 · Spring JDBC + Flyway · Maven Wrapper · JUnit 5 · GitHub Actions
