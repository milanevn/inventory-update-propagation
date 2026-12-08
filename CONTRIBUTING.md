# Hướng dẫn đóng góp

## 1. Chuẩn bị

1. Làm theo [Bắt đầu nhanh](README.md#bắt-đầu-nhanh) đến khi cả 4 node `READY` và integration test không bị bỏ qua.
2. Đặt `git config user.name` và `user.email` khớp tài khoản GitHub (nên dùng email noreply của GitHub). Trên Windows, đặt thêm `git config core.fileMode false`.
3. Đọc [docs/thiet-ke.md](docs/thiet-ke.md) trước khi sửa phần replication, phục hồi hoặc giao thức.
4. Nếu dùng AI coding agent: quy tắc cho agent nằm trong [AGENTS.md](AGENTS.md) (Claude Code đọc qua `CLAUDE.md`). Agent không thay thế việc tự review trước khi mở Pull Request.

## 2. Nhánh và Pull Request

`main` là nhánh duy nhất lâu dài: luôn build, test và chạy được cụm 4 node. Mỗi việc làm trên một nhánh ngắn hạn, tạo từ `main`, xóa sau khi merge. Tên nhánh theo một trong các loại sau; không tạo loại nhánh khác.

| Loại | Mẫu tên | Ví dụ |
|---|---|---|
| Tính năng | `feature/<module>-<mo-ta>` | `feature/replication-apply-events` |
| Hợp đồng và schema | `contract/<mo-ta>` | `contract/schema-v3` |
| Sửa lỗi | `fix/<module>-<mo-ta>` | `fix/policy-batch-flush` |
| Kiểm thử | `test/<mo-ta>` | `test/e2e-faults` |
| Vận hành | `ops/<mo-ta>` | `ops/ready-check` |
| Tài liệu | `docs/<mo-ta>` | `docs/branch-naming` |

- `<module>` là module hoặc package trong [thiết kế](docs/thiet-ke.md#3-kiến-trúc): `core`, `inventory`, `replication`, `policy`, `recovery`, `cli`, `node-server`. `<mo-ta>` gồm 2–4 từ tiếng Anh, chỉ chữ thường không dấu, số và `-` (Windows không phân biệt hoa thường trong tên nhánh).
- Chọn loại theo thứ tự, dừng ở dòng đầu tiên khớp:
  1. Sửa `inventory.proto` hoặc thêm migration → `contract/`. Nên tách thành Pull Request nhỏ, merge trước phần tính năng dùng nó.
  2. Sửa lỗi của code đã merge → `fix/`.
  3. Chỉ sửa khung test, test nhiều node, script chèn lỗi hoặc E2E → `test/`.
  4. Chỉ sửa script, build hoặc cách chạy cụm → `ops/`.
  5. Chỉ sửa tài liệu → `docs/`.
  6. Còn lại → `feature/`.
- Test của chính tính năng và phần cập nhật `docs/thiet-ke.md` đi cùng nhánh `feature/` hoặc `fix/` của thay đổi đó, không tách nhánh riêng.

```powershell
git switch main; git pull
git switch -c feature/replication-apply-events
```

- Không push trực tiếp lên `main`; mọi thay đổi đi qua Pull Request.
- Trước khi mở Pull Request: cập nhật `main` mới nhất vào nhánh của mình (`git pull origin main`) và chạy `mvnw verify`.
- Pull Request nhỏ, một mục đích, ghi rõ mã công việc và kịch bản nghiệm thu liên quan. Chỉ chứa phần của công việc đó; việc phát hiện thêm (của công việc khác hoặc chưa ai nhận) ghi vào mục "Ngoài phạm vi" để maintainer giao, không làm kèm. Nhánh sống ngắn; việc lớn thì chia thành nhiều Pull Request.
- Chỉ maintainer merge Pull Request; thành viên khác review và approve nhưng không merge được (ruleset của `main` chặn). Maintainer chỉ merge khi có ít nhất một approve của người khác và CI xanh, dù GitHub cho maintainer bỏ qua hai điều kiện này. Thay đổi giao thức, schema hoặc quyền ghi của primary cần maintainer duyệt.
- Merge bằng *Squash and merge*: mỗi Pull Request thành một commit trên `main`, tiêu đề Pull Request là commit message.
- Khi các kịch bản nghiệm thu của một mốc đều đạt, maintainer gắn tag `v0.<n>.0` trên `main`; tag là mốc có thể quay lại.
- Commit message và tiêu đề Pull Request theo [Conventional Commits](https://www.conventionalcommits.org/): giữ type và scope theo quy ước tiếng Anh, scope là tên module; phần mô tả sau dấu `:` viết bằng tiếng Việt. Ví dụ: `feat(replication): áp dụng lô sự kiện liên tục`, `fix(inventory): từ chối xuất kho vượt tồn`.

## 3. Quy ước code

- **Giao thức:** `contracts/src/main/proto/inventory.proto` là nguồn chuẩn duy nhất. Không sửa code sinh tự động. Thay đổi không tương thích ngược phải được thống nhất trước khi merge.
- **Schema:** không sửa migration đã phát hành; mọi thay đổi là migration mới `V<n>__<mo_ta>.sql`. Số `<n>` cấp theo thứ tự merge vào `main`: trước khi merge, nếu `main` đã có migration cùng số thì đổi số của mình sang số kế tiếp và chạy lại test. Kiểm migration chưa merge bằng integration test (instance TEST chạy Flyway `clean` mỗi lần); nếu đã chạy nó trên cụm cục bộ rồi mới sửa nội dung hoặc đổi số, node sẽ dừng với lỗi Flyway: xử lý theo [vận hành, mục 7](docs/van-hanh.md#7-lỗi-thường-gặp).
- **Package:** đặt code vào đúng package theo [thiết kế](docs/thiet-ke.md#3-kiến-trúc).
- **gRPC service:** chỉ cần là Spring bean kế thừa lớp `*ImplBase` sinh từ `.proto`; service được đăng ký tự động, không sửa `GrpcServerLifecycle` (ngoại lệ duy nhất: gắn `ServerInterceptor` kiểm tra token).
- **Cấu hình:** không hardcode địa chỉ, cổng hay vai trò node; mọi giá trị lấy từ cấu hình.
- **Logging:** dùng SLF4J, không dùng `System.out` trong server. Log replication có `seq` và `event_id`.
- **Phiên bản thư viện:** chỉ khai báo trong `pom.xml`; thư viện có trong BOM không ghi version riêng. Không dùng Lombok.
- **Quyết định kỹ thuật mới:** thêm vào [thiết kế, mục 7](docs/thiet-ke.md#7-quyết-định-kỹ-thuật) trong cùng Pull Request.

## 4. Kiểm thử

| Loại | Tên lớp | Chạy bởi | Cơ sở dữ liệu |
|---|---|---|---|
| Unit test | `*Test` | Surefire, trong `mvnw verify` | Không dùng |
| Integration test | `*IT`, kế thừa `AbstractNodeIT` | Failsafe, trong `mvnw verify` | Instance TEST (`localhost:5549`); CI dùng service `postgres:16` trên cùng cổng |
| Integration test nhiều node | `*IT`, dùng `NodeCluster` | Failsafe, trong `mvnw verify` | Instance TEST, mỗi node một cơ sở dữ liệu `inventory_s1..inventory_s4` |

`AbstractNodeIT` khởi động node thật (S1, PRIMARY) và chạy Flyway `clean` + `migrate` mỗi Spring context; chi tiết trong Javadoc của lớp này, ví dụ mẫu là `NodeStatusIT`. Node trong test được cô lập khỏi cụm dev đang chạy trên cùng máy:

- Mỗi Spring context có cổng gRPC riêng, nên các lớp IT có cấu hình khác nhau chạy cùng một lần `verify` không tranh cổng. Gọi node qua `grpcPort()`, không ghi cứng cổng.
- `cluster.peers.s1..s4` trỏ tới `localhost:1`, nơi không có ai nghe, nên node trong test không gửi sự kiện tới `localhost:9101..9104`.
- Node lấy thời gian từ bean `java.time.Clock` (package `config`). Test hành vi theo thời gian thay bean này bằng `MutableClock` qua `@TestBean` rồi chỉnh thời gian bằng `advance(...)`; ví dụ trong `NodeIsolationIT`.
- Tên lớp IT không bắt đầu bằng `Test`: Surefire mặc định chạy cả lớp `Test*` như unit test.

Quy tắc:

- Mỗi test tự chuẩn bị và dọn dữ liệu của mình; không phụ thuộc thứ tự chạy.
- Integration test không được kết nối tới cơ sở dữ liệu của S1..S4.
- Code đọc thời gian từ bean `Clock`, không gọi `Instant.now()`. Chính sách trễ được test bằng đồng hồ mô phỏng, không dùng `sleep`.
- Không mô phỏng split-brain bằng cách chỉ đổi cờ vai trò trong bộ nhớ; dừng node thật bằng `stop-local.ps1`, dừng cơ sở dữ liệu bằng `local-pg.ps1 stop`.
- Integration test kế thừa `AbstractNodeIT` kiểm logic của một node. Muốn node đóng vai replica, cập nhật `node_state.role` trong test (vai trò lấy từ `node_state`) và gọi RPC qua stub gRPC như `NodeStatusIT`.
- Kịch bản cần 2–4 node viết bằng `NodeCluster` trong package `support`. Ví dụ mẫu là `MultiNodeClusterIT`: lan truyền S1 → S2, và gửi bù khi S2 khởi động lại. Chính sách trễ S3 và lô S4 cũng viết được bằng `NodeCluster` nhưng chưa có test. `NodeCluster.start("S1", "S2", ...)` xóa sạch cơ sở dữ liệu của các node đó trên instance TEST (tự tạo nếu chưa có), chạy mỗi node trong một Spring context riêng với cổng gRPC tự chọn và peer trỏ lẫn nhau; S1 là PRIMARY, node còn lại là REPLICA, worker replication chạy như thật. Bước kiểm tra khi khởi động (thiết kế mục 6 "Khởi động an toàn") tắt bằng `node.startup-check.enabled=false`, nên node nhận ghi ngay; node ngoài cụm không bao giờ trả lời nên nếu bật thì S1 chờ mãi. Mỗi node dùng pool tối đa 4 kết nối, vì các Spring context của `AbstractNodeIT` được cache vẫn giữ kết nối tới instance TEST (`max_connections` 100). Hàm tiện ích: `execute(...)` gửi lệnh tới S1, `status(...)`, `inventory(...)`, `awaitLastAppliedSeq(node, seq)` chờ có thời hạn, `stop(node)` và `restart(node)` giữ nguyên cổng và dữ liệu, `jdbc(node)`, `bean(node, type)`. Mọi node dùng chung một `MutableClock` (`clock()`). Mỗi test tạo cụm mới trong `try (NodeCluster cluster = ...)`.
- `NodeCluster.stop` dừng node gọn gàng (đóng Spring context). Chặn mạng, crash thật, promote và primary cũ quay lại vẫn nghiệm thu bằng E2E trên cụm cục bộ: `run-local.ps1`, CLI và script chèn lỗi; ghi lệnh đã chạy và kết quả làm bằng chứng.
- Test của một kịch bản nghiệm thu ghi mã kịch bản (`Txx`) trong Javadoc. Danh sách kịch bản nghiệm thu do maintainer quản lý ngoài repo; hỏi maintainer khi chưa rõ mã của việc mình làm.

| Chạy | Lệnh |
|---|---|
| Toàn bộ | `.\mvnw.cmd -B -ntp clean verify` |
| Một unit test | `.\mvnw.cmd -pl node-server -am test "-Dtest=NodePropertiesTest" "-Dsurefire.failIfNoSpecifiedTests=false"` |
| Một integration test | `.\mvnw.cmd -pl node-server -am verify "-Dit.test=NodeStatusIT" "-Dtest=none" "-Dsurefire.failIfNoSpecifiedTests=false"` |
| Build nhanh `node-server`, bỏ qua test (đã `install` ít nhất một lần) | `.\mvnw.cmd -o -pl node-server package -DskipTests` |

Trong PowerShell, tham số `-D` có dấu chấm phải đặt trong ngoặc kép. Khi chạy cục bộ mà instance TEST chưa bật, integration test bị bỏ qua kèm cảnh báo `INTEGRATION TESTS SKIPPED`; trên CI, trường hợp này làm build thất bại.

CI có thêm job `scripts` chạy trên Windows: phân tích cú pháp mọi `scripts/*.ps1` bằng Windows PowerShell và báo lỗi nếu file có ký tự ngoài ASCII.

## 5. Definition of Done

- [ ] `mvnw verify` thành công, integration test không bị bỏ qua.
- [ ] Có test cho trường hợp thành công, trùng lặp, lỗi mạng hoặc crash, và các bất biến dữ liệu liên quan.
- [ ] Không có secret trong mã nguồn hoặc cấu hình được commit.
- [ ] Tài liệu được cập nhật khi giao thức, schema hoặc cách vận hành thay đổi.
- [ ] Đã chạy thử trên cụm cục bộ và được review.
