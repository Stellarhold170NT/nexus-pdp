---
name: bug-taxonomy
description: Phân loại bug theo tầng (Repo, Build, Database, Backend, Concurrency, Security, Lifecycle) để nhận diện, lập kế hoạch kiểm thử và truy tìm bug phức tạp trong hệ thống phân tán; kèm trục phán quyết "đây có thật là bug không".
version: 1.1.0
tags: [bug-taxonomy, debugging, code-review, state-space]
---

# SKILL: Bug Taxonomy & Defect Identification

# Phân loại bug theo tầng (Repo / DB / BE / FE) — bản mở rộng

> Mục đích: gắn nhãn mỗi bug sau khi fix, đếm loại nào lặp nhiều nhất, rồi thêm biện pháp phòng ngừa tương ứng.
>
> Cấu trúc: mục 1-5 liệt kê loại bug theo tầng (backend chi tiết nhất ở mục 3); mục 6 phân tầng theo *khả năng agent phát hiện*; mục 7 phân mức theo *ai phán quyết đó có phải bug thật*.
>
> Lưu ý về nguồn: danh sách là tổng hợp của người soạn, có tham khảo các nghiên cứu và danh mục ở cuối file (concurrency, hệ thống phân tán, lỗi tích hợp microservice, CWE, OWASP API). Đây không phải bản chép lại từ nguồn nào và không đảm bảo đầy đủ. Phân tầng ở mục 6-7 là đánh giá của người soạn, trừ chỗ ghi rõ là tóm tắt từ bài nguồn.

---

## 1. Repo / Build / DevOps

- **Dependency**: lệch version, lockfile không đồng bộ, breaking change khi nâng cấp, peer dependency conflict, package bị xóa/deprecated, transitive dependency đổi hành vi, supply chain (package độc hại, typosquatting).
- **Môi trường**: "máy tôi chạy được" (khác OS, runtime version, timezone, locale, filesystem phân biệt hoa/thường), thiếu hoặc sai biến môi trường, config dev/staging/prod lệch nhau.
- **Build/CI**: pass local nhưng fail CI, cache cũ, thứ tự step sai, flaky test, test phụ thuộc thứ tự/dữ liệu chung, tree-shaking làm mất code, build không tái lập được.
- **Git/merge**: merge conflict giải sai, revert sót, nhánh lệch nhau, commit nhầm file (.env, build output, file lớn).
- **Deploy**: migration chạy sai thứ tự, deploy FE/BE lệch version, rollback không được, thiếu feature flag, config không được deploy kèm code.
- **Secrets/Security config**: lộ key trong repo/log/bundle, CORS sai, thiếu HTTPS/cookie flag, quyền IAM quá rộng.
- **Lifecycle hệ thống**: thứ tự khởi động service sai, health check sai (báo healthy khi chưa sẵn sàng), thiếu graceful shutdown, rolling update chạy 2 version cùng lúc, cron/job chạy chồng sau deploy.
- **Upgrade/Config fault**: lỗi config đơn giản (typo), lỗi config ngữ nghĩa (giá trị hợp lệ nhưng sai ý), nâng cấp làm vỡ tương thích giữa các thành phần.
- **Observability hạ tầng**: thiếu log/metric/trace, log không có correlation ID, alert sai ngưỡng, dashboard không phản ánh lỗi thật.

## 2. Database

- **Schema/Migration**: migration không idempotent, không rollback được, lock bảng lớn khi migrate, thiếu index, sai kiểu dữ liệu, default/nullable sai, đổi cột làm vỡ code cũ đang chạy (không theo expand/contract).
- **Toàn vẹn dữ liệu**: thiếu constraint (unique, FK, not null, check), orphan record, dữ liệu trùng, dữ liệu rác từ legacy, trạng thái mâu thuẫn giữa các bảng.
- **Query**: N+1, thiếu index, full table scan, join sai gây nhân đôi dòng, `NULL` xử lý sai (`= NULL`, `NOT IN` với NULL), phân trang offset trôi, sort không ổn định, `LIKE`/collation sai, `SELECT *` vỡ khi đổi schema.
- **Transaction/Concurrency**: race condition, lost update, write skew, phantom read, deadlock, isolation level không phù hợp, transaction quá dài, quên commit/rollback, replica lag (đọc dữ liệu cũ sau khi ghi).
- **Kiểu dữ liệu**: timezone/datetime, làm tròn tiền (float thay vì decimal), tràn int/bigint, encoding (Unicode, tiếng Việt có dấu, emoji 4 byte), phân biệt hoa thường, độ chính xác timestamp.
- **Vận hành**: connection pool cạn, connection leak, backup/restore lỗi, seed data sai, soft delete không được lọc, truy vấn nặng làm nghẽn DB.
- **Lifecycle dữ liệu**: cascade delete xóa quá tay hoặc thiếu cascade gây orphan, trigger/hook chạy ngoài ý muốn, dữ liệu hết hạn (TTL/archive) không dọn, bản ghi kẹt trạng thái (`processing` mãi mãi), dữ liệu đã xóa nhưng cache/index tìm kiếm còn.
- **Nhất quán giữa các kho dữ liệu**: DB và search index/cache/data warehouse lệch nhau, dual-write không atomic (ghi DB xong nhưng ghi queue lỗi).

## 3. Backend

### 3.1 Logic nghiệp vụ
- Sai điều kiện (`>` vs `>=`), off-by-one, đảo ngược điều kiện, thiếu `else`.
- Thiếu edge case: rỗng, null, 0, số âm, số rất lớn, một phần tử, trùng lặp.
- State machine cho phép chuyển trạng thái sai, thiếu trạng thái, trạng thái không thể thoát.
- Thứ tự xử lý sai (tính thuế trước/sau giảm giá, áp dụng rule sai độ ưu tiên).
- Tính toán tiền/số lượng: làm tròn, đơn vị tiền tệ, chia cho 0, tràn số, cộng dồn sai số.
- Xử lý ngày giờ: timezone, DST, tuần/tháng/năm biên, năm nhuận, "cuối tháng".
- Thiếu idempotency trong nghiệp vụ (bấm 2 lần = trừ tiền 2 lần).
- Sai giả định nghiệp vụ (hiểu sai yêu cầu, requirement mơ hồ, spec thay đổi mà code không đổi).
- Copy-paste sai (sửa một chỗ quên chỗ giống hệt), code chết, logic trùng lặp nhiều nơi lệch nhau.
- Feature flag: flag bật/tắt gây trạng thái không được test, flag cũ không dọn.

### 3.2 Input / Validation / Parsing
- Thiếu validate (kiểu, độ dài, range, format, enum, bắt buộc), chỉ validate ở FE.
- Validate một thứ nhưng dùng thứ khác (không dùng giá trị đã chuẩn hóa), hoặc giá trị đổi giữa lúc kiểm tra và lúc dùng (TOCTOU).
- Parse sai: JSON/XML/CSV, số thập phân theo locale, ngày giờ nhiều format, boolean dạng chuỗi (`"false"` là truthy trong JS/Python).
- Encoding: UTF-8/Unicode normalization (NFC vs NFD tiếng Việt), BOM, ký tự điều khiển, null byte.
- Mass assignment: nhận field client không được phép gửi (`isAdmin`, `price`).
- Giới hạn kích thước: body, file upload, mảng, độ sâu JSON, số trang/limit không giới hạn.
- Duck typing: nhận `"123"` thay vì `123`, mảng thay vì object, object thay vì chuỗi.
- Sai xử lý trường optional vs null vs missing (PATCH không phân biệt "không gửi" và "gửi null").

### 3.3 API contract / Tích hợp giữa các service
- Response shape đổi, thiếu field, đổi tên field, đổi kiểu, đổi ý nghĩa mà không đổi version.
- Status code sai, header sai (Content-Type, Cache-Control, CORS), method sai (GET có side-effect).
- Không tương thích ngược/xuôi (producer đổi trước consumer, rolling deploy).
- Tài liệu/OpenAPI lệch với thực tế.
- Lệch schema giữa các microservice, shared library khác version.
- Sai thứ tự gọi API (API misuse: gọi `confirm` trước `create`), thiếu bước, sai tham số.
- Thiếu hoặc sai timeout, retry, circuit breaker, fallback giữa các service.
- Service discovery/DNS/load balancer: gọi nhầm instance, kết nối tới instance đã chết, DNS cache cũ.
- Lỗi tích hợp event/message: schema event đổi, event thiếu field, consumer xử lý event cũ, event gửi trùng hoặc sai thứ tự, mất event.
- Webhook: không verify chữ ký, không idempotent, không xử lý gửi lại, không phản hồi nhanh khiến bên gửi retry.
- Lệch giữa môi trường test/mock và thật (mock luôn thành công, sandbox của bên thứ ba khác production).
- Phụ thuộc vòng giữa các service (A gọi B gọi A), cascading failure.

### 3.4 Authentication / Authorization / Session
- Thiếu kiểm tra quyền (missing authorization), kiểm tra quyền chỉ ở FE.
- **BOLA/IDOR**: truy cập object của người khác bằng cách đổi ID.
- **BFLA**: user thường gọi được endpoint admin.
- **BOPLA**: đọc/ghi được thuộc tính không được phép của object (lộ field nhạy cảm, mass assignment).
- Role check sót ở một endpoint, một HTTP method, hoặc một đường (API v1 cũ).
- Broken authentication: brute force không giới hạn, token dự đoán được, so sánh token không constant-time, reset password yếu.
- Token/JWT: không verify chữ ký, chấp nhận `alg: none`, không kiểm tra `exp`/`aud`/`iss`, token không thu hồi được, lưu thông tin nhạy cảm trong payload.
- Session: không invalidate khi đổi mật khẩu/logout, session fixation, TTL sai.
- Multi-tenant: thiếu lọc `tenant_id` trong một query, cache dùng chung không tách tenant (rò dữ liệu giữa khách hàng).
- Privilege escalation qua default permission sai, role kế thừa sai.
- Lạm dụng business flow (OWASP: Unrestricted Access to Sensitive Business Flows): mua hàng số lượng lớn bằng bot, lạm dụng mã giảm giá, spam đăng ký.

### 3.5 Security (injection và các lỗi phổ biến)
- SQL injection, NoSQL injection, OS command injection, LDAP/XPath/Template injection.
- XSS (lưu/phản chiếu), CSRF, open redirect, clickjacking.
- **SSRF**: server fetch URL do user cung cấp (truy cập metadata cloud, mạng nội bộ).
- Path traversal / đọc ghi file tùy ý, upload file nguy hiểm (không kiểm tra loại/nội dung/tên), zip slip.
- Deserialization không an toàn, XXE.
- Lộ thông tin: stack trace, secret trong log, PII trong URL/log, error message tiết lộ tồn tại user.
- Cấu hình sai: debug mode ở production, CORS `*` kèm credentials, thiếu security header, endpoint admin/actuator/swagger lộ ra ngoài.
- Quản lý inventory API kém: endpoint cũ/ẩn/debug còn sống, version cũ không vá.
- Tin tưởng dữ liệu từ API bên thứ ba mà không validate (unsafe consumption of APIs).
- Crypto sai: tự viết crypto, hash mật khẩu bằng hash nhanh (MD5, SHA-1/SHA-256 thuần) thay vì thuật toán chuyên dụng (bcrypt, scrypt, Argon2), thiếu salt, IV/nonce tái sử dụng, random không an toàn cho token.
- Rò secret qua log, error tracker, URL, repo.
- Race tạo lỗ hổng (TOCTOU, double spend, dùng mã một-lần nhiều lần).
- Lỗi bộ nhớ (với C/C++/Rust unsafe/native extension): buffer overflow, out-of-bounds read/write, use-after-free, integer overflow.

### 3.6 Concurrency / Async / Thread-safety
- **Atomicity violation**: chuỗi thao tác cần nguyên tử (check-then-act, read-modify-write) bị xen vào giữa.
- **Order violation**: giả định thứ tự thực thi nhưng không được đảm bảo (dùng biến trước khi khởi tạo xong).
- **Deadlock**: khóa theo thứ tự khác nhau, giữ khóa khi gọi ra ngoài, lock trong lock.
- **Race condition** trên biến chia sẻ, singleton, cache in-memory, file, biến toàn cục.
- Bug liên quan nhiều biến (cập nhật 2 biến phải nhất quán nhưng khóa riêng từng biến).
- Livelock, starvation, priority inversion.
- Thiếu hoặc sai memory visibility/volatile/memory barrier.
- Không thread-safe: dùng collection/formatter/regex/connection không an toàn đa luồng, object mutable chia sẻ.
- Async: quên `await`, promise không được bắt, chạy tuần tự khi cần song song (hoặc ngược lại), `Promise.all` fail-fast bỏ sót, callback chạy 2 lần, event loop bị chặn bởi tác vụ đồng bộ nặng.
- Thread/worker pool cạn (blocking call trong pool nhỏ), thread leak, goroutine leak, unbounded concurrency.
- Distributed lock sai: lock hết hạn trong khi vẫn đang xử lý, không có fencing token, lock không được giải phóng khi crash.
- Optimistic locking thiếu version → ghi đè lẫn nhau (lost update).
- Double submit / duplicate request không có idempotency key.
- Thao tác "check rồi insert" thay vì dùng unique constraint.

### 3.7 Xử lý lỗi / ngoại lệ
- **Nuốt lỗi**: `catch` rỗng, chỉ log rồi bỏ qua, mất dấu nguyên nhân gốc.
- **Bắt quá rộng/quá hẹp**: `catch (Exception)` che bug thật; không bắt loại lỗi cần xử lý nên crash.
- **Mất ngữ cảnh**: rethrow làm mất stack trace, bọc lỗi nhưng không giữ cause, message lỗi vô nghĩa.
- **Trạng thái dở dang khi lỗi**: lỗi giữa chừng làm dữ liệu nửa vời (đã trừ tiền chưa tạo đơn), thiếu rollback/compensation.
- **Không dọn tài nguyên khi lỗi**: thiếu `finally`/`defer`/`using` nên rò connection, file handle, lock.
- **Sai status code / format lỗi**: 200 kèm lỗi trong body, 500 cho lỗi client, mỗi endpoint một format lỗi.
- **Lộ thông tin nội bộ** qua message lỗi.
- **Retry sai cách**: retry vô hạn, không backoff/jitter, retry lỗi không phục hồi được (4xx), retry thao tác không idempotent.
- **Lỗi async không bắt**: unhandled rejection, lỗi trong callback/event handler/job nền/thread bị mất.
- **Partial failure**: batch có 1 phần tử lỗi làm hỏng cả batch, hoặc lỗi bị bỏ sót lặng lẽ.
- **Fallback/default che giấu bug**: giá trị mặc định thay thế khi lỗi khiến sai dữ liệu mà không ai biết.
- **Lỗi lạm dụng exception làm control flow**, hoặc ngược lại dùng mã lỗi mà không ai kiểm tra.
- **Panic/crash không kiểm soát** làm sập cả process thay vì cô lập request.
- **Lỗi lúc xử lý lỗi**: code trong `catch`/`finally` tự ném lỗi, che mất lỗi gốc.
- **Thiếu phân biệt lỗi tạm thời và lỗi vĩnh viễn** (transient vs permanent).
- **Poison message**: một message lỗi làm consumer lặp vô hạn, không có dead-letter queue.

### 3.8 Lifecycle (vòng đời)
- **Khởi động/tắt**: khởi tạo sai thứ tự (dependency chưa sẵn sàng), nhận traffic trước khi warm-up xong, thiếu graceful shutdown, không xử lý SIGTERM, job đang chạy bị cắt, mất request đang xử lý.
- **Phạm vi đối tượng (DI scope)**: singleton giữ state theo request (rò dữ liệu user này sang user khác), scoped/transient dùng sai, captive dependency.
- **Rò tài nguyên**: không đóng connection, stream, timer, listener, subscription, temp file, cursor.
- **Job/Queue**: job chạy 2 lần, job kẹt, không có DLQ, visibility timeout ngắn hơn thời gian xử lý, không dọn job chết, job lên lịch trùng khi scale nhiều instance.
- **Cache/Session**: TTL sai, không invalidate khi dữ liệu đổi, cache stampede / thundering herd khi nhiều key hết hạn đồng loạt, negative cache sai.
- **Token/Credential**: không refresh, refresh đồng thời nhiều lần (race), xoay key làm hỏng client cũ.
- **Serverless/container**: state còn sót giữa các lần gọi (warm container), cold start mất kết nối, filesystem tạm đầy.
- **Hot reload / config reload**: config đổi nhưng không áp dụng hoặc áp dụng nửa chừng.
- **Scheduled task**: cron chạy sai timezone, chạy chồng lên lần trước, bỏ sót khi server down, chạy đồng thời trên nhiều node.
- **Graceful degradation**: dependency chết nhưng app không chạy ở chế độ giảm chức năng.

### 3.9 Distributed systems / Reliability
- **Retry storm / thundering herd**: backend chậm, mọi client retry cùng lúc làm tải nhân lên, hệ thống không hồi phục.
- **Metastable failure**: hệ thống kẹt ở trạng thái xấu dù nguyên nhân gốc đã hết (do retry, cache lạnh, hàng đợi đầy).
- **Cascading failure**: một service chậm kéo theo các service gọi nó (thiếu timeout, bulkhead, circuit breaker).
- **Gray failure / partial failure**: thành phần "sống" theo health check nhưng hoạt động tệ, chậm, trả sai.
- **Network partition**: split-brain, hai node cùng tin mình là leader.
- **Timeout không nhất quán**: timeout tầng trong dài hơn tầng ngoài, client bỏ cuộc nhưng server vẫn làm.
- **Thiếu idempotency + at-least-once delivery** → xử lý trùng.
- **Mất thứ tự message**, giả định thứ tự mà broker không đảm bảo.
- **Clock skew**: so sánh timestamp giữa các máy, dùng giờ máy làm thứ tự, token/cert hết hạn do lệch đồng hồ.
- **Dual write / thiếu outbox**: ghi DB và gửi event không atomic.
- **Saga/compensation sai**: bước bù trừ lỗi hoặc không idempotent.
- **Eventual consistency**: đọc ngay sau ghi thấy dữ liệu cũ, UI/BE giả định nhất quán mạnh.
- **Single point of failure**, thiếu redundancy, phụ thuộc ẩn (DNS, cert, service discovery).
- **Recovery path phụ thuộc chính thành phần đang hỏng** (vòng phụ thuộc khi khôi phục).
- **Thiếu backpressure**: producer nhanh hơn consumer, queue/bộ nhớ phình vô hạn.
- **Rate limit sai**: không có, quá lỏng, quá chặt chặn user thật, chỉ giới hạn theo IP.
- **Capacity/tải**: không load test, autoscale chậm hơn tải tăng, giới hạn kết nối/file descriptor.
- **Deploy làm vỡ**: version cũ và mới cùng chạy với schema/contract khác nhau.

### 3.10 Hiệu năng / Tài nguyên
- Memory leak, vòng lặp tốn kém, thuật toán O(n²) trên dữ liệu lớn.
- N+1 query, truy vấn trong vòng lặp, thiếu batch, thiếu pagination, load toàn bộ bảng vào RAM.
- Cache: thiếu cache, cache stale, cache key sai (thiếu tenant/locale/user), cache vô hạn.
- Unrestricted resource consumption: không giới hạn kích thước request, số lượng, độ phức tạp query (GraphQL sâu), ReDoS (regex bị backtracking), zip bomb.
- Log quá nhiều làm nghẽn I/O/đĩa đầy, log đồng bộ chặn request.
- Serialization tốn kém, object quá lớn, copy dữ liệu thừa.
- Garbage collection pause, heap cấu hình sai, thread quá nhiều.
- Connection pool/thread pool cấu hình sai (quá nhỏ gây chờ, quá lớn gây quá tải DB).
- File descriptor, socket, ephemeral port cạn.
- Lazy loading ngoài ý muốn (ORM) gây truy vấn ẩn.

### 3.11 Dữ liệu / ORM / Persistence từ phía code
- Lệch giữa model ORM và schema thật, migration chưa chạy.
- ORM sinh query không như kỳ vọng (N+1, join sai, lazy load).
- Quên transaction cho thao tác nhiều bước; transaction bao cả lời gọi mạng.
- Đọc entity cũ rồi ghi đè (stale object), cache của ORM (first-level cache) trả dữ liệu cũ.
- Cascade/orphan removal sai cấu hình.
- Soft delete: quên lọc `deleted_at`, unique constraint xung đột với bản ghi đã xóa mềm.
- Xử lý timezone khi lưu/đọc (server timezone ≠ DB timezone ≠ user timezone).
- Serialize/deserialize entity (lộ field, vòng tham chiếu, lazy proxy).
- Raw query nối chuỗi (injection) hoặc không escape.
- Bulk operation bỏ qua hook/validation/audit.
- Sinh ID: trùng, không duy nhất giữa các node, đoán được, sequence nhảy cóc.
- Dữ liệu seed/fixture lệch giữa môi trường.

### 3.12 Cấu hình / Môi trường (BE)
- Thiếu hoặc sai biến môi trường, giá trị mặc định nguy hiểm.
- Config khác nhau giữa các instance, config nóng không đồng bộ.
- Secret hardcode, secret hết hạn không xoay.
- Khác biệt dev/prod: DB khác loại, mock service, `DEBUG=true`, CORS, domain/URL callback.
- Feature flag/toggle sai môi trường.
- Locale/timezone/charset của server.
- Giới hạn hệ điều hành (ulimit, memory limit container, CPU throttling).

### 3.13 Logging / Observability / Audit
- Không log lỗi quan trọng, hoặc log quá nhiều gây nhiễu.
- Log lộ dữ liệu nhạy cảm (mật khẩu, token, PII).
- Thiếu correlation/trace ID nên không lần theo được request qua nhiều service.
- Log sai mức độ (ERROR cho lỗi bình thường, INFO cho lỗi nghiêm trọng).
- Metric/alert sai: đo trung bình che mất p99, alert nhiễu nên bị bỏ qua.
- Thiếu audit trail cho thao tác nhạy cảm.
- Không có health/readiness check đúng nghĩa.

### 3.14 File / I/O / Hệ thống ngoài
- Đường dẫn: path traversal, khác dấu phân cách theo OS, relative path phụ thuộc working directory.
- Race khi ghi file (hai process ghi cùng lúc), ghi không atomic (ghi dở khi crash).
- Quên đóng file/stream, đọc cả file lớn vào RAM.
- Encoding/line ending (CRLF vs LF), BOM.
- Quyền file/thư mục sai, thư mục tạm đầy, không dọn file tạm.
- Upload/download: giới hạn dung lượng, content-type giả mạo, stream bị ngắt giữa chừng, resume không đúng.
- Gửi email/SMS/push: gửi trùng, gửi sai người, template thiếu biến, không xử lý bounce, rate limit nhà cung cấp.
- Thanh toán/bên thứ ba: lệch trạng thái giữa hệ thống mình và đối tác (đối tác đã trừ tiền, mình ghi thất bại), thiếu reconciliation.

### 3.15 Kiểu dữ liệu / Ngôn ngữ (bẫy theo ngôn ngữ)
- Null/undefined/None dereference, optional không kiểm tra.
- So sánh sai (`==` vs `===`, so sánh float, so sánh chuỗi/số, so sánh tham chiếu thay vì giá trị).
- Mutable default argument, shallow copy vs deep copy, aliasing.
- Integer overflow/underflow, ép kiểu mất độ chính xác, chia nguyên.
- Float: `0.1 + 0.2`, làm tròn banker's rounding vs half-up.
- Thứ tự duyệt dict/map/set không đảm bảo, sort không ổn định, so sánh locale-aware.
- Shadowing biến, biến toàn cục, closure bắt biến vòng lặp.
- Unicode: độ dài chuỗi (byte vs ký tự vs grapheme), chuẩn hóa, hoa/thường theo locale (Turkish i).
- Regex: sai anchor, backtracking, đa dòng, Unicode.
- Date/time API dùng sai (ví dụ tháng đánh số từ 0 trong JS `Date`, object `Date` mutable, timezone mặc định).
- Hết hạn/deprecation của thư viện chuẩn, thay đổi hành vi giữa các version runtime.

### 3.16 Testing / Quy trình (bug sinh ra từ cách làm việc)
- Thiếu test cho edge case, test chỉ cover happy path.
- Test mock quá nhiều nên không phản ánh thật; test phụ thuộc thời gian/random/thứ tự.
- Flaky test bị bỏ qua nên che mất race condition thật.
- Không có test hồi quy sau khi fix bug.
- Code review bỏ sót vì PR quá lớn.
- Sửa triệu chứng thay vì nguyên nhân gốc, bug quay lại.
- Hotfix trực tiếp trên production không đi qua pipeline.
- Hiểu sai requirement (đúng code, sai bài toán).

## 4. Frontend

- **State**: state cũ (stale closure), không đồng bộ giữa component, derived state sai, quên reset khi đổi route/props, mutate trực tiếp state.
- **Render**: re-render thừa hoặc vô hạn, `key` sai trong list, hydration mismatch (SSR), flash of content.
- **Async/Data fetching**: race giữa các request (response cũ ghi đè mới), thiếu loading/error/empty state, không hủy request, không xử lý offline, cache dữ liệu cũ.
- **Form/Input**: validate lệch BE, double submit, mất dữ liệu khi back/refresh, lỗi IME/tiếng Việt, paste, autofill, kiểu số/ngày.
- **UI/UX/CSS**: layout vỡ ở màn hình khác, overflow, z-index, text dài hoặc tiếng Việt làm vỡ UI, dark mode, scroll/focus, trạng thái hover/disabled sai.
- **Tương thích**: khác trình duyệt (Safari), khác thiết bị, thiếu polyfill, bản JS cũ bị cache sau deploy.
- **Accessibility/i18n**: thiếu label, điều hướng bàn phím, thiếu bản dịch, format ngày/tiền theo locale, text hardcode.
- **Hiệu năng**: bundle lớn, ảnh không tối ưu, list dài không virtualize.
- **Bảo mật**: XSS qua `innerHTML`, lưu token không an toàn, lộ secret trong bundle.
- **Routing**: deep link hỏng, redirect loop, mất query param, guard route sai.

### 4.1 Lifecycle (Frontend / Component)
- **Mount/Unmount**: setState sau khi unmount, effect chạy 2 lần (StrictMode dev), khởi tạo sai thời điểm.
- **Effect/Hook**: thiếu/thừa dependency, thiếu cleanup (timer, listener, subscription, websocket, observer), effect lặp vô hạn.
- **Thứ tự khởi tạo**: truy cập DOM/ref khi chưa sẵn sàng, đọc props/store trước khi load xong.
- **Update**: không phản ứng khi props/route param đổi (component tái sử dụng nhưng không reset), so sánh tham chiếu object/array gây re-render hoặc bỏ lỡ update.
- **Rò bộ nhớ**: listener, interval, subscription, closure giữ tham chiếu lớn.
- **Page/App lifecycle**: mất state khi refresh, sai khi tab ẩn/hiện, app mobile bị background rồi quay lại, `beforeunload` không lưu được, bfcache.
- **Auth lifecycle phía client**: token hết hạn giữa chừng, refresh đồng thời nhiều request, logout không dọn state/cache, đăng nhập user khác vẫn thấy dữ liệu cũ.
- **Route lifecycle**: tải dữ liệu 2 lần khi chuyển route, không hủy request trang cũ, guard chạy trước khi auth load xong.
- **SSR/CSR**: code chỉ chạy ở browser (`window`, `localStorage`) bị gọi lúc server render, state server và client lệch.

### 4.2 Xử lý lỗi (Frontend)
- Thiếu Error Boundary nên một component lỗi làm trắng cả trang.
- Không hiển thị lỗi cho user, hoặc hiển thị message kỹ thuật khó hiểu.
- Không phân biệt lỗi mạng/timeout/4xx/5xx, không có nút retry.
- Promise rejection không bắt nên UI kẹt loading mãi.
- Parse response không an toàn: giả định shape cố định, crash khi thiếu field hoặc `null`.
- Không báo lỗi lên hệ thống giám sát (Sentry...), chỉ `console.error`.

## 5. Bug xuyên tầng (thường lặp lại)

- **Lệch FE-BE-DB**: kiểu dữ liệu, tên field, format ngày/tiền, enum, logic validate nhân bản ở 3 nơi.
- **Timezone/datetime**: lưu một kiểu, hiển thị một kiểu.
- **Null/undefined/empty**: mỗi tầng hiểu khác nhau (`null`, `""`, `0`, `[]`, thiếu field).
- **Race condition**: FE (request chồng), BE (đồng thời), DB (transaction).
- **Dữ liệu cũ/stale**: cache ở browser, CDN, server, DB replica.
- **Thiếu edge case**: rỗng, 1 phần tử, số rất lớn, ký tự đặc biệt, Unicode.
- **Môi trường khác nhau**: dev ≠ staging ≠ prod.
- **Regression**: sửa một chỗ hỏng chỗ khác do thiếu test.
- **Thiếu quan sát**: thiếu log/monitoring nên lên prod mới biết.
- **Lỗi lan truyền không kiểm soát**: lỗi tầng dưới bị nuốt hoặc biến dạng khi đi lên.
- **Lifecycle không khớp giữa các tầng**: FE hủy request nhưng BE vẫn xử lý xong, token hết hạn ở tầng này nhưng còn sống ở tầng kia, dữ liệu xóa ở DB nhưng cache FE còn.
- **Retry chồng retry**: FE retry, gateway retry, service retry → nhân tải theo cấp số nhân.
- **Phân quyền không nhất quán**: FE ẩn nút nhưng BE không chặn.

---

## 6. Phân tầng theo cách phát hiện (agent cần gì để tìm ra bug?)

> Mục này dùng để quyết định: bug nào chỉ cần agent đọc code, bug nào phải dựng sẵn công cụ kiểm chứng, bug nào cần tài liệu/ràng buộc rõ ràng.
>
> Phần phân tầng là đánh giá của người soạn, dựa trên các loại kiểm thử trong bài *How the Claude Code team thinks about verification* (claude.dev). Đây không phải phân loại chính thức của bài đó.

Ký hiệu:
- 🟢 **A. Đọc code là thấy** — không cần docs, không cần chạy. Agent soi theo mẫu chung.
- 🟡 **B. Cần "đổ bê tông" công cụ** — phải có linter, unit test, E2E, property test, differential test, fuzz, chaos/load test thì mới thấy. Đọc code đơn thuần dễ bỏ sót hoặc không chắc chắn.
- 🔵 **C. Cần docs / ràng buộc / spec rõ ràng** — code đúng cú pháp, đúng "quy tắc chung", chỉ sai so với ý định. Agent chỉ soi ra khi được nói đúng luật.
- 🔴 **D. Cần dữ liệu ngoài code** — log, trace, metric, dữ liệu production, hạ tầng thật.

Một bug có thể thuộc nhiều tầng (ví dụ phát hiện được bằng đọc code nhưng chỉ chắc chắn khi có test).

Lưu ý: tầng A nghĩa là *không cần tài liệu hay dữ liệu ngoài repo*, không có nghĩa là chỉ cần đọc một file. Một số mục (ví dụ endpoint thiếu authz so với các endpoint khác, lệch contract FE-BE trong cùng repo) cần agent đọc nhiều file liên quan để thấy chỗ lệch khỏi mẫu của repo.

### 6.1 🟢 Tầng A — Agent đọc là thấy (không cần docs)

Đặc điểm: sai theo **quy tắc ngôn ngữ/framework/bảo mật phổ quát**, không phụ thuộc nghiệp vụ.

| Nhóm | Ví dụ |
|---|---|
| Xử lý lỗi | `catch` rỗng, nuốt lỗi, thiếu `finally`/`defer`/`using`, rethrow mất stack trace, quên `await`, promise không bắt |
| Injection / Security mẫu | Nối chuỗi vào SQL/command, `innerHTML` với dữ liệu user, secret hardcode, `alg: none`, hash mật khẩu MD5, CORS `*` kèm credentials, debug mode bật, so sánh token không constant-time |
| Rò tài nguyên | Mở file/connection/stream không đóng, timer/listener không gỡ |
| FE lifecycle | `useEffect` thiếu cleanup hoặc dependency, `setState` sau unmount, `key` sai trong list, `window` dùng lúc SSR |
| Hiệu năng mẫu | N+1 (query trong vòng lặp), load cả bảng vào RAM, regex dễ backtracking, không có timeout khi gọi ngoài |
| Bẫy ngôn ngữ | `==` vs `===`, float cho tiền, mutable default argument, null dereference, shallow copy, closure bắt biến vòng lặp |
| Dependency/Config rõ | Lockfile không đồng bộ, `.env` bị commit, version pin lệch |
| DB mẫu | Migration không rollback, cột được filter nhưng không có index, "check rồi insert" thay vì unique constraint |
| Code smell dẫn tới bug | Copy-paste lệch, code chết, điều kiện luôn đúng/sai, biến shadow |

Công cụ rẻ hỗ trợ: linter, type checker, Semgrep/CodeQL, `npm audit`/`pip-audit`. Những công cụ này chạy gần như không tốn token, nên nên chạy trước agent.

### 6.2 🟡 Tầng B — Cần dựng công cụ kiểm chứng

Đặc điểm: đọc code thấy "có vẻ ổn" hoặc chỉ nghi ngờ; chỉ **chạy** mới biết. Bài của Claude Code team nêu ba loại kiểm thử chính, bên dưới thêm các kỹ thuật khác.

**B1. End-to-end (E2E) / chạy thật ứng dụng**
- Bắt: feature hỏng dù unit test đều xanh (agent và test không hiểu cả luồng), lỗi tích hợp FE-BE, lỗi UI, lỗi khởi động, lỗi lifecycle app, lỗi routing, form, double submit, đăng nhập/đăng xuất, deploy lệch.
- Cách làm: skill `verify` mô tả cách khởi động và smoke-test app; agent điều khiển app thật (trình duyệt, simulator, API harness). Một "feature map" (tính năng từ góc nhìn user, đường đi, kết quả mong đợi) vừa là hướng dẫn vừa là rubric chấm.
- Nhóm bug trong danh sách thuộc loại này: 4.1, 4.2, 3.3 (contract FE-BE), 3.8 (khởi động/tắt), mục 5 (lệch FE-BE-DB).

**B2. Property-based test**
- Cách làm: nêu điều "không bao giờ được sai", để thư viện sinh hàng nghìn input để phá (fast-check cho JS/TS, Hypothesis cho Python, proptest cho Rust).
- Các loại property (theo bài):
  - **Round-trip**: encode rồi decode phải trả về bản gốc → bắt lỗi parse/serialize, encoding Unicode, lỗi định dạng ngày/số.
  - **Invariant**: điều kiện luôn đúng (số dư không âm, tổng tiền khớp) → bắt lỗi logic tiền, state machine, làm tròn, tràn số.
  - **Idempotency**: chạy 2 lần = chạy 1 lần (migration, retry, normalize) → bắt lỗi xử lý trùng, retry, webhook gửi lại.
  - **Equivalence**: bản tối ưu cho kết quả giống bản đơn giản đúng → bắt lỗi khi tối ưu hiệu năng, cache, refactor.
- Giá trị: sinh edge case không mang cùng thiên kiến với agent đã viết code; đặc biệt hữu ích khi spec đã lệch so với hành vi production.
- Bug phù hợp: 3.1 (tính toán, ngày giờ, số), 3.2 (parsing), 3.15 (float, Unicode, regex), 3.11 (serialize), 3.9 (idempotency).

**B3. Differential test (hệ thống cũ làm "oracle")**
- Cách làm: chạy hệ cũ và hệ mới trên cùng input (sinh ngẫu nhiên hoặc lấy mẫu traffic thật), so kết quả; chuẩn hóa phần khác biệt vô nghĩa (khoảng trắng...), giữ danh sách thay đổi được duyệt.
- Bug phù hợp: migration lớn, rewrite, nâng version framework/runtime, đổi ORM, đổi database, đổi thuật toán.
- Phù hợp khi hành vi phải giữ nguyên sau một thay đổi lớn: hệ cũ là chuẩn thực tế, kể cả khi spec thiếu hoặc đã lệch.

**B4. Các kỹ thuật bổ sung (ngoài bài, người soạn thêm)**

| Kỹ thuật | Bắt được loại bug |
|---|---|
| Linter/type checker cấu hình chặt, rule tự viết | Các mẫu lặp riêng của repo (ví dụ "mọi query phải có `tenant_id`") |
| Unit test cho edge case | Off-by-one, null/rỗng, biên ngày giờ, năm nhuận |
| Fuzzing | Crash do input lạ, lỗi parser, lỗi bộ nhớ, ReDoS |
| Mutation testing | Test "xanh giả" (test không thật sự kiểm tra gì) |
| Race/Thread sanitizer, chạy stress nhiều lần | Race condition, deadlock, atomicity/order violation |
| Test concurrency (gửi N request đồng thời) | Lost update, double spend, double submit, thiếu idempotency |
| Chaos / fault injection | Retry storm, timeout, partial failure, mất kết nối giữa chừng, graceful shutdown |
| Load/soak test | Memory leak, pool cạn, tải nhân lên, cache stampede |
| Contract test (consumer-driven) | Lệch API giữa các service, đổi schema event |
| Test migration trên bản sao DB lớn | Lock bảng, migration chậm, dữ liệu legacy làm vỡ |
| Snapshot/visual regression | Layout vỡ, CSS regression |
| Reproduce bằng test trước khi sửa | Bug hồi quy, sửa triệu chứng thay vì nguyên nhân |

### 6.3 🔵 Tầng C — Cần docs / ràng buộc rõ ràng

Đặc điểm: không có quy tắc chung nào cho biết là sai. Đúng hay sai phụ thuộc **luật của sản phẩm**. Nếu agent không được nói luật, nó sẽ coi code hiện tại là "đúng".

| Nhóm | Agent cần biết gì để soi ra |
|---|---|
| Logic nghiệp vụ | Công thức, thứ tự áp dụng rule (thuế/giảm giá), làm tròn, đơn vị tiền |
| State machine | Danh sách trạng thái và chuyển trạng thái hợp lệ |
| Phân quyền theo vai trò | Ma trận role × hành động; ai được xem object của ai |
| Multi-tenant | Quy ước tenant nào được truy cập dữ liệu nào |
| API contract | OpenAPI/schema chuẩn; ý nghĩa field; version nào còn hỗ trợ |
| Ràng buộc dữ liệu | Quy tắc validate nghiệp vụ (độ dài, range, quan hệ giữa các field) |
| Idempotency nghiệp vụ | Thao tác nào được phép lặp, thao tác nào không |
| Thứ tự/độ trễ chấp nhận được | SLA, timeout, mức chấp nhận eventual consistency |
| Compliance/Audit | Dữ liệu nào phải log, phải mã hóa, phải xóa sau bao lâu |
| Hiểu sai requirement | Yêu cầu gốc, ví dụ đúng/sai do người nghiệp vụ cung cấp |
| Feature flag | Flag nào bật ở môi trường nào, hành vi mong đợi từng trạng thái |

Cách biến luật thành thứ agent kiểm tra được (đây là đề xuất của người soạn):
- Viết luật thành **test hoặc property** (ví dụ invariant "tổng đơn = tổng dòng − giảm giá + thuế"), để luật chạy được thay vì chỉ nằm trong tài liệu.
- Viết thành **lint rule / schema** (OpenAPI, Zod, constraint DB) để lệch luật là fail.
- Viết vào `CLAUDE.md`/`REVIEW.md`/tài liệu ngắn: "Quy ước của repo", "Những điều không bao giờ được sai".
- Cho agent **ví dụ đúng/sai** từ người nghiệp vụ, vì ví dụ rõ hơn mô tả.

### 6.4 🔴 Tầng D — Cần dữ liệu ngoài code

Agent không thể suy ra từ code và test local, cần đầu vào từ hệ thống thật:
- Retry storm, metastable failure, gray failure, clock skew, replica lag, network partition thật.
- Dữ liệu rác legacy, orphan record, dữ liệu vi phạm giả định trong DB production.
- Sai khác môi trường (dev ≠ prod), config sai giá trị, secret hết hạn, quyền IAM.
- Hiệu năng ở tải thật, giới hạn kết nối/file descriptor, GC pause.
- Hành vi bên thứ ba (đối tác đã trừ tiền nhưng mình ghi thất bại, rate limit thật).
- Lỗi chỉ xuất hiện với dữ liệu hoặc hành vi người dùng thật.

Đầu vào cần cấp: log, trace, metric, mẫu traffic, bản sao dữ liệu đã ẩn danh, hồ sơ incident cũ, kết quả load test.

### 6.5 Bảng tra nhanh: nhóm bug → tầng chính → thứ cần chuẩn bị

| Nhóm bug | Tầng chính | Cần chuẩn bị |
|---|---|---|
| Nuốt lỗi, resource leak, injection mẫu, secret lộ | 🟢 A | Linter + Semgrep + agent review |
| FE effect/cleanup/key/hydration | 🟢 A (+ 🟡 B1 xác nhận) | ESLint rule, E2E smoke |
| N+1, thiếu index, regex nguy hiểm | 🟢 A (+ 🟡 B4 xác nhận) | Query log, benchmark nhỏ |
| Parse/serialize, Unicode, định dạng ngày/số | 🟡 B2 | Property test (round-trip) |
| Tính tiền, làm tròn, invariant số dư | 🟡 B2 + 🔵 C | Property test (invariant) + công thức nghiệp vụ |
| Retry/migration/webhook trùng | 🟡 B2 (idempotency) + 🟡 B4 | Test chạy 2 lần, test concurrency |
| Refactor/tối ưu/cache | 🟡 B2 (equivalence) | So với bản đơn giản đúng |
| Rewrite, nâng version, đổi ORM/DB | 🟡 B3 | Differential test + traffic mẫu |
| Race, deadlock, lost update, double submit | 🟡 B4 | Stress test, sanitizer, test đồng thời |
| Luồng người dùng hỏng, lệch FE-BE | 🟡 B1 | Skill `verify`, E2E, feature map |
| Lệch API giữa service | 🟡 B4 (contract test) + 🔵 C | OpenAPI/schema chuẩn |
| Thiếu authz ở một endpoint, multi-tenant | 🟢 A (thấy thiếu) + 🔵 C (biết ai được làm gì) | Ma trận quyền, test authz theo vai trò |
| Logic nghiệp vụ, state machine | 🔵 C | Spec, ví dụ đúng/sai, test mô tả luật |
| Hiểu sai requirement | 🔵 C | Yêu cầu gốc, người nghiệp vụ xác nhận |
| Timeout, retry storm, cascading failure | 🟡 B4 (chaos) + 🔴 D | Fault injection, trace thật |
| Memory leak, pool cạn, tải lớn | 🟡 B4 (soak/load) + 🔴 D | Load test, metric production |
| Dữ liệu legacy/orphan, lệch môi trường | 🔴 D | Bản sao dữ liệu, config thật |

### 6.6 Nguyên tắc từ bài của Claude Code team (tóm tắt, diễn đạt lại)

- **Chạy thật quan trọng hơn chỉ có test**: unit test có thể xanh trong khi tính năng vẫn hỏng. Nên có skill `verify` đặt gần code liên quan để agent khởi động và kiểm tra app trước khi commit.
- **Dùng nguồn đối chiếu độc lập với agent đang viết code**: thư viện property sinh edge case không mang cùng thiên kiến với agent, hệ cũ làm oracle cho differential test. Test và spec vốn đắt nay rẻ để agent sinh ra, nhưng vẫn cần một nguồn đối chiếu mà chính agent đang sửa code không tự quyết định được.
- **Người sở hữu code viết check** và tinh chỉnh đến khi nó cắm cờ đúng thứ họ sẽ cắm cờ; khi check chuyển cho reviewer, nó phải nói rõ lý do.
- **Giữ verifier trung thực**: thay đổi không được sửa chính check chấm nó (ví dụ đọc `REVIEW.md` từ nhánh gốc, không từ PR); review phải gắn với đúng commit; chạy check rẻ (test, build, lint) trước.
- **Flaky test là nguy hiểm**: nó dạy agent chạy lại thay vì sửa code. Không được bỏ qua, thêm `sleep` hoặc retry cho qua; nếu không tìm ra gốc thì xóa test và ghi lý do.
- **Giới hạn vòng sửa**: nếu check vẫn fail sau 3 vòng, agent dừng và chuyển cho người.
- **Checklist độ tin cậy kích hoạt theo diff**: mỗi mục có trigger nhận ra được trong diff, một check, và incident/PR đã sinh ra nó; agent chỉ chạy các mục khớp diff (thường 3-10 mục). Đây là cách biến bug lặp lại thành luật.
- **Biến bug bỏ sót thành luật**: gom pattern từ review comment và revert xuất hiện ≥2 PR, nhận ra được từ diff; kiểm tra ngược trước khi thêm; cắt tỉa luật định kỳ để không phình.
- **Đo reviewer**: dùng incident/revert thật làm đáp án, dùng thay đổi ổn định làm đối chứng tránh báo nhầm, đo recall ở từng bước.

Gợi ý áp dụng cho repo của bạn: bắt đầu bằng tầng A (rẻ nhất), thêm `verify` skill cho tầng B1, thêm property test cho các hàm tính tiền/parse/idempotency (B2), rồi viết "luật bất biến" của sản phẩm thành test để chuyển bug tầng C thành tầng B.

---

## 7. Trục thứ hai: ai phán quyết "đây có thật là bug không?" (verdict / adjudication)

> Mục 6 trả lời: *agent có tìm ra được không?* (detection).
>
> Mục 7 trả lời: *tìm ra rồi thì xác nhận bằng cách nào, ai quyết định?* (verdict).
>
> Hai trục độc lập: có bug agent tìm rất dễ nhưng người vẫn phải tranh luận lâu, có bug khó tìm nhưng xác nhận rất nhanh khi đã có test tái hiện.
>
> Phân loại dưới đây là đánh giá của người soạn, không phải từ nguồn nghiên cứu.

### 7.1 Bốn mức phán quyết

| Ký hiệu | Mức | Ý nghĩa | Ai xác nhận | Chi phí cho người |
|---|---|---|---|---|
| ✅ | **V0. Tự xác nhận** | Có oracle khách quan: test đỏ tái hiện được, crash, linter/type error, exploit chạy được, kết quả sai so với bản tham chiếu | Máy (agent + test) | Gần 0 |
| 🔎 | **V1. Agent chứng minh, người liếc duyệt** | Agent nêu được kịch bản gây lỗi cụ thể và dẫn chứng trong code; người đọc vài phút là gật hoặc lắc | Agent đề xuất, người duyệt nhanh | Thấp |
| ⚖️ | **V2. Cần người đối chiếu tài liệu/ý định** | Code chạy đúng "như được viết"; sai hay không phụ thuộc docs, spec, hợp đồng API, quyết định thiết kế cũ | Người (có agent hỗ trợ tìm bằng chứng) | Cao |
| 🗣️ | **V3. Cần tranh luận và thống nhất** | Tài liệu mơ hồ/mâu thuẫn, hoặc nhiều bên có lý; kết luận là quyết định sản phẩm/kiến trúc, không phải sự thật kỹ thuật | Người (nhiều vai trò) + agent làm rõ lựa chọn | Rất cao |

Nguyên tắc: **mỗi finding của agent phải được gán một mức V**. V0 đi thẳng vào luồng tự xử lý; V1 vào hàng duyệt nhanh; V2/V3 vào hàng chờ phán quyết riêng (xem 7.4d).

### 7.2 Loại bug nào rơi vào mức nào

**✅ V0 — Tự xác nhận được** (có oracle khách quan)
- Test tái hiện đỏ: crash, exception không bắt, off-by-one chứng minh được bằng input cụ thể.
- Property test tìm ra phản ví dụ (round-trip hỏng, invariant bị vi phạm, idempotency hỏng).
- Differential test báo khác biệt không nằm trong danh sách thay đổi được duyệt.
- Linter/type checker/Semgrep: SQL nối chuỗi, secret hardcode, `await` thiếu, resource không đóng.
- Race/deadlock tái hiện được bằng stress test hoặc sanitizer.
- Injection/IDOR/SSRF có exploit chạy được trên môi trường test.
- Migration không rollback được (chạy thử là thấy), lỗi build/khởi động.
- Memory leak/pool cạn chứng minh bằng soak test.

**🔎 V1 — Agent chứng minh, người liếc duyệt**
- Nuốt lỗi, thiếu cleanup, thiếu timeout: agent chỉ ra đường chạy dẫn tới hậu quả.
- N+1, thiếu index trên cột đang filter: có kết quả EXPLAIN hoặc đếm query.
- Thiếu authz ở một endpoint khi 20 endpoint cùng loại đều có: lệch khỏi mẫu của chính repo.
- Thiếu validate ở BE khi FE có validate: có thể đưa ví dụ request gây lỗi.
- Lệch FE-BE (tên field, kiểu) khi cả hai phía đều đọc được trong repo.
- Copy-paste sửa một chỗ quên chỗ giống hệt.

**⚖️ V2 — Người phải đối chiếu docs/ý định**
- "Logic có vẻ sai" nhưng cần biết quy tắc nghiệp vụ: thứ tự áp dụng giảm giá/thuế, cách làm tròn, ai được hoàn tiền, thời hạn hiệu lực.
- State machine: trạng thái A → B có được phép không?
- "Thiếu check quyền" nhưng có thể endpoint đó **cố ý** công khai, hoặc chỉ nội bộ, hoặc nằm sau gateway đã kiểm.
- "Dữ liệu bị xóa cứng" nhưng có thể do yêu cầu pháp lý (xóa dữ liệu cá nhân) hoặc ngược lại phải giữ.
- "API trả 200 kèm lỗi", "đổi tên field": có phải breaking change hay là phiên bản mới đã công bố?
- Retry/timeout/giới hạn: số hợp lý phụ thuộc SLA và hạ tầng.
- Hành vi bên thứ ba: đối tác đã trừ tiền nhưng mình ghi thất bại, quy trình đối soát nào là chuẩn?
- "Code chết" hoặc "điều kiện luôn đúng" nhưng có thể là feature flag đang chờ bật, hoặc đường cho khách hàng cũ.
- Hành vi "lạ" nhưng là **tương thích ngược có chủ ý** (quirk cũ mà client đang dựa vào).

**🗣️ V3 — Cần tranh luận và thống nhất**
- Spec mâu thuẫn nhau (PRD nói một đằng, tài liệu API một đằng, code một đằng).
- Spec im lặng: input rỗng, trùng, quá lớn thì làm gì? Cả hai lựa chọn đều hợp lý.
- Đánh đổi thiết kế: nhất quán mạnh hay eventual consistency; lỗi thì fail-open hay fail-closed; xóa mềm hay xóa cứng; đổi UX hay giữ tương thích.
- Ranh giới trách nhiệm giữa các service/team: lỗi này của bên gọi hay bên bị gọi, ai phải validate?
- Hành vi đã có người dùng phụ thuộc: sửa là fix hay breaking change?
- Mức bảo mật chấp nhận được so với chi phí (rate limit chặt đến đâu, log bao nhiêu PII).
- Bug "theo định nghĩa của ai": đội vận hành, đội sản phẩm, đội pháp chế hiểu khác nhau.
- Chênh lệch giữa tài liệu cũ và thực tế production, không rõ cái nào là chuẩn.

### 7.3 Ma trận kết hợp hai trục

| Tìm ra | Xác nhận | Ví dụ | Cách tự động hóa |
|---|---|---|---|
| Dễ | V0 | `catch` rỗng gây mất lỗi có test đỏ, SQL injection | Tự động hoàn toàn: agent tìm + sửa + test, người chỉ xem PR |
| Dễ | V1 | Endpoint thiếu authz so với mẫu của repo | Agent báo kèm bằng chứng; người duyệt nhanh theo lô |
| Dễ | V2/V3 | "Endpoint này thiếu auth", "API trả sai status" | Tìm tự động, **xác nhận không tự động**; xếp hàng chờ phán quyết |
| Khó | V0 | Race condition, lỗi invariant tiền | Cần dựng property/stress test; khi test đỏ thì xác nhận ngay |
| Khó | V2/V3 | Logic nghiệp vụ sai, state machine thiếu | Cần người viết luật; chuyển luật thành test để lần sau thành V0 |
| Rất khó | V3 | Lỗi thiết kế, đánh đổi kiến trúc | Không nên kỳ vọng tự động; dùng agent để nêu lựa chọn và hệ quả |

### 7.4 Giảm "mồ hôi đọc docs" cho người phán quyết

Mục tiêu: khi finding ở mức V2/V3, người không phải tự đi tìm và đọc mọi thứ. Đề xuất (của người soạn):

**a) Finding phải có định dạng chuẩn, kèm "câu hỏi cho người"**
- Nhãn loại bug (theo danh sách) + mức V + file:dòng.
- Kịch bản gây lỗi cụ thể (input/điều kiện → kết quả sai).
- **Giả định agent đã dùng** để coi đây là bug ("tôi giả định endpoint này phải yêu cầu đăng nhập").
- **Tài liệu agent đã tìm và kết quả**: tìm thấy đoạn nào ủng hộ, đoạn nào phản bác, hoặc "không tìm thấy tài liệu nào".
- **Câu hỏi quyết định cần người trả lời**, dạng có/không hoặc chọn phương án ("A: coi là bug và sửa theo X; B: hành vi có chủ ý, thêm test và ghi chú").
- Hậu quả nếu bug thật và nếu không phải bug (để người cân nhắc nhanh).
- Mức tự tin của agent, và agent có thể sai ở đâu.

**b) Agent chuẩn bị "gói phán quyết" cho V2/V3**
- Trích dẫn đúng đoạn tài liệu liên quan (kèm đường dẫn), lịch sử `git blame`/PR/issue/ADR đã đưa ra quyết định đó, các test hiện có mô tả hành vi này.
- Liệt kê các phương án và hệ quả từng phương án (ai bị ảnh hưởng, rủi ro, chi phí sửa).
- Nếu tài liệu mâu thuẫn, nêu rõ chỗ mâu thuẫn thay vì tự chọn một bên.
- Đề xuất ai nên quyết (người sở hữu module, PM, bảo mật, vận hành).

**c) Ghi quyết định để không tranh luận lại**
- Mỗi phán quyết V2/V3 được ghi thành bản ghi ngắn (ADR hoặc "decision log"): câu hỏi, quyết định, lý do, ngày, người quyết.
- Quyết định được **chuyển thành test hoặc lint rule** nếu được: lần sau cùng pattern sẽ thành V0 thay vì phải tranh luận lại.
- Ghi vào `REVIEW.md`/`CLAUDE.md`/"known intentional behaviors": danh sách hành vi **cố ý** để agent không báo lại (giảm false positive).
- Gắn cờ "đã duyệt là cố ý" cho finding để lần quét sau tự bỏ qua, và có hạn xem lại (hết hạn thì hỏi lại).

**d) Phân loại thành 3 hàng chờ thay vì một backlog chung**
1. **Tự xử lý** (V0): agent sửa + test, người xem PR.
2. **Duyệt nhanh theo lô** (V1): gom theo loại bug, người duyệt hàng loạt.
3. **Phán quyết** (V2/V3): xếp theo mức rủi ro và người sở hữu; có hạn xử lý; không chặn pipeline nếu rủi ro thấp.

**e) Đo chi phí phán quyết**
- Theo dõi tỉ lệ finding ở mỗi mức V, tỉ lệ bị bác (false positive) và thời gian người mất cho mỗi mức.
- Loại bug nào hay rơi vào V2/V3 nhưng sau đó **luôn kết luận cùng một hướng** thì chuyển thành luật cứng (test/lint) hoặc thêm vào danh sách cố ý.
- Loại bug nào agent báo nhiều mà bị bác nhiều thì bỏ khỏi lượt quét tự động hoặc chỉ báo khi có kịch bản tái hiện.

**f) Giữ verifier trung thực với V2/V3**
- Quyết định "đây là hành vi cố ý" phải do người duyệt, agent không tự thêm vào danh sách ngoại lệ (nếu không, agent có thể tự làm cho check pass).

### 7.5 Gắn mức V cho các nhóm bug chính (tham chiếu nhanh, không đầy đủ)

| Nhóm bug | Mức V điển hình | Chú thích |
|---|---|---|
| 3.7 Nuốt lỗi, thiếu cleanup, retry không backoff | ✅/🔎 V0–V1 | Có thể chứng minh bằng test lỗi giả lập |
| 3.5 Injection, secret lộ, crypto sai | ✅ V0 | Exploit/linter chứng minh |
| 3.5 Cấu hình bảo mật (CORS, endpoint admin lộ) | 🔎/⚖️ V1–V2 | Có thể là cố ý cho môi trường nào đó |
| 3.4 Thiếu authz | 🔎/⚖️ V1–V2 | Cố ý công khai hay thiếu? |
| 3.4 BOLA/IDOR, multi-tenant | ✅/🔎 V0–V1 (nếu quy tắc sở hữu object đã rõ; chưa rõ thì V2) | Test truy cập chéo chứng minh được |
| 3.6 Race, deadlock, lost update | ✅ V0 (nếu có stress test) | Nếu chỉ đọc code thì V1 |
| 3.6 Thiếu idempotency | 🔎/⚖️ V1–V2 | Thao tác này có cần idempotent không? |
| 3.1 Logic nghiệp vụ, tính tiền | ⚖️/🗣️ V2–V3 | Cần luật; property test giúp lên V0 khi luật rõ |
| 3.1 State machine | ⚖️/🗣️ V2–V3 | Cần sơ đồ trạng thái được duyệt |
| 3.3 Lệch contract FE-BE trong repo | 🔎 V1 | Đọc cả hai phía là thấy |
| 3.3 Lệch contract giữa các service/team | ⚖️/🗣️ V2–V3 | Ai là nguồn sự thật? |
| 3.2 Validation thiếu | 🔎/⚖️ V1–V2 | Giới hạn hợp lý là bao nhiêu? |
| 3.9 Retry storm, timeout, circuit breaker | ⚖️ V2 | Số liệu phụ thuộc SLA và hạ tầng |
| 3.9 Eventual consistency, thứ tự, dual-write | ⚖️/🗣️ V2–V3 | Đánh đổi kiến trúc |
| 3.10 Hiệu năng | 🔎/⚖️ V1–V2 | Có đáng sửa hay không phụ thuộc tải thật |
| 2. Schema/constraint thiếu | 🔎/⚖️ V1–V2 | Có thể do dữ liệu legacy chưa dọn |
| 2. Xóa cứng/mềm, retention | 🗣️ V3 | Pháp lý + sản phẩm |
| 4. FE lifecycle, effect, key | ✅/🔎 V0–V1 | E2E/lint chứng minh |
| 4. UX/hành vi hiển thị | ⚖️/🗣️ V2–V3 | Thiết kế quyết định |
| 1. Dependency, config, CI | ✅/🔎 V0–V1 | Có thể chạy kiểm chứng |
| 1. Deploy/rollout/feature flag | ⚖️ V2 | Phụ thuộc quy trình vận hành |
| 3.8 Lifecycle: rò tài nguyên, thiếu cleanup, khởi động/tắt | ✅/🔎 V0–V1 | Test khởi động/tắt, soak test chứng minh |
| 3.8 Lifecycle: TTL cache, job chạy 2 lần | 🔎/⚖️ V1–V2 | Thời hạn hợp lý tùy nghiệp vụ |
| 3.12–3.13 Config, logging | 🔎/⚖️ V1–V2 | Giá trị đúng và mức log tùy môi trường, chính sách |
| 3.14 File/I/O, bên thứ ba | 🔎/⚖️ V1–V2 | Đối soát với đối tác cần quy trình |
| 3.15 Bẫy ngôn ngữ (null, so sánh, float) | ✅/🔎 V0–V1 | Linter, type checker, property test |
| Hành vi tương thích ngược "cố ý" | 🗣️ V3 | Sửa là breaking change? |

> Cột "Mức V điển hình" chỉ là điểm xuất phát; cùng một nhóm bug có thể ở mức khác nhau tùy repo và tài liệu sẵn có. Tài liệu càng rõ và càng có test mô tả luật thì bug càng dịch về V0–V1.

### 7.6 Quy trình tổng thể (phát hiện + phán quyết)

1. **Quét tầng A** (linter, Semgrep, agent review) → finding gán mức V.
2. **Dựng kiểm chứng tầng B** (verify skill, property, differential, stress) → nhiều finding chuyển lên V0.
3. **Cung cấp luật tầng C** (spec, ví dụ đúng/sai, "hành vi cố ý") → agent soi được bug nghiệp vụ, nhiều finding chuyển từ V2/V3 xuống V0–V1 (V0 nếu luật được viết thành test).
4. **Phân phối theo hàng chờ**: V0 tự xử lý; V1 duyệt lô; V2/V3 vào hàng chờ phán quyết kèm gói chuẩn bị.
5. **Ghi quyết định** → chuyển thành test/lint/danh sách cố ý → vòng sau cùng pattern rẻ hơn.
6. **Đo và cắt tỉa**: theo dõi false positive và thời gian phán quyết; loại bỏ luật báo nhiễu; xóa quyết định hết hạn.

---

## Cách dùng

1. Sau mỗi lần fix bug, gắn nhãn loại bug (ví dụ: `race-condition`, `null-handling`, `contract-mismatch`, `timezone`, `swallowed-error`, `effect-cleanup`, `resource-leak`, `idempotency`, `authz-missing`), kèm tầng phát hiện thực tế (A/B/C/D, mục 6) và mức phán quyết (V0-V3, mục 7).
2. Sau 1-2 tuần, đếm nhãn nào nhiều nhất, và loại nào tốn nhiều công phán quyết nhất.
3. Với mỗi nhãn nhiều, thêm biện pháp phòng ngừa:
   - Test hoặc lint rule cho loại đó.
   - Type/schema dùng chung giữa FE và BE (OpenAPI, Zod, protobuf).
   - Constraint ở DB thay vì chỉ ở code.
   - Mục trong checklist code review.
   - Error boundary, logging, monitoring thống nhất.
   - Idempotency key, timeout, circuit breaker, backoff + jitter làm chuẩn cho mọi lời gọi ra ngoài.

## Nguồn tham khảo

- Lu et al., *Learning from Mistakes: A Comprehensive Study on Real World Concurrency Bug Characteristics* (ASPLOS 2008) — phân loại atomicity/order violation, deadlock. https://www.microsoft.com/en-us/research/?p=1123215
- Gunawi et al., *What Bugs Live in the Cloud? A Study of 3000+ Issues in Cloud Systems* (SoCC 2014). https://ucare.cs.uchicago.edu/pdf/socc14-cbs.pdf
- Yuan et al., *Simple Testing Can Prevent Most Critical Failures* (OSDI 2014) — lỗi xử lý ngoại lệ trong hệ thống phân tán. https://www.eecg.utoronto.ca/~stumm/Papers/Yuan-OSDI-14.pdf
- Bài của nhóm TUM đề xuất taxonomy lỗi tích hợp trong hệ microservice (23 loại lỗi, kiểm chứng bằng khảo sát 16 người; tiêu đề chính xác không xác minh được vì trang PDF chặn truy cập, thông tin lấy từ kết quả tìm kiếm). https://mediatum.ub.tum.de/doc/1766486/1766486.pdf
- Dumitraş et al., *A Fault Model for Upgrades in Distributed Systems* (CMU). https://www.pdl.cmu.edu/ftp/associated/CMU-PDL-08-115.pdf
- MITRE, *2025 CWE Top 25 Most Dangerous Software Weaknesses*. https://cwe.mitre.org/top25/
- OWASP, *API Security Top 10 2023*. https://owasp.org/API-Security/editions/2023/en/0x11-t10/
- DEV Community, *The 5 distributed system failures that show up in 80% of postmortems*. https://dev.to/gabrielanhaia/the-5-distributed-system-failures-that-show-up-in-80-of-postmortems-3ngf
- Addy Osmani, *How the Claude Code team thinks about verification* (claude.dev blog, 16/11/2026) — E2E, property, differential test; verify skill; giữ verifier trung thực. https://claude.dev/blog/how-the-claude-code-team-thinks-about-verification/ (nội dung được đọc qua bản tóm tắt tại https://youmind.com/landing/x-viral-articles/claude-code-verification-strategy, không đọc trực tiếp trang gốc)
