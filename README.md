# Bài tập thực hành: Publisher–Subscriber với RabbitMQ

Bài tập thực hành môn Kiến trúc phần mềm: xây dựng hệ thống thông báo đăng ký môn học theo mẫu Publisher–Subscriber dùng Node.js (`amqplib`) và RabbitMQ.

## 1. Cấu trúc bài làm

- `src/config.js`: cấu hình kết nối RabbitMQ, tên exchange (`dang_ky_mon`), tên các queue, đơn giá tín chỉ (`500.000 VNĐ`) và hàm chạy subscriber dùng chung.
- `src/dang_ky.js`: chương trình **Đăng ký** (Publisher) gửi thông báo lên exchange `dang_ky_mon` (`fanout`) và hỗ trợ gửi lại thông báo cũ theo `messageId`.
- `src/email.js`: chương trình **Email**, in thông báo đã gửi email xác nhận cho sinh viên.
- `src/hoc_phi.js`: chương trình **Học phí**, cộng `số tín chỉ × 500.000 VNĐ` và in tổng học phí của sinh viên.
- `src/thoi_khoa_bieu.js`: chương trình **Thời khóa biểu**, thêm môn và in danh sách môn của sinh viên.
- `src/thong_ke_si_so.js`: chương trình **Thống kê sĩ số** (thêm cho Câu 4), đếm số sinh viên đăng ký từng môn.
- `scripts/reset_rabbitmq.js`: xóa các queue/exchange thử nghiệm và thư mục `data/` để test lại từ đầu.

Định dạng mỗi thông báo JSON:

```json
{
  "messageId": "MSG-001",
  "studentId": "SV001",
  "courseCode": "INT3306",
  "credits": 3,
  "timestamp": "2026-12-13T08:00:00.000Z"
}
```

## 2. Cách chạy

Khởi động RabbitMQ qua Docker (`docker compose up -d` hoặc lệnh dưới đây), sau đó truy cập giao diện quản lý tại `http://localhost:15672` (`guest` / `guest`):

```bash
docker run -d --name rabbit -p 5672:5672 -p 15672:15672 rabbitmq:4-management
```

Cài thư viện:

```bash
npm install
```

Mở các cửa sổ terminal riêng và chạy từng chương trình:

```bash
npm run email
npm run hoc-phi
npm run tkb
npm run thong-ke
npm run dang-ky
```

Một số lệnh chạy nhanh để test:

```bash
# Gửi 1 thông báo mới
node src/dang_ky.js --student SV001 --course INT3306 --credits 3 --id MSG-001

# Gửi lại thông báo cũ (giữ nguyên messageId)
node src/dang_ky.js --resend MSG-001

# Gửi 5 môn liên tiếp cho SV001
node src/dang_ky.js --batch5

# Xóa queue và dữ liệu test cũ
npm run reset
```

Cờ dùng để tái hiện các tình huống lỗi ở Câu 2, 3, 5: `--shared-queue` (đọc chung `queue_chung`), `--ephemeral` (queue tạm tự xóa khi tắt), `--no-dedup` (tắt kiểm tra trùng `messageId`).

## 3. Trả lời 5 câu hỏi

### Câu 1: Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?

Có, cả 3 chương trình đều nhận được đầy đủ thông báo. Do chương trình Đăng ký gửi tin vào exchange kiểu `fanout` (`dang_ky_mon`), còn mỗi chương trình nhận đều tạo một queue riêng (`queue_email`, `queue_hoc_phi`, `queue_thoi_khoa_bieu`) bind vào exchange đó nên RabbitMQ chép bản tin ra cả 3 queue.

![Câu 1](./screenshots/q1_fanout.png)

### Câu 2: Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?

Mỗi thông báo chỉ đến được đúng 1 trong 3 chương trình (luân phiên nhau), 2 chương trình còn lại không nhận được thông báo đó. Lý do là trong RabbitMQ, mỗi message trong một hàng đợi chỉ giao cho một consumer xử lý rồi xóa đi (cơ chế chia tải Round-Robin), nên cả 3 cùng đọc một queue sẽ chia nhau nhận chứ không nhận bản sao.

![Câu 2](./screenshots/q2_shared_queue.png)

### Câu 3: Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?

Nếu Học phí dùng hàng đợi tạm (`exclusive: true, autoDelete: true`), khi tắt chương trình thì hàng đợi bị xóa ngay nên 5 thông báo gửi trong lúc tắt bị mất sạch (bật lại nhận 0/5). Để không bị mất tin, cần sửa 3 chỗ: khai báo queue `durable: true` (`queue_hoc_phi`), publisher gửi message với `{ persistent: true }`, và consumer dùng manual ack (`{ noAck: false }` rồi mới gọi `channel.ack(msg)` sau khi xử lý xong). Khi đó cả 5 tin nằm chờ sẵn trong `queue_hoc_phi` và Học phí sẽ nhận đủ 5/5 khi bật lại.

![Câu 3 - Terminal](./screenshots/q3_offline_recovery.png)

![Câu 3 - RabbitMQ Web UI](./screenshots/q3_rabbitmq_queue.png)

### Câu 4: Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?

Không cần sửa chương trình Đăng ký. Vì bên gửi và bên nhận giao tiếp gián tiếp qua exchange `dang_ky_mon`, chương trình `src/thong_ke_si_so.js` mới chỉ cần tự tạo queue `queue_thong_ke_si_so` và bind vào exchange này là tự động nhận được mọi thông báo đăng ký môn song song với 3 chương trình ban đầu.

![Câu 4 - Terminal](./screenshots/q4_new_subscriber.png)

![Câu 4 - RabbitMQ Web UI](./screenshots/q4_rabbitmq_exchanges.png)

### Câu 5: Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?

Nếu không kiểm tra trùng thì học phí sẽ bị cộng 2 lần (như hình bên trái, 3 tín chỉ bị cộng thành `3.000.000 VNĐ`). Cách sửa là kiểm tra trùng lặp theo `messageId`: lưu lại danh sách `messageId` đã xử lý (trong `data/hoc_phi_state.json`); nếu nhận lại mã đã có thì bỏ qua không cộng tiền nữa nhưng vẫn `ack` để xóa tin trùng khỏi hàng đợi, nhờ vậy tổng học phí giữ nguyên chính xác (`1.500.000 VNĐ`).

![Câu 5](./screenshots/q5_idempotency.png)
