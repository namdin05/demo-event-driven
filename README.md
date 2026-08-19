# Lab06 — Event-Driven Architecture

Prototype hệ thống bán hàng phát sự kiện `OrderCreated` sau khi tạo đơn hàng. Bài làm gồm đúng hai phần của đề: phần lý thuyết Event-Driven Architecture và phần prototype có thể chạy/demo trên máy.

## Phần 1 — Tự tìm hiểu lý thuyết

### 1. Event-Driven Architecture giải quyết vấn đề gì?

Event-Driven Architecture (EDA) phù hợp khi nhiều chức năng cần phản ứng trước một thay đổi đã xảy ra nhưng không cần hoàn tất trong cùng request. Producer chỉ phát thông báo về sự kiện; các consumer tự xử lý phần việc của mình. Vì vậy, các component ít phụ thuộc trực tiếp vào nhau, tác vụ chậm không giữ request của người dùng và có thể thêm consumer mới mà không sửa producer.

Trong bài này, việc tạo đơn hàng là luồng chính. Cập nhật tồn kho, gửi thông báo và phân tích dữ liệu là các tác vụ phát sinh. Chúng được tách khỏi API tạo đơn hàng bằng sự kiện `OrderCreated`.

### 2. Thành phần cơ bản và cách tương tác

| Thành phần | Vai trò trong prototype |
|---|---|
| Event producer | `order-service` tạo đơn hàng và phát `OrderCreated` |
| Event/message | Dữ liệu mô tả sự kiện đơn hàng đã được tạo |
| Message broker | RabbitMQ nhận, lưu và phân phối message |
| Fanout exchange | `order.events` sao chép event đến mọi queue đã bind |
| Queue | Bộ đệm độc lập cho inventory, notification và analytics |
| Event consumer | Ba worker đọc queue riêng và xử lý độc lập |
| DLQ | Giữ message mà analytics worker xử lý thất bại |

Producer không gọi trực tiếp URL của từng worker. Producer chỉ biết exchange `order.events`; broker chịu trách nhiệm chuyển event đến các queue.

### 3. Synchronous và asynchronous communication

| Tiêu chí | Synchronous | Asynchronous trong bài |
|---|---|---|
| Quan hệ thời gian | Caller chờ service khác trả kết quả | API không chờ worker hoàn tất |
| Coupling | Caller cần biết service được gọi | Producer chỉ biết broker/exchange |
| Khi một xử lý chậm | Request của caller chậm theo | Message nằm trong queue; request đã trả |
| Khi một xử lý lỗi | Có thể làm cả chuỗi gọi thất bại | Worker khác vẫn xử lý queue của mình |
| Mở rộng | Phải sửa luồng gọi trực tiếp | Bind thêm queue/consumer mới |

Asynchronous không có nghĩa là xử lý tức thời hoặc luôn thành công; nó nghĩa là việc gửi yêu cầu và việc xử lý sau đó không cùng chặn một call stack/request.

### 4. Một event được nhiều thành phần xử lý như thế nào?

RabbitMQ exchange loại `fanout` gửi một bản sao của mỗi message đến **tất cả queue được bind**. Ba worker không tranh nhau một message vì mỗi worker có queue riêng. Do đó, cùng một `eventId` xuất hiện tại inventory, notification và analytics.

Nếu nhiều instance cùng đọc **một queue**, chúng là competing consumers và mỗi message chỉ do một instance xử lý. Đó là cách scale một loại worker, nhưng không phải fan-out giữa các nghiệp vụ.

### 5. Vấn đề có thể phát sinh và cách xử lý

| Vấn đề | Cách xử lý phù hợp |
|---|---|
| Consumer tạm dừng/chậm | Queue lưu message; consumer xử lý lại khi sẵn sàng |
| Consumer xử lý lỗi | `nack` message và chuyển vào dead-letter queue |
| Message bị xử lý lặp | Consumer thực tế cần idempotent theo `eventId` |
| Message bị mất | Durable exchange/queue và persistent message |
| Sai thứ tự | Thiết kế consumer không phụ thuộc thứ tự hoặc dùng khóa/partition phù hợp |
| Broker không hoạt động | Production nên dùng Transactional Outbox; prototype trả `503` nếu chưa phát được event |
| Event thay đổi cấu trúc | Có `eventVersion` và duy trì tương thích ngược |

Prototype thể hiện durable messaging, manual acknowledgement và DLQ. Idempotency và Transactional Outbox được nêu như hướng production, không triển khai để giữ bài lab nhỏ gọn.

## Phần 2 — Prototype Sales System

### 1. Kiến trúc đề xuất

```mermaid
flowchart TB
    Client[API client] -->|POST /orders| Order[Order Service]
    Order -->|201 Created ngay sau khi publish| Client
    Order -->|OrderCreated| Exchange{{RabbitMQ fanout exchange}}
    Exchange --> IQ[(Inventory queue)]
    Exchange --> NQ[(Notification queue)]
    Exchange --> AQ[(Analytics queue)]
    IQ --> IW[Inventory worker - 1 giây]
    NQ --> NW[Notification worker - 6 giây]
    AQ --> AW[Analytics worker - cố ý lỗi]
    AW --> DLQ[(Analytics DLQ)]
```

Quyết định chính:

- Chia component: một HTTP producer và ba consumer độc lập.
- Event: `OrderCreated`, vì đây là sự thật nghiệp vụ đã xảy ra.
- Cơ chế truyền: RabbitMQ `fanout exchange` với durable queues.
- Xử lý thành công: consumer `ack` sau khi hoàn tất.
- Xử lý lỗi: consumer `nack(requeue=false)`; RabbitMQ chuyển message sang DLQ.
- Demo tác vụ chậm: notification worker chờ 6 giây.
- Demo tác vụ lỗi: analytics worker luôn phát sinh lỗi có chủ đích.

### 2. Cấu trúc event

```json
{
  "eventId": "UUID",
  "eventType": "OrderCreated",
  "eventVersion": 1,
  "occurredAt": "2026-08-19T07:00:00.000Z",
  "data": {
    "id": "ORDER_UUID",
    "customerId": "C001",
    "items": [
      {
        "productId": "P001",
        "quantity": 2,
        "unitPrice": 150000
      }
    ],
    "totalAmount": 300000,
    "status": "CREATED",
    "createdAt": "2026-08-19T07:00:00.000Z"
  }
}
```

### 3. Chứng minh asynchronous service calling — yêu cầu trọng tâm

`notification-worker` mất 6 giây, nhưng `order-service` không gọi và không chờ worker này. API chỉ tạo đơn hàng, publish event rồi trả `201 Created`. Response có `responseTimeMs` để quan sát thời gian xử lý phía server; script demo cũng đo thời gian từ phía client.

Dấu hiệu cần chỉ ra khi demo:

1. Client nhận `201` và in thời gian phản hồi.
2. Log `Order created and event published` xuất hiện trước.
3. Khoảng 6 giây sau mới có log `notification-worker` xử lý xong.
4. Thời gian phản hồi API nhỏ hơn rõ rệt so với 6 giây của notification worker.

### 4. Chứng minh fan-out — yêu cầu trọng tâm

Ba queue `order.inventory`, `order.notification` và `order.analytics` cùng bind vào exchange `order.events`. Với **một** lần gọi `POST /orders`, log của cả ba worker phải có `Received event` với cùng `eventId` và `orderId`.

Fan-out vẫn mở rộng được: muốn thêm chức năng chăm sóc khách hàng chỉ cần tạo queue mới, bind vào `order.events` và chạy consumer mới; không cần sửa endpoint `POST /orders`.

### 5. Chứng minh xử lý chậm/lỗi không làm hỏng toàn bộ luồng

- Notification chậm 6 giây nhưng API và inventory vẫn hoàn tất độc lập.
- Analytics cố ý ném lỗi. Message của riêng analytics được đưa vào `order.analytics.dlq`.
- Inventory và notification vẫn `ack` message của queue mình; đơn hàng vẫn được tạo thành công.

## Hướng dẫn chạy từng bước

### Bước 1 — Chuẩn bị

Cần cài:

- Docker Desktop và Docker Compose v2.
- PowerShell (Windows) hoặc Bash/Git Bash có `curl`.

Clone repository (bỏ qua lệnh `git clone` nếu đã có source) rồi mở terminal tại thư mục bài lab:

```bash
git clone https://github.com/namdin05/demo-event-driven.git
cd demo-event-driven
```

### Bước 2 — Build và khởi động

```bash
docker compose up --build -d
```

Kiểm tra các container:

```bash
docker compose ps
```

Đợi đến khi `order-service`, ba worker và RabbitMQ đều ở trạng thái chạy. Trước khi gửi order đầu tiên, bảo đảm log của cả ba worker đã có dòng `Waiting for OrderCreated events`; lúc đó các queue đã được tạo và bind vào exchange.

### Bước 3 — Mở log để quan sát trực tiếp

Mở một terminal riêng và chạy:

```bash
docker compose logs -f order-service inventory-worker notification-worker analytics-worker
```

Giữ terminal này mở trong lúc thực hiện bước tiếp theo.

### Bước 4 — Tạo một đơn hàng mẫu

Cách nhanh nhất trên PowerShell:

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\demo.ps1
```

Trên Bash/Git Bash:

```bash
sh ./scripts/demo.sh
```

Hoặc tự gọi API bằng `curl.exe` trên Windows:

```powershell
curl.exe -s -w "`nHTTP %{http_code} - client time: %{time_total}s`n" `
  -X POST http://localhost:3000/orders `
  -H "Content-Type: application/json" `
  -d '{"customerId":"C001","items":[{"productId":"P001","quantity":2,"unitPrice":150000}]}'
```

### Bước 5 — Đọc bằng chứng trong log

Tìm cùng một `eventId` theo thứ tự sau:

1. `order-service`: `Order created and event published`, sau đó client nhận `201`.
2. Cả ba worker: `Received event` — đây là bằng chứng fan-out.
3. `inventory-worker`: thành công sau khoảng 1 giây.
4. `analytics-worker`: lỗi sau khoảng 2 giây và message vào DLQ.
5. `notification-worker`: thành công sau khoảng 6 giây — lâu hơn response của API.

Ví dụ dạng log kỳ vọng:

```text
order-service       Order created and event published       eventId=E1 responseTimeMs=<nhỏ>
inventory-worker    Received event                          eventId=E1
notification-worker Received event                          eventId=E1
analytics-worker    Received event                          eventId=E1
inventory-worker    Processed event successfully            eventId=E1 processingDelayMs=1000
analytics-worker    Event processing failed; message sent to DLQ eventId=E1
notification-worker Processed event successfully            eventId=E1 processingDelayMs=6000
```

Thứ tự ba dòng `Received event` có thể khác nhau vì đây là hệ thống bất đồng bộ.

### Bước 6 — Kiểm tra RabbitMQ Management UI

Mở <http://localhost:15672> và đăng nhập:

- Username: `labuser`
- Password: `labpassword`

Vào **Queues and Streams** để thấy:

- `order.inventory`
- `order.notification`
- `order.analytics`
- `order.analytics.dlq` có message lỗi

Đây là bằng chứng trực quan cho queue độc lập và cách cô lập lỗi.

### Bước 7 — Chụp minh chứng để nộp

Chụp tối thiểu ba ảnh:

1. Response `201` có `responseTimeMs` cùng terminal log worker hoàn tất sau đó.
2. Log ba worker có cùng `eventId` để chứng minh fan-out.
3. RabbitMQ UI hiển thị message trong `order.analytics.dlq` để chứng minh lỗi được cô lập.

Không đặt ảnh giả hoặc log mẫu vào deliverable. Hãy chụp từ lần chạy thật trên máy của nhóm.

### Bước 8 — Dừng hệ thống

```bash
docker compose down
```

Muốn xóa luôn dữ liệu queue để demo lại từ đầu:

```bash
docker compose down -v
```

## API tham khảo

### `POST /orders`

Request:

```json
{
  "customerId": "C001",
  "items": [
    {
      "productId": "P001",
      "quantity": 2,
      "unitPrice": 150000
    }
  ]
}
```

### `GET /orders`

Xem các order trong bộ nhớ của prototype.

### `GET /health`

Kiểm tra order service và trạng thái kết nối broker.

## Checklist đối chiếu đề bài

- [x] Có đề xuất kiến trúc EDA và sơ đồ.
- [x] Có source code prototype chạy bằng Docker Compose.
- [x] API trả response trước khi các tác vụ phía sau hoàn tất.
- [x] Một event được ba component độc lập xử lý bằng fan-out.
- [x] Worker chậm không chặn API hoặc worker khác.
- [x] Worker lỗi không làm đơn hàng thất bại; message được cô lập trong DLQ.
- [x] Có hướng dẫn chạy, demo và chụp minh chứng.
