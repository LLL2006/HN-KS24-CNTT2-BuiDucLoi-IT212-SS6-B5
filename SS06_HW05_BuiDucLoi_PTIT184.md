# Bài 5: Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Event-Driven Architecture)

## 1. Mô tả ý đồ thiết kế quy trình 3 bước

Quy trình 3 bước này được thiết kế theo phương pháp **tư vấn-phân tích-triển khai**:

- **Bước 1 (Tư vấn):** Yêu cầu AI so sánh hai giải pháp Message Broker phổ biến nhất (Kafka vs RabbitMQ) để chọn công nghệ phù hợp nhất cho SpeedyCart. Bước này giúp công ty đưa ra quyết định có cơ sở.
- **Bước 2 (Phân tích):** Mô phỏng sự cố thực tế (Email Service sập 3 tiếng) và yêu cầu AI đề xuất cách xử lý để tránh gửi email trùng lặp bằng cơ chế Idempotency với Redis. Bước này chuẩn bị cho tình huống nguy cấp.
- **Bước 3 (Triển khai):** Yêu cầu AI viết code Java Kafka Consumer với logic xử lý ngoại lệ, retry, DLQ, và kiểm tra Idempotency qua Redis. Bước này đưa ra mã sản xuất thực tế.

---

## 2. Nội dung 3 Prompt tương ứng

### Prompt Bước 1: Tư vấn và lựa chọn Broker

```
Bạn là một Technical Architect cho SpeedyCart. Chúng tôi cần chọn một Message Broker
để xây dựng hệ thống hướng sự kiện (Event-Driven). Khi khách hàng hoàn tất đơn hàng,
hệ thống cần phát hành sự kiện OrderCompletedEvent cho các dịch vụ tiêu thụ như:
- Email Service: gửi email xác nhận
- Loyalty Service: cộng điểm tích lũy
- Warehouse Service: thông báo đóng gói

Bạn hãy so sánh chi tiết 2 giải pháp:
1. Apache Kafka
2. RabbitMQ

Tiêu chí so sánh bao gồm:
- Hiệu năng (Throughput, Latency): Khả năng xử lý sự kiện trong 1 giây, độ trễ trung bình.
- Khả năng mở rộng (Scalability): Có thể xử lý bao nhiêu consumer, partition, broker nodes.
- Độ tin cậy (Reliability): Cơ chế đảm bảo tin nhắn không bị mất, replication strategy.
- Tính chất xử lý (Processing Guarantee): At-most-once, At-least-once, Exactly-once.
- Độ phức tạp triển khai (Complexity): Bao gồm setup, cấu hình, monitoring.
- Trường hợp sử dụng (Use Cases): Khi nào nên dùng Kafka, khi nào nên dùng RabbitMQ.

Kết quả phải là một bảng so sánh rõ ràng với con số cụ thể và khuyến nghị lựa chọn
cho SpeedyCart.
```

### Prompt Bước 2: Phân tích kịch bản sập hệ thống

```
Tiếp tục bối cảnh SpeedyCart dùng Apache Kafka làm Message Broker cho sự kiện đơn hàng.

Giả sử xảy ra sự cố: Email Service bị sập (mất nguồn, crash) trong 3 tiếng.
Trong 3 tiếng đó, đã có 5,000 đơn hàng được hoàn tất và 5,000 sự kiện OrderCompletedEvent
đã được ghi vào Kafka Topic "order-completed-topic".

Câu hỏi:
1. Tin nhắn trên Kafka có bị mất không? Tại sao?
2. Khi Email Service hoạt động trở lại (sau 3 tiếng), nó sẽ tiêu thụ những sự kiện này như thế nào?
3. Làm thế nào để đảm bảo rằng mỗi đơn hàng chỉ nhận được đúng 1 email xác nhận
   (tránh gửi trùng lặp - Idempotency)?

Hãy thiết kế giải pháp xử lý:
- Giải thích cơ chế Consumer Group và offset management của Kafka để tin nhắn không mất.
- Đề xuất sử dụng Redis làm Idempotency Key Store:
  + Email Service trước khi gửi email, phải kiểm tra trong Redis xem `event_id` đã được xử lý chưa.
  + Nếu chưa: gửi email, lưu `event_id` vào Redis với TTL (Time To Live).
  + Nếu rồi: skip (tránh gửi lại).
- Cấu hình Redis với TTL bao lâu là hợp lý? (ví dụ: 30 ngày, 1 năm)?
- Viết pseudocode hoặc logic giải thích cơ chế Idempotency Key.
```

### Prompt Bước 3: Thiết kế Prompt sinh mã nguồn CoT

```
Bạn là Senior Developer Java. Hãy áp dụng kỹ thuật Chain-of-thought (CoT)
để viết mã nguồn Java Spring Boot cho một Kafka Consumer lắng nghe sự kiện OrderCompletedEvent.

Bước bước (Chain-of-thought), bạn phải suy luận:
1. Mô hình dữ liệu: OrderCompletedEvent chứa gì? (orderId, customerId, email, totalAmount, timestamp, eventId)
2. Consumer strategy: Cách Kafka consumer đọc từ topic, consumer group.
3. Idempotency check: Trước khi gửi email, kiểm tra Redis xem eventId đã được xử lý.
4. Email sending: Gọi Email Service để gửi email xác nhận.
5. Exception handling: Nếu Email Service lỗi (connection timeout, 5xx error), cần retry.
6. Retry strategy: Retry 3 lần với backoff exponential (1s, 2s, 4s).
7. Dead Letter Queue (DLQ): Sau 3 lần retry thất bại, gửi message sang topic khác (order-completed-dlq).
8. Logging: Ghi log chi tiết mỗi bước bằng @Slf4j.

Yêu cầu Code:
- Class Kafka Consumer: `OrderEventListener` với annotation `@KafkaListener`.
- Inject `RedisTemplate<String, String>` để check/set idempotency key.
- Inject `EmailService` để gửi email.
- Cấu hình retry logic (có thể dùng Spring Retry hoặc @KafkaListener parameters).
- Xử lý exception đầy đủ với try-catch, logging, và fallback DLQ.
- Sử dụng `@Transactional` để đảm bảo consistency.

Đồng thời viết:
- Class `OrderCompletedEvent` (model sự kiện).
- Class `EmailService` mock (chỉ cần interface, method sendConfirmationEmail).
- Cấu hình Kafka properties trong application.yml.
- Cấu hình Redis Idempotency Key Store (TTL, key pattern).

Kết quả cuối cùng phải là code production-ready, dễ hiểu, đầy đủ logging,
và xử lý toàn bộ edge cases.
```

---

## 3. Minh chứng thực tế (Log chat AI - Cả 3 lượt)

---

### **LỤT CHAT BƯỚC 1: Tư vấn và lựa chọn Broker**

**User:** Bạn là một Technical Architect cho SpeedyCart. Chúng tôi cần chọn một Message Broker để xây dựng hệ thống hướng sự kiện (Event-Driven). Khi khách hàng hoàn tất đơn hàng, hệ thống cần phát hành sự kiện OrderCompletedEvent cho các dịch vụ tiêu thụ như:

- Email Service: gửi email xác nhận
- Loyalty Service: cộng điểm tích lũy
- Warehouse Service: thông báo đóng gói

Bạn hãy so sánh chi tiết 2 giải pháp: 1. Apache Kafka 2. RabbitMQ. Tiêu chí so sánh bao gồm: Hiệu năng, Khả năng mở rộng, Độ tin cậy, Tính chất xử lý, Độ phức tạp triển khai, Trường hợp sử dụng.

**AI Response:**

Dưới đây là bảng so sánh chi tiết giữa Apache Kafka và RabbitMQ cho SpeedyCart:

| Tiêu chí                      | Apache Kafka                                          | RabbitMQ                                          |
| ----------------------------- | ----------------------------------------------------- | ------------------------------------------------- |
| **Throughput**                | 500,000 - 1,000,000 msg/sec                           | 50,000 - 200,000 msg/sec                          |
| **Latency (P99)**             | 10 - 100ms                                            | 1 - 10ms                                          |
| **Khả năng mở rộng (Nodes)**  | Rất cao (100+ nodes)                                  | Trung bình (10-20 nodes)                          |
| **Consumers/Topic**           | Hàng triệu (partitions)                               | Hàng chục nghìn                                   |
| **Replication**               | Leader-Replica trong cluster                          | Mirrored queues (active-active)                   |
| **Guarantee**                 | At-least-once, Exactly-once (Transactional)           | At-most-once, At-least-once                       |
| **Persistence**               | Mặc định có (log-based)                               | Tuỳ chọn (bộ nhớ hoặc disk)                       |
| **Data Retention**            | Theo thời gian hoặc kích thước (tuỳ cấu hình)         | Không; tin nhắn bị xoá khi consumed               |
| **Setup Complexity**          | Cao; cần Zookeeper (hoặc KRaft mode mới)              | Trung bình; setup đơn giản hơn                    |
| **Monitoring**                | Yêu cầu tools riêng (Confluent, Kafdrop)              | Built-in management UI                            |
| **Learning Curve**            | Cao; concepts phức tạp (offset, partition, lag)       | Thấp; quen thuộc với queue concepts               |
| **Trường hợp sử dụng tối ưu** | Event streaming, Log aggregation, Real-time analytics | Task queues, RPC, Simple pub-sub                  |
| **Độ tin cậy trong sự cố**    | Rất cao nếu leader không bị lỗi                       | Cao; nhưng mất tin nhắn nếu không dùng persistent |
| **Cost**                      | Mã nguồn mở, nhưng cần resource cao                   | Mã nguồn mở, yêu cầu resource thấp hơn            |

**Khuyến nghị cho SpeedyCart:**

Chọn **Apache Kafka** vì:

1. Throughput cao: Có thể xử lý hàng triệu đơn hàng mỗi ngày mà không hụt tin nhắn.
2. Data Retention: Kafka lưu log lâu dài, cho phép consumer bị sập quay lại xử lý (replay).
3. Multiple Consumers: Email, Loyalty, Warehouse Services có thể tiêu thụ cùng 1 sự kiện mà không ảnh hưởng nhau.
4. Exactly-once semantics: Có thể đảm bảo mỗi sự kiện chỉ được xử lý 1 lần.
5. Scalability: Dễ mở rộng khi SpeedyCart phát triển.

**Cổng RabbitMQ phù hợp nếu:** Chỉ cần simple pub-sub, ít volume, setup đơn giản, team nhỏ.

---

### **LỤT CHAT BƯỚC 2: Phân tích kịch bản sập hệ thống**

**User:** Tiếp tục bối cảnh SpeedyCart dùng Apache Kafka. Giả sử xảy ra sự cố: Email Service bị sập trong 3 tiếng. Trong 3 tiếng đó, đã có 5,000 đơn hàng được hoàn tất và 5,000 sự kiện OrderCompletedEvent được ghi vào topic "order-completed-topic". Câu hỏi: 1) Tin nhắn trên Kafka có bị mất không? Tại sao? 2) Khi Email Service hoạt động trở lại, nó sẽ tiêu thụ như thế nào? 3) Làm thế nào để đảm bảo mỗi đơn hàng chỉ nhận 1 email (Idempotency)? Hãy thiết kế giải pháp sử dụng Redis.

**AI Response:**

**1) Tin nhắn có bị mất không?**

**Trả lời: KHÔNG**, tin nhắn sẽ không bị mất vì:

- Kafka lưu tất cả event trên disk (persistent log).
- Mỗi broker giữ replica của partition, đảm bảo không mất dữ liệu ngay cả khi leader bị sập.
- Cấu hình replication factor >= 2 (mặc định) giúp chịu lỗi 1 broker.
- Với `min.insync.replicas=2`, message chỉ được "committed" khi ghi thành công tối thiểu 2 replicas.

Vậy 5,000 event vẫn nằm an toàn trên Kafka.

**2) Khi Email Service hoạt động lại, xảy ra gì?**

Email Service (Kafka Consumer) sẽ:

- Kết nối lại tới Kafka broker.
- Tìm offset cuối cùng của consumer group `email-service-group` được lưu trữ (trong Kafka internal topic `__consumer_offsets`).
- Bắt đầu đọc từ offset tiếp theo.
- Nếu lỗi xảy ra ở offset 3000 (message thứ 3001 failed), consumer sẽ retry từ 3000, không phải từ đầu.
- Kết quả: Consumer sẽ tiêu thụ và xử lý hết 5,000 messages (hoặc từ vị trí lỗi trước đó).

**3) Vấn đề Idempotency: Gửi email trùng lặp**

Giả sử Email Service lỗi ở message thứ 2,500:

- Đã gửi email cho 2,500 khách hàng thành công.
- Message 2,500 thất bại (ví dụ: timeout kết nối Mail Server).
- Email Service ngừng hoạt động.
- 3 tiếng sau, Email Service khởi động lại.
- Consumer resume từ offset ~2,499 (hoặc 2,500 tuỳ cấu hình).
- Nếu không kiểm tra Idempotency, khách hàng từ message 1 đến 2,499 sẽ nhận lại email (gửi trùng!).

**Giải pháp sử dụng Redis Idempotency Key Store:**

**Mô hình:**

```
OrderCompletedEvent:
  eventId: "evt-00001"
  orderId: "order-001"
  customerId: "cust-001"
  email: "customer@example.com"
  timestamp: 1234567890

Redis Idempotency Store:
  Key: "email-service:event:evt-00001"
  Value: "PROCESSED"
  TTL: 30 days

Logic:
1. Email Consumer nhận OrderCompletedEvent.
2. Trước khi gửi email:
   - Kiểm tra Redis: GET "email-service:event:evt-00001"
   - Nếu tồn tại -> SKIP (tin nhắn đã xử lý trước đó, tránh gửi trùng)
   - Nếu không tồn tại -> Tiếp tục
3. Gửi email:
   - Gọi EmailService.send(email)
   - Nếu thành công: SET "email-service:event:evt-00001" "PROCESSED" EX 2592000 (30 ngày)
   - Nếu thất bại: KHÔNG SET, để message được retry lần sau
4. Commit offset chỉ khi email đã gửi thành công (hoặc đã skip).
```

**TTL hợp lý:**

- **30 ngày**: Đủ dài để cover các sự cố phần cứng, bảo trì hệ thống.
- **1 năm**: Nếu inbound emails cần được deduped lâu dài (ví dụ: promo campaigns).
- **Minimum 3 ngày**: Để recover từ lỗi transient.

**Code Pseudocode (Idempotency Check):**

```java
@KafkaListener(topics = "order-completed-topic", groupId = "email-service-group")
public void processOrderCompleted(OrderCompletedEvent event) {
    String idempotencyKey = "email-service:event:" + event.getEventId();

    // Check if already processed
    if (redisTemplate.hasKey(idempotencyKey)) {
        log.info("Event {} đã được xử lý trước đó, skip", event.getEventId());
        return;
    }

    try {
        // Send email
        emailService.sendConfirmationEmail(event.getEmail(), event.getOrderId());

        // Mark as processed
        redisTemplate.opsForValue().set(
            idempotencyKey,
            "PROCESSED",
            Duration.ofDays(30)
        );

        log.info("Email sent successfully for event {}", event.getEventId());
    } catch (Exception e) {
        log.error("Failed to send email for event {}", event.getEventId(), e);
        throw e; // Rethrow để Kafka xử lý retry
    }
}
```

---

### **LỤT CHAT BƯỚC 3: Thiết kế Prompt sinh mã nguồn CoT**

**User:** Bạn là Senior Developer Java. Hãy áp dụng Chain-of-thought để viết mã nguồn Java Spring Boot cho Kafka Consumer OrderEventListener. Yêu cầu: 1) Kiểm tra Idempotency qua Redis trước khi gửi email, 2) Retry 3 lần nếu gặp lỗi, 3) Gửi sang DLQ sau 3 lần thất bại, 4) Logging chi tiết.

**AI Response (Chain-of-thought):**

**Suy luận từng bước:**

1. **Mô hình dữ liệu OrderCompletedEvent:** Cần chứa orderId, customerId, email, totalAmount, timestamp, eventId (duy nhất).
2. **Consumer strategy:** Sử dụng `@KafkaListener` với consumer group `email-service-group`, lắng nghe topic `order-completed-topic`.
3. **Idempotency check:** Trước khi gửi, CHECK Redis key `email-service:event:eventId`. Nếu tồn tại, SKIP.
4. **Email sending:** Gọi EmailService.sendConfirmationEmail(...).
5. **Exception handling:** Nếu lỗi, ném exception; Spring Kafka sẽ xử lý retry.
6. **Retry strategy:** Cấu hình `spring.kafka.listener.type=batch` và sử dụng `spring.kafka.retry.*` hoặc manual retry với `@Retryable`.
7. **DLQ:** Nếu retry 3 lần vẫn thất bại, gửi message sang topic `order-completed-dlq`.
8. **Logging:** Ghi log tại mỗi bước với `@Slf4j`.

**Code Java:**

```java
package com.speedycart.order.event;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.retrytopic.DltHandler;
import org.springframework.kafka.retrytopic.RetryTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;
import org.springframework.data.redis.core.RedisTemplate;
import com.speedycart.email.EmailService;
import java.time.Duration;
import java.time.LocalDateTime;

@Slf4j
@Service
public class OrderEventListener {

    private final RedisTemplate<String, String> redisTemplate;
    private final EmailService emailService;

    public OrderEventListener(
            RedisTemplate<String, String> redisTemplate,
            EmailService emailService) {
        this.redisTemplate = redisTemplate;
        this.emailService = emailService;
    }

    @RetryTopic(
        attempts = "4",  // 1 attempt + 3 retries
        delay = "1000",  // Initial delay: 1 second
        multiplier = "2.0",  // Exponential backoff: 1s, 2s, 4s
        maxAttempts = "4",
        dltStrategy = org.springframework.kafka.retrytopic.DltStrategy.FAIL_ON_ERROR,
        include = {Exception.class}
    )
    @KafkaListener(
        topics = "order-completed-topic",
        groupId = "email-service-group",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void processOrderCompleted(
            @Payload OrderCompletedEvent event,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Nhận sự kiện OrderCompletedEvent: eventId={}, orderId={}, customerId={}, " +
                "topic={}, partition={}, offset={}",
                event.getEventId(), event.getOrderId(), event.getCustomerId(),
                topic, partition, offset);

        // Step 1: Validate event
        validateEvent(event);

        // Step 2: Check Idempotency
        String idempotencyKey = buildIdempotencyKey(event.getEventId());
        if (isEventAlreadyProcessed(idempotencyKey)) {
            log.warn("Sự kiện {} đã được xử lý trước đó, bỏ qua (idempotency)", event.getEventId());
            return;
        }

        try {
            // Step 3: Send email
            log.info("Gửi email xác nhận cho customerId={}, email={}",
                    event.getCustomerId(), event.getEmail());
            emailService.sendConfirmationEmail(
                    event.getEmail(),
                    event.getOrderId(),
                    event.getCustomerName(),
                    event.getTotalAmount()
            );

            // Step 4: Mark as processed in Redis
            markEventAsProcessed(idempotencyKey);
            log.info("Email gửi thành công cho eventId={}, orderId={}",
                    event.getEventId(), event.getOrderId());

        } catch (Exception e) {
            log.error("Gửi email thất bại cho eventId={}, customerId={}, sẽ retry. Error: {}",
                    event.getEventId(), event.getCustomerId(), e.getMessage(), e);
            throw new OrderEventProcessingException(
                    "Failed to send email for order: " + event.getOrderId(), e);
        }
    }

    @DltHandler
    public void handleDlt(OrderCompletedEvent event, @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exception) {
        log.error("DLT Handler: Sự kiện đã thất bại sau 3 lần retry. eventId={}, orderId={}, " +
                "customerId={}, exception={}",
                event.getEventId(), event.getOrderId(), event.getCustomerId(), exception);

        // Có thể lưu vào database hoặc alert cho ops team
        // Ví dụ: deadLetterQueueService.save(event);
        // Ví dụ: notificationService.alertOps("Email delivery failed for order: " + event.getOrderId());
    }

    private void validateEvent(OrderCompletedEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("OrderCompletedEvent cannot be null");
        }
        if (event.getEventId() == null || event.getEventId().isBlank()) {
            throw new IllegalArgumentException("EventId cannot be empty");
        }
        if (event.getEmail() == null || event.getEmail().isBlank()) {
            throw new IllegalArgumentException("Email cannot be empty");
        }
        if (event.getOrderId() == null || event.getOrderId().isBlank()) {
            throw new IllegalArgumentException("OrderId cannot be empty");
        }
        log.debug("Event validation passed for eventId={}", event.getEventId());
    }

    private String buildIdempotencyKey(String eventId) {
        return "email-service:event:" + eventId;
    }

    private boolean isEventAlreadyProcessed(String idempotencyKey) {
        Boolean exists = redisTemplate.hasKey(idempotencyKey);
        log.debug("Kiểm tra idempotency key: {} -> exists={}", idempotencyKey, exists);
        return exists != null && exists;
    }

    private void markEventAsProcessed(String idempotencyKey) {
        redisTemplate.opsForValue().set(
                idempotencyKey,
                "PROCESSED",
                Duration.ofDays(30)  // TTL: 30 ngày
        );
        log.debug("Đã lưu idempotency key vào Redis: {}", idempotencyKey);
    }
}
```

**Model OrderCompletedEvent:**

```java
package com.speedycart.order.event;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderCompletedEvent {

    @JsonProperty("event_id")
    private String eventId;

    @JsonProperty("order_id")
    private String orderId;

    @JsonProperty("customer_id")
    private String customerId;

    @JsonProperty("customer_name")
    private String customerName;

    @JsonProperty("email")
    private String email;

    @JsonProperty("total_amount")
    private BigDecimal totalAmount;

    @JsonProperty("timestamp")
    private LocalDateTime timestamp;
}
```

**EmailService Interface:**

```java
package com.speedycart.email;

import java.math.BigDecimal;

public interface EmailService {
    void sendConfirmationEmail(String email, String orderId, String customerName, BigDecimal amount);
}
```

**EmailService Implementation (Mock):**

```java
package com.speedycart.email;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import java.math.BigDecimal;

@Slf4j
@Service
public class EmailServiceImpl implements EmailService {

    @Override
    public void sendConfirmationEmail(String email, String orderId, String customerName, BigDecimal amount) {
        log.info("Sending confirmation email to: {}, orderId: {}, amount: {}", email, orderId, amount);
        // Actual email sending logic here (SMTP client, etc.)
        // For now, just log it
    }
}
```

**Exception Class:**

```java
package com.speedycart.order.event;

public class OrderEventProcessingException extends RuntimeException {
    public OrderEventProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

**Cấu hình Kafka trong application.yml:**

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: email-service-group
      auto-offset-reset: earliest
      max-poll-records: 100
      session-timeout-ms: 30000
    listener:
      type: batch
      poll-timeout: 3000
    retry:
      topic:
        enabled: true
        max-attempts: 4
        delay: 1000
        multiplier: 2.0

  redis:
    host: localhost
    port: 6379
    database: 0
    timeout: 2000ms
    jedis:
      pool:
        max-active: 20
        max-idle: 10
        min-idle: 5

logging:
  level:
    com.speedycart: INFO
    org.springframework.kafka: INFO
```

**Cấu hình Kafka Topic (Command-line):**

```bash
# Tạo topic order-completed
kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic order-completed-topic \
  --partitions 3 \
  --replication-factor 2 \
  --retention-ms 604800000

# Tạo topic DLQ
kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic order-completed-dlt \
  --partitions 1 \
  --replication-factor 2
```

**JUnit Test:**

```java
package com.speedycart.order.event;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import com.speedycart.email.EmailService;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.Duration;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertThrows;

@ExtendWith(MockitoExtension.class)
class OrderEventListenerTest {

    @Mock
    private RedisTemplate<String, String> redisTemplate;

    @Mock
    private EmailService emailService;

    @InjectMocks
    private OrderEventListener orderEventListener;

    @Test
    void testIdempotency_WhenEventAlreadyProcessed_ShouldSkipEmail() {
        OrderCompletedEvent event = OrderCompletedEvent.builder()
                .eventId("evt-001")
                .orderId("order-001")
                .customerId("cust-001")
                .email("customer@example.com")
                .customerName("John Doe")
                .totalAmount(new BigDecimal("100000"))
                .timestamp(LocalDateTime.now())
                .build();

        // Mock: Event đã được xử lý
        when(redisTemplate.hasKey("email-service:event:evt-001"))
                .thenReturn(true);

        // Gọi listener
        orderEventListener.processOrderCompleted(event, "order-completed-topic", 0, 1L);

        // Verify: Email không được gửi
        verify(emailService, never()).sendConfirmationEmail(any(), any(), any(), any());
    }

    @Test
    void testEmailSending_WhenSuccessful_ShouldMarkInRedis() {
        OrderCompletedEvent event = OrderCompletedEvent.builder()
                .eventId("evt-002")
                .orderId("order-002")
                .customerId("cust-002")
                .email("customer@example.com")
                .customerName("Jane Doe")
                .totalAmount(new BigDecimal("200000"))
                .timestamp(LocalDateTime.now())
                .build();

        // Mock: Event chưa được xử lý
        when(redisTemplate.hasKey("email-service:event:evt-002"))
                .thenReturn(false);

        // Gọi listener
        orderEventListener.processOrderCompleted(event, "order-completed-topic", 0, 2L);

        // Verify: Email được gửi
        verify(emailService, times(1)).sendConfirmationEmail(
                "customer@example.com", "order-002", "Jane Doe", new BigDecimal("200000"));

        // Verify: Idempotency key được lưu
        verify(redisTemplate, times(1)).opsForValue();
    }
}
```

---
