# Module 8: Real-World Patterns

**Duration:** ~3 hours  
**Prerequisites:** Modules 1–7  
**Key Question:** *How do real production systems use Kafka to solve business problems?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Design and implement a notification system with Kafka
2. Build an order processing pipeline with saga coordination
3. Understand log aggregation patterns with Kafka
4. Design streaming data pipelines for real-time analytics
5. Apply the patterns learned in previous modules to real scenarios
6. Identify which pattern fits which business problem

---

## 8.1 Pattern 1: Notification System (~45 min)

### Problem Statement

Build a system that sends notifications (email, SMS, push) to users when events occur across the platform. Requirements:
- Multiple services trigger notifications (order, payment, shipping)
- Multiple delivery channels (email, SMS, push)
- User preferences (channel preferences, quiet hours)
- Must not lose notifications
- Must not send duplicate notifications
- Must handle channel failures gracefully

### Architecture

```
PRODUCERS (any service):
  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
  │ Order Svc   │  │ Payment Svc │  │ Shipping Svc│
  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
         │                │                │
         └────────────────┼────────────────┘
                          ▼
                 ┌─────────────────┐
                 │  notification-  │
                 │  requests       │
                 │  (6 partitions) │
                 │  key: userId    │
                 └────────┬────────┘
                          │
                          ▼
              ┌───────────────────────┐
              │  Notification Router  │
              │  (CG: notif-router)   │
              │                       │
              │  • Reads user prefs   │
              │  • Checks quiet hours │
              │  • Routes to channel  │
              └───────────┬───────────┘
                    │     │     │
                    ▼     ▼     ▼
              ┌───────┐┌───────┐┌───────┐
              │ email-││ sms-  ││ push- │
              │ send  ││ send  ││ send  │
              │(6 pt) ││(3 pt) ││(6 pt) │
              └───┬───┘└───┬───┘└───┬───┘
                  ▼        ▼        ▼
              ┌───────┐┌───────┐┌───────┐
              │ Email ││  SMS  ││ Push  │
              │Sender ││Sender ││Sender │
              │(CG)   ││(CG)   ││(CG)   │
              └───┬───┘└───┬───┘└───┬───┘
                  │        │        │
                  ▼        ▼        ▼
              SendGrid  Twilio  FCM/APNs

  FAILED NOTIFICATIONS:
              └──────────┬──────────┘
                         ▼
              ┌─────────────────────┐
              │  notification-dlq   │
              │  (retry or manual)  │
              └─────────────────────┘
```

### Notification Request Event

```java
@Data
@Builder
public class NotificationRequest {
    private String notificationId;     // Unique ID for deduplication
    private String userId;             // Partition key
    private String templateId;         // "order-confirmation", "shipping-update"
    private NotificationPriority priority; // URGENT, NORMAL, LOW
    private Map<String, String> templateData; // Dynamic content
    private Instant timestamp;
    private String sourceService;      // Which service triggered this
    private String correlationId;      // For tracing
}

public enum NotificationPriority {
    URGENT,  // Send immediately, all channels
    NORMAL,  // Send via preferred channel
    LOW      // Batch and send during non-peak hours
}
```

### Notification Router (Consumer)

```java
@Service
@Slf4j
@RequiredArgsConstructor
public class NotificationRouter {

    private final KafkaTemplate<String, NotificationRequest> kafkaTemplate;
    private final UserPreferenceService userPrefService;

    @KafkaListener(topics = "notification-requests", groupId = "notif-router")
    public void route(ConsumerRecord<String, NotificationRequest> record,
                      Acknowledgment ack) {
        NotificationRequest request = record.value();

        // Load user preferences
        UserPreference prefs = userPrefService.getPreferences(request.getUserId());

        // Check quiet hours
        if (prefs.isInQuietHours() && request.getPriority() != NotificationPriority.URGENT) {
            log.info("Quiet hours for user {}, deferring notification {}",
                    request.getUserId(), request.getNotificationId());
            // Publish to a delayed-notifications topic (consumed later)
            kafkaTemplate.send("notification-delayed", request.getUserId(), request);
            ack.acknowledge();
            return;
        }

        // Route to appropriate channel(s)
        if (request.getPriority() == NotificationPriority.URGENT) {
            // Send via ALL channels
            kafkaTemplate.send("email-send", request.getUserId(), request);
            kafkaTemplate.send("sms-send", request.getUserId(), request);
            kafkaTemplate.send("push-send", request.getUserId(), request);
        } else {
            // Send via preferred channel
            switch (prefs.getPreferredChannel()) {
                case EMAIL -> kafkaTemplate.send("email-send", request.getUserId(), request);
                case SMS -> kafkaTemplate.send("sms-send", request.getUserId(), request);
                case PUSH -> kafkaTemplate.send("push-send", request.getUserId(), request);
            }
        }

        ack.acknowledge();
    }
}
```

### Email Sender (Channel Consumer)

```java
@Service
@Slf4j
@RequiredArgsConstructor
public class EmailSender {

    private final EmailGateway emailGateway; // SendGrid, SES, etc.
    private final NotificationLogRepository logRepository;

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 2000, multiplier = 2.0, maxDelay = 30000),
            include = {EmailGatewayException.class}
    )
    @KafkaListener(topics = "email-send", groupId = "email-sender")
    @Transactional
    public void sendEmail(ConsumerRecord<String, NotificationRequest> record) {
        NotificationRequest request = record.value();

        // Idempotency check
        String deduplicationKey = request.getNotificationId() + "-EMAIL";
        if (logRepository.existsByDeduplicationKey(deduplicationKey)) {
            log.info("Email already sent for notification {}", request.getNotificationId());
            return;
        }

        // Send the email
        emailGateway.send(
                request.getUserId(),
                request.getTemplateId(),
                request.getTemplateData()
        );

        // Log the sent notification
        logRepository.save(NotificationLog.builder()
                .deduplicationKey(deduplicationKey)
                .notificationId(request.getNotificationId())
                .channel("EMAIL")
                .status("SENT")
                .sentAt(Instant.now())
                .build());

        log.info("Email sent: notificationId={}, userId={}",
                request.getNotificationId(), request.getUserId());
    }

    @DltHandler
    public void handleDlt(ConsumerRecord<String, NotificationRequest> record) {
        log.error("Email send exhausted retries: notificationId={}, userId={}",
                record.value().getNotificationId(), record.value().getUserId());
        // Alert operations, save to DB for manual retry
    }
}
```

### Key Design Decisions

```
┌──────────────────────────────────────────────────────────────┐
│  NOTIFICATION SYSTEM DESIGN DECISIONS                        │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Partition key: userId                                       │
│  → All notifications for a user are ordered                  │
│  → Prevents "shipped" before "order confirmed" for same user │
│                                                              │
│  Separate topics per channel:                                │
│  → Independent scaling (email may need more consumers)       │
│  → Independent retry policies (SMS more expensive to retry)  │
│  → Channel outage doesn't affect other channels              │
│                                                              │
│  Idempotency via deduplication key:                          │
│  → notificationId + channel = unique key                     │
│  → Same notification to same channel = skip                  │
│                                                              │
│  Priority handling:                                          │
│  → URGENT: all channels, skip quiet hours                    │
│  → NORMAL: preferred channel, respect quiet hours            │
│  → LOW: batch, off-peak delivery                             │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 8.2 Pattern 2: Order Processing System (~45 min)

### Problem Statement

Build an order processing pipeline where placing an order triggers payment, inventory reservation, and shipping — coordinated via Kafka with saga pattern for failure handling.

### Architecture (Choreography Saga)

```
┌──────────────┐  POST /orders   ┌──────────────┐  OrderPlaced
│   Client     │────────────────►│ Order Service │──────────────►┌───────────┐
│              │◄────────────────│              │               │  KAFKA    │
│              │  202 Accepted   └──────────────┘               │           │
└──────────────┘                        ▲                       │  order-   │
                                        │                       │  events   │
                            OrderConfirmed/                     └─────┬─────┘
                            OrderFailed events                       │
                                        │                    ┌───────┼────────┐
                                        │                    ▼       ▼        ▼
                                  ┌─────┴──────┐      ┌──────────┐┌──────┐┌──────────┐
                                  │ Order Saga │      │ Payment  ││Inven-││Shipping  │
                                  │ Manager    │      │ Service  ││tory  ││ Service  │
                                  │(listens to │      │          ││Svc   ││          │
                                  │ all events)│      └────┬─────┘└──┬───┘└────┬─────┘
                                  └────────────┘           │         │         │
                                                           ▼         ▼         ▼
                                                     ┌──────────────────────────────┐
                                                     │         KAFKA                │
                                                     │ payment-events               │
                                                     │ inventory-events             │
                                                     │ shipping-events              │
                                                     └──────────────────────────────┘

SAGA HAPPY PATH:
  1. OrderPlaced        → Payment Service: charge customer
  2. PaymentProcessed   → Inventory Service: reserve stock
  3. InventoryReserved  → Shipping Service: create shipment
  4. ShipmentCreated    → Order Service: mark OrderConfirmed

SAGA FAILURE PATHS:
  PaymentFailed         → Order Service: mark OrderCancelled
  InventoryFailed       → Payment Service: refund
                        → Order Service: mark OrderCancelled
  ShipmentFailed        → Inventory Service: release stock
                        → Payment Service: refund
                        → Order Service: mark OrderCancelled
```

### Order Saga State Machine

```java
public enum OrderStatus {
    PENDING,              // Order placed, waiting for payment
    PAYMENT_PROCESSED,    // Payment succeeded
    PAYMENT_FAILED,       // Payment failed → cancel
    INVENTORY_RESERVED,   // Stock reserved
    INVENTORY_FAILED,     // No stock → refund + cancel
    SHIPMENT_CREATED,     // Ready to ship
    SHIPMENT_FAILED,      // Shipping failed → release stock + refund + cancel
    CONFIRMED,            // All steps succeeded
    CANCELLED,            // Saga rolled back
    REFUND_INITIATED      // Compensation in progress
}
```

```
STATE MACHINE DIAGRAM:

  PENDING
    │
    ├── PaymentProcessed ──► PAYMENT_PROCESSED
    │                            │
    │                            ├── InventoryReserved ──► INVENTORY_RESERVED
    │                            │                            │
    │                            │                            ├── ShipmentCreated ──► CONFIRMED ✓
    │                            │                            │
    │                            │                            └── ShipmentFailed ──► SHIPMENT_FAILED
    │                            │                                    │
    │                            │                                    ├── Release inventory
    │                            │                                    └── Refund payment ──► CANCELLED ✗
    │                            │
    │                            └── InventoryFailed ──► INVENTORY_FAILED
    │                                    │
    │                                    └── Refund payment ──► CANCELLED ✗
    │
    └── PaymentFailed ──► CANCELLED ✗
```

### Order Saga Manager

```java
@Service
@Slf4j
@RequiredArgsConstructor
public class OrderSagaManager {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "payment-events", groupId = "order-saga")
    public void handlePaymentEvent(ConsumerRecord<String, PaymentEvent> record) {
        PaymentEvent event = record.value();
        Order order = orderRepository.findByOrderId(event.getOrderId())
                .orElseThrow(() -> new OrderNotFoundException(event.getOrderId()));

        switch (event.getEventType()) {
            case "PaymentProcessed" -> {
                order.setStatus(OrderStatus.PAYMENT_PROCESSED);
                orderRepository.save(order);
                log.info("Payment processed for order {}", order.getOrderId());
                // Saga continues — no action needed, inventory service is also listening
            }
            case "PaymentFailed" -> {
                order.setStatus(OrderStatus.CANCELLED);
                order.setCancellationReason(event.getFailureReason());
                orderRepository.save(order);
                log.warn("Payment failed for order {}: {}", order.getOrderId(),
                        event.getFailureReason());
                // Publish OrderCancelled for notification
                kafkaTemplate.send("order-events", order.getOrderId(),
                        OrderEvent.builder()
                                .eventType("OrderCancelled")
                                .orderId(order.getOrderId())
                                .reason("Payment failed: " + event.getFailureReason())
                                .build());
            }
            case "RefundCompleted" -> {
                order.setStatus(OrderStatus.CANCELLED);
                orderRepository.save(order);
                log.info("Refund completed for order {}", order.getOrderId());
            }
        }
    }

    @KafkaListener(topics = "inventory-events", groupId = "order-saga")
    public void handleInventoryEvent(ConsumerRecord<String, InventoryEvent> record) {
        InventoryEvent event = record.value();
        Order order = orderRepository.findByOrderId(event.getOrderId())
                .orElseThrow();

        switch (event.getEventType()) {
            case "InventoryReserved" -> {
                order.setStatus(OrderStatus.INVENTORY_RESERVED);
                orderRepository.save(order);
                log.info("Inventory reserved for order {}", order.getOrderId());
            }
            case "InventoryFailed" -> {
                order.setStatus(OrderStatus.INVENTORY_FAILED);
                orderRepository.save(order);
                // COMPENSATE: Trigger refund
                kafkaTemplate.send("payment-events", order.getOrderId(),
                        PaymentEvent.builder()
                                .eventType("RefundRequested")
                                .orderId(order.getOrderId())
                                .amount(order.getTotalAmount())
                                .reason("Inventory unavailable")
                                .build());
                log.warn("Inventory failed for order {}, refund initiated",
                        order.getOrderId());
            }
        }
    }

    @KafkaListener(topics = "shipping-events", groupId = "order-saga")
    public void handleShippingEvent(ConsumerRecord<String, ShippingEvent> record) {
        ShippingEvent event = record.value();
        Order order = orderRepository.findByOrderId(event.getOrderId())
                .orElseThrow();

        if ("ShipmentCreated".equals(event.getEventType())) {
            order.setStatus(OrderStatus.CONFIRMED);
            order.setTrackingNumber(event.getTrackingNumber());
            orderRepository.save(order);
            log.info("Order {} confirmed! Tracking: {}", order.getOrderId(),
                    event.getTrackingNumber());
        }
    }
}
```

### Saga Timeout Handler

```java
@Component
@Slf4j
public class SagaTimeoutChecker {

    @Autowired private OrderRepository orderRepository;
    @Autowired private KafkaTemplate<String, Object> kafkaTemplate;

    // Run every 5 minutes — find stuck sagas
    @Scheduled(fixedRate = 300000)
    public void checkSagaTimeouts() {
        Instant timeout = Instant.now().minus(Duration.ofMinutes(10));

        List<Order> stuckOrders = orderRepository
                .findByStatusInAndCreatedAtBefore(
                        List.of(OrderStatus.PENDING, OrderStatus.PAYMENT_PROCESSED,
                                OrderStatus.INVENTORY_RESERVED),
                        timeout
                );

        for (Order order : stuckOrders) {
            log.warn("Saga timeout: orderId={}, status={}, created={}",
                    order.getOrderId(), order.getStatus(), order.getCreatedAt());

            // Compensate based on current state
            switch (order.getStatus()) {
                case INVENTORY_RESERVED -> {
                    // Release inventory + refund
                    kafkaTemplate.send("inventory-events", order.getOrderId(),
                            new InventoryEvent("ReleaseRequested", order.getOrderId()));
                    kafkaTemplate.send("payment-events", order.getOrderId(),
                            new PaymentEvent("RefundRequested", order.getOrderId(),
                                    order.getTotalAmount(), "Saga timeout"));
                }
                case PAYMENT_PROCESSED -> {
                    // Refund only
                    kafkaTemplate.send("payment-events", order.getOrderId(),
                            new PaymentEvent("RefundRequested", order.getOrderId(),
                                    order.getTotalAmount(), "Saga timeout"));
                }
                case PENDING -> {
                    // Just cancel
                }
            }

            order.setStatus(OrderStatus.CANCELLED);
            order.setCancellationReason("Saga timeout after 10 minutes");
            orderRepository.save(order);
        }
    }
}
```

---

## 8.3 Pattern 3: Log Aggregation (~30 min)

### Problem Statement

Aggregate logs from 100+ application servers into a centralized logging platform (ELK Stack) using Kafka as a buffer.

### Architecture

```
APPLICATION SERVERS:
  ┌───────────┐  ┌───────────┐  ┌───────────┐       ┌───────────┐
  │ App Srv 1 │  │ App Srv 2 │  │ App Srv 3 │  ...  │ App Srv N │
  │           │  │           │  │           │       │           │
  │ Log4j/    │  │ Log4j/    │  │ Log4j/    │       │ Log4j/    │
  │ Logback   │  │ Logback   │  │ Logback   │       │ Logback   │
  │ Kafka     │  │ Kafka     │  │ Kafka     │       │ Kafka     │
  │ Appender  │  │ Appender  │  │ Appender  │       │ Appender  │
  └─────┬─────┘  └─────┬─────┘  └─────┬─────┘       └─────┬─────┘
        │              │              │                     │
        └──────────────┼──────────────┼─────────────────────┘
                       ▼
              ┌─────────────────┐
              │      KAFKA      │
              │                 │
              │ Topics:         │
              │  app-logs       │ (24 partitions, retention: 3 days)
              │  error-logs     │ (12 partitions, retention: 30 days)
              │  access-logs    │ (12 partitions, retention: 7 days)
              │  audit-logs     │ (6 partitions, retention: 365 days)
              │                 │
              └────────┬────────┘
                       │
              ┌────────┼─────────────────┐
              ▼        ▼                 ▼
        ┌──────────┐ ┌──────────────┐ ┌──────────────┐
        │Logstash  │ │ Real-time    │ │ Archival     │
        │→ Elastic │ │ Alert Svc    │ │ → S3/HDFS    │
        │  search  │ │ (error rate) │ │ (compliance) │
        └──────────┘ └──────────────┘ └──────────────┘
              │
              ▼
        ┌──────────┐
        │  Kibana  │
        │(dashboards)│
        └──────────┘

WHY KAFKA AS A BUFFER?
  1. App servers don't talk directly to Elasticsearch (decoupled)
  2. If Elasticsearch is down, logs are buffered in Kafka (durability)
  3. Multiple consumers: search, alerting, archival (fan-out)
  4. Kafka handles 100K+ logs/sec easily (throughput)
  5. App servers don't slow down if logging infra is slow (async)
```

### Log Event Schema

```java
@Data
@Builder
public class LogEvent {
    private String logId;
    private String level;       // INFO, WARN, ERROR, DEBUG
    private String service;     // order-service, payment-service
    private String hostname;
    private String message;
    private String stackTrace;  // For errors
    private String traceId;     // Distributed tracing
    private String spanId;
    private Map<String, String> metadata; // Custom fields
    private Instant timestamp;
}
```

### Key Design Decisions for Log Aggregation

```
┌──────────────────────────────────────────────────────────────┐
│  LOG AGGREGATION DESIGN DECISIONS                            │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Partition key: null (round-robin)                           │
│  → Logs don't need ordering across servers                   │
│  → Maximum throughput with even distribution                 │
│  → Alternative: service name as key (per-service ordering)   │
│                                                              │
│  Compression: lz4 (fastest decompression for high volume)    │
│                                                              │
│  acks: 1 (balanced — losing a log line is acceptable)        │
│                                                              │
│  Retention: Varies by topic                                  │
│  → app-logs: 3 days (high volume, short-lived)               │
│  → error-logs: 30 days (investigate issues)                  │
│  → audit-logs: 365 days (compliance)                         │
│                                                              │
│  Separate topics by log level:                               │
│  → error-logs gets its own topic (faster alerting)           │
│  → audit-logs gets its own topic (longer retention)          │
│                                                              │
│  Batch size: large (64KB) + linger.ms: 50                    │
│  → Logs can tolerate 50ms delay for better batching          │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 8.4 Pattern 4: Streaming Data Pipeline (~30 min)

### Problem Statement

Build a real-time analytics pipeline that tracks user behavior on an e-commerce platform: page views, clicks, searches, add-to-cart events → real-time dashboards + recommendations.

### Architecture

```
DATA SOURCES:
  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐
  │  Web App │  │ Mobile   │  │  Search  │  │  Backend │
  │  (clicks)│  │ (events) │  │  (queries│  │  (orders)│
  └────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬─────┘
       │             │             │              │
       └─────────────┼─────────────┼──────────────┘
                     ▼
            ┌─────────────────┐
            │    KAFKA        │
            │                 │
            │  clickstream    │ (50 partitions, key: sessionId)
            │  search-events  │ (12 partitions, key: userId)
            │  page-views     │ (24 partitions, key: userId)
            │  cart-events    │ (12 partitions, key: userId)
            │  order-events   │ (6 partitions, key: orderId)
            └────────┬────────┘
                     │
        ┌────────────┼──────────────┬──────────────┐
        ▼            ▼              ▼              ▼
  ┌───────────┐ ┌──────────┐ ┌──────────┐  ┌──────────────┐
  │ Kafka     │ │Real-time │ │ Batch    │  │ ML Feature   │
  │ Streams / │ │Dashboard │ │ ETL to   │  │ Store        │
  │ Flink     │ │(WebSocket│ │ Data     │  │ (user        │
  │           │ │ push)    │ │ Warehouse│  │  profiles for│
  │ Aggregate:│ │          │ │ (BigQuery│  │  recommend-  │
  │ - clicks  │ │ Grafana/ │ │  Redshift│  │  ations)     │
  │   per page│ │ custom UI│ │  etc.)   │  │              │
  │ - carts/hr│ │          │ │          │  │              │
  │ - conv.   │ │          │ │          │  │              │
  │   rate    │ │          │ │          │  │              │
  └───────────┘ └──────────┘ └──────────┘  └──────────────┘

DERIVED TOPICS (from stream processing):
  ┌──────────────────────────────────────────────────┐
  │  user-activity-aggregated  (1 min windows)       │
  │  trending-products         (5 min windows)       │
  │  conversion-funnel-metrics (real-time)            │
  │  anomaly-alerts            (fraud detection)      │
  └──────────────────────────────────────────────────┘
```

### Clickstream Event

```java
@Data
@Builder
public class ClickstreamEvent {
    private String eventId;
    private String sessionId;
    private String userId;       // null for anonymous users
    private String eventType;    // PAGE_VIEW, CLICK, SEARCH, ADD_TO_CART, PURCHASE
    private String pageUrl;
    private String referrer;
    private String productId;
    private String searchQuery;
    private Map<String, String> properties;
    private String userAgent;
    private String ipAddress;
    private Instant timestamp;
}
```

### Real-Time Aggregation with Spring

```java
@Service
@Slf4j
public class RealTimeMetricsConsumer {

    // Sliding window counters
    private final Map<String, LongAdder> pageViewCounts = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> addToCartCounts = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> purchaseCounts = new ConcurrentHashMap<>();

    @KafkaListener(
            topics = {"clickstream", "cart-events", "order-events"},
            groupId = "realtime-metrics"
    )
    public void processEvent(ConsumerRecord<String, ClickstreamEvent> record) {
        ClickstreamEvent event = record.value();
        String minuteKey = event.getTimestamp().truncatedTo(ChronoUnit.MINUTES).toString();

        switch (event.getEventType()) {
            case "PAGE_VIEW" -> {
                pageViewCounts.computeIfAbsent(minuteKey, k -> new LongAdder()).increment();
                pageViewCounts.computeIfAbsent(
                        "product:" + event.getProductId(), k -> new LongAdder()).increment();
            }
            case "ADD_TO_CART" -> {
                addToCartCounts.computeIfAbsent(minuteKey, k -> new LongAdder()).increment();
            }
            case "PURCHASE" -> {
                purchaseCounts.computeIfAbsent(minuteKey, k -> new LongAdder()).increment();
            }
        }
    }

    // Expose via REST for dashboard polling or SSE/WebSocket push
    public Map<String, Object> getCurrentMetrics() {
        String currentMinute = Instant.now().truncatedTo(ChronoUnit.MINUTES).toString();
        return Map.of(
                "pageViews", getCount(pageViewCounts, currentMinute),
                "addToCart", getCount(addToCartCounts, currentMinute),
                "purchases", getCount(purchaseCounts, currentMinute),
                "conversionRate", calculateConversionRate(currentMinute)
        );
    }

    private long getCount(Map<String, LongAdder> map, String key) {
        LongAdder adder = map.get(key);
        return adder != null ? adder.sum() : 0;
    }

    private double calculateConversionRate(String minuteKey) {
        long views = getCount(pageViewCounts, minuteKey);
        long purchases = getCount(purchaseCounts, minuteKey);
        return views > 0 ? (double) purchases / views * 100 : 0;
    }
}
```

---

## 8.5 Pattern Comparison Matrix

```
┌──────────────────┬──────────────┬───────────────┬──────────────┬──────────────┐
│                  │ Notification │ Order         │ Log          │ Streaming    │
│                  │ System       │ Processing    │ Aggregation  │ Pipeline     │
├──────────────────┼──────────────┼───────────────┼──────────────┼──────────────┤
│ Partition key    │ userId       │ orderId       │ null/service │ sessionId    │
│ acks             │ all          │ all           │ 1            │ 1            │
│ Ordering need    │ Per user     │ Per order     │ None         │ Per session  │
│ Retention        │ 7 days       │ 30 days       │ 3-365 days   │ 1-7 days     │
│ Idempotency      │ Required     │ Required      │ Not needed   │ Nice to have │
│ DLQ              │ Yes          │ Yes           │ Optional     │ Optional     │
│ Throughput       │ Medium       │ Medium        │ Very high    │ Very high    │
│ Consumer groups  │ Per channel  │ Per service   │ Per sink     │ Per use case │
│ Compression      │ snappy       │ snappy        │ lz4          │ lz4          │
│ Partitions       │ 6-12         │ 6-12          │ 24-50        │ 24-50        │
└──────────────────┴──────────────┴───────────────┴──────────────┴──────────────┘
```

---

## 8.6 System Design Thinking 🧠

### Choosing the Right Pattern

```
┌──────────────────────────────────────────────────────────────┐
│  "What pattern should I use?"                                │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  NEED: Trigger side-effects from events                      │
│  → Notification Pattern (fan-out to channels)                │
│                                                              │
│  NEED: Multi-step business process across services           │
│  → Saga Pattern (order processing)                           │
│                                                              │
│  NEED: Centralize high-volume data from many sources         │
│  → Log Aggregation (buffer + fan-out to sinks)               │
│                                                              │
│  NEED: Real-time analytics / derived data                    │
│  → Streaming Pipeline (aggregate, enrich, transform)         │
│                                                              │
│  NEED: Keep derived stores in sync with source               │
│  → CDC Pattern (Debezium → Kafka → Elasticsearch/Redis)      │
│                                                              │
│  NEED: Decouple write model from read model                  │
│  → CQRS Pattern (events bridge write → read)                 │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 8.7 What Can Go Wrong in Production? ⚠️

| Pattern | Problem | Impact | Fix |
|---------|---------|--------|-----|
| Notification | Duplicate emails | User annoyance, unsubscribes | Deduplication key per notification+channel |
| Notification | Channel outage (SendGrid down) | Notifications stuck | @RetryableTopic, fallback to secondary channel |
| Order Saga | Saga stuck in intermediate state | Orders never complete | Saga timeout checker (scheduled job) |
| Order Saga | Compensation fails | Inconsistent state (charged but no order) | DLQ for compensation events, manual resolution |
| Log Aggregation | Kafka can't keep up with log volume | Back-pressure, app slowdown | More partitions, compression, sampling |
| Log Aggregation | Elasticsearch consumer falls behind | Search index stale | Scale Logstash/consumers, increase partitions |
| Streaming | Late-arriving events | Incorrect aggregations | Windowed processing with grace period |
| Streaming | State store corruption | Wrong metrics | Kafka Streams changelog topic for state recovery |

---

## 📝 Hands-On Exercise 8: Build a Real-World Pattern

### Exercise 8.1: Notification System

1. Create topics: `notification-requests`, `email-send`, `sms-send`, `notification-dlq`
2. Build a Notification Router consumer that routes by user preference
3. Build an Email Sender consumer with retry + idempotency
4. Test: send 20 notifications, verify correct routing
5. Test: simulate email gateway failure, verify retry + DLQ

### Exercise 8.2: Order Saga

1. Build Order Service (REST → Kafka)
2. Build Payment Consumer (listens to order-events, publishes payment-events)
3. Build Saga Manager (listens to all event topics, tracks order state)
4. Test happy path: Order → Payment → Confirmed
5. Test failure path: Order → Payment fails → Cancelled
6. Test timeout: Order → Payment hangs → Saga timeout → Cancelled

### Exercise 8.3: Log Aggregation Simulation

1. Create a log producer that generates 1000 log events/sec
2. Create topics: `app-logs` (24 partitions), `error-logs` (12 partitions)
3. Build a consumer that filters ERROR logs and publishes to `error-logs`
4. Build a consumer that counts errors per service per minute
5. Monitor consumer lag — ensure consumers keep up

---

## 🔨 Mini Project: Complete Order + Notification System

### Goal

Combine order processing with notifications into a full system.

### Requirements

1. Place an order via REST API
2. Payment is processed (simulated)
3. Inventory is reserved (simulated)
4. Order is confirmed
5. Customer receives email notification at each step
6. If any step fails, saga compensates and customer is notified
7. All events are idempotent
8. All failed events go to DLQ

---

## ❓ Interview Questions

1. **Q:** Design a notification system using Kafka for a platform with 10M users.
   **A:** Use Kafka as the central bus. Producers publish NotificationRequest events (key=userId) to a request topic. A Router consumer checks user preferences and routes to per-channel topics (email, SMS, push). Per-channel consumers call external APIs (SendGrid, Twilio, FCM) with retry and DLQ. Idempotency via notificationId+channel dedup key. Priority handling: URGENT goes to all channels, NORMAL to preferred, LOW is batched. Scale: 12 partitions per channel topic, 3-6 consumer instances per channel.

2. **Q:** How would you implement a distributed transaction across 3 microservices without 2PC?
   **A:** Use the Saga pattern with Kafka. Each service performs a local transaction and publishes a result event. A saga manager (or choreography) tracks the overall state. If any step fails, compensation events are published to undo previous steps. Example: Order → Payment → Inventory. If inventory fails, publish RefundRequested → Payment refunds → Order cancelled. Add a saga timeout checker for stuck sagas.

3. **Q:** Your log aggregation pipeline is losing logs during peak traffic. How do you fix it?
   **A:** (1) Check if Kafka can handle the volume — add partitions, add brokers. (2) Check producer config — increase batch.size, linger.ms, use lz4 compression. (3) Use acks=1 for logs (acceptable loss). (4) If consumers (Logstash) can't keep up, scale them or add more consumer instances. (5) If the problem is at the application level, use an async Kafka appender that buffers in-memory. (6) As last resort, sample logs (only send 10% of DEBUG).

4. **Q:** How do you prevent a saga from getting stuck forever?
   **A:** (1) Saga timeout: a scheduled job scans for orders stuck in intermediate states beyond a threshold (e.g., 10 minutes). It triggers compensation. (2) Each saga step has its own timeout + retry. (3) DLQ for compensation events that fail. (4) Monitoring: alert on orders in PENDING state > 5 minutes. (5) Idempotent compensation: ensure compensation can run multiple times safely.

5. **Q:** Compare the notification system design using Kafka vs direct REST calls.
   **A:** REST: Order service calls Email API directly. If email API is slow (2s), order API latency increases. If email API is down, order fails or silently skips email. Adding SMS means changing order service code. Kafka: Order service publishes event (5ms), moves on. Email/SMS/Push consumers process independently. Channel outage doesn't affect orders. Adding a new channel = deploy a new consumer, zero changes to order service. Trade-off: Kafka adds infrastructure complexity but dramatically improves reliability and extensibility.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 8 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  NOTIFICATION SYSTEM:                                        │
│  • Central request topic → Router → Per-channel topics       │
│  • User preferences, quiet hours, priority levels            │
│  • Idempotency per notification + channel                    │
│  • @RetryableTopic for channel failures                      │
│                                                              │
│  ORDER PROCESSING (SAGA):                                    │
│  • Choreography-based saga via Kafka events                  │
│  • Each service: local transaction + event                   │
│  • Compensation events for rollback                          │
│  • Saga timeout checker for stuck orders                     │
│  • State machine tracks order lifecycle                      │
│                                                              │
│  LOG AGGREGATION:                                            │
│  • High-volume, low-criticality (acks=1, lz4)               │
│  • Kafka as buffer between apps and logging infra            │
│  • Fan-out to search, alerting, archival                     │
│  • Separate topics by log level / retention needs            │
│                                                              │
│  STREAMING PIPELINE:                                         │
│  • Real-time aggregation from clickstream data               │
│  • Windowed processing for metrics                           │
│  • Multiple derived topics for different use cases           │
│  • High partitions (24-50) for throughput                    │
│                                                              │
│  NEXT: Module 9 — Testing & Debugging                        │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 7: Reliability & Scalability](module-07-reliability-scalability.md)  
**Next:** [Module 9: Testing & Debugging →](module-09-testing-debugging.md)
