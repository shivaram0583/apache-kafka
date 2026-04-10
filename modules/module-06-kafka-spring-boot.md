# Module 6: Kafka with Spring Boot

**Duration:** ~3.5 hours  
**Prerequisites:** Modules 1–5, Spring Boot basics  
**Key Question:** *How does Spring Boot simplify Kafka integration for microservices?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Set up Spring Kafka in a Spring Boot project
2. Configure producers and consumers via `application.yml`
3. Use `KafkaTemplate` for producing messages
4. Use `@KafkaListener` for consuming messages
5. Implement retry and Dead Letter Queue (DLQ) with Spring Kafka
6. Handle serialization, error handling, and concurrency
7. Build a multi-service event-driven system with Spring Boot + Kafka

---

## 6.1 Project Setup (~20 min)

### Spring Boot Project Structure

```
kafka-spring-boot/
├── pom.xml
├── src/
│   └── main/
│       ├── java/
│       │   └── com/example/kafkademo/
│       │       ├── KafkaDemoApplication.java
│       │       ├── config/
│       │       │   └── KafkaConfig.java
│       │       ├── producer/
│       │       │   ├── OrderEventProducer.java
│       │       │   └── dto/
│       │       │       └── OrderEvent.java
│       │       ├── consumer/
│       │       │   ├── PaymentConsumer.java
│       │       │   ├── NotificationConsumer.java
│       │       │   └── AnalyticsConsumer.java
│       │       └── controller/
│       │           └── OrderController.java
│       └── resources/
│           └── application.yml
└── docker-compose.yml
```

### pom.xml

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
        <relativeTo/>
    </parent>

    <groupId>com.example</groupId>
    <artifactId>kafka-spring-boot-demo</artifactId>
    <version>0.0.1-SNAPSHOT</version>
    <name>kafka-spring-boot-demo</name>

    <properties>
        <java.version>17</java.version>
    </properties>

    <dependencies>
        <!-- Spring Boot Web -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>

        <!-- Spring Kafka -->
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>

        <!-- Jackson (included with web, but explicit for clarity) -->
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.datatype</groupId>
            <artifactId>jackson-datatype-jsr310</artifactId>
        </dependency>

        <!-- Lombok (optional, reduces boilerplate) -->
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>

        <!-- Testing -->
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

### application.yml

```yaml
spring:
  application:
    name: kafka-demo

  kafka:
    bootstrap-servers: localhost:9092

    # Producer configuration
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
      retries: 2147483647
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
        linger.ms: 5
        batch.size: 16384
        compression.type: snappy
        spring.json.add.type.headers: true

    # Consumer configuration
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      auto-offset-reset: earliest
      enable-auto-commit: false
      properties:
        spring.json.trusted.packages: "com.example.kafkademo.*"
        spring.json.use.type.headers: true
        max.poll.records: 500
        session.timeout.ms: 45000
        heartbeat.interval.ms: 3000

    # Listener configuration
    listener:
      ack-mode: manual_immediate
      concurrency: 3

# Application-specific topic configuration
app:
  kafka:
    topics:
      order-events: order-events
      payment-events: payment-events
      notification-events: notification-events
      order-events-dlq: order-events.dlq
```

---

## 6.2 Kafka Configuration (~20 min)

### Topic Auto-Creation Configuration

```java
package com.example.kafkademo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Value("${app.kafka.topics.order-events}")
    private String orderEventsTopic;

    @Value("${app.kafka.topics.payment-events}")
    private String paymentEventsTopic;

    @Value("${app.kafka.topics.notification-events}")
    private String notificationEventsTopic;

    @Value("${app.kafka.topics.order-events-dlq}")
    private String orderEventsDlqTopic;

    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(orderEventsTopic)
                .partitions(6)
                .replicas(3)
                .config("min.insync.replicas", "2")
                .config("retention.ms", "604800000") // 7 days
                .build();
    }

    @Bean
    public NewTopic paymentEventsTopic() {
        return TopicBuilder.name(paymentEventsTopic)
                .partitions(6)
                .replicas(3)
                .config("min.insync.replicas", "2")
                .build();
    }

    @Bean
    public NewTopic notificationEventsTopic() {
        return TopicBuilder.name(notificationEventsTopic)
                .partitions(3)
                .replicas(3)
                .build();
    }

    @Bean
    public NewTopic orderEventsDlqTopic() {
        return TopicBuilder.name(orderEventsDlqTopic)
                .partitions(3)
                .replicas(3)
                .config("retention.ms", "2592000000") // 30 days for DLQ
                .build();
    }
}
```

### Custom Consumer Factory with Error Handling

```java
package com.example.kafkademo.config;

import com.example.kafkademo.producer.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ConsumerFactory<String, OrderEvent> orderEventConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.kafkademo.*");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent>
            orderEventListenerFactory(
                    ConsumerFactory<String, OrderEvent> orderEventConsumerFactory,
                    KafkaTemplate<String, Object> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(orderEventConsumerFactory);
        factory.setConcurrency(3); // 3 consumer threads
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);

        // Error handling: retry 3 times with 1s interval, then DLQ
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(kafkaTemplate),
                new FixedBackOff(1000L, 3) // 1 second interval, 3 retries
        );
        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }
}
```

---

## 6.3 Spring Kafka Producer (~30 min)

### Event DTO

```java
package com.example.kafkademo.producer.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String eventId;
    private String eventType;  // OrderPlaced, OrderPaid, OrderShipped, OrderCancelled
    private String orderId;
    private String userId;
    private List<OrderItem> items;
    private BigDecimal totalAmount;

    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    private String correlationId;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItem {
        private String productId;
        private String productName;
        private int quantity;
        private BigDecimal price;
    }
}
```

### Producer Service

```java
package com.example.kafkademo.producer;

import com.example.kafkademo.producer.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topics.order-events}")
    private String orderEventsTopic;

    /**
     * Send an order event asynchronously with callback handling.
     * Uses orderId as the key to guarantee ordering per order.
     */
    public CompletableFuture<SendResult<String, OrderEvent>> sendOrderEvent(OrderEvent event) {
        log.info("Sending event: type={}, orderId={}", event.getEventType(), event.getOrderId());

        CompletableFuture<SendResult<String, OrderEvent>> future =
                kafkaTemplate.send(orderEventsTopic, event.getOrderId(), event);

        future.whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("Failed to send event: orderId={}, error={}",
                        event.getOrderId(), exception.getMessage(), exception);
            } else {
                log.info("Event sent: orderId={}, partition={}, offset={}",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    /**
     * Send synchronously (blocks until ACK received).
     * Use only when you MUST confirm delivery before proceeding.
     */
    public SendResult<String, OrderEvent> sendOrderEventSync(OrderEvent event) {
        log.info("Sending event synchronously: type={}, orderId={}",
                event.getEventType(), event.getOrderId());
        try {
            return kafkaTemplate.send(orderEventsTopic, event.getOrderId(), event)
                    .get(); // Blocks!
        } catch (Exception e) {
            log.error("Sync send failed for orderId={}", event.getOrderId(), e);
            throw new RuntimeException("Failed to send Kafka message", e);
        }
    }
}
```

### REST Controller

```java
package com.example.kafkademo.controller;

import com.example.kafkademo.producer.OrderEventProducer;
import com.example.kafkademo.producer.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Slf4j
public class OrderController {

    private final OrderEventProducer orderEventProducer;

    @PostMapping
    public ResponseEntity<Map<String, String>> createOrder(@RequestBody CreateOrderRequest request) {
        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);
        String eventId = "evt-" + UUID.randomUUID();

        OrderEvent event = OrderEvent.builder()
                .eventId(eventId)
                .eventType("OrderPlaced")
                .orderId(orderId)
                .userId(request.userId())
                .items(request.items().stream()
                        .map(item -> OrderEvent.OrderItem.builder()
                                .productId(item.productId())
                                .productName(item.productName())
                                .quantity(item.quantity())
                                .price(item.price())
                                .build())
                        .toList())
                .totalAmount(request.items().stream()
                        .map(i -> i.price().multiply(BigDecimal.valueOf(i.quantity())))
                        .reduce(BigDecimal.ZERO, BigDecimal::add))
                .timestamp(Instant.now())
                .correlationId(UUID.randomUUID().toString())
                .build();

        orderEventProducer.sendOrderEvent(event);

        return ResponseEntity.accepted().body(Map.of(
                "orderId", orderId,
                "status", "PENDING",
                "message", "Order placed successfully, processing asynchronously"
        ));
    }

    // Request DTOs as records
    public record CreateOrderRequest(
            String userId,
            List<OrderItemRequest> items
    ) {}

    public record OrderItemRequest(
            String productId,
            String productName,
            int quantity,
            BigDecimal price
    ) {}
}
```

---

## 6.4 Spring Kafka Consumer (~40 min)

### The @KafkaListener Annotation

```
┌──────────────────────────────────────────────────────────────┐
│          @KafkaListener: How It Works                        │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Spring Kafka creates:                                       │
│  1. A MessageListenerContainer per @KafkaListener            │
│  2. N consumer threads (concurrency setting)                 │
│  3. A poll loop per thread                                   │
│  4. Calls your method for each message                       │
│                                                              │
│  Under the hood:                                             │
│  ┌─────────────────────────────────────────────────┐        │
│  │  Container (concurrency=3)                      │        │
│  │  ┌──────────────┐ ┌──────────────┐ ┌──────────┐│        │
│  │  │ Thread 1     │ │ Thread 2     │ │ Thread 3 ││        │
│  │  │ poll() loop  │ │ poll() loop  │ │ poll()   ││        │
│  │  │ → your method│ │ → your method│ │ → method ││        │
│  │  │ P0, P1       │ │ P2, P3       │ │ P4, P5   ││        │
│  │  └──────────────┘ └──────────────┘ └──────────┘│        │
│  └─────────────────────────────────────────────────┘        │
│                                                              │
│  Each thread handles N/concurrency partitions.               │
│  Your method is called sequentially within each thread.      │
│  Different threads process in parallel.                      │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Payment Consumer

```java
package com.example.kafkademo.consumer;

import com.example.kafkademo.producer.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class PaymentConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.order-events}",
            groupId = "payment-service",
            containerFactory = "orderEventListenerFactory"
    )
    public void handleOrderEvent(ConsumerRecord<String, OrderEvent> record,
                                  Acknowledgment acknowledgment) {
        OrderEvent event = record.value();
        log.info("Payment consumer received: type={}, orderId={}, partition={}, offset={}",
                event.getEventType(), event.getOrderId(),
                record.partition(), record.offset());

        try {
            switch (event.getEventType()) {
                case "OrderPlaced" -> processPayment(event);
                case "OrderCancelled" -> processRefund(event);
                default -> log.debug("Ignoring event type: {}", event.getEventType());
            }

            // Acknowledge after successful processing
            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Error processing payment for orderId={}: {}",
                    event.getOrderId(), e.getMessage(), e);
            // Don't acknowledge — Spring's error handler will retry or DLQ
            throw e;
        }
    }

    private void processPayment(OrderEvent event) {
        log.info("Processing payment: orderId={}, amount={}",
                event.getOrderId(), event.getTotalAmount());
        // Business logic: call payment gateway, update DB, etc.
        // Simulate processing time
        simulateProcessing(100);
        log.info("Payment processed for orderId={}", event.getOrderId());
    }

    private void processRefund(OrderEvent event) {
        log.info("Processing refund: orderId={}, amount={}",
                event.getOrderId(), event.getTotalAmount());
        simulateProcessing(150);
        log.info("Refund processed for orderId={}", event.getOrderId());
    }

    private void simulateProcessing(long millis) {
        try { Thread.sleep(millis); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

### Notification Consumer

```java
package com.example.kafkademo.consumer;

import com.example.kafkademo.producer.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class NotificationConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.order-events}",
            groupId = "notification-service",
            containerFactory = "orderEventListenerFactory"
    )
    public void handleOrderEvent(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            Acknowledgment acknowledgment) {

        log.info("Notification consumer: type={}, orderId={}, partition={}, offset={}",
                event.getEventType(), event.getOrderId(), partition, offset);

        try {
            switch (event.getEventType()) {
                case "OrderPlaced" -> sendOrderConfirmation(event);
                case "OrderShipped" -> sendShippingNotification(event);
                case "OrderCancelled" -> sendCancellationNotification(event);
                default -> log.debug("No notification for event type: {}", event.getEventType());
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Failed to send notification for orderId={}", event.getOrderId(), e);
            throw e;
        }
    }

    private void sendOrderConfirmation(OrderEvent event) {
        log.info("📧 Sending order confirmation email to user {}: Order {} placed for ${}",
                event.getUserId(), event.getOrderId(), event.getTotalAmount());
    }

    private void sendShippingNotification(OrderEvent event) {
        log.info("📧 Sending shipping notification to user {}: Order {} shipped",
                event.getUserId(), event.getOrderId());
    }

    private void sendCancellationNotification(OrderEvent event) {
        log.info("📧 Sending cancellation notification to user {}: Order {} cancelled",
                event.getUserId(), event.getOrderId());
    }
}
```

### Analytics Consumer (Batch Mode)

```java
package com.example.kafkademo.consumer;

import com.example.kafkademo.producer.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Service
@Slf4j
public class AnalyticsConsumer {

    private final Map<String, AtomicLong> eventCounts = new ConcurrentHashMap<>();
    private final Map<String, BigDecimal> revenueByUser = new ConcurrentHashMap<>();

    @KafkaListener(
            topics = "${app.kafka.topics.order-events}",
            groupId = "analytics-service",
            containerFactory = "orderEventListenerFactory",
            batch = "true"  // Enable batch consumption
    )
    public void handleOrderEventsBatch(
            List<ConsumerRecord<String, OrderEvent>> records,
            Acknowledgment acknowledgment) {

        log.info("Analytics batch received: {} records", records.size());

        for (ConsumerRecord<String, OrderEvent> record : records) {
            OrderEvent event = record.value();

            // Count events by type
            eventCounts.computeIfAbsent(event.getEventType(), k -> new AtomicLong(0))
                    .incrementAndGet();

            // Track revenue by user
            if ("OrderPlaced".equals(event.getEventType()) && event.getTotalAmount() != null) {
                revenueByUser.merge(event.getUserId(), event.getTotalAmount(), BigDecimal::add);
            }
        }

        acknowledgment.acknowledge();

        // Log current stats
        log.info("Event counts: {}", eventCounts);
        log.info("Revenue by user: {}", revenueByUser);
    }

    // Expose stats via a REST endpoint or metrics
    public Map<String, AtomicLong> getEventCounts() { return eventCounts; }
    public Map<String, BigDecimal> getRevenueByUser() { return revenueByUser; }
}
```

---

## 6.5 Retry and Dead Letter Queue (DLQ) (~30 min)

### Spring Kafka Retry Mechanisms

```
┌──────────────────────────────────────────────────────────────┐
│          SPRING KAFKA RETRY OPTIONS                           │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  OPTION 1: DefaultErrorHandler + FixedBackOff                │
│  → Retry N times with fixed interval                         │
│  → Then send to DLQ                                          │
│  → Simple, covers most cases                                 │
│                                                              │
│  OPTION 2: DefaultErrorHandler + ExponentialBackOff          │
│  → Retry with increasing delays (1s, 2s, 4s, 8s...)        │
│  → Then send to DLQ                                          │
│  → Better for transient failures                             │
│                                                              │
│  OPTION 3: @RetryableTopic annotation                        │
│  → Creates retry topics (order-events-retry-0, retry-1...)  │
│  → Messages move through retry topics with delays            │
│  → Non-blocking: other messages continue processing          │
│  → Best for production                                       │
│                                                              │
│  MESSAGE FLOW:                                               │
│                                                              │
│  Option 1/2 (blocking retry):                                │
│  order-events → [retry 1] → [retry 2] → [retry 3] → DLQ    │
│                  (same consumer, blocks partition)            │
│                                                              │
│  Option 3 (non-blocking retry via topics):                   │
│  order-events → retry-0 → retry-1 → retry-2 → DLQ          │
│  (separate topics, doesn't block main consumption)           │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Option 1: DefaultErrorHandler with DLQ

Already configured above in `KafkaConsumerConfig`. The key part:

```java
DefaultErrorHandler errorHandler = new DefaultErrorHandler(
        new DeadLetterPublishingRecoverer(kafkaTemplate),
        new FixedBackOff(1000L, 3) // 1s interval, 3 retries max
);

// Optionally, skip certain exceptions (don't retry these)
errorHandler.addNotRetryableExceptions(
        com.fasterxml.jackson.core.JsonParseException.class,
        org.apache.kafka.common.errors.SerializationException.class
);

factory.setCommonErrorHandler(errorHandler);
```

### Option 2: Exponential Backoff

```java
import org.springframework.util.backoff.ExponentialBackOff;

ExponentialBackOff backOff = new ExponentialBackOff();
backOff.setInitialInterval(1000L);   // 1 second
backOff.setMultiplier(2.0);          // Double each retry
backOff.setMaxInterval(30000L);      // Cap at 30 seconds
backOff.setMaxElapsedTime(120000L);  // Give up after 2 minutes

DefaultErrorHandler errorHandler = new DefaultErrorHandler(
        new DeadLetterPublishingRecoverer(kafkaTemplate),
        backOff
);
```

### Option 3: @RetryableTopic (Non-Blocking — Recommended for Production)

```java
package com.example.kafkademo.consumer;

import com.example.kafkademo.producer.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class PaymentConsumerWithRetry {

    @RetryableTopic(
            attempts = "4",                          // 1 original + 3 retries
            backoff = @Backoff(
                    delay = 1000,                    // 1 second initial
                    multiplier = 2.0,                // Exponential: 1s, 2s, 4s
                    maxDelay = 10000                 // Cap at 10 seconds
            ),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            autoCreateTopics = "true",
            include = {RuntimeException.class}       // Only retry RuntimeExceptions
    )
    @KafkaListener(
            topics = "${app.kafka.topics.order-events}",
            groupId = "payment-service-v2"
    )
    public void handleOrderEvent(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        log.info("Processing: type={}, orderId={}", event.getEventType(), event.getOrderId());

        if ("OrderPlaced".equals(event.getEventType())) {
            processPayment(event);
        }
    }

    @DltHandler
    public void handleDlt(ConsumerRecord<String, OrderEvent> record) {
        OrderEvent event = record.value();
        log.error("DLT: Message exhausted all retries. orderId={}, eventType={}",
                event.getOrderId(), event.getEventType());

        // Actions for DLT:
        // 1. Log to monitoring/alerting system
        // 2. Save to database for manual review
        // 3. Notify operations team
    }

    private void processPayment(OrderEvent event) {
        // Simulate occasional failures for testing
        if (event.getOrderId().hashCode() % 5 == 0) {
            throw new RuntimeException("Simulated payment gateway timeout");
        }
        log.info("Payment processed: orderId={}, amount={}",
                event.getOrderId(), event.getTotalAmount());
    }
}
```

### How @RetryableTopic Works

```
TOPIC FLOW:

  order-events
    │
    ├── Success → ACK, done
    │
    └── Failure → order-events-retry-0 (delay: 1s)
                    │
                    ├── Success → ACK, done
                    │
                    └── Failure → order-events-retry-1 (delay: 2s)
                                    │
                                    ├── Success → ACK, done
                                    │
                                    └── Failure → order-events-retry-2 (delay: 4s)
                                                    │
                                                    ├── Success → ACK, done
                                                    │
                                                    └── Failure → order-events-dlt
                                                                    │
                                                                    └── @DltHandler method

AUTO-CREATED TOPICS:
  • order-events               (main topic)
  • order-events-retry-0       (retry attempt 1)
  • order-events-retry-1       (retry attempt 2)
  • order-events-retry-2       (retry attempt 3)
  • order-events-dlt           (dead letter topic)

BENEFIT: While order-events-retry-0 waits, the main
consumer continues processing other messages from order-events.
```

---

## 6.6 Advanced Patterns (~20 min)

### Filtering Messages

```java
@KafkaListener(
        topics = "${app.kafka.topics.order-events}",
        groupId = "shipping-service",
        filter = "shippableEventFilter"  // Reference a RecordFilterStrategy bean
)
public void handleShippableOrders(OrderEvent event) {
    log.info("Shipping: orderId={}", event.getOrderId());
}

// Filter bean — return TRUE to DISCARD
@Bean
public RecordFilterStrategy<String, OrderEvent> shippableEventFilter() {
    return record -> !"OrderPaid".equals(record.value().getEventType());
    // Only lets "OrderPaid" events through
}
```

### Custom Headers

```java
// Producer: add custom headers
kafkaTemplate.send(
    MessageBuilder
        .withPayload(event)
        .setHeader(KafkaHeaders.TOPIC, "order-events")
        .setHeader(KafkaHeaders.KEY, event.getOrderId())
        .setHeader("X-Correlation-Id", correlationId)
        .setHeader("X-Source-Service", "order-service")
        .build()
);

// Consumer: read custom headers
@KafkaListener(topics = "order-events", groupId = "audit-service")
public void handleWithHeaders(
        @Payload OrderEvent event,
        @Header("X-Correlation-Id") String correlationId,
        @Header("X-Source-Service") String sourceService) {
    log.info("Audit: correlationId={}, source={}, event={}",
            correlationId, sourceService, event.getEventType());
}
```

### Conditional Listener Startup

```java
@KafkaListener(
        topics = "order-events",
        groupId = "conditional-consumer",
        autoStartup = "${app.kafka.consumer.enabled:true}"  // Can disable via config
)
public void handle(OrderEvent event) { ... }
```

---

## 6.7 System Design Thinking 🧠

### Spring Kafka vs Raw Kafka Client

```
┌──────────────────────┬────────────────────┬────────────────────┐
│ Feature              │ Raw Kafka Client   │ Spring Kafka        │
├──────────────────────┼────────────────────┼────────────────────┤
│ Poll loop            │ Manual             │ Automatic           │
│ Thread management    │ Manual             │ Auto (concurrency)  │
│ Error handling       │ Manual try/catch   │ ErrorHandler + DLQ  │
│ Retry                │ Manual backoff     │ @RetryableTopic     │
│ Serialization        │ Manual config      │ YAML config         │
│ Graceful shutdown    │ Manual wakeup()    │ Automatic           │
│ Topic creation       │ AdminClient code   │ @Bean NewTopic      │
│ Testing              │ Embedded Kafka     │ @EmbeddedKafka      │
│ Learning curve       │ Lower (pure Java)  │ Higher (Spring)     │
│ Control              │ Full               │ Abstracted          │
│ Boilerplate          │ High               │ Low                 │
│ Production readiness │ More effort        │ Faster              │
└──────────────────────┴────────────────────┴────────────────────┘

RECOMMENDATION:
  • Use Spring Kafka for microservices (less boilerplate, DLQ, retry)
  • Use raw client for libraries, tools, or when you need full control
```

---

## 6.8 What Can Go Wrong in Production? ⚠️

| Problem | Cause | Fix |
|---------|-------|-----|
| `Trusted packages` error | `JsonDeserializer` rejects unknown types | Add `spring.json.trusted.packages` config |
| Listener not starting | `autoStartup=false` or missing `@EnableKafka` | Check config, add annotation if not using Boot |
| Rebalance on every deploy | Default consumer group ID + new instance | Use `group.instance.id` for static membership |
| DLQ not receiving messages | No `DeadLetterPublishingRecoverer` configured | Configure error handler with DLQ recoverer |
| Batch listener partial failure | One bad record in batch fails the whole batch | Use single-record listener or handle per-record |
| `max.poll.interval.ms` timeout | `@KafkaListener` method takes too long | Increase timeout or process async (offload to thread pool) |
| Deserialize error loop | Bad message → deserialize fail → retry → fail | Add `ErrorHandlingDeserializer` wrapper |
| Concurrent modification | Shared mutable state across listener threads | Use `ConcurrentHashMap`, `AtomicLong`, or separate per-partition state |

### ErrorHandlingDeserializer (Critical for Production)

```yaml
spring:
  kafka:
    consumer:
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.trusted.packages: "com.example.*"
```

This wraps the JSON deserializer so that deserialization errors are caught by the error handler instead of crashing the consumer in an infinite loop.

---

## 📝 Hands-On Exercise 6: Build a Spring Boot Kafka System

### Exercise 6.1: Basic Producer & Consumer

1. Create a Spring Boot project with Spring Kafka dependency
2. Configure `application.yml` with bootstrap servers
3. Create `OrderEvent` DTO
4. Create `OrderEventProducer` using `KafkaTemplate`
5. Create a REST endpoint `POST /api/orders` that publishes events
6. Create `PaymentConsumer` with `@KafkaListener`
7. Test: `curl -X POST localhost:8080/api/orders -H "Content-Type: application/json" -d '...'`

### Exercise 6.2: Multiple Consumer Groups

1. Add `NotificationConsumer` (group: `notification-service`)
2. Add `AnalyticsConsumer` (group: `analytics-service`, batch mode)
3. Send 20 orders via REST API
4. Verify: all 3 consumer groups receive all 20 events independently

### Exercise 6.3: Retry and DLQ

1. Configure `DefaultErrorHandler` with 3 retries + DLQ
2. Add a deliberate failure in `PaymentConsumer` (e.g., throw exception for certain orders)
3. Observe: retries happen, then message goes to DLQ topic
4. Check the DLQ topic with `kafka-console-consumer`

### Exercise 6.4: @RetryableTopic

1. Implement `PaymentConsumerWithRetry` using `@RetryableTopic`
2. Add `@DltHandler` for dead letter handling
3. Send orders that trigger failures
4. Observe: retry topics are created, messages flow through them
5. Verify: `@DltHandler` is called after all retries are exhausted

### Exercise 6.5: Full System Test

```bash
# Start Kafka
cd docker && docker-compose up -d

# Start Spring Boot app
mvn spring-boot:run

# Send 50 orders
for i in $(seq 1 50); do
  curl -s -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"userId\": \"USR-$((i % 5))\",
      \"items\": [{
        \"productId\": \"PROD-$((i % 10))\",
        \"productName\": \"Product $i\",
        \"quantity\": $((RANDOM % 3 + 1)),
        \"price\": $((RANDOM % 100 + 10)).99
      }]
    }"
done

# Check consumer group lag
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:29092 --all-groups --describe
```

### Verification Checklist

- [ ] REST endpoint publishes OrderEvent to Kafka
- [ ] PaymentConsumer processes OrderPlaced events
- [ ] NotificationConsumer sends email notifications (logged)
- [ ] AnalyticsConsumer counts events and tracks revenue
- [ ] All three groups consume independently
- [ ] Failed messages retry 3 times then go to DLQ
- [ ] @RetryableTopic creates retry topics automatically
- [ ] Application gracefully shuts down (no message loss)

---

## 🔨 Mini Project: Order Processing Microservice

### Goal

Build a complete order processing system with Spring Boot + Kafka.

### Architecture

```
  ┌─────────────────┐   POST /api/orders    ┌────────────────────┐
  │   Client        │─────────────────────► │  Order Service     │
  │   (curl/UI)     │◄─────────────────────  │  (Spring Boot)     │
  │                 │   202 Accepted         │                    │
  └─────────────────┘                        │ Publishes:         │
                                             │  OrderPlaced       │
                                             └────────────────────┘
                                                      │
                                                      ▼
                                              ┌──────────────┐
                                              │   KAFKA      │
                                              │ order-events │
                                              └──────────────┘
                                               │      │      │
                              ┌─────────────────┘      │      └────────────────┐
                              ▼                        ▼                       ▼
                   ┌───────────────────┐   ┌──────────────────┐    ┌──────────────────┐
                   │ Payment Consumer  │   │ Inventory        │    │ Notification     │
                   │ (CG: payment-svc) │   │ Consumer         │    │ Consumer         │
                   │                   │   │ (CG: inventory)  │    │ (CG: notify-svc) │
                   │ On OrderPlaced:   │   │                  │    │                  │
                   │  → Process payment│   │ On OrderPlaced:  │    │ On OrderPlaced:  │
                   │  → Publish        │   │  → Reserve stock │    │  → Send email    │
                   │    PaymentResult  │   │                  │    │                  │
                   └───────────────────┘   └──────────────────┘    └──────────────────┘
                              │
                              ▼
                     ┌──────────────────┐
                     │ payment-events   │
                     │ topic            │
                     └──────────────────┘
```

### Requirements

1. **Order Service:** REST API → publishes OrderPlaced
2. **Payment Consumer:** Processes payments, publishes PaymentProcessed/PaymentFailed
3. **Inventory Consumer:** Reserves stock
4. **Notification Consumer:** Sends email/SMS notifications
5. All consumers: retry 3 times, DLQ on failure
6. Test with 100 orders via curl

---

## ❓ Interview Questions

### Conceptual

1. **Q:** How does Spring Kafka simplify Kafka consumer development compared to the raw Java client?
   **A:** Spring Kafka provides: (1) `@KafkaListener` — no manual poll loop, Spring manages the thread lifecycle. (2) Automatic deserialization via config. (3) Built-in retry + DLQ via `DefaultErrorHandler` or `@RetryableTopic`. (4) Declarative topic creation with `@Bean NewTopic`. (5) Graceful shutdown built-in. (6) Integration with Spring's dependency injection, testing framework, and actuator. You focus on business logic; Spring handles the plumbing.

2. **Q:** What is the difference between blocking retry and `@RetryableTopic`?
   **A:** Blocking retry (DefaultErrorHandler + backoff): The consumer thread retries the same message in-place, blocking the partition. Other messages in that partition wait. `@RetryableTopic`: Creates separate retry topics. The failed message is published to a retry topic and consumed later. The main consumer continues processing other messages. Non-blocking = much better throughput for transient failures.

3. **Q:** How do you ensure a Spring Boot Kafka consumer handles deserialization errors without crashing?
   **A:** Use `ErrorHandlingDeserializer` as the consumer's deserializer, delegating to the actual deserializer (e.g., `JsonDeserializer`). This catches deserialization exceptions and passes them to the configured error handler, which can log them, send to DLQ, or skip. Without this, a bad message causes an infinite loop of deserialization failures.

4. **Q:** How does `concurrency` work in a `@KafkaListener`?
   **A:** The `concurrency` setting creates N consumer threads within the same `MessageListenerContainer`. Each thread runs its own poll loop and is assigned a subset of the topic's partitions. If concurrency=3 and the topic has 6 partitions, each thread gets 2 partitions. Setting concurrency higher than the partition count wastes threads (idle threads). It's the Spring equivalent of running N consumer instances in the raw client.

5. **Q:** What does `ack-mode: manual_immediate` mean, and when would you use it?
   **A:** `MANUAL_IMMEDIATE` means the consumer acknowledges each record immediately when `acknowledgment.acknowledge()` is called (offset committed right away). This gives fine-grained control — you commit only after successful processing. Use it when you need at-least-once guarantee and want to avoid re-processing. Other modes: `BATCH` (commit after all records in poll), `RECORD` (auto-commit per record), `MANUAL` (commit on next poll).

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 6 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  SETUP:                                                      │
│  • spring-kafka dependency + application.yml config          │
│  • Topics created via @Bean NewTopic                         │
│  • ErrorHandlingDeserializer for production safety           │
│                                                              │
│  PRODUCER:                                                   │
│  • KafkaTemplate.send() — async with CompletableFuture      │
│  • Configure: acks=all, idempotence, snappy compression     │
│  • Use orderId/entityId as key for partition ordering        │
│                                                              │
│  CONSUMER:                                                   │
│  • @KafkaListener — Spring manages poll loop & threads       │
│  • concurrency = number of consumer threads                  │
│  • Manual ACK for at-least-once guarantee                    │
│  • Can consume single records or batches                     │
│                                                              │
│  RETRY & DLQ:                                                │
│  • DefaultErrorHandler: blocking retry + DLQ                 │
│  • @RetryableTopic: non-blocking retry via separate topics   │
│  • @DltHandler: process dead-letter messages                 │
│  • Always skip non-retriable exceptions                      │
│                                                              │
│  PRODUCTION ESSENTIALS:                                      │
│  • ErrorHandlingDeserializer (prevent infinite loops)        │
│  • group.instance.id (static membership, faster rebalance)  │
│  • Proper concurrency (= partition count / instances)        │
│  • Monitor consumer lag via actuator or kafka-consumer-groups│
│                                                              │
│  NEXT: Module 7 — Reliability & Scalability                  │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 5: Kafka with Java](module-05-kafka-java-core.md)  
**Next:** [Module 7: Reliability & Scalability →](module-07-reliability-scalability.md)
