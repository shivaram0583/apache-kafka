# Module 9: Testing & Debugging

**Duration:** ~2.5 hours  
**Prerequisites:** Modules 1–8  
**Key Question:** *How do you test Kafka applications and debug production issues?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Set up a local Kafka environment with Docker for development
2. Write unit tests for Kafka producers and consumers using Spring Kafka Test
3. Write integration tests with Embedded Kafka
4. Use Kafka CLI tools for debugging
5. Monitor Kafka with key metrics and tools
6. Diagnose common production issues

---

## 9.1 Local Kafka Setup with Docker (~20 min)

### Docker Compose (Already Provided)

The `docker/docker-compose.yml` in this course repo provides a 3-broker cluster with Kafka UI. Key commands:

```bash
# Start the cluster
cd docker
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f kafka-broker-1

# Stop the cluster
docker-compose down

# Stop and remove ALL data (clean slate)
docker-compose down -v
```

### Verify the Cluster

```bash
# Check broker IDs
docker exec kafka-broker-1 kafka-broker-api-versions \
  --bootstrap-server localhost:29092 | head -5

# List topics
docker exec kafka-broker-1 kafka-topics --list \
  --bootstrap-server localhost:29092

# Create a test topic
docker exec kafka-broker-1 kafka-topics --create \
  --bootstrap-server localhost:29092 \
  --topic test-topic \
  --partitions 3 \
  --replication-factor 3

# Describe the topic
docker exec kafka-broker-1 kafka-topics --describe \
  --bootstrap-server localhost:29092 \
  --topic test-topic
```

### Kafka UI

Access at `http://localhost:8090` — provides a web dashboard for:
- Browsing topics and messages
- Viewing consumer groups and lag
- Monitoring broker health
- Creating/deleting topics

---

## 9.2 Unit Testing with Mocks (~30 min)

### Testing a Producer Service

```java
package com.example.kafkademo.producer;

import com.example.kafkademo.producer.dto.OrderEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderEventProducerTest {

    @Mock
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    private OrderEventProducer producer;

    @BeforeEach
    void setUp() {
        producer = new OrderEventProducer(kafkaTemplate);
        ReflectionTestUtils.setField(producer, "orderEventsTopic", "order-events");
    }

    @Test
    void shouldSendOrderEventWithCorrectKeyAndTopic() {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventType("OrderPlaced")
                .orderId("ORD-123")
                .userId("USR-456")
                .totalAmount(new BigDecimal("99.99"))
                .build();

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("order-events", 2), 0, 0, 0, 0, 0);
        SendResult<String, OrderEvent> sendResult = new SendResult<>(
                new ProducerRecord<>("order-events", "ORD-123", event), metadata);

        when(kafkaTemplate.send(anyString(), anyString(), any(OrderEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        // Act
        producer.sendOrderEvent(event);

        // Assert
        ArgumentCaptor<String> topicCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> keyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<OrderEvent> eventCaptor = ArgumentCaptor.forClass(OrderEvent.class);

        verify(kafkaTemplate).send(topicCaptor.capture(), keyCaptor.capture(),
                eventCaptor.capture());

        assertThat(topicCaptor.getValue()).isEqualTo("order-events");
        assertThat(keyCaptor.getValue()).isEqualTo("ORD-123");
        assertThat(eventCaptor.getValue().getEventType()).isEqualTo("OrderPlaced");
        assertThat(eventCaptor.getValue().getTotalAmount())
                .isEqualByComparingTo(new BigDecimal("99.99"));
    }

    @Test
    void shouldHandleSendFailure() {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventType("OrderPlaced")
                .orderId("ORD-999")
                .build();

        CompletableFuture<SendResult<String, OrderEvent>> failedFuture =
                CompletableFuture.failedFuture(
                        new RuntimeException("Broker unavailable"));

        when(kafkaTemplate.send(anyString(), anyString(), any(OrderEvent.class)))
                .thenReturn(failedFuture);

        // Act & Assert — should not throw, error handled in callback
        producer.sendOrderEvent(event);

        verify(kafkaTemplate).send(eq("order-events"), eq("ORD-999"), eq(event));
    }
}
```

### Testing a Consumer Service

```java
package com.example.kafkademo.consumer;

import com.example.kafkademo.producer.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.math.BigDecimal;

import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentConsumerTest {

    @InjectMocks
    private PaymentConsumer paymentConsumer;

    @Mock
    private Acknowledgment acknowledgment;

    @Test
    void shouldProcessOrderPlacedEvent() {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventType("OrderPlaced")
                .orderId("ORD-123")
                .userId("USR-456")
                .totalAmount(new BigDecimal("99.99"))
                .build();

        ConsumerRecord<String, OrderEvent> record = new ConsumerRecord<>(
                "order-events", 0, 42L, "ORD-123", event);

        // Act
        paymentConsumer.handleOrderEvent(record, acknowledgment);

        // Assert
        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldIgnoreNonOrderPlacedEvents() {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventType("OrderShipped")
                .orderId("ORD-123")
                .build();

        ConsumerRecord<String, OrderEvent> record = new ConsumerRecord<>(
                "order-events", 0, 43L, "ORD-123", event);

        // Act
        paymentConsumer.handleOrderEvent(record, acknowledgment);

        // Assert — should still acknowledge but not process payment
        verify(acknowledgment).acknowledge();
    }

    @Test
    void shouldNotAcknowledgeOnProcessingError() {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventType("OrderPlaced")
                .orderId("ORD-FAIL")
                .totalAmount(new BigDecimal("-1")) // Invalid amount triggers error
                .build();

        ConsumerRecord<String, OrderEvent> record = new ConsumerRecord<>(
                "order-events", 0, 44L, "ORD-FAIL", event);

        // Act & Assert
        try {
            paymentConsumer.handleOrderEvent(record, acknowledgment);
        } catch (Exception e) {
            // Expected
        }

        verify(acknowledgment, never()).acknowledge();
    }
}
```

---

## 9.3 Integration Testing with Embedded Kafka (~40 min)

### Setup @EmbeddedKafka

```java
package com.example.kafkademo;

import com.example.kafkademo.producer.OrderEventProducer;
import com.example.kafkademo.producer.dto.OrderEvent;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(
        partitions = 3,
        topics = {"order-events", "payment-events", "order-events.dlq"},
        brokerProperties = {
                "listeners=PLAINTEXT://localhost:0",  // Random port
                "auto.create.topics.enable=true"
        }
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ActiveProfiles("test")
class KafkaIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private OrderEventProducer orderEventProducer;

    @Test
    void shouldProduceAndConsumeOrderEvent() {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventId("evt-" + UUID.randomUUID())
                .eventType("OrderPlaced")
                .orderId("ORD-INT-001")
                .userId("USR-001")
                .totalAmount(new BigDecimal("49.99"))
                .timestamp(Instant.now())
                .items(List.of(OrderEvent.OrderItem.builder()
                        .productId("PROD-001")
                        .productName("Test Product")
                        .quantity(1)
                        .price(new BigDecimal("49.99"))
                        .build()))
                .build();

        // Act — produce
        orderEventProducer.sendOrderEvent(event);

        // Assert — consume and verify
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "test-group", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");

        DefaultKafkaConsumerFactory<String, OrderEvent> cf =
                new DefaultKafkaConsumerFactory<>(consumerProps);

        Consumer<String, OrderEvent> consumer = cf.createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "order-events");

        ConsumerRecords<String, OrderEvent> records =
                KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));

        assertThat(records.count()).isGreaterThanOrEqualTo(1);

        OrderEvent received = records.iterator().next().value();
        assertThat(received.getOrderId()).isEqualTo("ORD-INT-001");
        assertThat(received.getEventType()).isEqualTo("OrderPlaced");
        assertThat(received.getTotalAmount()).isEqualByComparingTo(new BigDecimal("49.99"));

        consumer.close();
    }

    @Test
    void shouldSendToCorrectPartitionBasedOnKey() {
        // Send multiple events with same key — should go to same partition
        for (int i = 0; i < 10; i++) {
            OrderEvent event = OrderEvent.builder()
                    .eventId("evt-" + UUID.randomUUID())
                    .eventType("OrderPlaced")
                    .orderId("ORD-SAME-KEY") // Same key
                    .userId("USR-001")
                    .totalAmount(new BigDecimal("10.00"))
                    .timestamp(Instant.now())
                    .build();

            orderEventProducer.sendOrderEvent(event);
        }

        // Consume and verify all went to same partition
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "partition-test-group", "true", embeddedKafka);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");

        Consumer<String, OrderEvent> consumer =
                new DefaultKafkaConsumerFactory<String, OrderEvent>(consumerProps)
                        .createConsumer();
        embeddedKafka.consumeFromAnEmbeddedTopic(consumer, "order-events");

        ConsumerRecords<String, OrderEvent> records =
                KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10));

        // All records with same key should be on same partition
        int expectedPartition = -1;
        for (var record : records) {
            if ("ORD-SAME-KEY".equals(record.key())) {
                if (expectedPartition == -1) {
                    expectedPartition = record.partition();
                }
                assertThat(record.partition()).isEqualTo(expectedPartition);
            }
        }

        consumer.close();
    }
}
```

### Test application.yml

```yaml
# src/test/resources/application-test.yml
spring:
  kafka:
    bootstrap-servers: ${spring.embedded.kafka.brokers}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        spring.json.add.type.headers: true
    consumer:
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      auto-offset-reset: earliest
      enable-auto-commit: false
      properties:
        spring.json.trusted.packages: "*"

app:
  kafka:
    topics:
      order-events: order-events
      payment-events: payment-events
      notification-events: notification-events
      order-events-dlq: order-events.dlq
```

### Testing Consumer with @SpyBean

```java
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"order-events"})
@DirtiesContext
@ActiveProfiles("test")
class PaymentConsumerIntegrationTest {

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @SpyBean
    private PaymentConsumer paymentConsumer;

    @Test
    void shouldConsumeOrderPlacedEvent() throws Exception {
        // Arrange
        OrderEvent event = OrderEvent.builder()
                .eventId("evt-test-1")
                .eventType("OrderPlaced")
                .orderId("ORD-TEST-001")
                .userId("USR-001")
                .totalAmount(new BigDecimal("99.99"))
                .timestamp(Instant.now())
                .build();

        // Act
        kafkaTemplate.send("order-events", event.getOrderId(), event).get();

        // Assert — verify consumer was invoked (may need to wait)
        Thread.sleep(5000); // Wait for consumer to process

        verify(paymentConsumer, timeout(10000).atLeastOnce())
                .handleOrderEvent(any(), any());
    }
}
```

### Testcontainers Alternative (Closer to Production)

```java
@SpringBootTest
@Testcontainers
@ActiveProfiles("test")
class KafkaTestcontainersTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Test
    void shouldProduceToRealKafka() throws Exception {
        OrderEvent event = OrderEvent.builder()
                .eventType("OrderPlaced")
                .orderId("ORD-TC-001")
                .build();

        var result = kafkaTemplate.send("order-events", "ORD-TC-001", event).get();

        assertThat(result.getRecordMetadata().topic()).isEqualTo("order-events");
        assertThat(result.getRecordMetadata().offset()).isGreaterThanOrEqualTo(0);
    }
}
```

Add to `pom.xml`:

```xml
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>kafka</artifactId>
    <version>1.19.3</version>
    <scope>test</scope>
</dependency>
<dependency>
    <groupId>org.testcontainers</groupId>
    <artifactId>junit-jupiter</artifactId>
    <version>1.19.3</version>
    <scope>test</scope>
</dependency>
```

---

## 9.4 Kafka CLI Debugging Tools (~30 min)

### Essential CLI Commands

```bash
# ═══════════════════════════════════════════════════
# TOPIC OPERATIONS
# ═══════════════════════════════════════════════════

# List all topics
kafka-topics --list --bootstrap-server localhost:9092

# Describe a topic (partitions, replicas, ISR, leader)
kafka-topics --describe --bootstrap-server localhost:9092 --topic order-events

# Check under-replicated partitions (CRITICAL for production)
kafka-topics --describe --bootstrap-server localhost:9092 \
  --under-replicated-partitions

# ═══════════════════════════════════════════════════
# CONSUMER GROUP OPERATIONS
# ═══════════════════════════════════════════════════

# List all consumer groups
kafka-consumer-groups --list --bootstrap-server localhost:9092

# Describe a consumer group (LAG is the most important metric)
kafka-consumer-groups --describe --bootstrap-server localhost:9092 \
  --group payment-service

# Output:
# GROUP          TOPIC        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# payment-svc    order-events 0          1000            1005            5
# payment-svc    order-events 1          2000            2000            0
# payment-svc    order-events 2          1500            1510            10

# Reset consumer group offsets (DANGEROUS - use carefully!)
# Dry run first:
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group payment-service --topic order-events \
  --reset-offsets --to-earliest --dry-run

# Execute:
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group payment-service --topic order-events \
  --reset-offsets --to-earliest --execute

# Reset to specific offset:
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group payment-service --topic order-events:0 \
  --reset-offsets --to-offset 500 --execute

# Reset to specific timestamp:
kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group payment-service --topic order-events \
  --reset-offsets --to-datetime "2025-01-15T10:00:00.000" --execute

# ═══════════════════════════════════════════════════
# PRODUCE AND CONSUME (for debugging)
# ═══════════════════════════════════════════════════

# Consume from beginning (see all messages)
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic order-events --from-beginning \
  --property print.key=true \
  --property print.timestamp=true \
  --property print.partition=true \
  --property print.offset=true

# Consume only recent messages (last 10)
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic order-events --max-messages 10 \
  --property print.key=true

# Consume from a specific partition
kafka-console-consumer --bootstrap-server localhost:9092 \
  --topic order-events --partition 0 --offset 100

# Produce a test message
echo '{"eventType":"OrderPlaced","orderId":"ORD-DEBUG"}' | \
  kafka-console-producer --bootstrap-server localhost:9092 \
  --topic order-events \
  --property parse.key=true \
  --property key.separator=: \
  <<< 'ORD-DEBUG:{"eventType":"OrderPlaced","orderId":"ORD-DEBUG"}'

# ═══════════════════════════════════════════════════
# LOG INSPECTION
# ═══════════════════════════════════════════════════

# Dump log segment contents
kafka-dump-log --files /var/lib/kafka/data/order-events-0/00000000000000000000.log \
  --print-data-log | head -20

# Check log directory sizes
kafka-log-dirs --bootstrap-server localhost:9092 --describe \
  --topic-list order-events
```

### Debugging Decision Tree

```
PROBLEM: Consumer not receiving messages
│
├── Is the topic correct?
│   └── kafka-topics --describe --topic X
│       └── Does the topic exist? Are there partitions?
│
├── Is the consumer group subscribed?
│   └── kafka-consumer-groups --describe --group Y
│       ├── CURRENT-OFFSET = LOG-END-OFFSET → consumer is caught up
│       ├── LAG > 0 → consumer is behind (slow processing?)
│       └── No active members → consumer is not connected
│
├── Is auto.offset.reset correct?
│   ├── "latest" → new group won't see old messages
│   └── "earliest" → new group reads from beginning
│
├── Is deserialization working?
│   └── Check logs for SerializationException
│       └── Wrap with ErrorHandlingDeserializer
│
└── Is the consumer being kicked out?
    └── Check for rebalance logs
        ├── max.poll.interval.ms too low?
        └── Processing too slow?


PROBLEM: High consumer lag
│
├── Is the consumer processing slowly?
│   ├── Check processing time per message
│   ├── Database calls too slow?
│   └── External API calls in consumer?
│
├── Not enough consumers?
│   ├── Consumers < partitions → add consumers
│   └── Consumers = partitions → optimize processing or add partitions
│
├── Rebalancing too often?
│   └── Check for "Rebalance" in logs
│       ├── Frequent deploys → use static membership
│       └── Consumer crashes → fix the bug
│
└── Burst of messages?
    └── Normal lag after a surge, should catch up
        └── If not catching up → scale consumers
```

---

## 9.5 Monitoring Kafka (~20 min)

### Key Metrics to Monitor

```
┌──────────────────────────────────────────────────────────────┐
│                CRITICAL KAFKA METRICS                         │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  BROKER METRICS:                                             │
│  ┌────────────────────────────┬──────────────────────────┐   │
│  │ Metric                    │ Alert When               │   │
│  ├────────────────────────────┼──────────────────────────┤   │
│  │ UnderReplicatedPartitions │ > 0 for > 5 minutes      │   │
│  │ ActiveControllerCount     │ != 1 in the cluster      │   │
│  │ OfflinePartitionsCount    │ > 0 (CRITICAL!)          │   │
│  │ RequestHandlerAvgIdlePercent│ < 20% (broker overloaded)│  │
│  │ NetworkProcessorAvgIdlePercent│ < 30%                 │   │
│  │ LogFlushRateAndTimeMs     │ p99 > 100ms              │   │
│  └────────────────────────────┴──────────────────────────┘   │
│                                                              │
│  PRODUCER METRICS:                                           │
│  ┌────────────────────────────┬──────────────────────────┐   │
│  │ record-send-rate           │ Baseline comparison      │   │
│  │ record-error-rate          │ > 0                      │   │
│  │ request-latency-avg        │ > 100ms                  │   │
│  │ batch-size-avg             │ Too small = inefficient  │   │
│  │ buffer-available-bytes     │ < 10% of buffer.memory   │   │
│  └────────────────────────────┴──────────────────────────┘   │
│                                                              │
│  CONSUMER METRICS:                                           │
│  ┌────────────────────────────┬──────────────────────────┐   │
│  │ records-lag-max            │ Growing over time        │   │
│  │ records-consumed-rate      │ Dropping unexpectedly    │   │
│  │ commit-latency-avg         │ > 50ms                   │   │
│  │ rebalance-rate-per-hour    │ > 2 (rebalance storm)    │   │
│  │ poll-idle-ratio-avg        │ < 0.5 (processing slow)  │   │
│  └────────────────────────────┴──────────────────────────┘   │
│                                                              │
│  THE MOST IMPORTANT METRIC:                                  │
│  ★ Consumer Lag (records-lag-max per consumer group)          │
│    → If lag is growing, consumers can't keep up               │
│    → If lag is 0, everything is healthy                       │
│    → If lag spikes and recovers, that's a burst (normal)      │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

### Spring Boot Actuator + Micrometer

```yaml
# application.yml additions for monitoring
management:
  endpoints:
    web:
      exposure:
        include: health,metrics,prometheus
  metrics:
    tags:
      application: ${spring.application.name}
  health:
    kafka:
      enabled: true
```

```java
// Custom consumer lag metric
@Component
@RequiredArgsConstructor
public class KafkaLagMetrics {

    private final MeterRegistry meterRegistry;

    @KafkaListener(topics = "order-events", groupId = "monitored-consumer")
    public void consume(ConsumerRecord<String, OrderEvent> record) {
        // Track processing time
        long lagMs = System.currentTimeMillis() - record.timestamp();
        meterRegistry.timer("kafka.consumer.processing.lag")
                .record(Duration.ofMillis(lagMs));

        meterRegistry.counter("kafka.consumer.messages.processed",
                "topic", record.topic(),
                "partition", String.valueOf(record.partition()))
                .increment();

        // Process message...
    }
}
```

### Monitoring Stack

```
┌──────────────────────────────────────────────────────────────┐
│              MONITORING STACK                                │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  Option 1: Prometheus + Grafana (Recommended)                │
│  ┌──────────┐    ┌──────────────┐    ┌──────────┐           │
│  │ Kafka    │───►│  JMX Exporter │───►│Prometheus│           │
│  │ Brokers  │    │  (per broker) │    │          │           │
│  └──────────┘    └──────────────┘    └────┬─────┘           │
│                                           │                  │
│  ┌──────────┐    ┌──────────────┐         │                  │
│  │ Spring   │───►│  /actuator/  │─────────┤                  │
│  │ Boot App │    │  prometheus  │         │                  │
│  └──────────┘    └──────────────┘         ▼                  │
│                                     ┌──────────┐            │
│                                     │ Grafana  │            │
│                                     │Dashboard │            │
│                                     └──────────┘            │
│                                                              │
│  Option 2: Kafka UI (Simple, built-in)                       │
│  → Already in our docker-compose at localhost:8090            │
│  → Good for development, not enough for production           │
│                                                              │
│  Option 3: Confluent Control Center (Enterprise)             │
│  → Full-featured, commercial license                         │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 9.6 System Design Thinking 🧠

### Testing Strategy Matrix

```
┌──────────────────────────────────────────────────────────────┐
│              KAFKA TESTING PYRAMID                            │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│                    ┌─────────────┐                           │
│                    │ E2E Tests   │  ← Fewest (slow, flaky)  │
│                    │ (full system│                           │
│                    │  with Docker│                           │
│                    │  Compose)   │                           │
│                   ┌┴─────────────┴┐                          │
│                   │Integration    │  ← Some                  │
│                   │Tests          │     @EmbeddedKafka or    │
│                   │(embedded/     │     Testcontainers       │
│                   │ testcontainers│                          │
│                  ┌┴───────────────┴┐                         │
│                  │  Unit Tests      │  ← Most (fast)         │
│                  │  (mocked Kafka   │                        │
│                  │   Template)      │    Mock KafkaTemplate,  │
│                  │                  │    test business logic  │
│                  └──────────────────┘                        │
│                                                              │
│  WHAT TO TEST AT EACH LEVEL:                                 │
│                                                              │
│  Unit: Business logic, event routing, serialization          │
│  Integration: Producer→Topic→Consumer flow, DLQ, retries     │
│  E2E: Full saga, multi-service, failure scenarios            │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

## 9.7 What Can Go Wrong in Production? ⚠️

| Problem | Symptom | Debug Steps |
|---------|---------|-------------|
| Consumer lag growing | `records-lag-max` increasing | Check processing time, scale consumers, check for rebalances |
| Under-replicated partitions | `UnderReplicatedPartitions > 0` | Check broker health, disk space, network between brokers |
| Offline partitions | `OfflinePartitionsCount > 0` | CRITICAL: check if brokers are down, run leader election |
| Frequent rebalances | Consumer processing pauses | Check `session.timeout.ms`, look for consumer crashes in logs |
| Deserialization errors | Consumer throws `SerializationException` in loop | Add `ErrorHandlingDeserializer`, check producer schema |
| Message loss | Business data missing | Check `acks` config, `min.insync.replicas`, broker crash logs |
| Slow producer | `request-latency-avg` high | Check `batch.size`, `linger.ms`, broker load, network |
| Disk full on broker | Broker stops accepting writes | Check retention policy, add disk, compact topics |

---

## 📝 Hands-On Exercise 9: Testing & Debugging Lab

### Exercise 9.1: Unit Tests

1. Write unit tests for `OrderEventProducer` using mocked `KafkaTemplate`
2. Write unit tests for `PaymentConsumer` using mocked `Acknowledgment`
3. Verify: correct topic, key, and event type assertions
4. Test error scenarios: send failure, processing exception

### Exercise 9.2: Integration Tests

1. Set up `@EmbeddedKafka` in a Spring Boot test
2. Test: produce an event → verify consumer receives it
3. Test: same key → same partition guarantee
4. Test: DLQ receives messages after retry exhaustion

### Exercise 9.3: CLI Debugging Challenge

1. Start Kafka, create topics, start producing messages
2. Start a consumer, then kill it
3. Use CLI to check: consumer lag, consumer group state, partition offsets
4. Reset offsets to re-consume from 5 minutes ago
5. Verify: consumer re-processes messages

### Exercise 9.4: Monitoring Setup

1. Enable Spring Boot Actuator with `/actuator/health` and `/actuator/metrics`
2. Check `http://localhost:8080/actuator/health` — verify Kafka health
3. Check `http://localhost:8080/actuator/metrics/kafka.consumer.records.lag.max`
4. Open Kafka UI at `http://localhost:8090` — explore topics and consumer groups

---

## ❓ Interview Questions

1. **Q:** How do you test Kafka producers and consumers in a Spring Boot application?
   **A:** Three levels: (1) Unit tests: mock `KafkaTemplate` and `Acknowledgment`, test business logic in isolation. (2) Integration tests: use `@EmbeddedKafka` for an in-memory broker — test produce-consume flow, DLQ, and retries. (3) E2E tests: use Testcontainers with a real Kafka Docker container — closest to production. For CI pipelines, `@EmbeddedKafka` is fast and reliable; for pre-production validation, Testcontainers is more thorough.

2. **Q:** Your consumer group shows increasing lag in production. Walk me through your debugging process.
   **A:** (1) Check `kafka-consumer-groups --describe` for lag per partition. (2) If one partition has high lag, check for a hot key. (3) Check consumer logs for errors or slow processing. (4) Check if rebalancing is happening (look for "Rebalance" in logs). (5) Check if a consumer was kicked out (`max.poll.interval.ms` exceeded). (6) If all partitions have lag, consumers are too slow — optimize processing or add more consumers. (7) If lag appeared suddenly, check for a traffic spike.

3. **Q:** What is the most important Kafka metric to monitor and why?
   **A:** Consumer lag (`records-lag-max`). It tells you if consumers can keep up with producers. Zero lag = healthy. Growing lag = problem. It's the single best indicator of system health because it captures both producer throughput and consumer performance. For brokers, `UnderReplicatedPartitions` is the most critical — it indicates data durability is at risk.

4. **Q:** How do you debug a message that "disappeared" — producer says it was sent, but consumer never processed it?
   **A:** (1) Check producer logs for the send confirmation (partition, offset). (2) Use `kafka-console-consumer --partition X --offset Y` to verify the message is in the topic. (3) Check consumer group offsets — has the consumer already committed past that offset? (4) Check if the consumer group was reset. (5) Check for deserialization errors (message might be skipped). (6) Check DLQ topic — maybe it was sent there after retries. (7) Check retention — maybe the message expired.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 9 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  LOCAL SETUP:                                                │
│  • Docker Compose: 3 brokers + Kafka UI                      │
│  • Use docker-compose up/down for dev environment            │
│                                                              │
│  TESTING:                                                    │
│  • Unit: Mock KafkaTemplate, test business logic             │
│  • Integration: @EmbeddedKafka for produce→consume flow      │
│  • E2E: Testcontainers for real Kafka broker                 │
│  • Test pyramid: many unit, some integration, few E2E        │
│                                                              │
│  DEBUGGING CLI:                                              │
│  • kafka-topics --describe (partition info, ISR)             │
│  • kafka-consumer-groups --describe (LAG!)                   │
│  • kafka-console-consumer (read raw messages)                │
│  • kafka-consumer-groups --reset-offsets (reprocess)         │
│                                                              │
│  MONITORING:                                                 │
│  • Consumer lag = most important metric                      │
│  • UnderReplicatedPartitions = most critical broker metric   │
│  • Spring Actuator + Prometheus + Grafana for dashboards     │
│  • Kafka UI for quick visual inspection                      │
│                                                              │
│  NEXT: Module 10 — Capstone Project                          │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 8: Real-World Patterns](module-08-real-world-patterns.md)  
**Next:** [Module 10: Capstone Project →](module-10-capstone-project.md)
