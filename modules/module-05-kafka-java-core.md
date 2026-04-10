# Module 5: Kafka with Java (Core APIs)

**Duration:** ~3 hours  
**Prerequisites:** Modules 1–4, Java basics  
**Key Question:** *How do you produce and consume Kafka messages using pure Java?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Set up a Java project with Kafka client dependencies
2. Write a Kafka producer in Java with proper configuration
3. Write a Kafka consumer in Java with a poll loop
4. Serialize/deserialize messages with JSON and Avro
5. Handle errors, retries, and graceful shutdown
6. Understand the key producer and consumer configurations

---

## 5.1 Project Setup (~20 min)

### Maven Project Structure

```
kafka-java-core/
├── pom.xml
├── src/
│   └── main/
│       ├── java/
│       │   └── com/example/kafka/
│       │       ├── producer/
│       │       │   ├── SimpleProducer.java
│       │       │   ├── JsonProducer.java
│       │       │   └── OrderEvent.java
│       │       ├── consumer/
│       │       │   ├── SimpleConsumer.java
│       │       │   └── JsonConsumer.java
│       │       └── config/
│       │           └── KafkaConfig.java
│       └── resources/
│           └── log4j2.properties
└── docker-compose.yml (use the one from /docker)
```

### pom.xml

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>kafka-java-core</artifactId>
    <version>1.0-SNAPSHOT</version>
    <packaging>jar</packaging>

    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <kafka.version>3.6.0</kafka.version>
        <jackson.version>2.16.0</jackson.version>
        <slf4j.version>2.0.9</slf4j.version>
    </properties>

    <dependencies>
        <!-- Kafka Client -->
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.version}</version>
        </dependency>

        <!-- JSON Serialization -->
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
            <version>${jackson.version}</version>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.datatype</groupId>
            <artifactId>jackson-datatype-jsr310</artifactId>
            <version>${jackson.version}</version>
        </dependency>

        <!-- Logging -->
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
            <version>${slf4j.version}</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-simple</artifactId>
            <version>${slf4j.version}</version>
        </dependency>
    </dependencies>
</project>
```

---

## 5.2 Kafka Producer in Java (~40 min)

### Simple String Producer

```java
package com.example.kafka.producer;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class SimpleProducer {
    private static final Logger log = LoggerFactory.getLogger(SimpleProducer.class);
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "order-events";

    public static void main(String[] args) {
        // 1. Configure producer properties
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());

        // Reliability settings
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        props.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        // Performance settings
        props.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "16384");      // 16 KB
        props.setProperty(ProducerConfig.LINGER_MS_CONFIG, "5");           // 5 ms
        props.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");

        // 2. Create producer
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {

            // 3. Send messages
            for (int i = 0; i < 100; i++) {
                String key = "order-" + (i % 10);  // 10 unique keys
                String value = "{\"orderId\":\"" + key + "\",\"item\":\"product-" + i + "\"}";

                ProducerRecord<String, String> record =
                        new ProducerRecord<>(TOPIC, key, value);

                // OPTION A: Fire and forget (not recommended)
                // producer.send(record);

                // OPTION B: Synchronous send (blocks until ACK)
                // RecordMetadata metadata = producer.send(record).get();

                // OPTION C: Asynchronous send with callback (RECOMMENDED)
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Error sending message: {}", exception.getMessage(), exception);
                    } else {
                        log.info("Sent: key={}, partition={}, offset={}",
                                key, metadata.partition(), metadata.offset());
                    }
                });
            }

            // 4. Flush remaining batches (blocks until all sent)
            producer.flush();
            log.info("All messages sent successfully");

        } // producer.close() called automatically by try-with-resources
    }
}
```

### Understanding the Three Send Modes

```
MODE 1: FIRE AND FORGET
  producer.send(record);
  • No callback, no .get()
  • Fastest, but you don't know if it succeeded
  • Use for: metrics, non-critical logs

MODE 2: SYNCHRONOUS
  RecordMetadata metadata = producer.send(record).get();
  • Blocks the thread until broker ACKs
  • Slowest (one message at a time, no batching benefit)
  • Use for: when you MUST confirm each message

MODE 3: ASYNCHRONOUS WITH CALLBACK (recommended)
  producer.send(record, (metadata, exception) -> { ... });
  • Non-blocking, callback fires when ACK arrives
  • Full batching benefit
  • Use for: most production scenarios

  ┌──────────────────────────────────────────────────┐
  │  Throughput comparison:                          │
  │  Fire & forget:    ~500K msgs/sec (risky)        │
  │  Synchronous:      ~1K msgs/sec (too slow)       │
  │  Async + callback: ~200K msgs/sec (best balance) │
  └──────────────────────────────────────────────────┘
```

### Producer with JSON Serialization

First, create the event class:

```java
package com.example.kafka.producer;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

public class OrderEvent {
    private String eventType;
    private String orderId;
    private String userId;
    private List<OrderItem> items;
    private BigDecimal totalAmount;
    private Instant timestamp;

    // Default constructor (needed for Jackson)
    public OrderEvent() {}

    public OrderEvent(String eventType, String orderId, String userId,
                      List<OrderItem> items, BigDecimal totalAmount) {
        this.eventType = eventType;
        this.orderId = orderId;
        this.userId = userId;
        this.items = items;
        this.totalAmount = totalAmount;
        this.timestamp = Instant.now();
    }

    // Getters and setters
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }
    public List<OrderItem> getItems() { return items; }
    public void setItems(List<OrderItem> items) { this.items = items; }
    public BigDecimal getTotalAmount() { return totalAmount; }
    public void setTotalAmount(BigDecimal totalAmount) { this.totalAmount = totalAmount; }
    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }

    @Override
    public String toString() {
        return "OrderEvent{type=" + eventType + ", orderId=" + orderId + ", total=" + totalAmount + "}";
    }

    public static class OrderItem {
        private String productId;
        private int quantity;
        private BigDecimal price;

        public OrderItem() {}

        public OrderItem(String productId, int quantity, BigDecimal price) {
            this.productId = productId;
            this.quantity = quantity;
            this.price = price;
        }

        public String getProductId() { return productId; }
        public void setProductId(String productId) { this.productId = productId; }
        public int getQuantity() { return quantity; }
        public void setQuantity(int quantity) { this.quantity = quantity; }
        public BigDecimal getPrice() { return price; }
        public void setPrice(BigDecimal price) { this.price = price; }
    }
}
```

Now, create a custom JSON serializer:

```java
package com.example.kafka.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

public class JsonSerializer<T> implements Serializer<T> {
    private final ObjectMapper objectMapper;

    public JsonSerializer() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Override
    public byte[] serialize(String topic, T data) {
        if (data == null) {
            return null;
        }
        try {
            return objectMapper.writeValueAsBytes(data);
        } catch (Exception e) {
            throw new SerializationException("Error serializing JSON message", e);
        }
    }
}
```

And the corresponding deserializer:

```java
package com.example.kafka.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.util.Map;

public class JsonDeserializer<T> implements Deserializer<T> {
    private final ObjectMapper objectMapper;
    private Class<T> targetType;

    public JsonDeserializer() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    @SuppressWarnings("unchecked")
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        String className = (String) configs.get("json.deserializer.type");
        if (className != null) {
            try {
                this.targetType = (Class<T>) Class.forName(className);
            } catch (ClassNotFoundException e) {
                throw new SerializationException("Failed to configure deserializer", e);
            }
        }
    }

    @Override
    public T deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            return objectMapper.readValue(data, targetType);
        } catch (Exception e) {
            throw new SerializationException("Error deserializing JSON message", e);
        }
    }
}
```

Finally, the JSON producer:

```java
package com.example.kafka.producer;

import com.example.kafka.config.JsonSerializer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.List;
import java.util.Properties;

public class JsonProducer {
    private static final Logger log = LoggerFactory.getLogger(JsonProducer.class);

    public static void main(String[] args) {
        Properties props = new Properties();
        props.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());
        props.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                JsonSerializer.class.getName());
        props.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        props.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        try (KafkaProducer<String, OrderEvent> producer = new KafkaProducer<>(props)) {

            for (int i = 0; i < 10; i++) {
                String orderId = "ORD-" + (1000 + i);

                OrderEvent event = new OrderEvent(
                        "OrderPlaced",
                        orderId,
                        "USR-" + (i % 5),
                        List.of(new OrderEvent.OrderItem("PROD-001", 2,
                                new BigDecimal("29.99"))),
                        new BigDecimal("59.98")
                );

                ProducerRecord<String, OrderEvent> record =
                        new ProducerRecord<>("order-events", orderId, event);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Failed to send: {}", exception.getMessage());
                    } else {
                        log.info("Sent: {} → partition={}, offset={}",
                                event, metadata.partition(), metadata.offset());
                    }
                });
            }

            producer.flush();
        }
    }
}
```

---

## 5.3 Kafka Consumer in Java (~40 min)

### Simple String Consumer

```java
package com.example.kafka.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class SimpleConsumer {
    private static final Logger log = LoggerFactory.getLogger(SimpleConsumer.class);

    public static void main(String[] args) {
        // 1. Configure consumer properties
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "order-processors");
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Manual commit for reliability
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        // Performance tuning
        props.setProperty(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");
        props.setProperty(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, "1");
        props.setProperty(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, "500");

        // 2. Create consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // 3. Graceful shutdown hook
        final Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown detected, calling consumer.wakeup()...");
            consumer.wakeup(); // Causes poll() to throw WakeupException
            try {
                mainThread.join(); // Wait for main thread to finish
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            // 4. Subscribe to topic(s)
            consumer.subscribe(List.of("order-events"));
            log.info("Consumer started, waiting for messages...");

            // 5. Poll loop
            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(1000));

                if (records.isEmpty()) {
                    continue;
                }

                log.info("Received {} records", records.count());

                for (ConsumerRecord<String, String> record : records) {
                    // 6. Process each message
                    log.info("Processing: topic={}, partition={}, offset={}, key={}, value={}",
                            record.topic(),
                            record.partition(),
                            record.offset(),
                            record.key(),
                            record.value());

                    // Simulate business logic
                    processOrder(record.key(), record.value());
                }

                // 7. Commit offsets AFTER processing
                consumer.commitSync();
                log.info("Offsets committed");
            }

        } catch (WakeupException e) {
            log.info("Consumer wakeup triggered, shutting down...");
        } catch (Exception e) {
            log.error("Unexpected error in consumer", e);
        } finally {
            consumer.close(); // Commits offsets, leaves consumer group
            log.info("Consumer closed gracefully");
        }
    }

    private static void processOrder(String key, String value) {
        // Business logic here
        // In real life: save to DB, call another service, etc.
    }
}
```

### Consumer Lifecycle Diagram

```
┌───────────────────────────────────────────────────────────┐
│                  CONSUMER LIFECYCLE                        │
├───────────────────────────────────────────────────────────┤
│                                                           │
│  1. CREATE                                                │
│     new KafkaConsumer<>(props)                             │
│     → No connections yet                                  │
│                                                           │
│  2. SUBSCRIBE                                             │
│     consumer.subscribe(topics)                            │
│     → Registers interest, no data yet                     │
│                                                           │
│  3. POLL (loop)                                           │
│     consumer.poll(timeout)                                │
│     → First poll: joins consumer group, gets partitions   │
│     → Subsequent polls: fetches data, sends heartbeats    │
│     → MUST poll frequently or broker thinks you're dead!  │
│                                                           │
│  4. PROCESS                                               │
│     Handle each ConsumerRecord                            │
│     → Your business logic                                 │
│                                                           │
│  5. COMMIT                                                │
│     consumer.commitSync() or commitAsync()                │
│     → Tells Kafka: "I've processed up to this offset"     │
│                                                           │
│  6. CLOSE                                                 │
│     consumer.close()                                      │
│     → Commits offsets, triggers rebalance                 │
│     → ALWAYS close in a finally block                     │
│                                                           │
│  IMPORTANT: Steps 3-5 repeat forever (the poll loop)      │
│                                                           │
│  ┌──────┐   ┌──────┐   ┌──────────┐   ┌────────┐        │
│  │ poll │──►│ process ──► commit │──►│  poll  │──► ...  │
│  └──────┘   └──────┘   └──────────┘   └────────┘        │
│                                                           │
└───────────────────────────────────────────────────────────┘
```

### JSON Consumer

```java
package com.example.kafka.consumer;

import com.example.kafka.config.JsonDeserializer;
import com.example.kafka.producer.OrderEvent;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class JsonConsumer {
    private static final Logger log = LoggerFactory.getLogger(JsonConsumer.class);

    public static void main(String[] args) {
        Properties props = new Properties();
        props.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());
        props.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                JsonDeserializer.class.getName());
        props.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "order-processors-json");
        props.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        // Configure the JSON deserializer target type
        props.setProperty("json.deserializer.type", OrderEvent.class.getName());

        KafkaConsumer<String, OrderEvent> consumer = new KafkaConsumer<>(props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> consumer.wakeup()));

        try {
            consumer.subscribe(List.of("order-events"));

            while (true) {
                ConsumerRecords<String, OrderEvent> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, OrderEvent> record : records) {
                    OrderEvent event = record.value();

                    log.info("Received: eventType={}, orderId={}, userId={}, amount={}",
                            event.getEventType(),
                            event.getOrderId(),
                            event.getUserId(),
                            event.getTotalAmount());

                    // Process the typed event
                    switch (event.getEventType()) {
                        case "OrderPlaced" -> handleOrderPlaced(event);
                        case "OrderPaid" -> handleOrderPaid(event);
                        case "OrderShipped" -> handleOrderShipped(event);
                        default -> log.warn("Unknown event type: {}", event.getEventType());
                    }
                }

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException e) {
            log.info("Shutting down...");
        } finally {
            consumer.close();
        }
    }

    private static void handleOrderPlaced(OrderEvent event) {
        log.info("Processing new order: {} for user {}", event.getOrderId(), event.getUserId());
    }

    private static void handleOrderPaid(OrderEvent event) {
        log.info("Payment received for order: {}", event.getOrderId());
    }

    private static void handleOrderShipped(OrderEvent event) {
        log.info("Order shipped: {}", event.getOrderId());
    }
}
```

---

## 5.4 Offset Commit Strategies (~20 min)

### Strategy Comparison

```
┌──────────────────────────────────────────────────────────────────┐
│                OFFSET COMMIT STRATEGIES                           │
├──────────────────┬──────────────────────────────────────────────┤
│                  │                                              │
│ AUTO-COMMIT      │  enable.auto.commit=true                     │
│ (simplest)       │  auto.commit.interval.ms=5000                │
│                  │                                              │
│                  │  Risk: crash after read, before auto-commit  │
│                  │  → messages re-delivered (at-least-once)     │
│                  │  Good for: tolerant consumers (analytics)    │
│                  │                                              │
│ SYNC COMMIT      │  consumer.commitSync()                       │
│ (safest)         │  Blocks until offset is committed            │
│                  │                                              │
│                  │  Risk: slower (blocking I/O)                 │
│                  │  Good for: when you MUST NOT re-process      │
│                  │                                              │
│ ASYNC COMMIT     │  consumer.commitAsync()                      │
│ (fastest)        │  Non-blocking, fires callback on completion  │
│                  │                                              │
│                  │  Risk: if commit fails, no auto-retry        │
│                  │  (retrying could overwrite a later commit)   │
│                  │  Good for: high-throughput, tolerant of      │
│                  │  occasional re-delivery                      │
│                  │                                              │
│ HYBRID           │  commitAsync() in the loop                   │
│ (recommended)    │  commitSync() on shutdown (in finally block) │
│                  │                                              │
│                  │  Best of both: speed + reliability on exit   │
│                  │                                              │
└──────────────────┴──────────────────────────────────────────────┘
```

### Hybrid Commit Pattern (Production Recommended)

```java
try {
    while (true) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

        for (ConsumerRecord<String, String> record : records) {
            processRecord(record);
        }

        // Async commit in the loop (fast, non-blocking)
        if (!records.isEmpty()) {
            consumer.commitAsync((offsets, exception) -> {
                if (exception != null) {
                    log.warn("Async commit failed: {}", exception.getMessage());
                }
            });
        }
    }
} catch (WakeupException e) {
    // Ignore, shutting down
} finally {
    try {
        // Sync commit on shutdown (blocking, ensures last offsets are saved)
        consumer.commitSync();
    } finally {
        consumer.close();
    }
}
```

### Per-Partition Commit

For fine-grained control, commit offsets per partition:

```java
for (TopicPartition partition : records.partitions()) {
    List<ConsumerRecord<String, String>> partitionRecords = records.records(partition);

    for (ConsumerRecord<String, String> record : partitionRecords) {
        processRecord(record);
    }

    // Commit up to the last offset in this partition + 1
    long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
    consumer.commitSync(Map.of(
            partition, new OffsetAndMetadata(lastOffset + 1)
    ));
}
```

---

## 5.5 Error Handling (~30 min)

### Producer Error Handling

```java
// Retriable errors (Kafka retries automatically):
//   - NetworkException
//   - LeaderNotAvailableException
//   - NotEnoughReplicasException (temporary)
//
// Non-retriable errors (your code must handle):
//   - SerializationException (bad data)
//   - RecordTooLargeException (message > max.message.bytes)
//   - AuthorizationException (no permission)

producer.send(record, (metadata, exception) -> {
    if (exception == null) {
        // Success
        log.info("Sent to partition {} offset {}", metadata.partition(), metadata.offset());

    } else if (exception instanceof RetriableException) {
        // Kafka already retried and exhausted retries
        log.error("Retriable error, all retries exhausted: {}", exception.getMessage());
        // Send to DLQ or alert

    } else {
        // Non-retriable error — fix the code or data
        log.error("Non-retriable error: {}", exception.getMessage(), exception);
        // Don't retry — will always fail
    }
});
```

### Consumer Error Handling

```java
while (true) {
    try {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

        for (ConsumerRecord<String, String> record : records) {
            try {
                processRecord(record);
            } catch (DeserializationException e) {
                // Bad data — skip this record, log it
                log.error("Skipping undeserializable record at offset {}: {}",
                        record.offset(), e.getMessage());

            } catch (TransientException e) {
                // Temporary failure (DB down, etc.) — retry
                log.warn("Transient error processing offset {}, retrying...",
                        record.offset());
                retryWithBackoff(() -> processRecord(record), 3);

            } catch (PoisonPillException e) {
                // Record that always fails — send to DLQ
                log.error("Poison pill at offset {}, sending to DLQ", record.offset());
                sendToDlq(record);
            }
        }

        consumer.commitSync();

    } catch (WakeupException e) {
        break;
    }
}
```

### Retry with Exponential Backoff

```java
public static <T> void retryWithBackoff(Runnable action, int maxRetries) {
    int attempt = 0;
    long backoffMs = 100; // Start at 100ms

    while (attempt < maxRetries) {
        try {
            action.run();
            return; // Success
        } catch (Exception e) {
            attempt++;
            if (attempt >= maxRetries) {
                throw new RuntimeException("Failed after " + maxRetries + " retries", e);
            }
            log.warn("Retry {}/{} after {}ms", attempt, maxRetries, backoffMs);
            try {
                Thread.sleep(backoffMs);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted during retry", ie);
            }
            backoffMs = Math.min(backoffMs * 2, 10000); // Cap at 10s
        }
    }
}
```

### Dead Letter Queue (DLQ) Pattern

```java
private static final String DLQ_TOPIC = "order-events.dlq";
private static KafkaProducer<String, String> dlqProducer;

public static void sendToDlq(ConsumerRecord<String, String> failedRecord) {
    ProducerRecord<String, String> dlqRecord = new ProducerRecord<>(
            DLQ_TOPIC,
            failedRecord.key(),
            failedRecord.value()
    );

    // Add headers with failure context
    dlqRecord.headers()
            .add("original-topic", failedRecord.topic().getBytes())
            .add("original-partition", String.valueOf(failedRecord.partition()).getBytes())
            .add("original-offset", String.valueOf(failedRecord.offset()).getBytes())
            .add("failure-reason", "ProcessingException".getBytes())
            .add("failure-timestamp", String.valueOf(System.currentTimeMillis()).getBytes());

    dlqProducer.send(dlqRecord, (metadata, exception) -> {
        if (exception != null) {
            log.error("CRITICAL: Failed to send to DLQ: {}", exception.getMessage());
        } else {
            log.info("Sent failed record to DLQ: offset={}", metadata.offset());
        }
    });
}
```

### Error Handling Flow

```
Message received
      │
      ▼
  Process message
      │
      ├── Success → commit offset → next message
      │
      ├── Deserialization error → SKIP + log → commit → next
      │
      ├── Transient error → RETRY (3x with backoff)
      │       ├── Retry succeeds → commit → next
      │       └── All retries fail → DLQ
      │
      └── Poison pill (always fails) → DLQ → commit → next
                                         │
                                         ▼
                                    ┌──────────┐
                                    │  DLQ     │
                                    │  Topic   │
                                    └──────────┘
                                         │
                                         ▼
                                    Investigated & reprocessed manually
                                    (or by a DLQ consumer with delay)
```

---

## 5.6 Key Configuration Reference (~15 min)

### Producer Configs

```
┌─────────────────────────────────────────────────────────────────┐
│                  ESSENTIAL PRODUCER CONFIGS                      │
├──────────────────────────┬──────────────────────────────────────┤
│ Config                   │ Recommended Value & Why               │
├──────────────────────────┼──────────────────────────────────────┤
│ acks                     │ "all" — wait for all ISR replicas    │
│ enable.idempotence       │ true — prevent duplicates on retry   │
│ retries                  │ MAX_VALUE — retry all retriable errs │
│ max.in.flight.requests   │ 5 (safe with idempotence=true)      │
│ batch.size               │ 16384 (16KB) — batch messages        │
│ linger.ms                │ 5-20 — wait to fill batches          │
│ compression.type         │ "snappy" or "lz4" — reduce I/O      │
│ buffer.memory            │ 33554432 (32MB) — producer buffer    │
│ max.block.ms             │ 60000 — max time send() blocks       │
│ delivery.timeout.ms      │ 120000 — total time for delivery     │
└──────────────────────────┴──────────────────────────────────────┘
```

### Consumer Configs

```
┌─────────────────────────────────────────────────────────────────┐
│                  ESSENTIAL CONSUMER CONFIGS                      │
├──────────────────────────┬──────────────────────────────────────┤
│ Config                   │ Recommended Value & Why               │
├──────────────────────────┼──────────────────────────────────────┤
│ group.id                 │ Unique per service/purpose            │
│ auto.offset.reset        │ "earliest" — read all for new groups │
│ enable.auto.commit       │ false — manual commit for control     │
│ max.poll.records         │ 500 — records per poll()              │
│ max.poll.interval.ms     │ 300000 (5min) — max time between     │
│                          │ polls before consumer is kicked out   │
│ session.timeout.ms       │ 45000 — heartbeat timeout             │
│ heartbeat.interval.ms    │ 3000 — heartbeat frequency            │
│ fetch.min.bytes          │ 1 — min data before broker responds  │
│ fetch.max.wait.ms        │ 500 — max wait if min bytes not met  │
│ partition.assignment      │ CooperativeSticky — better rebalance │
│   .strategy              │                                      │
└──────────────────────────┴──────────────────────────────────────┘
```

---

## 5.7 System Design Thinking 🧠

### Choosing Serialization Format

```
┌────────────────┬──────────────┬──────────────┬──────────────┐
│                │    JSON      │    Avro      │  Protobuf    │
├────────────────┼──────────────┼──────────────┼──────────────┤
│ Human readable │ ✓ Yes        │ ✗ No (binary)│ ✗ No (binary)│
│ Schema         │ ✗ Optional   │ ✓ Required   │ ✓ Required   │
│ Size           │ Large        │ Small        │ Smallest     │
│ Speed          │ Slow         │ Fast         │ Fastest      │
│ Schema evolve  │ Manual       │ Registry     │ Built-in     │
│ Language support│ Universal   │ Good (JVM+)  │ Excellent    │
│ Best for       │ Start here   │ Production   │ High-perf    │
│ Kafka fit      │ Dev/testing  │ Recommended  │ Advanced     │
└────────────────┴──────────────┴──────────────┴──────────────┘

RECOMMENDATION:
  • Start with JSON (easy to debug, human readable)
  • Move to Avro when you need schema evolution + performance
  • Use Protobuf if you're already in a gRPC ecosystem
```

---

## 5.8 What Can Go Wrong in Production? ⚠️

| Problem | Cause | Symptom | Fix |
|---------|-------|---------|-----|
| `max.poll.interval.ms` exceeded | Processing takes too long | Consumer kicked from group, rebalance | Increase timeout or reduce `max.poll.records` |
| `RecordTooLargeException` | Message > 1MB default | Producer send fails | Increase `max.request.size` or reduce payload |
| Serialization failures | Schema mismatch, null values | `SerializationException` | Validate data before sending, use schema registry |
| Consumer not reading | Wrong `auto.offset.reset` | New consumer group sees no data | Set `auto.offset.reset=earliest` |
| Memory pressure | Large `buffer.memory` | `BufferExhaustedException` | Tune `buffer.memory`, `max.block.ms` |
| Duplicate messages | Consumer crash after read, before commit | Double processing | Idempotent consumer logic (check if already processed) |
| Rebalance on every deploy | Container restarts change consumer IDs | Processing pauses | Use `group.instance.id` for static membership |

---

## 📝 Hands-On Exercise 5: Build a Producer-Consumer System

### Exercise 5.1: String Producer & Consumer

1. Start Kafka using Docker
2. Create the `order-events` topic (3 partitions, replication factor 3)
3. Write the `SimpleProducer` — send 100 messages with keys
4. Write the `SimpleConsumer` — consume and print all messages
5. Verify: messages with the same key arrive at the same partition

### Exercise 5.2: JSON Producer & Consumer

1. Create the `OrderEvent` class
2. Write the `JsonSerializer` and `JsonDeserializer`
3. Write the `JsonProducer` — send 10 `OrderEvent` objects
4. Write the `JsonConsumer` — consume, deserialize, and switch on event type
5. Verify: events are properly deserialized into Java objects

### Exercise 5.3: Error Handling

1. Intentionally send a malformed message (bad JSON)
2. Observe how your consumer handles deserialization errors
3. Implement the DLQ pattern
4. Verify: bad messages end up in the DLQ topic, good messages are processed

### Exercise 5.4: Multiple Consumer Group Instances

1. Run 3 instances of `SimpleConsumer` (same group ID)
2. Send 30 messages
3. Observe: each consumer gets messages from different partitions
4. Kill one consumer — observe rebalancing
5. Check offsets with `kafka-consumer-groups --describe`

### Verification Checklist

- [ ] Producer sends 100 messages with callbacks
- [ ] Consumer receives all 100 messages
- [ ] Same key always goes to same partition
- [ ] JSON serialization/deserialization works
- [ ] Consumer gracefully shuts down on Ctrl+C
- [ ] DLQ receives malformed messages
- [ ] 3 consumer instances divide partitions

---

## 🔨 Mini Project: Order Event Pipeline

### Goal

Build a complete order event pipeline with a producer simulating an order service and two consumer groups processing the events differently.

### Architecture

```
┌──────────────────┐   OrderEvent (JSON)    ┌────────────────────────────┐
│  Order Producer  │───────────────────────►│ Topic: order-events        │
│  (simulates      │                        │ (6 partitions, RF=3)       │
│   order creation,│                        └────────────────────────────┘
│   payment, ship) │                              │            │
└──────────────────┘                              ▼            ▼
                                          CG: "payment-svc"  CG: "analytics-svc"
                                          ┌──────────────┐   ┌──────────────┐
                                          │ Payment      │   │ Analytics    │
                                          │ Consumer     │   │ Consumer     │
                                          │ (3 instances)│   │ (2 instances)│
                                          │              │   │              │
                                          │ Filters:     │   │ Counts:      │
                                          │ OrderPlaced  │   │ events/type  │
                                          │ events only  │   │ total amount │
                                          └──────────────┘   └──────────────┘
```

### Requirements

1. **Producer:** Generate 1000 `OrderEvent` messages (mix of OrderPlaced, OrderPaid, OrderShipped)
2. **Payment Consumer:** Only process `OrderPlaced` events, log payment initiation
3. **Analytics Consumer:** Count events by type, calculate running total amount
4. **Both** consumer groups: use manual commit, graceful shutdown, DLQ for errors
5. Run the producer and both consumers simultaneously

---

## ❓ Interview Questions

### Conceptual

1. **Q:** What is the difference between `commitSync()` and `commitAsync()`?
   **A:** `commitSync()` blocks until the offset commit succeeds (or throws). Reliable but slower. `commitAsync()` returns immediately and fires a callback when done. Faster but if it fails, you can't safely retry (a later async commit may have already succeeded with a higher offset). Best practice: use `commitAsync()` in the poll loop for speed, and `commitSync()` in the `finally` block during shutdown.

2. **Q:** How do you handle a "poison pill" message that always causes your consumer to crash?
   **A:** (1) Catch the exception for that specific record. (2) Send the failed record to a Dead Letter Queue (DLQ) topic with metadata (original topic, partition, offset, error reason). (3) Commit the offset to skip past it. (4) Monitor the DLQ and investigate. (5) Optionally, a DLQ consumer can retry with delay or alert ops.

3. **Q:** Why does Kafka use a pull model instead of push?
   **A:** Pull lets consumers control their own pace. A fast consumer can batch-fetch thousands of records; a slow consumer doesn't get overwhelmed. With push, the broker would need to manage backpressure and track each consumer's speed. Pull simplifies the broker and lets consumers handle their own flow control. The downside (busy-waiting on empty topics) is solved by long-polling.

4. **Q:** What is `enable.idempotence` and why should you use it?
   **A:** When enabled, the producer assigns a sequence number to each message. If a message is sent twice (due to retry after a network error), the broker detects the duplicate sequence number and ignores it. This gives you exactly-once producer semantics. Always enable it — there's minimal performance overhead and it prevents duplicate messages from retries.

5. **Q:** What happens if your consumer takes longer than `max.poll.interval.ms` to process a batch?
   **A:** The broker considers the consumer dead and triggers a rebalance. The consumer's partitions are reassigned to other consumers in the group. When the slow consumer finally finishes and calls `poll()` again, it discovers it's been kicked out and must rejoin. During this time, messages may be processed by another consumer, causing duplicates. Fix: increase the timeout, reduce `max.poll.records`, or optimize processing.

---

## 📋 Summary

```
┌──────────────────────────────────────────────────────────────┐
│                    MODULE 5 KEY TAKEAWAYS                     │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  PRODUCER:                                                   │
│  • Use async send with callback (best throughput + feedback) │
│  • Always set acks=all, enable.idempotence=true              │
│  • Batch (batch.size + linger.ms) and compress (snappy)      │
│  • Handle retriable vs non-retriable errors differently      │
│                                                              │
│  CONSUMER:                                                   │
│  • Poll loop: poll() → process → commit → repeat            │
│  • Manual commit (commitAsync in loop, commitSync on exit)   │
│  • Graceful shutdown with consumer.wakeup()                  │
│  • Handle errors: skip, retry, or DLQ                        │
│                                                              │
│  SERIALIZATION:                                              │
│  • Start with JSON (readable, easy to debug)                 │
│  • Move to Avro for production (schema evolution)            │
│  • Custom serializer/deserializer for type safety            │
│                                                              │
│  ERROR HANDLING:                                             │
│  • Deserialization errors → skip + log                       │
│  • Transient errors → retry with exponential backoff         │
│  • Poison pills → DLQ                                        │
│                                                              │
│  NEXT: Module 6 — Kafka with Spring Boot                     │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 4: Kafka in System Design](module-04-kafka-system-design.md)  
**Next:** [Module 6: Kafka with Spring Boot →](module-06-kafka-spring-boot.md)
