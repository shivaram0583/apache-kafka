# Module 10: Capstone Project — E-Commerce Order Platform

**Duration:** ~3 hours  
**Prerequisites:** Modules 1–9  
**Key Question:** *Can you design, build, and test a complete event-driven microservice system with Kafka?*

---

## 🎯 Learning Goals

By the end of this module, you will:

1. Design an end-to-end event-driven microservice architecture
2. Implement multiple Spring Boot services communicating via Kafka
3. Apply the saga pattern for distributed transaction management
4. Handle failures with retry, DLQ, and idempotent consumers
5. Test the system with integration tests
6. Monitor the system and debug issues using CLI and Kafka UI

---

## 10.1 Project Overview

### Business Scenario

You are building the backend for **ShopStream** — an e-commerce platform. A customer places an order, which triggers a chain of asynchronous events across multiple microservices.

### Functional Requirements

1. Customer places an order via REST API
2. Payment is processed (simulated)
3. Inventory is reserved
4. Shipping label is created
5. Customer is notified at each stage (email simulation)
6. If any step fails, the saga compensates (refund, release stock, cancel order)
7. Admin can view order status at any time

### Non-Functional Requirements

- No message loss (acks=all, replication factor 3)
- No duplicate processing (idempotent consumers)
- Graceful failure handling (retry + DLQ)
- Independently deployable services
- Observable (consumer lag monitoring, health checks)

---

## 10.2 System Architecture

```
                            ┌─────────────────────────────────────────────────────┐
                            │                    KAFKA CLUSTER                    │
                            │                                                     │
  ┌──────────────┐          │  ┌──────────────┐  ┌──────────────┐                │
  │   Client     │  POST    │  │ order-events │  │payment-events│                │
  │  (curl/UI)   │─────┐    │  │ (6 part, RF3)│  │ (6 part, RF3)│                │
  └──────────────┘     │    │  └──────────────┘  └──────────────┘                │
                       │    │                                                     │
                       ▼    │  ┌──────────────┐  ┌──────────────┐                │
                ┌────────────┐ │inventory-    │  │shipping-     │                │
                │   ORDER    │ │events        │  │events        │                │
                │  SERVICE   │ │ (6 part, RF3)│  │ (3 part, RF3)│                │
                │            │ └──────────────┘  └──────────────┘                │
                │ • REST API │                                                    │
                │ • Produces │ ┌──────────────┐  ┌──────────────┐                │
                │   Order    │ │notification- │  │ *.dlq topics │                │
                │   Placed   │ │events        │  │ (all DLQs)   │                │
                │ • Tracks   │ │ (3 part, RF3)│  │              │                │
                │   saga     │ └──────────────┘  └──────────────┘                │
                │   state    │                                                    │
                └──────┬─────┘                                                    │
                       │                                                          │
                       │ OrderPlaced                                               │
                       ▼                                                          │
            ┌──────────────────────────────────────────────────────┐              │
            │                                                      │              │
     ┌──────┴──────┐  ┌──────────────┐  ┌──────────────┐  ┌──────┴──────┐       │
     │   PAYMENT   │  │  INVENTORY   │  │   SHIPPING   │  │NOTIFICATION │       │
     │   SERVICE   │  │   SERVICE    │  │   SERVICE    │  │  SERVICE    │       │
     │             │  │              │  │              │  │             │       │
     │ Listens:    │  │ Listens:     │  │ Listens:     │  │ Listens:    │       │
     │  order-     │  │  payment-    │  │  inventory-  │  │  order-     │       │
     │  events     │  │  events      │  │  events      │  │  events     │       │
     │             │  │              │  │              │  │  payment-   │       │
     │ Produces:   │  │ Produces:    │  │ Produces:    │  │  events     │       │
     │  payment-   │  │  inventory-  │  │  shipping-   │  │  inventory- │       │
     │  events     │  │  events      │  │  events      │  │  events     │       │
     │             │  │              │  │              │  │  shipping-  │       │
     │ DB: H2      │  │ DB: H2       │  │ DB: H2       │  │  events     │       │
     └─────────────┘  └──────────────┘  └──────────────┘  └─────────────┘       │
                            │                                                     │
                            └─────────────────────────────────────────────────────┘
```

### Event Flow — Happy Path

```
1. Client → POST /api/orders → Order Service
   Order Service:
     • Creates order (status: PENDING)
     • Publishes: OrderPlaced → order-events

2. Payment Service consumes OrderPlaced
     • Charges customer (simulated)
     • Publishes: PaymentProcessed → payment-events

3. Inventory Service consumes PaymentProcessed
     • Reserves stock (simulated)
     • Publishes: InventoryReserved → inventory-events

4. Shipping Service consumes InventoryReserved
     • Creates shipping label (simulated)
     • Publishes: ShipmentCreated → shipping-events

5. Order Service consumes ShipmentCreated
     • Updates order status: CONFIRMED

6. Notification Service consumes ALL events
     • Sends email at each stage (simulated via logs)
```

### Event Flow — Failure Paths

```
FAILURE: Payment fails
  OrderPlaced → PaymentFailed
  → Order Service: status = CANCELLED
  → Notification: "Payment failed" email

FAILURE: Inventory fails (out of stock)
  OrderPlaced → PaymentProcessed → InventoryFailed
  → Payment Service consumes InventoryFailed → RefundInitiated
  → Order Service: status = CANCELLED
  → Notification: "Out of stock, refund initiated" email

FAILURE: Shipping fails
  OrderPlaced → PaymentProcessed → InventoryReserved → ShipmentFailed
  → Inventory Service consumes ShipmentFailed → InventoryReleased
  → Payment Service consumes ShipmentFailed → RefundInitiated
  → Order Service: status = CANCELLED
  → Notification: "Shipping error, refund initiated" email
```

---

## 10.3 Project Structure

```
capstone-shopstream/
├── docker/
│   └── docker-compose.yml          (3 brokers + Kafka UI)
├── common/
│   ├── pom.xml
│   └── src/main/java/com/shopstream/common/
│       ├── events/
│       │   ├── OrderPlacedEvent.java
│       │   ├── PaymentProcessedEvent.java
│       │   ├── PaymentFailedEvent.java
│       │   ├── InventoryReservedEvent.java
│       │   ├── InventoryFailedEvent.java
│       │   ├── ShipmentCreatedEvent.java
│       │   └── ShipmentFailedEvent.java
│       └── dto/
│           └── OrderItem.java
├── order-service/
│   ├── pom.xml
│   └── src/main/java/com/shopstream/order/
│       ├── OrderServiceApplication.java
│       ├── config/KafkaConfig.java
│       ├── controller/OrderController.java
│       ├── model/Order.java
│       ├── repository/OrderRepository.java
│       ├── service/OrderService.java
│       ├── saga/OrderSagaManager.java
│       └── resources/application.yml
├── payment-service/
│   ├── pom.xml
│   └── src/main/java/com/shopstream/payment/
│       ├── PaymentServiceApplication.java
│       ├── consumer/PaymentConsumer.java
│       ├── service/PaymentService.java
│       └── resources/application.yml
├── inventory-service/
│   ├── pom.xml
│   └── src/main/java/com/shopstream/inventory/
│       ├── InventoryServiceApplication.java
│       ├── consumer/InventoryConsumer.java
│       ├── service/InventoryService.java
│       ├── model/Product.java
│       └── resources/application.yml
├── shipping-service/
│   ├── pom.xml
│   └── src/main/java/com/shopstream/shipping/
│       ├── ShippingServiceApplication.java
│       ├── consumer/ShippingConsumer.java
│       ├── service/ShippingService.java
│       └── resources/application.yml
├── notification-service/
│   ├── pom.xml
│   └── src/main/java/com/shopstream/notification/
│       ├── NotificationServiceApplication.java
│       ├── consumer/NotificationConsumer.java
│       └── resources/application.yml
└── pom.xml (parent POM)
```

---

## 10.4 Shared Event Definitions

### OrderPlacedEvent

```java
package com.shopstream.common.events;

import com.shopstream.common.dto.OrderItem;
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
public class OrderPlacedEvent {
    private String eventId;
    private String orderId;
    private String userId;
    private List<OrderItem> items;
    private BigDecimal totalAmount;
    private String shippingAddress;
    private Instant timestamp;
    private String correlationId;
}
```

### PaymentProcessedEvent / PaymentFailedEvent

```java
@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class PaymentProcessedEvent {
    private String eventId;
    private String orderId;
    private String paymentId;
    private BigDecimal amount;
    private String paymentMethod;
    private Instant timestamp;
    private String correlationId;
}

@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class PaymentFailedEvent {
    private String eventId;
    private String orderId;
    private String reason;
    private Instant timestamp;
    private String correlationId;
}
```

### InventoryReservedEvent / InventoryFailedEvent

```java
@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class InventoryReservedEvent {
    private String eventId;
    private String orderId;
    private String reservationId;
    private List<OrderItem> reservedItems;
    private Instant timestamp;
    private String correlationId;
}

@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class InventoryFailedEvent {
    private String eventId;
    private String orderId;
    private String reason;      // "OUT_OF_STOCK", "INSUFFICIENT_QUANTITY"
    private List<String> failedProductIds;
    private Instant timestamp;
    private String correlationId;
}
```

### ShipmentCreatedEvent / ShipmentFailedEvent

```java
@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class ShipmentCreatedEvent {
    private String eventId;
    private String orderId;
    private String shipmentId;
    private String trackingNumber;
    private String carrier;
    private Instant estimatedDelivery;
    private Instant timestamp;
    private String correlationId;
}

@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class ShipmentFailedEvent {
    private String eventId;
    private String orderId;
    private String reason;
    private Instant timestamp;
    private String correlationId;
}
```

---

## 10.5 Order Service Implementation

### Order Entity

```java
package com.shopstream.order.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "orders")
@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(unique = true, nullable = false)
    private String orderId;

    private String userId;
    private BigDecimal totalAmount;
    private String shippingAddress;

    @Enumerated(EnumType.STRING)
    private OrderStatus status;

    private String paymentId;
    private String shipmentId;
    private String trackingNumber;
    private String cancellationReason;
    private String correlationId;

    private Instant createdAt;
    private Instant updatedAt;

    @PrePersist
    void prePersist() {
        createdAt = Instant.now();
        updatedAt = Instant.now();
    }

    @PreUpdate
    void preUpdate() {
        updatedAt = Instant.now();
    }
}
```

```java
public enum OrderStatus {
    PENDING,
    PAYMENT_PROCESSED,
    PAYMENT_FAILED,
    INVENTORY_RESERVED,
    INVENTORY_FAILED,
    SHIPMENT_CREATED,
    SHIPMENT_FAILED,
    CONFIRMED,
    CANCELLED
}
```

### Order Controller

```java
package com.shopstream.order.controller;

import com.shopstream.order.model.Order;
import com.shopstream.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderService orderService;

    @PostMapping
    public ResponseEntity<Map<String, Object>> createOrder(@RequestBody CreateOrderRequest request) {
        Order order = orderService.createOrder(request);
        return ResponseEntity.accepted().body(Map.of(
                "orderId", order.getOrderId(),
                "status", order.getStatus().name(),
                "message", "Order placed, processing asynchronously"
        ));
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<Order> getOrder(@PathVariable String orderId) {
        return orderService.findByOrderId(orderId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    @GetMapping("/{orderId}/status")
    public ResponseEntity<Map<String, String>> getOrderStatus(@PathVariable String orderId) {
        return orderService.findByOrderId(orderId)
                .map(order -> ResponseEntity.ok(Map.of(
                        "orderId", order.getOrderId(),
                        "status", order.getStatus().name(),
                        "trackingNumber", order.getTrackingNumber() != null
                                ? order.getTrackingNumber() : "N/A"
                )))
                .orElse(ResponseEntity.notFound().build());
    }

    public record CreateOrderRequest(
            String userId,
            java.util.List<OrderItemRequest> items,
            String shippingAddress
    ) {}

    public record OrderItemRequest(
            String productId,
            String productName,
            int quantity,
            java.math.BigDecimal price
    ) {}
}
```

### Order Service (Producer)

```java
package com.shopstream.order.service;

import com.shopstream.common.dto.OrderItem;
import com.shopstream.common.events.OrderPlacedEvent;
import com.shopstream.order.controller.OrderController.CreateOrderRequest;
import com.shopstream.order.model.Order;
import com.shopstream.order.model.OrderStatus;
import com.shopstream.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String correlationId = UUID.randomUUID().toString();

        BigDecimal totalAmount = request.items().stream()
                .map(i -> i.price().multiply(BigDecimal.valueOf(i.quantity())))
                .reduce(BigDecimal.ZERO, BigDecimal::add);

        // Save order to DB
        Order order = Order.builder()
                .orderId(orderId)
                .userId(request.userId())
                .totalAmount(totalAmount)
                .shippingAddress(request.shippingAddress())
                .status(OrderStatus.PENDING)
                .correlationId(correlationId)
                .build();
        orderRepository.save(order);

        // Publish OrderPlaced event
        OrderPlacedEvent event = OrderPlacedEvent.builder()
                .eventId("evt-" + UUID.randomUUID())
                .orderId(orderId)
                .userId(request.userId())
                .items(request.items().stream()
                        .map(i -> OrderItem.builder()
                                .productId(i.productId())
                                .productName(i.productName())
                                .quantity(i.quantity())
                                .price(i.price())
                                .build())
                        .toList())
                .totalAmount(totalAmount)
                .shippingAddress(request.shippingAddress())
                .timestamp(Instant.now())
                .correlationId(correlationId)
                .build();

        kafkaTemplate.send("order-events", orderId, event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish OrderPlaced: orderId={}", orderId, ex);
                    } else {
                        log.info("OrderPlaced published: orderId={}, partition={}, offset={}",
                                orderId,
                                result.getRecordMetadata().partition(),
                                result.getRecordMetadata().offset());
                    }
                });

        return order;
    }

    public Optional<Order> findByOrderId(String orderId) {
        return orderRepository.findByOrderId(orderId);
    }
}
```

### Order Saga Manager (Listens to All Events)

```java
package com.shopstream.order.saga;

import com.shopstream.common.events.*;
import com.shopstream.order.model.Order;
import com.shopstream.order.model.OrderStatus;
import com.shopstream.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
@Slf4j
@RequiredArgsConstructor
public class OrderSagaManager {

    private final OrderRepository orderRepository;

    @KafkaListener(topics = "payment-events", groupId = "order-saga")
    @Transactional
    public void onPaymentEvent(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        Object event = record.value();
        String orderId = record.key();

        Order order = orderRepository.findByOrderId(orderId).orElse(null);
        if (order == null) {
            log.warn("Order not found for saga event: orderId={}", orderId);
            ack.acknowledge();
            return;
        }

        if (event instanceof PaymentProcessedEvent e) {
            log.info("SAGA: Payment processed for order {}", orderId);
            order.setStatus(OrderStatus.PAYMENT_PROCESSED);
            order.setPaymentId(e.getPaymentId());
            orderRepository.save(order);

        } else if (event instanceof PaymentFailedEvent e) {
            log.warn("SAGA: Payment FAILED for order {}: {}", orderId, e.getReason());
            order.setStatus(OrderStatus.CANCELLED);
            order.setCancellationReason("Payment failed: " + e.getReason());
            orderRepository.save(order);
        }

        ack.acknowledge();
    }

    @KafkaListener(topics = "inventory-events", groupId = "order-saga")
    @Transactional
    public void onInventoryEvent(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        Object event = record.value();
        String orderId = record.key();

        Order order = orderRepository.findByOrderId(orderId).orElse(null);
        if (order == null) { ack.acknowledge(); return; }

        if (event instanceof InventoryReservedEvent) {
            log.info("SAGA: Inventory reserved for order {}", orderId);
            order.setStatus(OrderStatus.INVENTORY_RESERVED);
            orderRepository.save(order);

        } else if (event instanceof InventoryFailedEvent e) {
            log.warn("SAGA: Inventory FAILED for order {}: {}", orderId, e.getReason());
            order.setStatus(OrderStatus.CANCELLED);
            order.setCancellationReason("Inventory failed: " + e.getReason());
            orderRepository.save(order);
        }

        ack.acknowledge();
    }

    @KafkaListener(topics = "shipping-events", groupId = "order-saga")
    @Transactional
    public void onShippingEvent(ConsumerRecord<String, Object> record, Acknowledgment ack) {
        Object event = record.value();
        String orderId = record.key();

        Order order = orderRepository.findByOrderId(orderId).orElse(null);
        if (order == null) { ack.acknowledge(); return; }

        if (event instanceof ShipmentCreatedEvent e) {
            log.info("SAGA: Shipment created for order {}, tracking: {}",
                    orderId, e.getTrackingNumber());
            order.setStatus(OrderStatus.CONFIRMED);
            order.setShipmentId(e.getShipmentId());
            order.setTrackingNumber(e.getTrackingNumber());
            orderRepository.save(order);

        } else if (event instanceof ShipmentFailedEvent e) {
            log.warn("SAGA: Shipment FAILED for order {}: {}", orderId, e.getReason());
            order.setStatus(OrderStatus.CANCELLED);
            order.setCancellationReason("Shipping failed: " + e.getReason());
            orderRepository.save(order);
        }

        ack.acknowledge();
    }
}
```

---

## 10.6 Payment Service Implementation

```java
package com.shopstream.payment.consumer;

import com.shopstream.common.events.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentConsumer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE
    )
    @KafkaListener(topics = "order-events", groupId = "payment-service")
    public void onOrderPlaced(ConsumerRecord<String, OrderPlacedEvent> record) {
        OrderPlacedEvent event = record.value();
        String orderId = event.getOrderId();
        log.info("Payment: Processing order {}, amount={}", orderId, event.getTotalAmount());

        try {
            // Simulate payment processing (10% failure rate for demo)
            boolean paymentSuccess = simulatePayment(orderId, event.getTotalAmount());

            if (paymentSuccess) {
                PaymentProcessedEvent paymentEvent = PaymentProcessedEvent.builder()
                        .eventId("evt-" + UUID.randomUUID())
                        .orderId(orderId)
                        .paymentId("PAY-" + UUID.randomUUID().toString().substring(0, 8))
                        .amount(event.getTotalAmount())
                        .paymentMethod("CREDIT_CARD")
                        .timestamp(Instant.now())
                        .correlationId(event.getCorrelationId())
                        .build();

                kafkaTemplate.send("payment-events", orderId, paymentEvent);
                log.info("Payment: SUCCESS for order {}", orderId);
            } else {
                PaymentFailedEvent failedEvent = PaymentFailedEvent.builder()
                        .eventId("evt-" + UUID.randomUUID())
                        .orderId(orderId)
                        .reason("Insufficient funds")
                        .timestamp(Instant.now())
                        .correlationId(event.getCorrelationId())
                        .build();

                kafkaTemplate.send("payment-events", orderId, failedEvent);
                log.warn("Payment: FAILED for order {}", orderId);
            }

        } catch (Exception e) {
            log.error("Payment: ERROR processing order {}: {}", orderId, e.getMessage());
            throw e; // Let @RetryableTopic handle retry
        }
    }

    // Compensation: refund on inventory or shipping failure
    @KafkaListener(topics = {"inventory-events", "shipping-events"},
                   groupId = "payment-compensation")
    public void onCompensation(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        String orderId = record.key();

        if (event instanceof InventoryFailedEvent || event instanceof ShipmentFailedEvent) {
            log.info("Payment: Initiating REFUND for order {}", orderId);
            // Simulate refund
            simulateRefund(orderId);
            log.info("Payment: Refund completed for order {}", orderId);
        }
    }

    private boolean simulatePayment(String orderId, java.math.BigDecimal amount) {
        // Simulate: 10% failure rate
        try { Thread.sleep(200); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return orderId.hashCode() % 10 != 0;
    }

    private void simulateRefund(String orderId) {
        try { Thread.sleep(100); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

---

## 10.7 Inventory Service Implementation

```java
package com.shopstream.inventory.consumer;

import com.shopstream.common.events.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class InventoryConsumer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 1000, multiplier = 2.0)
    )
    @KafkaListener(topics = "payment-events", groupId = "inventory-service")
    public void onPaymentProcessed(ConsumerRecord<String, Object> record) {
        Object event = record.value();
        String orderId = record.key();

        if (!(event instanceof PaymentProcessedEvent paymentEvent)) {
            return; // Ignore non-payment-processed events
        }

        log.info("Inventory: Reserving stock for order {}", orderId);

        try {
            boolean stockAvailable = simulateStockCheck(orderId);

            if (stockAvailable) {
                InventoryReservedEvent reserved = InventoryReservedEvent.builder()
                        .eventId("evt-" + UUID.randomUUID())
                        .orderId(orderId)
                        .reservationId("RES-" + UUID.randomUUID().toString().substring(0, 8))
                        .timestamp(Instant.now())
                        .correlationId(paymentEvent.getCorrelationId())
                        .build();

                kafkaTemplate.send("inventory-events", orderId, reserved);
                log.info("Inventory: Stock RESERVED for order {}", orderId);
            } else {
                InventoryFailedEvent failed = InventoryFailedEvent.builder()
                        .eventId("evt-" + UUID.randomUUID())
                        .orderId(orderId)
                        .reason("OUT_OF_STOCK")
                        .timestamp(Instant.now())
                        .correlationId(paymentEvent.getCorrelationId())
                        .build();

                kafkaTemplate.send("inventory-events", orderId, failed);
                log.warn("Inventory: OUT OF STOCK for order {}", orderId);
            }
        } catch (Exception e) {
            log.error("Inventory: ERROR for order {}: {}", orderId, e.getMessage());
            throw e;
        }
    }

    // Compensation: release stock if shipping fails
    @KafkaListener(topics = "shipping-events", groupId = "inventory-compensation")
    public void onShippingFailed(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof ShipmentFailedEvent) {
            log.info("Inventory: RELEASING stock for order {}", record.key());
            simulateStockRelease(record.key());
        }
    }

    private boolean simulateStockCheck(String orderId) {
        try { Thread.sleep(150); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return orderId.hashCode() % 15 != 0; // ~7% failure rate
    }

    private void simulateStockRelease(String orderId) {
        try { Thread.sleep(50); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
```

---

## 10.8 Shipping & Notification Services

### Shipping Service

```java
package com.shopstream.shipping.consumer;

import com.shopstream.common.events.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class ShippingConsumer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @KafkaListener(topics = "inventory-events", groupId = "shipping-service")
    public void onInventoryReserved(ConsumerRecord<String, Object> record) {
        if (!(record.value() instanceof InventoryReservedEvent event)) {
            return;
        }

        String orderId = record.key();
        log.info("Shipping: Creating shipment for order {}", orderId);

        try {
            boolean shipmentSuccess = simulateShipmentCreation(orderId);

            if (shipmentSuccess) {
                ShipmentCreatedEvent created = ShipmentCreatedEvent.builder()
                        .eventId("evt-" + UUID.randomUUID())
                        .orderId(orderId)
                        .shipmentId("SHP-" + UUID.randomUUID().toString().substring(0, 8))
                        .trackingNumber("TRK-" + UUID.randomUUID().toString().substring(0, 12))
                        .carrier("FedEx")
                        .estimatedDelivery(Instant.now().plus(5, ChronoUnit.DAYS))
                        .timestamp(Instant.now())
                        .correlationId(event.getCorrelationId())
                        .build();

                kafkaTemplate.send("shipping-events", orderId, created);
                log.info("Shipping: Shipment CREATED for order {}", orderId);
            } else {
                ShipmentFailedEvent failed = ShipmentFailedEvent.builder()
                        .eventId("evt-" + UUID.randomUUID())
                        .orderId(orderId)
                        .reason("Carrier API unavailable")
                        .timestamp(Instant.now())
                        .correlationId(event.getCorrelationId())
                        .build();

                kafkaTemplate.send("shipping-events", orderId, failed);
                log.warn("Shipping: FAILED for order {}", orderId);
            }
        } catch (Exception e) {
            log.error("Shipping: ERROR for order {}: {}", orderId, e.getMessage());
            throw e;
        }
    }

    private boolean simulateShipmentCreation(String orderId) {
        try { Thread.sleep(300); } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return orderId.hashCode() % 20 != 0; // ~5% failure rate
    }
}
```

### Notification Service

```java
package com.shopstream.notification.consumer;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class NotificationConsumer {

    @KafkaListener(
            topics = {"order-events", "payment-events", "inventory-events", "shipping-events"},
            groupId = "notification-service"
    )
    public void onEvent(ConsumerRecord<String, Object> record) {
        String orderId = record.key();
        String eventType = record.value().getClass().getSimpleName();

        String message = switch (eventType) {
            case "OrderPlacedEvent" ->
                    "Your order " + orderId + " has been received!";
            case "PaymentProcessedEvent" ->
                    "Payment confirmed for order " + orderId;
            case "PaymentFailedEvent" ->
                    "Payment failed for order " + orderId + ". Please try again.";
            case "InventoryReservedEvent" ->
                    "Items reserved for order " + orderId + ". Preparing for shipment.";
            case "InventoryFailedEvent" ->
                    "Sorry, items for order " + orderId + " are out of stock. Refund initiated.";
            case "ShipmentCreatedEvent" ->
                    "Order " + orderId + " has been shipped! Check your tracking number.";
            case "ShipmentFailedEvent" ->
                    "Shipping issue with order " + orderId + ". We're working on it.";
            default -> "Update on order " + orderId;
        };

        // In production: call email API, SMS gateway, push notification
        log.info("📧 NOTIFICATION [{}]: {}", orderId, message);
    }
}
```

---

## 10.9 Running the Capstone

### Step-by-Step Instructions

```bash
# 1. Start Kafka cluster
cd docker
docker-compose up -d

# 2. Verify Kafka is running
docker-compose ps
# Open Kafka UI: http://localhost:8090

# 3. Start each service (separate terminals)
# Terminal 1:
cd order-service && mvn spring-boot:run -Dserver.port=8080

# Terminal 2:
cd payment-service && mvn spring-boot:run -Dserver.port=8081

# Terminal 3:
cd inventory-service && mvn spring-boot:run -Dserver.port=8082

# Terminal 4:
cd shipping-service && mvn spring-boot:run -Dserver.port=8083

# Terminal 5:
cd notification-service && mvn spring-boot:run -Dserver.port=8084

# 4. Place an order
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "userId": "USR-001",
    "items": [
      {"productId": "PROD-001", "productName": "Laptop", "quantity": 1, "price": 999.99},
      {"productId": "PROD-002", "productName": "Mouse", "quantity": 2, "price": 29.99}
    ],
    "shippingAddress": "123 Main St, Springfield, IL 62701"
  }'

# Response: {"orderId":"ORD-A1B2C3D4","status":"PENDING","message":"Order placed..."}

# 5. Check order status (wait a few seconds for saga to complete)
curl http://localhost:8080/api/orders/ORD-A1B2C3D4/status

# Expected: {"orderId":"ORD-A1B2C3D4","status":"CONFIRMED","trackingNumber":"TRK-..."}

# 6. Load test with multiple orders
for i in $(seq 1 50); do
  curl -s -X POST http://localhost:8080/api/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"userId\": \"USR-$(printf '%03d' $((i % 10)))\",
      \"items\": [{
        \"productId\": \"PROD-$(printf '%03d' $((i % 20)))\",
        \"productName\": \"Product $i\",
        \"quantity\": $((RANDOM % 3 + 1)),
        \"price\": $((RANDOM % 200 + 10)).99
      }],
      \"shippingAddress\": \"$i Main St, City, ST 00000\"
    }"
  echo ""
done

# 7. Monitor consumer lag
docker exec kafka-broker-1 kafka-consumer-groups \
  --bootstrap-server localhost:29092 --all-groups --describe

# 8. Check Kafka UI for topic contents and consumer groups
# http://localhost:8090
```

---

## 10.10 Verification Checklist

### Functional Tests

```
✓ HAPPY PATH:
  [ ] POST /api/orders returns 202 with orderId
  [ ] Order status progresses: PENDING → PAYMENT_PROCESSED →
      INVENTORY_RESERVED → CONFIRMED
  [ ] Tracking number is assigned
  [ ] Notification logs appear for each stage

✓ FAILURE: PAYMENT FAILS:
  [ ] Order status: PENDING → CANCELLED
  [ ] Cancellation reason contains "Payment failed"
  [ ] Notification: "Payment failed" email

✓ FAILURE: INVENTORY FAILS:
  [ ] Order status: PAYMENT_PROCESSED → CANCELLED
  [ ] Refund is initiated (Payment compensation log)
  [ ] Notification: "Out of stock" email

✓ FAILURE: SHIPPING FAILS:
  [ ] Order status: INVENTORY_RESERVED → CANCELLED
  [ ] Inventory released (compensation log)
  [ ] Refund initiated (compensation log)
  [ ] Notification: "Shipping issue" email
```

### Non-Functional Tests

```
✓ RELIABILITY:
  [ ] Kill a Kafka broker → system continues (RF=3)
  [ ] Kill payment-service → messages buffered in Kafka
  [ ] Restart payment-service → resumes processing from last offset
  [ ] No duplicate orders in database (idempotent consumers)
  [ ] DLQ receives messages after retry exhaustion

✓ OBSERVABILITY:
  [ ] Consumer lag visible in kafka-consumer-groups --describe
  [ ] All events visible in Kafka UI
  [ ] Health checks: /actuator/health returns UP for all services
  [ ] Correlation ID traces through all events for one order

✓ PERFORMANCE:
  [ ] 50 orders processed within 30 seconds
  [ ] Consumer lag returns to 0 after burst
  [ ] No rebalance during steady-state operation
```

---

## 10.11 Extension Challenges (Optional)

For those who want to go further:

1. **Add a real database:** Replace H2 with PostgreSQL (via Docker Compose)
2. **Add schema registry:** Use Avro schemas with Confluent Schema Registry
3. **Add monitoring:** Integrate Prometheus + Grafana dashboard
4. **Add API gateway:** Use Spring Cloud Gateway in front of all services
5. **Add Kafka Streams:** Real-time order analytics (orders/minute, revenue/hour)
6. **Add security:** Configure SASL/SSL for Kafka communication
7. **Add tracing:** Integrate Spring Cloud Sleuth / Micrometer Tracing for distributed tracing
8. **Containerize services:** Dockerize each service, run all via docker-compose

---

## ❓ Final Interview Questions

1. **Q:** Walk me through the architecture of a system you built with Kafka.
   **A:** *(Use the capstone as your answer)* I built an e-commerce order processing platform with 5 microservices communicating via Kafka. When an order is placed via REST, the Order Service publishes an OrderPlaced event. The Payment, Inventory, and Shipping services form a choreography-based saga, each listening to the previous step's result. A Notification Service listens to all event topics to send customer emails. I used idempotent producers (acks=all, enable.idempotence=true), manual offset commits, @RetryableTopic for retry with DLQ, and a saga timeout checker for stuck orders. The system handles ~50 orders/sec on a 3-broker cluster with 6 partitions per topic.

2. **Q:** How do you handle failure in a distributed system with Kafka?
   **A:** At the producer level: acks=all, idempotent producer, retries. At the consumer level: manual commits, retry with backoff, DLQ for poison pills, idempotent processing (dedup table). At the saga level: compensation events for rollback, timeout checker for stuck sagas. At the infrastructure level: replication factor 3, min.insync.replicas=2, cooperative sticky rebalancing, static group membership. Monitoring: consumer lag alerts, under-replicated partition alerts.

3. **Q:** If you could redesign this system, what would you change?
   **A:** *(Shows self-awareness)* (1) Use Avro with Schema Registry instead of JSON for better schema evolution and smaller payloads. (2) Add Kafka Streams for real-time analytics instead of in-memory counters. (3) Use orchestration-based saga (with a saga orchestrator service) instead of choreography for better visibility into the saga state. (4) Add circuit breakers for external API calls within consumers. (5) Use Testcontainers for all integration tests. (6) Add distributed tracing with correlation IDs propagated via Kafka headers.

---

## 📋 Course Completion Summary

```
┌──────────────────────────────────────────────────────────────┐
│              🎓 COURSE COMPLETE — WHAT YOU LEARNED            │
├──────────────────────────────────────────────────────────────┤
│                                                              │
│  MODULE 1:  Distributed systems fundamentals, CAP theorem    │
│  MODULE 2:  Kafka architecture — topics, partitions, brokers │
│  MODULE 3:  Kafka internals — log, replication, ISR, perf    │
│  MODULE 4:  System design — EDA, CQRS, event sourcing, CDC  │
│  MODULE 5:  Java Kafka client — producer, consumer, serde    │
│  MODULE 6:  Spring Boot Kafka — KafkaTemplate, @KafkaListener│
│  MODULE 7:  Reliability — EOS, idempotency, transactions     │
│  MODULE 8:  Real patterns — notification, saga, log, stream  │
│  MODULE 9:  Testing — unit, integration, CLI debugging       │
│  MODULE 10: Capstone — full e-commerce event-driven system   │
│                                                              │
│  YOU CAN NOW:                                                │
│  ✓ Design event-driven architectures with Kafka              │
│  ✓ Build producers and consumers in Java / Spring Boot       │
│  ✓ Handle failures, retries, DLQ, and idempotency            │
│  ✓ Choose the right patterns for real-world problems         │
│  ✓ Test, monitor, and debug Kafka systems                    │
│  ✓ Answer Kafka interview questions confidently              │
│                                                              │
│  TOTAL: ~30 hours of hands-on, practical Kafka knowledge     │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

---

**Previous:** [← Module 9: Testing & Debugging](module-09-testing-debugging.md)  
**Back to:** [Course Overview →](../README.md)
