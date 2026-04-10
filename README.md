# Apache Kafka Mastery: From Distributed Systems to Production Microservices

## 🎓 Course Overview

A **30-hour, deeply structured, hands-on course** teaching Apache Kafka from scratch to advanced level, with a strong focus on distributed systems thinking, real-world system design, and Kafka integration with Java + Spring Boot microservices.

### Student Profile
- **Background:** Java + Spring Boot developer
- **Goal:** Master Kafka for real-world backend & microservices systems
- **Learning style:** Practical, project-driven, with clear mental models

### Course Objectives
By the end of this course, you will:
- Understand how Kafka works internally (brokers, partitions, offsets, replication)
- Understand *why* Kafka is used in distributed systems
- Design event-driven architectures using Kafka
- Build Spring Boot microservices integrated with Kafka
- Handle real-world concerns: retries, failures, scaling, ordering, idempotency
- Understand trade-offs vs REST, DB, queues
- Be able to explain Kafka in system design interviews

---

## 📚 Module Index

| # | Module | Duration | File |
|---|--------|----------|------|
| 1 | Foundations of Distributed Systems | ~3 hrs | [Module 01](modules/module-01-distributed-systems-foundations.md) |
| 2 | Kafka Fundamentals | ~3.5 hrs | [Module 02](modules/module-02-kafka-fundamentals.md) |
| 3 | Kafka Internals (Deep Dive) | ~3.5 hrs | [Module 03](modules/module-03-kafka-internals.md) |
| 4 | Kafka in System Design | ~3 hrs | [Module 04](modules/module-04-kafka-system-design.md) |
| 5 | Kafka with Java (Core APIs) | ~3 hrs | [Module 05](modules/module-05-kafka-java-core.md) |
| 6 | Kafka with Spring Boot | ~3.5 hrs | [Module 06](modules/module-06-kafka-spring-boot.md) |
| 7 | Reliability & Scalability | ~3 hrs | [Module 07](modules/module-07-reliability-scalability.md) |
| 8 | Real-World Patterns | ~3 hrs | [Module 08](modules/module-08-real-world-patterns.md) |
| 9 | Testing & Debugging | ~2.5 hrs | [Module 09](modules/module-09-testing-debugging.md) |
| 10 | Capstone Project | ~3 hrs | [Module 10](modules/module-10-capstone-project.md) |
| A | **Appendix:** ZooKeeper Deep Dive | ~2 hrs | [Appendix A](modules/appendix-a-zookeeper-deep-dive.md) |

**Total: ~30 hours + appendices**

---

## 🛠 Prerequisites

- Java 17+ installed
- Maven or Gradle
- Docker & Docker Compose
- IDE (IntelliJ IDEA recommended)
- Basic Spring Boot knowledge
- Terminal / command-line familiarity

---

## 📂 Repository Structure

```
apache-kafka/
├── README.md                          # This file
├── modules/                           # Course content (10 modules)
│   ├── module-01-distributed-systems-foundations.md
│   ├── module-02-kafka-fundamentals.md
│   ├── module-03-kafka-internals.md
│   ├── module-04-kafka-system-design.md
│   ├── module-05-kafka-java-core.md
│   ├── module-06-kafka-spring-boot.md
│   ├── module-07-reliability-scalability.md
│   ├── module-08-real-world-patterns.md
│   ├── module-09-testing-debugging.md
│   ├── module-10-capstone-project.md
│   └── appendix-a-zookeeper-deep-dive.md
├── exercises/                         # Hands-on exercises per module
├── projects/                          # Mini projects & capstone
│   ├── kafka-java-core/
│   ├── kafka-spring-boot/
│   └── capstone-ecommerce/
│       ├── order-service/
│       ├── payment-service/
│       ├── notification-service/
│       └── docker-compose.yml
└── docker/                            # Docker setup for local Kafka
    └── docker-compose.yml
```

---

## 🚀 Quick Start

```bash
# 1. Clone this repo
# 2. Start local Kafka
cd docker
docker-compose up -d

# 3. Follow Module 1 onwards
```

---

## 📈 Learning Path

```
Module 1 ──► Module 2 ──► Module 3 ──► Module 4
  (WHY)       (WHAT)      (HOW)       (WHERE)
                │
                ▼
Module 5 ──► Module 6 ──► Module 7
 (CODE)     (SPRING)    (PRODUCTION)
                │
                ▼
Module 8 ──► Module 9 ──► Module 10
(PATTERNS)  (TEST/DEBUG)  (CAPSTONE)
```

Each module builds on the previous. Do not skip modules unless you're already confident in the material.
