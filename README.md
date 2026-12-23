# Apache Kafka Notes

Introduction, internals, and real application use with Java and Spring Boot.

## Contents

1. [What is Kafka?](#1-what-is-kafka)
2. [Core concepts](#2-core-concepts)
3. [How it works](#3-how-it-works)
4. [Run Kafka locally](#4-run-kafka-locally)
5. [Using Kafka with Spring Boot](#5-using-kafka-with-spring-boot)
6. [Best practices](#6-best-practices)
7. [Interview questions](#7-interview-questions)

## 1. What is Kafka?

Apache Kafka is a distributed event streaming platform. Applications write events to it, and other applications read them, independently and at their own pace. Events are stored on disk and are not deleted when read.

**Without Kafka**, an Order Service calls Payment, Email and Inventory directly. If one is slow or down, the order flow suffers.

**With Kafka**, the Order Service publishes one `OrderCreated` event and each service consumes it on its own.

```mermaid
flowchart LR
    O[Order Service] -->|OrderCreated| K[(Kafka topic: orders)]
    K --> P[Payment Service]
    K --> E[Email Service]
    K --> I[Inventory Service]
```

Common uses: microservice communication, log and metrics pipelines, change data capture, activity tracking and stream processing.

## 2. Core concepts

| Term | Meaning |
|---|---|
| Event (record) | A message with a key, value, timestamp and optional headers |
| Topic | A named stream of events |
| Partition | An ordered, append-only log; a topic is split into partitions |
| Offset | Position of a record within a partition |
| Producer | Writes records to topics |
| Consumer | Reads records from topics |
| Consumer group | Consumers that share the work of reading a topic |
| Broker | A Kafka server; several form a cluster |
| Replica | A copy of a partition; one is the leader, the rest are followers |
| ISR | In-sync replicas: those caught up with the leader |
| KRaft | Kafka's built-in metadata management. It replaced ZooKeeper, which was removed in Kafka 4.0 |

## 3. How it works

**Writing.** The producer picks a partition. Records with the same key go to the same partition (as long as the partition count does not change), so their order is preserved. Ordering is guaranteed only within a partition, never across the whole topic.

```
Topic: orders
  Partition 0:  [0][1][2][3] -->
  Partition 1:  [0][1][2] -->
  Partition 2:  [0][1][2][3][4] -->
```

**Reading.** Consumers pull records and commit offsets to record their progress. In a consumer group, each partition is assigned to only one consumer at a time.

- 3 partitions and 2 consumers: one consumer reads 2 partitions.
- 3 partitions and 4 consumers: one consumer sits idle.
- Two different groups each receive all the records.

When consumers join or leave, partitions are reassigned. This is called a **rebalance**.

**Fault tolerance.** With `replication.factor=3`, `min.insync.replicas=2` and `acks=all`, a write succeeds only when at least 2 replicas have it. If a leader fails, an in-sync follower takes over.

**Retention.** Records are removed by age or size (default age: 7 days). Compacted topics instead keep at least the latest value for each key.

**Delivery guarantees**

| Guarantee | Meaning | Typical cause or setup |
|---|---|---|
| At most once | May lose, no duplicates | Commit offset before processing |
| At least once | No loss, may duplicate | Commit offset after processing |
| Exactly once | Each result applied once, within Kafka | Idempotent producer and transactions |

Exactly-once does not automatically cover external systems such as your database or an email provider.

## 4. Run Kafka locally

Requires Docker.

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:4.1.0

docker exec -it kafka bash
cd /opt/kafka/bin

# Create a topic
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic demo --partitions 3 --replication-factor 1

# Produce (type messages, Ctrl+C to exit)
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic demo

# Consume
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic demo --from-beginning

# Check consumer lag
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
```

## 5. Using Kafka with Spring Boot

This example uses Spring Boot 3.x and Java 17+. An order API publishes an event and a listener processes it.

### Dependencies (`pom.xml`)

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-web</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.kafka</groupId>
    <artifactId>spring-kafka</artifactId>
</dependency>
```

### `application.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      acks: all
    consumer:
      group-id: payment-service
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: com.example.orders
```

### Java code

Each public type goes in its own file under `com.example.orders`. Imports are omitted.

```java
public record OrderEvent(String orderId, String customerId, double amount) {}
```

```java
@Configuration
public class KafkaConfig {

    @Bean
    NewTopic ordersTopic() {
        return TopicBuilder.name("orders").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic ordersDlt() {
        return TopicBuilder.name("orders.DLT").partitions(3).replicas(1).build();
    }

    // Retry 3 times, 2 seconds apart, then move the record to the dead letter topic
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(2000L, 3));
    }
}
```

```java
@RestController
@RequestMapping("/orders")
public class OrderController {

    private final KafkaTemplate<String, OrderEvent> kafka;

    public OrderController(KafkaTemplate<String, OrderEvent> kafka) {
        this.kafka = kafka;
    }

    @PostMapping
    public ResponseEntity<String> create(@RequestBody OrderEvent order) {
        // Key = orderId, so all events for one order stay in order
        kafka.send("orders", order.orderId(), order)
             .whenComplete((result, ex) -> {
                 if (ex != null) {
                     System.err.println("Publish failed: " + ex.getMessage());
                 }
             });
        return ResponseEntity.accepted().body("Order received");
    }
}
```

```java
@Component
public class PaymentListener {

    @KafkaListener(topics = "orders")
    public void onOrder(OrderEvent order) {
        if (order.amount() <= 0) {
            throw new IllegalArgumentException("Invalid amount");
        }
        System.out.println("Processing payment for " + order.orderId());
    }
}
```

### Try it

```bash
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"orderId":"101","customerId":"C1","amount":499.0}'
```

Send `"amount": 0` to see the retries and the record arriving in `orders.DLT`.

## 6. Best practices

- **Make consumers idempotent.** Duplicates happen, so track processed IDs or use unique database constraints.
- **Choose keys carefully.** A very frequent key overloads one partition.
- **Plan partition count early.** You can add partitions but not remove them, and adding changes key mapping.
- **Monitor consumer lag.** Growing lag means consumers are falling behind.
- **Handle bad messages.** Wrap deserializers in `ErrorHandlingDeserializer` so an unreadable record cannot block a partition.
- **Use the outbox pattern** when a database update and an event must not get out of sync.
- **Version your event schemas.** A schema registry with Avro or Protobuf helps.

## 7. Interview questions

**How does Kafka guarantee ordering?** Only within a partition. Use the same key for related events.

**What happens if there are more consumers than partitions?** The extra consumers in that group stay idle.

**Kafka vs a traditional queue like RabbitMQ?** Kafka keeps records after consumption and allows replay. Classic RabbitMQ queues remove messages once acknowledged and offer flexible routing.

**Why is Kafka fast?** Sequential disk writes, batching, compression, the OS page cache, zero-copy transfer and partition parallelism.

## References

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka](https://docs.spring.io/spring-kafka/reference/)

