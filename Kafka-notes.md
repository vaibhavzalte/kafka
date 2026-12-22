# Kafka Mastery Notes
## Beginner to Advanced | Architecture | Spring Boot | Production

**Practical project:** Order Service → Kafka → Inventory Service + Notification Service.

**Modern Kafka:** Kafka 4.x uses KRaft. ZooKeeper mode was removed in Kafka 4.0. We will learn ZooKeeper as historical knowledge, but use KRaft for modern Kafka development.

---

# Learning Roadmap

This course follows this order:

1. Messaging fundamentals
2. Introduction to Apache Kafka
3. Kafka architecture
4. Topics, partitions and offsets
5. Kafka storage architecture
6. Replication, leaders and ISR
7. KRaft architecture
8. Producer internals
9. Consumer internals
10. Consumer groups and rebalancing
11. Delivery semantics
12. Retry and Dead Letter Topics
13. Spring Boot practical implementation
14. Transactional Outbox and CDC
15. Serialization and Schema Registry
16. Kafka Connect
17. Kafka Streams
18. Kafka transactions and exactly-once
19. Security and monitoring
20. Production architecture and troubleshooting

For every concept, understand:

- What is it?
- Why do we need it?
- How does it work internally?
- What happens when something fails?
- How do we solve that failure?

---

# 1. Messaging Fundamentals

## 1.1 What is messaging?

Messaging is a communication mechanism in which applications exchange information through messages.

For example, when a customer places an order, the Order Service needs to communicate with other services.

It might need to:

- Reserve product inventory.
- Send an order confirmation.
- Generate an invoice.
- Update analytics.

One way is to call every service directly using REST APIs. Another way is to publish an event to a messaging system.

## 1.2 Synchronous communication

In synchronous communication, one service sends a request to another service and waits for a response.

Example: REST API communication.

```mermaid
sequenceDiagram
    participant Client
    participant Order as Order Service
    participant Inventory as Inventory Service

    Client->>Order: Create order
    Order->>Inventory: Check stock
    Inventory-->>Order: Stock available
    Order-->>Client: Order created
```

**Advantages:**
- Simple request-response model.
- Immediate response.
- Easy to understand and debug initially.

**Disadvantages:**
- Services become more dependent on each other.
- If Inventory Service is unavailable, Order Service may fail.
- Multiple synchronous calls increase response time.
- Failures can propagate across services.

## 1.3 Asynchronous communication

In asynchronous communication, the sender sends a message and does not wait for the receiver to complete its processing.

A message broker can store the message and make it available to consumers.

```mermaid
flowchart LR
    O[Order Service] -->|Publish event| K[(Message Broker)]
    K --> I[Inventory Service]
    K --> N[Notification Service]
```

**Advantages:**
- Loose coupling.
- Services can process messages independently.
- Consumers can process messages later.
- Messages can be retained and replayed, depending on the broker.

**Disadvantages:**
- More complex debugging.
- Duplicate processing must be considered.
- Data may become eventually consistent.
- Requires monitoring and failure-handling strategies.

## 1.4 Queue vs Publish/Subscribe

### Message Queue

In a traditional competing-consumer queue, multiple workers share messages. Normally, one worker receives a particular message.

```mermaid
flowchart TD
    P[Producer] --> Q[(Message Queue)]
    Q --> W1[Worker 1]
    Q --> W2[Worker 2]
    Q --> W3[Worker 3]
```

### Publish/Subscribe

In a publish/subscribe model, multiple independent subscribers can receive the same publication.

```mermaid
flowchart TD
    P[Publisher] --> T[(Topic)]
    T --> S1[Subscriber 1]
    T --> S2[Subscriber 2]
    T --> S3[Subscriber 3]
```

Kafka supports both types of consumption patterns through consumer groups.

- Consumers in the same traditional consumer group share partitions.
- Different consumer groups independently consume the topic.

## 1.5 Command vs Event

**Command:** Requests that something should happen.

Example: `ReserveInventory`.

**Event:** Describes something that has already happened.

Example: `OrderCreated`.

An event is usually named in the past tense because it represents a fact.

---

# 2. Introduction to Apache Kafka

## 2.1 What is Apache Kafka?

Apache Kafka is a distributed event streaming platform used to publish, store, read and process streams of records.

It is commonly used for:

- Microservices communication.
- Event-driven architecture.
- Real-time data pipelines.
- Log aggregation.
- Activity tracking.
- Data integration.
- Stream processing.

Kafka is not simply a traditional message queue. It stores records in partitioned logs and allows multiple consumer groups to read those records independently.

## 2.2 Real-world example

Imagine an e-commerce application.

A customer places an order.

The Order Service publishes an `OrderCreated` event to Kafka.

Inventory Service receives the event and reserves stock.

Notification Service receives the same event and sends an email.

```mermaid
flowchart TD
    C[Customer] --> O[Order Service]
    O -->|OrderCreated event| K[(Kafka)]
    K --> I[Inventory Service]
    K --> N[Notification Service]
    I --> ID[(Inventory Database)]
    N --> E[Email Service]
```

The Order Service does not need to know how Inventory or Notification processes the event.

## 2.3 Why Kafka?

Suppose we have 10 microservices.

If every service directly calls other services, the communication architecture can become complicated.

Kafka provides a common event platform.

A producer publishes an event, and interested consumers subscribe to it.

Benefits:

1. Loose coupling.
2. Independent consumer scaling.
3. Durable event storage.
4. Replay capability while records are retained.
5. High-throughput data processing.
6. Multiple independent consumers.

**Important:** Publishing an event does not mean that every consumer has completed its business operation.

---

# 3. Kafka Architecture

## 3.1 Important Kafka components

| Component | Explanation |
|---|---|
| Kafka Cluster | Group of Kafka nodes |
| Broker | Kafka server |
| Topic | Named stream of records |
| Partition | Ordered log inside a topic |
| Record | Message containing key and value |
| Offset | Position of a record inside a partition |
| Producer | Application that publishes records |
| Consumer | Application that reads records |
| Consumer Group | Group of consumers sharing partitions |
| Leader | Replica responsible for normal partition reads and writes |
| Follower | Replica that copies data from the leader |
| ISR | In-sync replicas |

## 3.2 Kafka Cluster and Brokers

A Kafka cluster consists of one or more brokers.

Each broker is a Kafka server responsible for storing partition replicas and serving producer and consumer requests.

```mermaid
flowchart TB
    P[Producer] --> C[Kafka Cluster]

    subgraph C[Kafka Cluster]
        B1[Broker 1]
        B2[Broker 2]
        B3[Broker 3]
    end

    B1 <--> B2
    B2 <--> B3
    B3 <--> B1

    C --> CON[Consumers]
```

A development environment may use one broker. Production clusters normally use multiple brokers for availability and capacity.

## 3.3 What is a Topic?

A topic is a named category or stream in Kafka where records are stored.

Examples:

- `orders.created`
- `orders.cancelled`
- `payments.completed`
- `inventory.updated`

A topic is divided into partitions.

## 3.4 What is a Partition?

A partition is an ordered log of records.

Partitions allow Kafka to distribute data across brokers and support parallel processing.

```mermaid
flowchart TD
    T[Topic: orders.created]

    T --> P0[Partition 0]
    T --> P1[Partition 1]
    T --> P2[Partition 2]

    P0 --> A[Order A]
    P0 --> D[Order D]

    P1 --> B[Order B]
    P1 --> E[Order E]

    P2 --> C[Order C]
    P2 --> F[Order F]
```

Each partition is an independent ordered log.

## 3.5 What is an Offset?

An offset is the position number assigned to a record inside a partition.

Example:

```mermaid
flowchart LR
    subgraph P0[Partition 0]
        A["Offset 0"]
        B["Offset 1"]
        C["Offset 2"]
        D["Offset 3"]
    end
```

Important points:

- Offsets are partition-specific.
- Offset 2 in Partition 0 is different from Offset 2 in Partition 1.
- Kafka consumers use offsets to track their reading progress.
- Committing an offset does not delete a record.

## 3.6 Does Kafka guarantee ordering?

Kafka guarantees ordering within a partition.

It does not guarantee a total order across all partitions of a topic.

Example:

If all events for a particular order need to be processed in order, use `orderId` as the record key.

Records with the same key are normally routed to the same partition under a stable partitioning configuration.

## 3.7 What is a Kafka Record?

A Kafka record can contain:

- Key
- Value
- Timestamp
- Headers

Example:

```json
{
  "key": "101",
  "value": {
    "orderId": 101,
    "customerId": 501,
    "productId": 1001,
    "quantity": 2
  },
  "headers": {
    "eventType": "OrderCreated"
  }
}
```

Kafka stores serialized bytes. It does not need to understand the business meaning of the JSON payload.

---

# 4. Kafka Storage Architecture

## 4.1 How does Kafka store messages?

Kafka stores records in partition logs.

Records are appended to the log. Consumers read records using offsets.

```mermaid
flowchart LR
    P[Partition] --> S1[Segment 000]
    P --> S2[Segment 001]
    P --> S3[Active Segment]
    S1 --> I1[Index]
    S2 --> I2[Index]
    S3 --> I3[Index]
```

Kafka divides partition logs into segment files and uses indexes to locate offsets and timestamps efficiently.

## 4.2 What is Retention?

Retention determines how long or how much data Kafka keeps.

Common retention policies:

- Time-based retention.
- Size-based retention.

For example, a topic may retain records for seven days.

Important: Kafka does not normally delete a record simply because a consumer has read it.

Retention is independent of consumer progress.

## 4.3 What is Log Compaction?

Log compaction keeps the latest known value for each key over time, subject to cleanup rules.

Example:

```text
Key: 101, Value: Order Created
Key: 102, Value: Order Created
Key: 101, Value: Order Updated
Key: 103, Value: Order Created
```

After compaction, the older value for key 101 can be removed, while the latest value remains.

Useful for state and changelog topics.

## 4.4 What is a Tombstone?

A tombstone is a record with a key and a null value.

In a compacted topic, it indicates deletion of the key's previous value.

---

# 5. Replication, Leader, Follower and ISR

## 5.1 What is Replication?

Replication means maintaining multiple copies of a partition on different brokers.

It improves availability and durability.

Example: Replication Factor = 3.

```mermaid
flowchart TD
    P[Producer] --> L["Broker 1: Leader"]
    L --> F1["Broker 2: Follower"]
    L --> F2["Broker 3: Follower"]
```

The leader handles normal writes. Followers replicate records from the leader.

## 5.2 What is Replication Factor?

Replication factor defines the number of replicas configured for a partition.

Example:

`replication.factor=3`

Means three replicas are configured.

It does not mean every write is always acknowledged by all three replicas.

## 5.3 What is ISR?

ISR means In-Sync Replicas.

These are replicas considered sufficiently caught up with the leader according to Kafka's replication rules.

ISR membership can change as replicas fall behind or catch up.

## 5.4 What is `acks`?

The producer acknowledgement configuration controls how many broker acknowledgements the producer waits for.

| Setting | Meaning |
|---|---|
| `acks=0` | Producer does not wait for broker acknowledgement |
| `acks=1` | Leader acknowledges after its local append |
| `acks=all` | Waits for acknowledgement from current ISR, subject to minimum ISR requirements |

`acks=all` should be considered together with `min.insync.replicas`.

Example:

```properties
replication.factor=3
min.insync.replicas=2
```

This allows Kafka to reject writes if the required minimum number of in-sync replicas is unavailable.

Replication is not the same as backup. Replicas can also replicate accidental deletion or corruption.

---

# 6. KRaft Architecture

## 6.1 What is KRaft?

KRaft is Kafka's Raft-based metadata quorum architecture.

Kafka 4.0 removed ZooKeeper mode. Kafka 4.x runs with KRaft.

KRaft manages Kafka cluster metadata through a controller quorum and a metadata log.

## 6.2 Why was KRaft introduced?

Older Kafka deployments used ZooKeeper for metadata and controller coordination.

KRaft brings metadata management into Kafka's own architecture and removes the separate ZooKeeper dependency.

## 6.3 Control Plane vs Data Plane

**Control plane:**
- Cluster metadata.
- Broker membership.
- Topic and partition metadata.
- Leadership and coordination.

**Data plane:**
- Producing records.
- Consuming records.
- Partition data replication.

```mermaid
flowchart TB
    subgraph CP["Control Plane"]
        C1[Controller 1]
        C2[Controller 2]
        C3[Controller 3]
        C1 <--> C2
        C2 <--> C3
    end

    subgraph DP["Data Plane"]
        B1[Broker 1]
        B2[Broker 2]
        B3[Broker 3]
    end

    CP -->|Cluster metadata| DP
```

The controller quorum manages metadata. It is not a second copy of every user record.

## 6.4 What is a Quorum?

A quorum requires a majority of voters.

For example:

| Voters | Majority needed |
|---|---:|
| 1 | 1 |
| 3 | 2 |
| 5 | 3 |

With three controller voters, two are required to form a majority.

## 6.5 ZooKeeper vs KRaft

| ZooKeeper architecture | KRaft architecture |
|---|---|
| Uses external ZooKeeper | Uses Kafka controller quorum |
| Older Kafka architecture | Modern Kafka architecture |
| Separate coordination dependency | Metadata quorum managed within Kafka |
| Relevant for legacy deployments | Required architecture in Kafka 4.x |

Learn ZooKeeper for historical understanding and migration discussions, but use KRaft for new Kafka 4.x deployments.

---

# 7. Kafka Producer Internals

## 7.1 What is a Producer?

A producer is an application that publishes records to Kafka topics.

Example: Order Service publishes an `OrderCreated` event.

## 7.2 What happens internally when a producer sends a record?

```mermaid
flowchart TD
    A[Application creates record]
    A --> S[Serializer]
    S --> P[Partitioner]
    P --> AC[Producer Accumulator]
    AC --> B[Batch records]
    B --> ST[Sender Thread]
    ST --> BR[Partition Leader Broker]
    BR --> ACK[Broker Acknowledgement]
    ACK --> R[Future or Callback]
```

Steps:

1. Application creates a record.
2. Serializer converts key and value into bytes.
3. Partitioner chooses the destination partition.
4. Producer accumulator buffers records.
5. Records are grouped into batches.
6. Sender thread sends batches to brokers.
7. Broker appends the records.
8. Broker responds according to acknowledgement configuration.

## 7.3 Important Producer Configurations

| Configuration | Purpose |
|---|---|
| `bootstrap.servers` | Initial broker addresses |
| `key.serializer` | Key serialization |
| `value.serializer` | Value serialization |
| `acks` | Acknowledgement level |
| `enable.idempotence` | Idempotent producer behaviour |
| `retries` | Retry behaviour |
| `delivery.timeout.ms` | Delivery completion timeout |
| `linger.ms` | Wait briefly to accumulate records |
| `batch.size` | Target batch size |
| `compression.type` | Compression algorithm |

## 7.4 What is Batching?

Kafka can group multiple records into a batch before sending them.

This improves network efficiency and throughput.

`batch.size` controls the target batch size.

`linger.ms` controls how long the producer can wait to accumulate records before sending a batch.

## 7.5 What is an Idempotent Producer?

Idempotent producer support prevents duplicate records caused by certain retry scenarios within Kafka's producer protocol.

It does not deduplicate separate business requests that represent the same order.

---

# 8. Kafka Consumer Internals

## 8.1 What is a Consumer?

A consumer is an application that reads records from Kafka topics.

Kafka consumers use a pull model. They poll brokers for records.

## 8.2 What is Polling?

The consumer sends fetch requests to Kafka brokers to retrieve records.

The application processes the returned records.

## 8.3 Position vs Committed Offset

**Current position:** Where the consumer will read next in its current process.

**Committed offset:** Durable progress stored for the consumer group.

A committed offset allows a consumer to resume after restart or rebalance.

## 8.4 Auto Commit vs Manual Commit

Auto commit can commit offsets automatically.

Manual commit gives the application more control over when offsets are committed.

For reliable processing, commit timing must be coordinated with successful business processing.

## 8.5 What is `auto.offset.reset`?

It is used when no valid committed offset exists or when the committed offset is no longer available.

Common values:

| Value | Meaning |
|---|---|
| `earliest` | Read from earliest available offset |
| `latest` | Read from latest position |
| `none` | Throw an error if no valid offset exists |

It does not normally override an existing valid committed offset.

---

# 9. Consumer Groups and Rebalancing

## 9.1 What is a Consumer Group?

A consumer group is a group of consumers that cooperate to consume a topic's partitions.

Consumers with the same group ID share partitions.

```mermaid
flowchart TD
    T[(Topic: 4 partitions)]
    T --> P0[P0]
    T --> P1[P1]
    T --> P2[P2]
    T --> P3[P3]

    P0 --> C1[Consumer 1]
    P1 --> C1
    P2 --> C2[Consumer 2]
    P3 --> C2
```

In a traditional consumer group, one partition is assigned to one consumer at a time.

## 9.2 What happens when consumers exceed partitions?

Suppose a topic has four partitions and a consumer group has six consumers.

At most four consumers can actively own a partition of that topic at a time. At least two consumers may be idle for that topic.

## 9.3 Different Consumer Groups

Different consumer groups independently consume the same topic.

```mermaid
flowchart TD
    T[(orders.created)]
    T --> G1[Inventory Group]
    T --> G2[Notification Group]
    G1 --> I[Inventory Consumer]
    G2 --> N[Notification Consumer]
```

This is how Inventory and Notification can both receive the same event.

## 9.4 What is Rebalancing?

Rebalancing means redistributing partition assignments among consumers in a group.

It can happen when:

- A consumer joins.
- A consumer leaves.
- A consumer crashes.
- A consumer fails to poll within configured limits.
- Topic subscriptions change.

## 9.5 How to reduce unnecessary rebalancing?

- Keep the poll loop responsive.
- Configure `max.poll.interval.ms` appropriately.
- Configure `max.poll.records` for realistic processing batches.
- Avoid unnecessary consumer restarts.
- Investigate repeated consumer crashes.

Kafka's newer consumer group protocol and share groups are version-sensitive. Check exact broker and client compatibility before adopting them.

---

# 10. Delivery Semantics

## 10.1 At-most-once

A record is processed zero or one time.

Loss is possible.

## 10.2 At-least-once

A record is processed one or more times.

Duplicates are possible.

Example:

1. Consumer reads an event.
2. Consumer updates the database.
3. Consumer crashes before committing the offset.
4. Consumer restarts.
5. Kafka delivers the event again.

The database update may happen twice.

## 10.3 Exactly-once

Exactly-once means the defined processing outcome is coordinated to avoid duplicate effects within a supported scope.

Kafka transactions can support exactly-once processing for Kafka-to-Kafka workflows when configured correctly.

They do not automatically make external database updates, email sending or payment API calls exactly once.

---

# 11. Idempotency

## 11.1 What is Idempotency?

An operation is idempotent when repeating it produces the same business outcome as performing it once.

Example:

If an event is delivered twice, Inventory Service should not reserve stock twice.

## 11.2 Idempotent Consumer Design

Use a unique `eventId`.

Store processed event IDs in a database table with a unique constraint.

```mermaid
flowchart TD
    E[Kafka Event] --> C{eventId already processed?}
    C -->|Yes| S[Skip duplicate]
    C -->|No| TX[Database transaction]
    TX --> U[Update business data]
    TX --> I[Insert eventId]
    U --> COMMIT[Commit transaction]
    I --> COMMIT
    COMMIT --> O[Commit Kafka offset]
```

The business update and inbox record should be committed in the same database transaction.

---

# 12. Retry and Dead Letter Topic

## 12.1 What is Retry?

Retry means attempting to process a failed record again.

Useful for temporary failures such as:

- Temporary database connection failure.
- Network interruption.
- Temporary downstream service unavailability.

Permanent validation errors should not be retried forever.

## 12.2 What is a Dead Letter Topic?

A Dead Letter Topic (DLT) stores records that failed after the configured retry process.

```mermaid
flowchart TD
    K[Kafka Record] --> C[Consumer]
    C -->|Success| S[Complete]
    C -->|Failure| R[Retry with Backoff]
    R -->|Success| S
    R -->|Retries exhausted| D[(Dead Letter Topic)]
    D --> M[Monitor and Investigate]
```

A DLT needs monitoring, ownership, error details and a safe replay process.

Moving a failed record to another topic can affect ordering. Consider this when strict per-key order is required.

---

# 13. Practical Spring Boot Kafka Project

## 13.1 Project Architecture

We will use three services:

1. Order Service
2. Inventory Service
3. Notification Service

Topic: `orders.created`

Producer: Order Service

Consumers: Inventory Service and Notification Service

Consumer groups:

- `inventory-group`
- `notification-group`

```mermaid
flowchart LR
    API[POST /orders] --> O[Order Service]
    O -->|OrderCreated| K[(orders.created)]
    K -->|inventory-group| I[Inventory Service]
    K -->|notification-group| N[Notification Service]
    I --> DB1[(Inventory DB)]
    N --> EXT[Email/SMS Provider]
```

## 13.2 Event Class

Prefer `BigDecimal` for money instead of `Double`.

```java
public record OrderCreatedEvent(
    String eventId,
    String eventType,
    int eventVersion,
    Long orderId,
    Long customerId,
    Long productId,
    Integer quantity,
    BigDecimal price,
    Instant occurredAt
) {}
```

## 13.3 Producer

```java
@Service
@RequiredArgsConstructor
public class OrderEventPublisher {

    private final KafkaTemplate<String, OrderCreatedEvent> kafkaTemplate;

    public CompletableFuture<?> publish(OrderCreatedEvent event) {

        return kafkaTemplate.send(
            "orders.created",
            event.orderId().toString(),
            event
        );
    }
}
```

The exact future type can vary with Spring Kafka versions.

Handle the asynchronous result and log failures.

A successful producer acknowledgement does not mean downstream consumers have completed their work.

## 13.4 Inventory Consumer

```java
@Component
public class InventoryEventConsumer {

    @KafkaListener(
        topics = "orders.created",
        groupId = "inventory-group"
    )
    public void handle(OrderCreatedEvent event) {

        System.out.println("Inventory received: " + event);

        // Validate event.
        // Check eventId for duplicates.
        // Reserve stock.
    }
}
```

## 13.5 Notification Consumer

```java
@Component
public class NotificationEventConsumer {

    @KafkaListener(
        topics = "orders.created",
        groupId = "notification-group"
    )
    public void handle(OrderCreatedEvent event) {

        System.out.println("Notification received: " + event);

        // Send order confirmation.
    }
}
```

## 13.6 Practical Exercises

1. Start Kafka in KRaft mode.
2. Create the `orders.created` topic.
3. Start Order Service.
4. Start Inventory Service.
5. Start Notification Service.
6. Create an order using REST.
7. Check the record in Kafka UI.
8. Stop Notification Service.
9. Publish another order.
10. Start Notification Service again and observe it consume the pending event.
11. Change the consumer group ID and observe independent progress.
12. Force a consumer failure and test retry behaviour.

---

# 14. Database Dual-Write Problem

Suppose Order Service performs two operations:

1. Save order in PostgreSQL.
2. Publish event to Kafka.

These operations are not automatically one atomic transaction.

Possible failures:

- Database succeeds, Kafka fails.
- Kafka succeeds, database rolls back.

This is called the dual-write problem.

## 14.1 Transactional Outbox Pattern

Save the order and event information in the same database transaction.

```mermaid
flowchart TD
    API[Create Order] --> TX[Database Transaction]
    TX --> O[(Orders Table)]
    TX --> OUT[(Outbox Table)]
    OUT --> R[Outbox Relay / CDC]
    R --> K[(Kafka)]
    K --> C[Consumers]
```

Steps:

1. Insert the order.
2. Insert an outbox record.
3. Commit the transaction.
4. A relay publishes the outbox event to Kafka.
5. Consumers process the event.

The relay may publish an event more than once, so consumers still need idempotency.

## 14.2 What is CDC?

CDC means Change Data Capture.

It captures database changes from a transaction log and forwards them to other systems.

Debezium is a widely used CDC platform, commonly deployed with Kafka Connect.

---

# 15. Serialization and Schema Registry

## 15.1 What is Serialization?

Kafka stores bytes.

Serialization converts an application object into bytes.

Deserialization converts bytes back into an application object.

Common formats:

- JSON
- Avro
- Protobuf
- JSON Schema

## 15.2 What is Schema Registry?

Schema Registry stores and versions schemas and helps producers and consumers validate compatibility.

It is a separate service, not a Kafka broker.

## 15.3 Compatibility Types

| Type | Meaning |
|---|---|
| Backward | New schema can read data written using the previous schema |
| Forward | Previous schema can read data written using the new schema |
| Full | Both backward and forward compatibility |

Exact compatibility rules depend on the registry implementation and policy.

---

# 16. Kafka Connect

Kafka Connect is a framework for moving data between Kafka and external systems.

## 16.1 Source Connector

Reads data from an external system and writes it to Kafka.

Example: Database → Kafka.

## 16.2 Sink Connector

Reads records from Kafka and writes them to an external system.

Example: Kafka → Search Engine.

```mermaid
flowchart LR
    DB[(Database)] -->|Source Connector| K[(Kafka)]
    K -->|Sink Connector| S[(Search Engine)]
    K -->|Sink Connector| D[(Data Warehouse)]
```

## 16.3 Connect vs Streams

Kafka Connect moves data between systems.

Kafka Streams processes and transforms streams.

---

# 17. Kafka Streams

Kafka Streams is a Java library for building applications that process records from Kafka topics.

## 17.1 Stateless Operations

Examples:

- `filter`
- `map`
- `mapValues`
- `selectKey`

These transform records without remembering previous records.

## 17.2 Stateful Operations

Examples:

- `count`
- `aggregate`
- `join`
- Windowed aggregation

Stateful processing uses state stores. Kafka Streams can back up state through changelog topics and restore it after failures.

## 17.3 Event Time vs Processing Time

Event time: when the event happened in the business domain.

Processing time: when the application processed the event.

## 17.4 Window Types

- Tumbling: fixed, non-overlapping windows.
- Hopping: fixed, overlapping windows.
- Session: groups activity separated by inactivity gaps.

---

# 18. Kafka Transactions and Exactly-Once

Kafka transactions allow a producer to write records to multiple Kafka partitions/topics atomically from Kafka's perspective.

They can also coordinate consumed offsets with produced records in a consume-transform-produce workflow.

Consumers using:

```properties
isolation.level=read_committed
```

do not return aborted transactional records.

**Important:** Kafka exactly-once semantics have a scope. They do not automatically guarantee exactly-once effects in an unrelated database, payment gateway or email provider.

For external systems, use idempotency keys, unique event IDs, inbox/outbox patterns or destination-specific transaction mechanisms.

---

# 19. Kafka Security

Important security concepts:

1. Authentication.
2. Authorization.
3. Encryption in transit.
4. Encryption at rest.
5. Secret management.

Kafka deployments commonly use SASL mechanisms and ACLs or role-based controls depending on the environment and distribution.

Use least privilege. A service should only access the topics and operations it requires.

---

# 20. Kafka Monitoring and Performance

## 20.1 Important Metrics

- Consumer lag.
- Under-replicated partitions.
- Offline partitions.
- Broker request latency.
- Producer error rate.
- Consumer processing rate.
- Disk usage.
- Network throughput.
- ISR shrink and expand events.
- Rebalance frequency.

## 20.2 What is Consumer Lag?

Consumer lag indicates how far behind a consumer group is relative to the available records.

If records are arriving faster than consumers can process them, lag can increase.

```mermaid
flowchart TD
    L[Lag Increasing] --> Q{Which partitions?}
    Q -->|One partition| H[Check hot key or stuck record]
    Q -->|Many partitions| C[Check consumer capacity]
    H --> D[Inspect logs and processing time]
    C --> B[Check CPU, DB and network]
    D --> F[Fix bottleneck]
    B --> F
```

Lag does not automatically mean the service is broken. Check whether it is growing and identify the bottleneck.

## 20.3 Performance Tuning

1. Establish a baseline.
2. Inspect partition distribution.
3. Check producer batching.
4. Check compression.
5. Check consumer processing time.
6. Check broker CPU, disk and network.
7. Change one setting at a time.
8. Measure the result.

---

# 21. Kafka Alternatives

| Technology | Common use |
|---|---|
| RabbitMQ | Routing, work queues and traditional messaging |
| NATS JetStream | Lightweight messaging with persistence |
| Apache Pulsar | Distributed messaging and streaming |
| Redpanda | Kafka API-compatible streaming platform |
| AWS Kinesis | Managed cloud streaming |
| Google Pub/Sub | Managed messaging |
| Azure Event Hubs | Managed event ingestion |

There is no universal winner.

Compare throughput, latency, ordering, retention, replay, routing, operations, ecosystem and cost.

---

# 22. Troubleshooting

| Problem | What to check |
|---|---|
| Producer sends no records | Topic, bootstrap servers, serializers, ACLs and broker health |
| Consumer receives nothing | Group ID, topic subscription, offsets and reset policy |
| Duplicate processing | Offset commit timing, retries and idempotency |
| Rebalance loop | Poll interval, consumer crashes and processing time |
| Increasing lag | Input rate, consumer capacity and hot partitions |
| Serialization error | Producer/consumer types and schema compatibility |
| Under-replicated partitions | Broker health, network, disk and replica progress |

## Debugging checklist

1. Did the producer receive an acknowledgement?
2. Does the record exist in the expected topic?
3. Is the consumer subscribed to the correct topic?
4. Is the group ID correct?
5. What is the committed offset?
6. Is the consumer failing repeatedly?
7. Is the record in a retry or dead-letter topic?
8. Is a downstream database or API unavailable?

---

# 23. Capstone Project

Build an event-driven order platform.

## Phase 1: Basic Messaging

- Start Kafka in KRaft mode.
- Create `orders.created`.
- Publish from Order Service.
- Consume from Inventory and Notification.

## Phase 2: Reliability

- Add event IDs.
- Add idempotent consumers.
- Add retries and DLT.
- Test duplicate delivery.

## Phase 3: Data Consistency

- Add transactional outbox.
- Add relay or CDC.
- Demonstrate dual-write failures.

## Phase 4: Event Contracts

- Add event version.
- Add Schema Registry.
- Test schema compatibility.

## Phase 5: Production

- Monitor consumer lag.
- Restart consumers and brokers.
- Inspect replication.
- Add security and monitoring.

### Final Architecture

```mermaid
flowchart TD
    API[Client] --> O[Order Service]
    O --> DB[(Order Database)]
    O --> OUT[(Outbox Table)]
    OUT --> CDC[Relay / Debezium]
    CDC --> K[(Kafka Cluster - KRaft)]
    K --> I[Inventory Service]
    K --> N[Notification Service]
    K --> S[Kafka Streams App]
    I --> IDB[(Inventory DB)]
    N --> E[Email/SMS]
    S --> R[(Reporting Store)]
```

---

# 24. YouTube Teaching Roadmap

Suggested 20-video series:

1. Why Kafka? What problem does it solve?
2. Kafka architecture explained simply.
3. Topics, partitions, records and offsets.
4. ZooKeeper vs KRaft.
5. Run Kafka locally using Docker.
6. Kafka CLI practical.
7. Kafka producer internals.
8. Consumer polling and offsets.
9. Consumer groups and rebalancing.
10. Replication, leader, follower and ISR.
11. Spring Boot Kafka producer.
12. Multiple Spring Boot consumers.
13. Retry, DLT and idempotency.
14. Transactional Outbox and CDC.
15. Schema Registry.
16. Kafka Connect and Debezium.
17. Kafka Streams.
18. Kafka transactions and exactly-once.
19. Monitoring and production troubleshooting.
20. Kafka vs RabbitMQ, Pulsar and NATS.

## Teaching Method

For each video:

1. Start with a real-world problem.
2. Explain the concept in simple language.
3. Draw a Mermaid architecture diagram.
4. Build a small practical example.
5. Break something intentionally.
6. Explain the failure.
7. Show the solution.
8. Finish with three interview questions.

---

# 25. Interview Questions

1. What problem does Kafka solve?
2. What is the difference between a topic and partition?
3. Are offsets global across a topic?
4. Where does Kafka guarantee ordering?
5. What happens when consumers exceed partitions?
6. Does committing an offset delete a record?
7. When is `auto.offset.reset` used?
8. Explain leader, follower and ISR.
9. What is the difference between `acks=1` and `acks=all`?
10. Why use `min.insync.replicas`?
11. What is KRaft?
12. What did ZooKeeper do in older Kafka deployments?
13. What happens internally when a producer sends a record?
14. Why can an at-least-once consumer process a record twice?
15. How do you make a consumer idempotent?
16. What is the dual-write problem?
17. How does transactional outbox work?
18. What is a Dead Letter Topic?
19. What is Schema Registry?
20. What is the difference between Kafka Connect and Kafka Streams?
21. What is the scope of exactly-once semantics?
22. How do you investigate consumer lag?
23. What is a hot partition?
24. Kafka vs RabbitMQ: when would you choose each?

---

# 26. Official Documentation

Always use documentation matching the versions in your project.

- Apache Kafka: https://kafka.apache.org/documentation/
- Kafka Introduction: https://kafka.apache.org/intro
- Kafka 4.0 Upgrade Notes: https://kafka.apache.org/40/operations/upgrade/
- KRaft: https://kafka.apache.org/40/operations/kraft/
- Kafka Design: https://kafka.apache.org/documentation/#design
- Producer Configurations: https://kafka.apache.org/documentation/#producerconfigs
- Consumer Configurations: https://kafka.apache.org/documentation/#consumerconfigs
- Kafka Streams: https://kafka.apache.org/documentation/streams/
- Kafka Connect: https://kafka.apache.org/documentation/#connect
- Spring Kafka: https://docs.spring.io/spring-kafka/reference/
- Debezium: https://debezium.io/documentation/
- Schema Registry: https://docs.confluent.io/platform/current/schema-registry/

---

# Final Learning Advice

Do not memorize Kafka configuration properties without understanding the problems they solve.

For example:

- Partitions solve distribution and parallelism.
- Replication improves availability and durability.
- Consumer groups distribute processing.
- Offsets track consumer progress.
- Idempotency protects against duplicate business effects.
- Outbox addresses reliable event publication alongside database transactions.
- Schema Registry helps govern event contracts.
- KRaft manages Kafka cluster metadata.

Learn one topic, implement it in your three Spring Boot services, test a failure, and then explain it in your own words. That is how you will become confident enough to teach Kafka.
