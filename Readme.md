# Apache Kafka Notes

## 1. What is Apache Kafka?
Apache Kafka is a distributed event-streaming platform used to exchange messages between different services asynchronously.

It helps build loosely coupled, scalable, and fault-tolerant applications.

**Example:** When an order is placed:
* **Order Service** publishes an event.
* **Inventory Service** consumes it and updates stock.
* **Notification Service** consumes it and sends an email.

---

## 2. How is Kafka different from traditional message queues (e.g., RabbitMQ/JMS)?

### Apache Kafka
* Distributed event streaming platform.
* Stores messages in an immutable log for a configurable retention period.
* Consumers read messages at their own pace using offsets.
* Supports very high throughput and horizontal scalability.
* Ideal for real-time analytics, event streaming, and log aggregation.
* **Goal:** Stream and process large volumes of events.

### Traditional Message Queues
* Message broker for application communication.
* Messages are typically removed after being consumed.
* Focuses on reliable message delivery and task processing.
* Lower throughput than Kafka but supports rich messaging patterns.
* Ideal for request-response systems, task queues, and enterprise messaging.
* **Goal:** Deliver messages reliably between applications.

---

## 3. Why would you choose Kafka over RabbitMQ?
* I would choose **Kafka** when I need high-throughput event streaming, multiple independent consumers, message replay, and scalable event-driven architecture.
* I would choose **RabbitMQ** when I need flexible message routing, task queues, and traditional message-based communication.

> **Key Takeaway:** RabbitMQ focuses on message delivery, whereas Kafka focuses on storing and distributing event streams.

---

## 4. What are the main components of Kafka?
* **Producer:** Sends messages to Kafka
* **Consumer:** Reads messages from Kafka
* **Broker:** Kafka server that stores messages
* **Topic:** Logical category for messages
* **Partition:** Divides a topic into multiple parts
* **Offset:** Unique position of a message within a partition
* **Consumer Group:** Group of consumers sharing message processing
* **Zookeeper:** Traditionally manages Kafka metadata; newer Kafka supports KRaft

---

## 5. What is a Kafka Topic?
A topic is a logical channel where producers publish messages and consumers subscribe to receive them.

**Example:**
* `order-topic`
* `payment-topic`
* `notification-topic`

---

## 6. What is a Partition in Kafka?
A partition is a smaller, ordered segment of a topic.

Kafka divides topics into partitions to support parallel processing and scalability.

**Example:**
Suppose `order-topic` has three partitions:

```text
Order-topic :

Partition 0
(Order 1) , (Order 4) , (Order 7)

Partition 1
(Order 2) , (Order 5) , (Order 8)

Partition 2
(Order 3) , (Order 6) , (Order 9)
```

* Messages are distributed across partitions.
* Each partition maintains its own message ordering.

---

## 7. What is an Offset in Kafka?
An offset is the position of a message within a partition.

Consumers use offsets to track which messages they have processed.

**For example:**
```text
Partition 0:

Offset 0 → Order 101
Offset 1 → Order 102
```

---

## 8. What is a Kafka Broker?
A broker is a Kafka server responsible for storing messages and handling producer and consumer requests.

A Kafka cluster can contain multiple brokers.

---

## 9. What is a Consumer Group?
A consumer group is a group of consumers that work together to consume messages from a topic.

Kafka distributes partitions among consumers in the same group.

> **Important:** Within one consumer group, a partition is assigned to at most one consumer at a time.

### What happens if a topic has 3 partitions and 5 consumers in one group?
* Only **three** consumers can actively consume from those partitions.
* The remaining **two** consumers will remain idle because there are only three partitions.

---

## 10. What is the difference between Queue and Topic in Kafka?
* A Kafka topic can have multiple partitions, and consumers can independently read messages using their offsets.
* Unlike a traditional queue where a message is generally removed after consumption, Kafka retains messages according to its retention configuration.

---

## 11. Explain how Kafka works.
1. Producer sends a message to a topic.
2. Kafka selects a partition.
3. Broker stores the message.
4. Consumers fetch messages.
5. Consumers process messages and manage their offsets.

---

## 12. What is Replication in Kafka?
Replication means maintaining copies of partitions across multiple brokers.
It provides fault tolerance and high availability.

* **For example:** If replication factor is `3`, Kafka maintains three copies of a partition, including one leader and two followers.

---

## 13. What is Leader and Follower in Kafka?
* **Leader:** Handles read and write requests for a partition.
* **Follower:** Replicates data from the leader.

If the leader fails, Kafka can elect an eligible follower as the new leader.

---

## 14. What happens if a Kafka broker goes down?
If a broker goes down:
1. Kafka detects the broker failure.
2. If the failed broker was a partition leader, an eligible replica can become the new leader.
3. Producers and consumers continue working through the available brokers, subject to configuration and availability.

---

## 15. What is the difference between Kafka and RabbitMQ? (`#imp`)

| Kafka | RabbitMQ |
| :--- | :--- |
| Distributed event streaming | Message broker |
| Messages stored based on retention policy | Messages generally removed after acknowledgement |
| Uses partitions | Uses queues and exchanges |
| Consumer tracks offsets | Consumer acknowledges messages |
| High-throughput event streaming | Flexible routing and messaging |

> **Interview tip:** Kafka is particularly useful for event streaming and replaying events. RabbitMQ is useful for traditional message queuing and flexible routing.
