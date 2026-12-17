# Spring boot kafka using :
1. spring boot starter kafka
2. spring cloud stream kafka binder

### currently implementing with spring boot starter kafka

- added spring-boot-starter-kafka it include 
  - spring-kafka
  - kafka-clients
  - spring-messaging
  - spring-core
- producer and consumer configuration
# producer and consumer for apache kafka

```properties
spring.kafka.bootstrap-servers= localhost:9092
spring.kafka.consumer.group-id= order-group
spring.kafka.consumer.auto-offset-reset= earliest
spring.kafka.consumer.key-deserializer= org.apache.kafka.common.serialization.StringDeserializer
spring.kafka.consumer.value-deserializer= org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.producer.key-serializer= org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer= org.springframework.kafka.support.serializer.JsonSerializer
spring.kafka.properties.spring.json.trusted.packages=*
````

```mermaid
flowchart TB
subgraph Laptop ["OUTSIDE the Building (Your Laptop)"]
App["Your Code / Terminal<br/>(Customer on the street)"]
Browser["Your Web Browser<br/>(localhost:7575)"]
end

    subgraph DockerNet ["INSIDE the Building (Docker Network: kafka-net)"]
        UI["kafka-ui container<br/>(Restaurant Manager Screen)"]
        
        subgraph Kafka ["kafka container (The Kitchen)"]
            P9092["Door 1: 9092<br/>PLAINTEXT (Public Window)"]
            P29092["Door 2: 29092<br/>INTERNAL (Staff-Only Door)"]
            P9093["Door 3: 9093<br/>CONTROLLER (Manager's Office)"]
        end
        
        Vol[("kafka_data volume<br/>(Storage Room / Filing Cabinet)")]
    end

    App -->|"calls localhost:9092"| P9092
    Browser -->|"opens localhost:7575"| UI
    UI -->|"calls kafka:29092"| P29092
    Kafka ---|"saves orders"| Vol
```