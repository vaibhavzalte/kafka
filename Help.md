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