# Sending Messages

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Sending Messages](https://docs.spring.io/spring-kafka/reference/kafka/sending-messages.html)
기준 버전: Spring Kafka **4.1.1**

> **애플리케이션은 `KafkaTemplate`에 보낼 값을 넘기고, 템플릿은 Producer를 통해 Kafka 토픽에 레코드를 비동기로 보낸다.**

## 사용 시점

서비스가 Kafka에 이벤트·명령·상태 변경을 발행할 때 사용한다. 단순 발행에는 `KafkaTemplate`, **주제 이름에 따라 서로 다른 Producer 설정을 골라야 할 때**는 `RoutingKafkaTemplate`, 요청 하나에 응답 하나를 기다리는 메시징에는 `ReplyingKafkaTemplate`을 선택한다.

`send()`의 반환은 전송 완료가 아니라 전송 결과를 받을 수 있는 `CompletableFuture`다. 발행 성공을 확인해야 하거나 실패를 별도로 처리해야 하면 future를 처리한다. 호출 스레드를 멈추는 `get()`은 정말 결과가 선행 조건인 경우에만 timeout과 함께 사용한다.

## `KafkaTemplate`으로 레코드 보내기

`KafkaTemplate`은 Producer를 감싼 편의 API다. 토픽, key, partition, timestamp를 직접 지정하거나 `ProducerRecord`와 Spring `Message<?>`를 넘길 수 있다.

```java
CompletableFuture<SendResult<String, String>> future =
        template.send("orders", "order-42", "created");

future.whenComplete((result, ex) -> {
    if (ex == null) {
        RecordMetadata metadata = result.getRecordMetadata();
        // Kafka가 기록한 topic, partition, offset을 사용한다.
    }
    else {
        // 전송 실패를 처리한다.
    }
});
```

`SendResult`에는 원래의 `ProducerRecord`와 Kafka가 돌려준 `RecordMetadata`가 있다. 실패 throwable은 `KafkaProducerException`으로 변환할 수 있으며, 이 예외의 `producerRecord`로 실패한 레코드를 확인할 수 있다.

`sendDefault(...)`는 템플릿에 기본 토픽을 설정했을 때만 사용한다. timestamp를 지정해도 토픽이 `LOG_APPEND_TIME`이면 broker 시간이 기록되며, `CREATE_TIME`일 때만 지정 값(또는 producer가 생성한 값)이 기록된다.

`Message<?>`를 보내는 경우 payload가 값이 되고 다음 헤더가 Kafka 레코드의 주소·식별 정보가 된다.

| Spring 메시지 헤더 | 역할 |
| --- | --- |
| `KafkaHeaders.TOPIC` | 대상 토픽 |
| `KafkaHeaders.PARTITION` | 대상 partition |
| `KafkaHeaders.KEY` | 레코드 key |
| `KafkaHeaders.TIMESTAMP` | 레코드 timestamp |

## 전송 결과와 flush

기본 `ProducerListener` 구현체는 `LoggingProducerListener`이며, 성공에는 아무 동작도 하지 않고 오류를 로그로 남긴다. 성공·실패마다 공통 처리가 필요하면 `ProducerListener`를 설정할 수 있다. 개별 호출의 결과는 future의 `whenComplete`로 받는다.

```java
template.send(record).get(10, TimeUnit.SECONDS);
```

위처럼 기다릴 수 있으나 **timeout 없이 기다리면 호출 스레드가 끝없이 묶일 수 있다.** `linger.ms`로 배치를 모으는 producer에서 부분 배치를 즉시 보내고 결과를 기다려야 할 때만 `flush()`를 호출한다. `autoFlush` 템플릿은 매 전송마다 flush하므로 배치의 이점을 줄일 수 있다.

또한 `NewTopic` bean으로 자동 토픽 생성을 기대하는 경우 `@PostConstruct`에서 바로 보내지 않는다. 컨텍스트 준비 전에 전송되어 clean broker에서 `UnknownTopicOrPartitionException`이 날 수 있다. 공식 문서는 `ContextRefreshedEvent`, `SmartLifecycle`, 또는 외부 토픽 사전 생성을 대안으로 제시한다.

## 구성 요소와 내부 호출

```mermaid
flowchart LR
    A[애플리케이션] --> B[KafkaTemplate.send]
    B --> C[ProducerFactory.createProducer]
    C --> D[Kafka Producer]
    D --> E[Kafka topic]
    E --> F[RecordMetadata]
    F --> G[CompletableFuture SendResult]
    D --> H[전송 실패]
    H --> G
```

대표 공개 API는 [`KafkaTemplate`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)이다. `send(...)`는 레코드를 만든 뒤 내부 `doSend(...)`으로 전달한다. `doSend(...)`은 `getTheProducer(record.topic())`로 Producer를 얻고 Kafka Producer의 `send(...)` callback으로 `SendResult` future를 완료한다.

```java
final Producer<K, V> producer = getTheProducer(producerRecord.topic());
producer.send(interceptedRecord, buildCallback(producerRecord, producer, future, sample, observation));
```

Producer를 만드는 대표 구현체는 [`DefaultKafkaProducerFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java)다. 비트랜잭션 기본 설정은 모든 client가 공유하는 singleton Producer를 만든다. `producerPerThread=true`는 thread별 Producer를 캐시해 다른 thread의 `flush()` 지연을 피하지만, <u>사용자는 더 이상 필요 없을 때 `closeThreadBoundProducer()`를 호출해야 한다</u>. `reset()`과 `destroy()`는 이 thread-bound Producer를 정리하지 않는다.

`metrics()`, `partitionsFor(topic)`, `execute(callback)`는 각각 내부 Producer에 위임한다. `executeInTransaction(...)`은 트랜잭션 전송을 위한 API이며, 자세한 보장과 제약은 [Transactions](spring-kafka-transactions)에서 다룬다.

## 토픽별 Producer 선택: `RoutingKafkaTemplate`

[`RoutingKafkaTemplate`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/RoutingKafkaTemplate.java)는 `Pattern → ProducerFactory`의 **순서 있는** map을 앞에서부터 검사해 토픽에 맞는 ProducerFactory를 선택한다. 예를 들어 텍스트 토픽과 byte 토픽에 각기 다른 value serializer를 적용할 수 있다. 더 구체적인 pattern을 먼저 두어야 한다.

```mermaid
flowchart LR
    A[topic name] --> B[RoutingKafkaTemplate]
    B --> C[첫 번째 일치 Pattern]
    C --> D[선택된 ProducerFactory]
    D --> E[Kafka Producer]
```

토픽을 알아야 ProducerFactory를 정할 수 있으므로 **`RoutingKafkaTemplate`은 transactions, `execute`, `flush`, `metrics`를 지원하지 않는다.**

## 요청/응답 발행: `ReplyingKafkaTemplate`

`ReplyingKafkaTemplate`은 `KafkaTemplate`의 하위 구현체로, `sendAndReceive(...)`가 전송 future와 응답 future를 함께 제공한다. 기본 응답 대기 시간은 5초이며, 응답 컨테이너가 `auto.offset.reset=latest`이면 요청 전에 `waitForAssignment(...)`로 할당 완료를 기다려 일찍 도착한 응답을 놓치지 않게 한다. 수동 partition 할당이면 이 대기 시간은 컨테이너 `pollTimeout`보다 커야 한다.

```mermaid
sequenceDiagram
    participant C as Client / ReplyingKafkaTemplate
    participant R as request topic
    participant S as Server listener
    participant P as reply topic / reply container
    C->>R: request + correlation id + reply address
    R->>S: request
    S->>P: reply + same correlation id
    P->>C: matching reply completes future
```

기본 헤더는 `KafkaHeaders.CORRELATION_ID`, `KafkaHeaders.REPLY_TOPIC`, 선택적인 `KafkaHeaders.REPLY_PARTITION`이다. 서버가 Spring `@KafkaListener`와 `@SendTo`를 사용하면 correlation id를 되돌리고 reply topic을 정한다. 여러 client instance가 같은 reply topic을 쓰려면 각 instance에 고유 group을 주거나, 전용 partition을 고정 할당해야 한다. 그렇지 않으면 instance별 전용 reply topic이 필요하다.

여러 수신자의 응답을 모으는 경우 [`AggregatingReplyingKafkaTemplate`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/requestreply/AggregatingReplyingKafkaTemplate.java)가 release strategy가 `true`가 될 때 모은 응답으로 future를 완료한다. 이때 reply container는 **`AckMode.MANUAL` 또는 `MANUAL_IMMEDIATE`이고 `enable.auto.commit=false`여야 한다.** 모든 진행 중 요청이 끝난 시점에만 offset을 commit해 응답 유실 가능성을 줄인다.

## 참고

- [공식 Sending Messages 문서](https://docs.spring.io/spring-kafka/reference/kafka/sending-messages.html)
- [KafkaTemplate 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)
- [ReplyingKafkaTemplate 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/requestreply/ReplyingKafkaTemplate.java)
