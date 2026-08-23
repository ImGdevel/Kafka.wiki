# Obtaining the Consumer `group.id`

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [Obtaining the Consumer `group.id`](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-group-id.html)
기준 버전: Spring for Apache Kafka 4.1.1

> **같은 리스너 코드를 여러 consumer group에서 실행할 때, 현재 메시지를 전달한 컨테이너의 `group.id`를 리스너 안에서 확인하는 기능이다.**

## 사용 시점

하나의 리스너 메서드를 여러 컨테이너가 공유하고, 처리 중인 레코드가 **어느 consumer group에서 왔는지**에 따라 동작이나 로그를 구분해야 할 때 사용한다.

이 기능은 consumer group을 설정하거나 바꾸는 기능이 아니다. 컨테이너가 이미 설정한 `group.id`를 <u>현재 리스너 호출 안에서 읽는</u> 용도다.

## 공식 동작

공식 문서는 두 가지 접근을 제공한다.

1. 리스너 스레드에서 `KafkaUtils.getConsumerGroupId()`를 호출한다.
2. `@KafkaListener` 메서드 매개변수에 `@Header(KafkaHeaders.GROUP_ID)`를 선언한다.

```java
@KafkaListener(id = "id", topics = "someTopic")
public void listener(
        @Payload String payload,
        @Header(KafkaHeaders.GROUP_ID) String groupId) {
    // groupId는 이 메시지를 전달한 컨테이너의 consumer group id
}
```

두 방식 모두 리스너가 실행되는 동안의 group id를 얻는다. 메서드 매개변수 방식은 값이 필요한 위치를 시그니처에 드러내고, `KafkaUtils` 방식은 `ConsumerRecords<?, ?>`를 받는 batch 리스너에서도 사용할 수 있다.

## 지원 범위와 제약

| 리스너 형태 | `@Header(KafkaHeaders.GROUP_ID)` | `KafkaUtils.getConsumerGroupId()` |
| --- | --- | --- |
| record listener | 지원 | 지원 |
| `List<?>`를 받는 batch listener | 지원 | 지원 |
| `ConsumerRecords<?, ?>`를 받는 batch listener | **미지원** | 지원 |

**`ConsumerRecords<?, ?>` 매개변수를 쓰는 batch listener에서는 헤더 주입을 사용할 수 없다.** 이 경우 공식 문서가 지정한 방법은 `KafkaUtils.getConsumerGroupId()`다.

`KafkaUtils` 방식은 리스너 스레드에 연결된 값을 읽는다. 따라서 리스너가 다른 스레드로 작업을 넘긴 뒤 그 스레드에서 호출하는 용도로 해석하면 안 된다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[리스너 컨테이너<br/>group.id 보유] --> B[리스너 호출 스레드]
    B --> C[@Header KafkaHeaders.GROUP_ID]
    B --> D[KafkaUtils.getConsumerGroupId]
    C --> E[리스너 메서드]
    D --> E

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,B,E primary
    class C,D accent
```

## 라이브러리 소스 확인

[KafkaUtils](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaUtils.java)는 스레드와 group id를 대응시키는 내부 map을 가지며, 다음 공개 메서드로 값을 읽는다.

```java
public static @Nullable String getConsumerGroupId() {
    return KafkaUtils.GROUP_IDS.get(Thread.currentThread());
}
```

이 구현 때문에 `KafkaUtils.getConsumerGroupId()`의 결과는 **호출한 스레드에 연결된 값**이다. [KafkaMessageListenerContainer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)의 내부 `ListenerConsumer`는 consumer thread를 시작할 때 `KafkaUtils.setConsumerGroupId(this.consumerGroupId)`를 호출하고, 종료 처리(`wrapUp`)에서 `clearConsumerGroupId()`를 호출한다. 따라서 리스너는 해당 consumer thread에서 `KafkaUtils` 또는 `KafkaHeaders.GROUP_ID`로 값을 읽는다.

`@Header` 방식에서 사용하는 [KafkaHeaders](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaHeaders.java)는 `GROUP_ID` 헤더 이름을 제공한다. 애너테이션 기반 리스너의 대표 어댑터인 [RecordMessagingMessageListenerAdapter](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)는 컨테이너가 전달한 record를 `@KafkaListener` 메서드 호출로 연결한다.

## 참고

- [공식 Reference](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-group-id.html)
- [KafkaUtils 4.1.1 source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaUtils.java)
- [KafkaHeaders 4.1.1 source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaHeaders.java)
