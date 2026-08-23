# Manually Committing Offsets

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)

공식 문서: [Committing Offsets](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html#committing-offsets)

**문서 기준: Spring for Apache Kafka 4.1.1**

> **한 줄: 수동 커밋은 리스너가 처리를 마친 시점에 확인 신호를 보내고, 컨테이너가 그 offset을 커밋하게 하는 방식이다.**

## 사용 시점

- 리스너의 정상 반환 시점이 아니라, 리스너가 명시한 시점에 offset 처리를 진행해야 할 때 사용한다.
- `AckMode.MANUAL` 또는 `AckMode.MANUAL_IMMEDIATE`와 `Acknowledgment`를 받는 리스너 계약을 함께 사용한다.
- <u>`enable.auto.commit`이 `true`이면 Kafka Consumer가 별도 규칙으로 자동 커밋하므로, 컨테이너의 수동 ack 제어 대상이 아니다.</u>

## 공식 동작

컨테이너는 `enable.auto.commit=false`일 때 `AckMode`로 offset 커밋 방식을 정한다. 기본 `AckMode`는 `BATCH`이며, Spring Kafka는 2.3부터 설정에서 명시하지 않는 한 `enable.auto.commit`을 `false`로 설정한다.

| 모드 | 리스너의 동작 | 컨테이너의 offset 처리 |
| --- | --- | --- |
| `MANUAL` | `acknowledge()` 호출 | 확인 신호 뒤 `BATCH`와 같은 의미로 커밋 |
| `MANUAL_IMMEDIATE` | `acknowledge()` 호출 | 호출 시점에 즉시 커밋 |

**`acknowledge()`는 `MANUAL`에서 즉시 커밋을 뜻하지 않는다.** 이 모드에서는 확인된 offset을 컨테이너가 batch 의미로 처리한다. 호출 시점의 즉시 커밋이 필요한 경우만 `MANUAL_IMMEDIATE`를 사용한다.

두 수동 모드는 `AcknowledgingMessageListener` 또는 `BatchAcknowledgingMessageListener` 계약이 필요하다. 애너테이션 리스너도 `Acknowledgment` 매개변수를 선언하면 이 계약에 맞게 구성된다.

```java
void onMessage(ConsumerRecord<K, V> record, Acknowledgment acknowledgment)
```

## 처리 흐름

```mermaid
flowchart LR
    poll[Kafka Consumer poll] --> container[리스너 컨테이너]
    container --> listener[Acknowledgment를 받는<br /> 메시지 리스너]
    listener --> ack[acknowledge 호출]
    ack --> mode{AckMode}
    mode --> manual[MANUAL<br /> batch 의미로 처리]
    mode --> immediate[MANUAL_IMMEDIATE<br /> 즉시 커밋]
    manual --> commit[Kafka Consumer offset commit]
    immediate --> commit

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class poll,container,commit primary
    class listener,ack,mode accent
    class manual,immediate note
```

컨테이너의 `syncCommits` 설정에 따라 Consumer의 `commitSync()` 또는 `commitAsync()`가 사용된다. 기본값은 `true`이므로 기본 동작은 동기 커밋이다. 비동기 커밋 결과는 `setCommitCallback`으로 받을 수 있으며, 기본 콜백은 오류를 로그로 남긴다.

## 부분 batch 커밋

batch 리스너는 `Acknowledgment.acknowledge(index)`로 batch의 일부를 커밋할 수 있다. 지정한 index의 레코드와 그 이전 레코드가 커밋 대상이 된다. 이후 `acknowledge()`는 남은 레코드를 커밋한다.

**부분 batch 커밋은 `AckMode.MANUAL_IMMEDIATE`에서만 지원한다.** 다음 조건도 모두 충족해야 한다.

- 리스너가 raw `ConsumerRecords`가 아닌 `List`를 받아야 한다.
- 호출은 리스너 스레드에서 이뤄져야 한다.
- index는 목록 범위 안이어야 하며, 이전 부분 커밋에 사용한 index보다 커야 한다.

조건 위반은 `IllegalArgumentException` 또는 `IllegalStateException`이 된다.

## Nack과 재전달

`Acknowledgment`는 record 리스너의 `nack(Duration)`과 batch 리스너의 `nack(int, Duration)`도 제공한다. 리스너 유형에 맞지 않는 `nack()`를 호출하면 `IllegalStateException`이 발생한다.

- record 리스너: 보류 중인 offset을 커밋하고, 실패 레코드와 아직 처리하지 않은 레코드를 다음 `poll()`에서 다시 전달하도록 seek 한다.
- batch 리스너: 지정한 index 전의 레코드를 커밋하고, 실패 레코드부터 다시 전달하도록 seek 한다.
- `sleep` 동안 <u>할당된 모든 partition이 pause</u>된다. 실제 pause 시간은 `pollTimeout`의 영향을 받으며, 기본 `pollTimeout`은 5초다.

**`nack()`는 리스너를 호출한 consumer 스레드에서만 호출할 수 있으며, out-of-order commits와 함께 사용할 수 없다.** 트랜잭션에서 `nack()`로 부분 batch를 커밋하려면 `AckMode.MANUAL`을 설정해야 한다.

## 트랜잭션

트랜잭션을 사용하면 offset은 Kafka 트랜잭션으로 전송된다. 이때 offset 의미는 리스너 유형에 따라 record 리스너는 `RECORD`, batch 리스너는 `BATCH`와 같다.

## 라이브러리 소스 확인

[Acknowledgment](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/Acknowledgment.java)는 리스너에 전달되는 확인 계약이다.

```java
public interface Acknowledgment {

    void acknowledge();

    default void acknowledge(int index) {
        throw new UnsupportedOperationException("ack(index) is not supported by this Acknowledgment");
    }
}
```

구체 구현체는 [KafkaMessageListenerContainer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) 내부의 `ConsumerAcknowledgment`(record)와 `ConsumerBatchAcknowledgment`(batch)다. 두 구현체는 `acknowledge()`에서 컨테이너의 `doAck()` 또는 `processAcks()`를 호출하고, 컨테이너가 모드에 따라 최종 commit을 수행한다.

```java
@Override
public void acknowledge() {
    if (!this.acked) {
        doAck(this.cRecord);
        this.acked = true;
    }
}
```

호출 관계는 `KafkaMessageListenerContainer` → `ConsumerAcknowledgment` 또는 `ConsumerBatchAcknowledgment` → `doAck()`/`processAcks()` → Consumer commit이다. `Acknowledgment` 참조는 비동기 시나리오에서 보관할 수 있지만, 내부 상태는 일시적인 것으로 취급해야 하며 직렬화했다가 나중에 복원하는 용도는 지원하지 않는다.

## 참고

- [Spring Kafka Reference: Committing Offsets](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/message-listener-container.html#committing-offsets)
- [Spring Kafka 4.1.1 Acknowledgment source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/Acknowledgment.java)
- [Spring Kafka 4.1.1 KafkaMessageListenerContainer source](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
