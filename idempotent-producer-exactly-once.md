# Idempotent Producer와 Exactly-once

재시도에서 중복 append를 줄이는 장치와, 소비부터 처리까지 한 경계로 묶는 범위를 구분해서 이해한다.

<br>
## Idempotence

`enable.idempotence=true`는 producer 재시도 중 반복 기록을 최소화한다.  
동일 세션에서 같은 메시지의 중복 append 가능성을 낮춘다.

<br>
## Exactly-once 범위

완전한 exactly-once는 처리 파트너가 늘어날수록 범위가 좁아진다.

- Producer 레벨의 멱등성: producer 내부 중복 최소화
- Consumer와 DB 처리 결합: consumer offset commit까지 묶인 설계 필요
- 외부 시스템까지 포함: 트랜잭션 경계 설계 추가

<br>
## EOS 동작

```mermaid
flowchart LR
  A["consume"] --> B["business"] --> C["producer in tx send"]
  C --> D["consume ack + commit"]
  D --> E["transactional commit"]
```

<br>
## 프로젝트 기준 사실

- `transaction-id-prefix: study-tx-`
- 트랜잭션 수행 API: `kafkaTemplate.executeInTransaction(...)`
- 실패 요청은 롤백 처리되어 실서비스에서 “커밋되지 않은 메시지”를 남기지 않음
- 동일 `transaction-id-prefix`를 가진 다중 인스턴스는 Producer fencing 영향 존재

```java
kafkaTemplate.executeInTransaction(ops -> {
    for (String msg : request.messages()) {
        ops.send(topic, new MessagePayload(msg));
    }
    if (request.rollback()) {
        throw new RuntimeException("트랜잭션 롤백 시뮬레이션");
    }
    return null;
});
```

<br>
## 설정 기준

- `acks=all`
- `enable.idempotence=true`
- `max.in.flight.requests.per.connection=5`(중복 순서 영향 축소용)
- `isolation.level=read_committed`(컨슈머에서 abort 메시지 제외)

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/operations/transaction-protocol/
- https://kafka.apache.org/42/configuration/producer-configs/
- https://docs.spring.io/spring-kafka/reference/kafka/exactly-once.html
