# 에러 처리, ACK, DLT

실패 메시지를 즉시 버리는 대신, 재시도와 DLT 구간을 나눠 둔다.  
실수로 인한 누락보다 처리 경계를 분명하게 남기는 게 이후 추적에서 유리하다.

<br>
## 처리 흐름

```mermaid
flowchart LR
  A["consume"] --> B["비즈니스 처리"]
  B --> C["성공"] --> D["ack/commit"]
  B --> E["실패"] --> F["재시도"]
  F --> G["조건 만족 시 DLT publish"]
```

<br>
## 실패 분기 기준

- 성공 처리: 예외 없이 마무리된 레코드만 ACK
- 실패 처리: 예외 유형별로 재시도 횟수/간격을 분리
- 최종 실패: DLT 토픽에 보관 후 운영 로그와 매핑

<br>
## 현재 프로젝트 구성

- 에러 핸들러는 `DefaultErrorHandler` + `DeadLetterPublishingRecoverer`를 사용
- `FixedBackOff(0L, 1)`로 한 번 재시도 후 DLT 발행
- `@KafkaListener`는 `MANUAL_IMMEDIATE`와 함께 실패 시 commit 안 함

```java
@Bean
CommonErrorHandler commonErrorHandler(KafkaTemplate<Object, Object> kafkaTemplate,
                                     @Value("${app.kafka.dlt-topic}") String dltTopic) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
        kafkaTemplate, (record, ex) -> new TopicPartition(dltTopic, record.partition())
    );
    return new DefaultErrorHandler(recoverer, new FixedBackOff(0L, 1));
}
```

<br>
## DLT에서 확인해야 할 값

- 원본 토픽, 파티션, 오프셋
- 예외 메시지
- 재시도 횟수
- record header의 dlt 메타데이터

<br>
## 운영 체크리스트

- DLT 적재량이 급증하면 공통 예외가 없는지 확인
- DLT 처리 지연이 쌓이면 소비 병목 경로 분리
- DLT 로그에서 `kafka_dlt-original-*` 헤더가 비어 있지 않은지 점검

<br>
## 참고(공식 문서)

- https://docs.spring.io/spring-kafka/reference/kafka/annotation-error-handling.html
- https://docs.spring.io/spring-kafka/reference/retrytopic.html
- https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/ooo-commits.html
