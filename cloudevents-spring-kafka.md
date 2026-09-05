# CloudEvents와 Spring Kafka

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CloudEvents Java SDK 4.0.1, Spring Kafka 4.1.1 문서·소스 · 확인일: 2026-09-06

공식 근거: [SDK Kafka](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/kafka.md), [Spring 직렬화](https://docs.spring.io/spring-kafka/reference/4.1/kafka/serdes.html), [메시지 헤더](https://docs.spring.io/spring-kafka/reference/4.1/kafka/headers.html)

> **KafkaTemplate은 CloudEvent 객체를 보내고, Kafka serializer가 binding을 적용하며, consumer deserializer는 listener에 전달할 객체를 복원한다.**

## 적용 경로

| 경로 | listener 입력 | 장점 | 직접 맡을 부분 |
| --- | --- | --- | --- |
| CloudEventDeserializer | CloudEvent 또는 ConsumerRecord의 CloudEvent value | 공통 속성에 바로 접근 | 사전 파싱 실패 처리 |
| ByteArrayDeserializer와 KafkaMessageFactory | byte[] | 원문 보관·혼합 레코드 판별 | 명시적 파싱과 오류 분류 |
| Spring Message 변환 | Spring Message | 프레임워크 메시지 연결 | header mapper와 binding 정합성 |

가장 단순한 시작은 첫 번째 경로다. HTTP용 CloudEventHttpMessageConverter를 등록하는 것만으로 Kafka value serializer가 설정되지는 않는다.

## 설정 예

다음은 기존 Spring Boot 애플리케이션에 적용할 구성 예다. broker·토픽·인증·의존성 버전은 프로젝트에서 준비한다.

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.cloudevents.kafka.CloudEventSerializer
      properties:
        "[cloudevents.serializer.encoding]": STRUCTURED
        "[cloudevents.serializer.event_format]": application/cloudevents+json
    consumer:
      group-id: order-events
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        "[spring.deserializer.value.delegate.class]": io.cloudevents.kafka.CloudEventDeserializer
```

Structured JSON을 위한 `cloudevents-json-jackson:4.0.1`과 `cloudevents-kafka:4.0.1`이 필요하다. ErrorHandlingDeserializer는 실패를 컨테이너 오류 처리로 전달하는 연결이며, 이 YAML만으로 DLT와 복구 정책이 완성되는 것은 아니다.

## 발행과 수신

```java
// KafkaTemplate<String, CloudEvent> template과 CloudEvent event가 준비된 조건
template.send("orders.events", "order-42", event)
        .whenComplete((result, error) -> {
            if (error != null) {
                // 발행 실패를 호출자에게 전달하거나 재발행 작업으로 기록한다.
            }
        });

@KafkaListener(topics = "orders.events", groupId = "order-events")
void onEvent(ConsumerRecord<String, CloudEvent> record) {
    CloudEvent event = record.value();
    // source/type 검사 후 data를 Order로 변환한다.
}
```

위 조각은 API 연결 예시이며 listener 실행·발행 성공을 검증한 기록은 아니다. Kafka 전송 future의 성공은 Kafka 트랜잭션 commit이나 업무 처리 완료의 증거가 아니다.

## Spring Message와 헤더

`KafkaTemplate.send(Message<?>)`에는 Spring Message → ProducerRecord 변환이 추가된다. Spring의 `contentType`과 CloudEvents Kafka의 `content-type`은 이름이 다르다. JSON 타입 헤더와 CloudEvents UTF-8 속성 표현도 별개다.

SDK serializer를 쓰는 경로에서는 SDK가 ce_*와 content-type을 만들도록 둔다. Spring 헤더와 SDK 헤더를 모두 수동 작성하면 값이 중복되거나 서로 다른 content type이 남을 수 있다. 다른 binding에서 온 HTTP `ce-id`를 Kafka에 그대로 복사하지 않는다.

출처: [Spring Kafka headers 고정 문서](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/headers.adoc), [SDK writer](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/impl/BaseKafkaMessageWriterImpl.java).

## 파싱 실패와 DLT serializer

역직렬화 실패를 DLT로 보낼 때는 정상 CloudEvent와 실패한 byte[]가 모두 등장할 수 있다. value serializer가 CloudEvent만 받으면 실패 원문을 다시 보내는 단계에서 또 실패한다.

```java
Map<Class<?>, Serializer<?>> serializers = new LinkedHashMap<>();
serializers.put(byte[].class, new ByteArraySerializer());
serializers.put(CloudEvent.class, new CloudEventSerializer());

Serializer<Object> valueSerializer =
        new DelegatingByTypeSerializer(serializers, true);
```

이 serializer를 DLT producer factory에 연결하고 그 factory의 KafkaTemplate을 recoverer에 제공한다. `true`는 CloudEvent 인터페이스의 구현 객체를 찾기 위한 assignable matching이다. 기본 생성자는 정확한 클래스 일치를 사용한다. 목적지 토픽과 오류 분류, retry 횟수는 별도 설정이다.

출처: [DelegatingByTypeSerializer v4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/DelegatingByTypeSerializer.java), [Spring 오류 처리](https://docs.spring.io/spring-kafka/reference/4.1/kafka/annotation-error-handling.html).

## 적용 범위

현재 저장소의 Boot 3.5.9 설정을 바꾼 작업이 아니다. 예제의 Spring API는 4.1.1 소스와 대조했으며 실제 애플리케이션 의존성·컨테이너 통합 실행은 검증하지 않았다. SDK의 바이트 매핑 실습과 Spring 통합을 구분한다.

관련 문서: [재시도와 DLT](cloudevents-reliability), [Spring 트랜잭션](spring-kafka-transactions), [HTTP와 Spring](cloudevents-http-spring).
