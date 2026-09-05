# CloudEvents Kafka Binding

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: Kafka binding 1.0.2, Java SDK 4.0.1 · 확인일: 2026-09-06

공식 근거: [Kafka Protocol Binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md), [KafkaMessageFactory](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/KafkaMessageFactory.java)

> **Kafka binding은 CloudEvent를 record의 headers와 value로 옮기며 topic·partition·offset 정책은 Kafka 애플리케이션에 남긴다.**

## Binary 매핑

| 이벤트 값 | Kafka 표현 |
| --- | --- |
| id / source / type / specversion | ce_id / ce_source / ce_type / ce_specversion |
| subject / time / 확장 속성 | ce_subject / ce_time / ce_확장이름 |
| datacontenttype | content-type |
| data | value의 바이트 |
| 호출자가 준 record key | record key |

헤더 이름과 값은 UTF-8 문자열 표현을 사용한다. `ce_datacontenttype`를 임의로 만들지 않는다. 키와 파티션은 이벤트 body 바깥의 Kafka 라우팅 정보다.

## Structured 매핑과 모드 판별

Structured JSON은 이벤트 전체가 value에 들어가고, 일반적인 SDK 전송은 `content-type=application/cloudevents+json`을 설정한다. Binding은 structured에서도 일부 binary 메타데이터 헤더를 추가로 포함하는 것을 허용한다. 이를 반드시 넣어야 하는 조건으로 읽지 않는다.

수신자는 content-type으로 알려진 structured format을 선택하고 그 외 경로에서는 binary 속성을 찾는다. SDK 4.0.1은 structured JSON value만 있고 content-type 헤더가 없을 때 이벤트를 자동 추측하지 못했다. JSON 문자열에 id/type이 보인다는 이유로 일반 JSON과 CloudEvents를 혼합해도 된다는 뜻은 아니다.

## Serializer 설정

```properties
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=io.cloudevents.kafka.CloudEventSerializer
cloudevents.serializer.encoding=STRUCTURED
cloudevents.serializer.event_format=application/cloudevents+json
```

| 설정 | SDK 4.0.1 계약 |
| --- | --- |
| encoding | BINARY 기본값; 문자열 또는 Encoding |
| event_format | structured에서 필수; 등록된 media type 또는 EventFormat 객체 |
| key serializer | 별도 선택; CloudEventSerializer를 key로 설정하면 거부 |
| 메서드 호출 | headers를 받는 3인자 serialize/deserialize 사용 |

출처: [CloudEventSerializer](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/CloudEventSerializer.java), [CloudEventDeserializer](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/CloudEventDeserializer.java).

## 수동 바이트 경로

`KafkaMessageFactory.createReader(ConsumerRecord<K, byte[]>)`를 사용하면 Kafka에서는 raw bytes로 받고 파싱 시점을 애플리케이션이 결정할 수 있다. `createWriter(topic, key)`는 CloudEvent를 `ProducerRecord<K, byte[]>`로 쓰는 경로를 제공한다.

이 경로는 일반 이벤트와 CloudEvents를 분리 판별하거나 실패 바이트를 보관하는 중계에 유용하다. 자동 CloudEventDeserializer 경로에서는 listener 호출 전에 파싱이 실패할 수 있다. 두 방식을 동시에 겹쳐 같은 payload를 두 번 직렬화하지 않는다.

## key·partition과 순서

`PartitionKeyExtensionInterceptor`는 등록한 경우 partitionkey를 record key로 사용한다. 기존에 partition 번호를 명시했다면 그 값은 유지한다. 따라서 key 교체가 항상 파티션 재계산을 뜻하지 않는다. 실습에서 key 교체와 partition 유지 둘 다 확인했다.

같은 업무 객체의 이벤트를 순서대로 처리하려면 key 정책뿐 아니라 파티션 수, 소비 재시도, 재발행 토픽을 함께 설계한다. id를 key로 쓰면 사건마다 key가 달라질 수 있다.

출처: [Interceptor 구현](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/PartitionKeyExtensionInterceptor.java).

## 중계 헤더 관리

SDK 4.0.1의 writer는 `Headers.add`를 사용한다. 입력 record headers를 복사한 뒤 같은 이벤트를 다시 binary로 serialize하면 ce_id가 두 개가 될 수 있다. 이 경우 다른 언어·도구의 중복 헤더 해석에 의존하지 않도록 설계한다.

업무 재발행 경로에서는 입력의 CloudEvents 소유 헤더를 정리한 새 headers에 serializer가 한 번 쓰게 한다. DLT 원문 보관 경로에서는 raw bytes와 필요한 원시 헤더를 보존한다. 두 경로의 목적이 다르므로 모두 삭제하거나 모두 복사하는 공통 정책으로 묶지 않는다.

출처: [BaseKafkaMessageWriterImpl](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/impl/BaseKafkaMessageWriterImpl.java).

관련 문서: [Spring Kafka](cloudevents-spring-kafka), [재시도와 DLT](cloudevents-reliability), [검증 실습](cloudevents-labs).
