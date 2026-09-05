# CloudEvents Kafka 시작 예제

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

공식 문서: [CloudEvents](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md), [Kafka Protocol Binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md)

기준 버전: CloudEvents 명세·Kafka binding·JSON format **1.0.2**, Java SDK **4.0.1**

확인일: **2026-09-06**. SDK 예제는 재현용 고정 버전이며 최신 버전 선언이 아니다.

> **이벤트 생산자는 발생한 사실과 공통 메타데이터를 CloudEvents로 표현하고, Kafka binding은 이를 record의 header와 value에 배치한다.**

## 사용 시점

서비스마다 다른 이벤트 식별자·종류·발생지 필드를 공통 계약으로 맞추거나, Kafka와 HTTP 사이에서 이벤트를 전달하는 경우에 사용한다. 도메인 데이터는 그대로 두고 공통 메타데이터의 이름과 표현을 정한다.

CloudEvents는 브로커 제품이나 Kafka의 클라우드 배포 기능이 아니다. 이벤트 형식의 상호운용성이 목적이며, 저장·전송·소비 처리 모델은 별도다. [공식 Primer — Design Goals](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md#design-goals)

## 이벤트 속성

| 속성 | 필수 | 의미 / 예시 |
| --- | --- | --- |
| `specversion` | 예 | 명세 버전. 이 문서의 1.0.2 명세에서도 전송 값은 `1.0` |
| `id` | 예 | 해당 source 안에서 이벤트를 구별하는 값. `evt-1001` |
| `source` | 예 | 발생 맥락을 식별하는 URI-reference. `urn:example:orders` |
| `type` | 예 | 사건 종류. `com.example.order.created.v1` |
| `subject` | 아니오 | source 안의 대상. `orders/order-42` |
| `time` | 아니오 | 발생 시각, RFC 3339 형식 |
| `datacontenttype` | 아니오 | data 형식. `application/json` |
| `dataschema` | 아니오 | data 스키마를 식별하는 URI |
| `data` | 아니오 | 주문 번호·금액 등 도메인 데이터 |

서로 다른 이벤트는 **`source`와 `id` 조합이 달라야 한다.** 같은 이벤트를 다시 보내면 같은 조합을 유지할 수 있다. 확장 속성 이름도 소문자 영문·숫자만 사용한다. [공식 명세 — Context Attributes](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#context-attributes)

`data`는 context attribute와 구별되는 이벤트 본문이다.

## Kafka 매핑

| 구분 | Binary | Structured JSON |
| --- | --- | --- |
| record value | data의 바이트 | 속성과 data를 포함한 JSON 이벤트 전체 |
| record headers | `ce_specversion`, `ce_id`, `ce_source`, `ce_type` 등 | `content-type: application/cloudevents+json` |
| 데이터 형식 | header의 `content-type` | JSON 안의 `datacontenttype` |
| 표현 선택 | 기존 payload 형식 유지 | value만 보관해도 이벤트 속성 유지 |

Binary라는 이름이 Avro나 Protobuf만 허용한다는 뜻은 아니다. JSON data도 가능하다. **`datacontenttype`은 `ce_datacontenttype` 대신 `content-type`으로 매핑**한다. 다른 속성과 확장 속성은 `ce_` 접두사를 쓰며, 헤더 값은 UTF-8 문자열 바이트다.

수신자는 `content-type`의 CloudEvents 미디어 타입으로 structured 형식을 구별한다. 일반 JSON이라는 사실만으로 CloudEvent가 되지는 않는다. 이 binding은 binary·structured를 지원하고, batched content mode는 지원하지 않는다. [공식 Kafka Binding — Message Mapping](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md#3-kafka-message-mapping)

같은 주문 이벤트의 binary record를 읽기 쉽게 표시하면 다음과 같다. 실제 header value는 문자열 객체가 아닌 바이트다.

```text
topic: orders.events
key: order-42
headers:
  ce_specversion: 1.0
  ce_id: evt-1001
  ce_source: urn:example:orders
  ce_type: com.example.order.created.v1
  content-type: application/json
value: {"orderId":"order-42","amount":12000}
```

Structured JSON은 같은 topic과 key를 쓰고, `content-type` header를 `application/cloudevents+json`으로 설정한다. value는 다음과 같다.

```json
{
  "specversion": "1.0",
  "id": "evt-1001",
  "source": "urn:example:orders",
  "type": "com.example.order.created.v1",
  "datacontenttype": "application/json",
  "data": {"orderId": "order-42", "amount": 12000}
}
```

JSON format의 data가 JSON이면 객체·배열·문자열 등 JSON 값으로 표현한다. 바이너리 data는 `data_base64`로 표현하며 `data`와 함께 넣지 않는다. JSON envelope 사용과 도메인 data의 형식은 별개다. [공식 JSON Format — Event Data](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md#31-handling-of-data)

## key와 이벤트 식별자

Kafka key는 기본적으로 호출자가 제공한 record key를 사용한다. 이벤트 `id`가 자동으로 key가 되지 않는다. [공식 Kafka Binding — Key Mapping](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md#31-key-mapping)

주문 생성·결제 완료 이벤트에 같은 `order-42` key를 쓰고 각각 다른 이벤트 id를 부여하는 식으로 설계한다. 동일 key의 순서 조건과 파티션 수 변경 영향은 [키 기반 파티셔닝과 순서 보장](key-partition-ordering)에서 별도로 다룬다.

Java SDK의 `PartitionKeyExtensionInterceptor`를 명시적으로 등록하면 `partitionkey` 확장값이 record key를 덮어쓴다. 확장이 없으면 기존 key를 유지한다. 이를 사용해도 CloudEvent 안의 확장값은 남는다. [SDK 구현 — v4.0.1](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/PartitionKeyExtensionInterceptor.java)

## Java SDK 예제

다음 의존성을 기존 Kafka client 프로젝트에 추가한다. Kafka client 버전은 프로젝트의 의존성 관리와 맞춘다. JSON 모듈은 structured JSON의 format 구현을 제공한다. [공식 SDK Kafka](https://cloudevents.github.io/sdk-java/kafka.html)

```groovy
implementation 'io.cloudevents:cloudevents-kafka:4.0.1'
implementation 'io.cloudevents:cloudevents-json-jackson:4.0.1'
```

다음 예제는 브로커 없이 binary와 structured를 직렬화·역직렬화한다. 입력은 같은 주문 이벤트이고, 기대 결과는 두 모드 모두 같은 id와 source를 복원하는 것이다.

```java
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.core.message.Encoding;
import io.cloudevents.kafka.CloudEventDeserializer;
import io.cloudevents.kafka.CloudEventSerializer;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.kafka.common.header.internals.RecordHeaders;

public class CloudEventRoundTrip {
    public static void main(String[] args) {
        CloudEvent event = CloudEventBuilder.v1()
                .withId("evt-1001")
                .withSource(URI.create("urn:example:orders"))
                .withType("com.example.order.created.v1")
                .withData("application/json",
                        "{\"orderId\":\"order-42\",\"amount\":12000}"
                                .getBytes(StandardCharsets.UTF_8))
                .build();

        for (Encoding mode : new Encoding[] {Encoding.BINARY, Encoding.STRUCTURED}) {
            try (CloudEventSerializer serializer = new CloudEventSerializer();
                 CloudEventDeserializer deserializer = new CloudEventDeserializer()) {
                serializer.configure(Map.of(
                        CloudEventSerializer.ENCODING_CONFIG, mode,
                        CloudEventSerializer.EVENT_FORMAT_CONFIG,
                        "application/cloudevents+json"), false);
                deserializer.configure(Map.of(), false);
                RecordHeaders headers = new RecordHeaders();
                byte[] value = serializer.serialize("orders.events", headers, event);
                CloudEvent restored = deserializer.deserialize("orders.events", headers, value);
                if (!event.getId().equals(restored.getId())
                        || !event.getSource().equals(restored.getSource())) {
                    throw new IllegalStateException("Event identity changed");
                }
                System.out.println(mode + " " + restored.getId() + " " + restored.getSource());
            }
        }
    }
}
```

```text
BINARY evt-1001 urn:example:orders
STRUCTURED evt-1001 urn:example:orders
```

실제 producer/consumer의 핵심 설정은 다음과 같다. `bootstrap.servers`, consumer의 `group.id`·구독·poll·offset 처리는 기존 Kafka 설정에 포함해야 한다.

```properties
# Producer
key.serializer=org.apache.kafka.common.serialization.StringSerializer
value.serializer=io.cloudevents.kafka.CloudEventSerializer
cloudevents.serializer.encoding=STRUCTURED
cloudevents.serializer.event_format=application/cloudevents+json

# Consumer
key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
value.deserializer=io.cloudevents.kafka.CloudEventDeserializer
```

발행 타입은 `KafkaProducer<String, CloudEvent>`, 수신 타입은 `KafkaConsumer<String, CloudEvent>`다. 앞 예제의 이벤트를 `new ProducerRecord<>("orders.events", "order-42", event)`로 발행하고, 소비 시 `record.value().getData()`를 도메인 타입으로 해석한다. **CloudEvent 역직렬화가 주문 DTO 변환까지 자동으로 수행하지는 않는다.** [공식 SDK Kafka — Producing / Consuming](https://cloudevents.github.io/sdk-java/kafka.html)

## SDK 호출 흐름

```mermaid
flowchart LR
    A[도메인 데이터와 CloudEvent 속성] --> B[CloudEventSerializer]
    B --> C[Kafka record headers와 value]
    C --> D[CloudEventDeserializer]
    D --> E[CloudEvent와 data]
    E --> F[도메인 데이터 해석]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,C,E,F primary
    class B,D accent
```

- [`CloudEventSerializer`](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/CloudEventSerializer.java)는 Kafka `Serializer` 구현이다. 기본 encoding은 binary이며 structured는 format 설정이 필요하다. 헤더 없는 2인자 `serialize`는 지원하지 않는다.
- [`BaseKafkaMessageWriterImpl`](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/impl/BaseKafkaMessageWriterImpl.java)은 속성을 실제 UTF-8 Kafka 헤더에 쓰고 data 또는 format 결과를 value로 만든다.
- [`CloudEventDeserializer`](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/CloudEventDeserializer.java)는 headers와 value를 함께 reader에 넘겨 이벤트를 복원한다. 헤더를 생략하는 2인자 `deserialize`도 지원하지 않는다.

## Spring Kafka 연결

CloudEvent 객체를 보내는 producer factory와 받는 consumer factory에 위 SDK serializer/deserializer를 지정한다. 일반 DTO용 JSON serializer를 그대로 사용한다고 CloudEvents Kafka binding이 적용되지는 않는다. 도입 예제이며 현재 프로젝트의 [직렬화 설정](serialization)을 변경했다는 의미는 아니다.

`KafkaTemplate.send(Message<?>)`를 사용하면 Spring 헤더 매퍼까지 경로에 들어간다. Spring의 `contentType`과 Kafka binding의 `content-type`을 같은 이름으로 가정하지 않는다. SDK가 만드는 `ce_*`와 `content-type`을 수동으로 중복 생성하지 않고, 중계 시 원시 Kafka headers가 보존되는지 확인한다.

Spring 헤더의 객체·JSON 타입 정보와 CloudEvents의 UTF-8 속성 표현은 목적이 다르다. 수동 헤더 변환이 필요하면 raw 바이트/문자열 매핑을 명시한다. [Spring 공식 Message Headers](https://docs.spring.io/spring-kafka/reference/kafka/headers.html), [Wiki Message Headers](spring-kafka-message-headers)

## 처리 보장과 스키마

CloudEvents의 id는 중복을 식별할 근거다. **중복 제거 저장소나 DB 부작용의 멱등 처리 자체를 제공하지 않는다.** 동일 이벤트를 재발행하는 정책이라면 source/id 유지와 중복 기록 보관 기간을 함께 정한다. Kafka 트랜잭션 경계와 offset 처리는 [Kafka Transaction](kafka-transactions)에서 다룬다. 이 구분은 표준이 소비 처리 모델을 정의하지 않는다는 범위에 따른 설계 해석이다. [공식 Primer — Design Goals](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md#design-goals)

`dataschema`는 스키마 식별 정보이며 Schema Registry 등록·호환성 검사·DTO 변환을 자동 수행하는 설정이 아니다. 도메인 스키마와 serializer 계약을 따로 관리한다. 호환되지 않는 변경은 새로운 type과 dataschema 사용을 검토하고, 기존 소비자의 전환 기간을 둔다. 이는 강제 규칙이 아닌 공식 Primer의 버전 관리 지침이다. [공식 Primer — Versioning](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md#versioning-of-cloudevents)

## 검증 범위

- 명세 1.0.2와 SDK 4.0.1 태그 소스의 매핑·설정 키·호출 시그니처 대조.
- Java 예제 컴파일과 binary/structured 왕복 검증 통과: JDK 24.0.2, SDK 4.0.1, Kafka clients 3.9.1, Jackson 2.19.4. 두 모드에서 `evt-1001`과 `urn:example:orders` 복원 확인.
- 브로커 발행·구독, Spring 컨테이너 통합, 트랜잭션 처리는 이 예제의 검증 범위에 포함하지 않는다.

## 관련 문서

- [직렬화와 역직렬화](serialization)
- [Message Headers](spring-kafka-message-headers)
- [키 기반 파티셔닝과 순서 보장](key-partition-ordering)
- [Kafka Transaction](kafka-transactions)
- [Kafka Operation](kafka-operations)

세부 동작: [Kafka Binding](cloudevents-kafka-binding), [Java SDK](cloudevents-java-sdk), [Spring Kafka](cloudevents-spring-kafka), [검증 실습](cloudevents-labs).
