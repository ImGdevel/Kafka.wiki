# CloudEvents Java SDK

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: Java SDK 4.0.1 · 확인일: 2026-09-06

공식 근거: [SDK Core](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/core.md), [JSON Jackson](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/json-jackson.md), [SDK Kafka](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/kafka.md)

> **Java SDK는 이벤트 생성·복사·직렬화·binding 변환을 제공하고, payload의 업무 해석은 별도의 mapper로 연결한다.**

## 모듈 선택

| 모듈 | 제공 기능 | 필요한 상황 |
| --- | --- | --- |
| cloudevents-api | CloudEvent·CloudEventData 등의 계약 | 라이브러리 경계에서 이벤트 타입 공유 |
| cloudevents-core | builder, 기본 구현, format·extension provider | 이벤트 생성과 공통 처리 |
| cloudevents-json-jackson | JSON event format, POJO mapper | structured JSON과 DTO 변환 |
| cloudevents-kafka | serializer/deserializer, KafkaMessageFactory | Kafka headers/value 매핑 |
| cloudevents-http-basic | 범용 HTTP reader/writer | HTTP 라이브러리와 직접 연결 |
| cloudevents-spring | MVC·WebFlux·Messaging 변환기 | Spring의 HTTP/Message 추상화 연결 |

4.0.1은 이 문서의 재현 기준이다. 최신 SDK라는 의미가 아니며 모든 Spring 버전과의 통합 검증을 주장하지 않는다. 모듈 버전을 섞지 않고 프로젝트 의존성 충돌은 별도로 확인한다.

## 생성과 복사

```java
CloudEvent created = CloudEventBuilder.v1()
        .withId("evt-42")
        .withSource(URI.create("urn:example:orders"))
        .withType("com.example.order.created.v1")
        .withSubject("orders/42")
        .withExtension("tenantid", "tenant-a")
        .withData("application/json",
                "{\"orderId\":42}".getBytes(StandardCharsets.UTF_8))
        .build();

CloudEvent forwarded = CloudEventBuilder.from(created)
        .withExtension("route", "billing")
        .build();
```

입력은 주문 이벤트이고 출력은 route 확장을 추가한 이벤트다. 같은 사건의 전달이라는 가정에서 source/id를 유지했다. 새 업무 사건을 만드는 코드라면 식별 정책을 달리 정한다. `withoutData()`도 가능하나 Kafka null value 영향은 [데이터와 포맷](cloudevents-formats)을 따른다.

출처: [CloudEventBuilder 계약](https://github.com/cloudevents/sdk-java/blob/v4.0.1/core/src/main/java/io/cloudevents/core/builder/CloudEventBuilder.java).

## Format provider

```java
// io.cloudevents.core.provider.EventFormatProvider
EventFormat format = EventFormatProvider.getInstance()
        .resolveFormat("application/cloudevents+json");
if (format == null) {
    throw new IllegalStateException("JSON format module is missing");
}
byte[] envelope = format.serialize(created);
CloudEvent restored = format.deserialize(envelope);
```

Format 구현은 ServiceLoader로 등록된다. 의존성을 추가하지 않았거나 지원하지 않는 media type이면 resolve 결과를 확인해야 한다. 특히 SDK 문서 일부 예전 import 예제와 실제 패키지가 다를 수 있어 4.0.1 태그 소스를 기준으로 했다.

출처: [EventFormatProvider 구현](https://github.com/cloudevents/sdk-java/blob/v4.0.1/core/src/main/java/io/cloudevents/core/provider/EventFormatProvider.java).

## data와 POJO

`getData()`는 data가 없으면 null일 수 있다. 바이트를 읽는 기본 경로는 `getData().toBytes()`지만 호출 전에 존재 여부를 판단한다. DTO가 필요하면 `PojoCloudEventDataMapper`와 ObjectMapper로 목표 타입을 명시한다.

```java
PojoCloudEventData<Order> mapped = CloudEventUtils.mapData(
        event, PojoCloudEventDataMapper.from(objectMapper, Order.class));
if (mapped == null) {
    throw new IllegalArgumentException("Order data is required");
}
Order order = mapped.getValue();
```

위 조각은 Order와 ObjectMapper가 준비된 조건의 API 예다. envelope 검증과 Order의 금액·상태 검증은 별개다. 예외가 어디서 발생하길 원하는지에 따라 listener 안에서 변환하거나 deserializer mapper로 옮긴다.

## Deserializer mapper 설정

SDK 4.0.1의 `cloudevents.datamapper`는 **CloudEventDataMapper 인스턴스**를 받는다. 이 설정을 클래스명 문자열 하나로 YAML에 넣으면 자동 생성된다고 가정하지 않는다. 소스는 실제 인스턴스 타입을 검사한다.

Mapper를 deserializer에 넣으면 DTO 변환 실패도 listener 진입 전 실패가 된다. 업무 코드에서 mapper를 호출하면 파싱 후의 처리 예외로 구분하기 쉽다. [오류와 DLT](cloudevents-reliability)

출처: [CloudEventDeserializer.configure](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/CloudEventDeserializer.java).

## Reader·Writer 확장

```mermaid
flowchart LR
    A[전송 headers와 body] --> B[MessageReader]
    B --> C[CloudEvent]
    C --> D[업무 검사 또는 변환]
    D --> E[MessageWriter]
    E --> F[다른 전송 headers와 body]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,C,D,F primary
    class B,E accent
```

새 전송 라이브러리를 붙일 때 reader/writer를 구현하거나 기존 MessageFactory를 사용한다. CloudEvent 객체를 중간에 두면 `ce-`와 `ce_` 같은 binding 차이를 코드 곳곳에 직접 구현하지 않아도 된다.

검증: builder·format·Kafka serializer의 실제 결과는 [검증 실습](cloudevents-labs). 위 POJO 조각과 Spring 통합은 별도 실행 검증을 하지 않았다.
