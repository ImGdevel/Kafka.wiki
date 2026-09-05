# CloudEvents HTTP 중계와 Spring Web

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: HTTP binding 1.0.2, Java SDK 4.0.1 · 확인일: 2026-09-06

공식 근거: [HTTP binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/http-protocol-binding.md), [HTTP Basic SDK](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/http-basic.md), [Spring SDK](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/spring.md)

> **HTTP reader는 요청의 속성과 body를 이벤트로 읽고, Kafka writer는 같은 이벤트를 Kafka 레코드로 다시 표현한다.**

## HTTP 표현

| 구분 | Binary HTTP | Structured JSON HTTP |
| --- | --- | --- |
| 속성 | ce-id, ce-source, ce-type, ce-specversion 등 | JSON envelope 내부 |
| Content-Type | data의 형식 | application/cloudevents+json |
| body | data | 이벤트 전체 |
| Kafka 전환 | ce-를 ce_로 매핑 | 같은 event format을 다시 기록 |

HTTP 헤더 규칙과 Kafka의 헤더 규칙이 다르므로 단순한 Map 복사를 중계 구현으로 삼지 않는다. 문자열 escaping과 형식 판별도 binding 구현에 맡기는 것이 안전하다.

## 입력 예

```http
POST /events HTTP/1.1
Host: localhost:8080
Content-Type: application/json
ce-specversion: 1.0
ce-id: bridge-1
ce-source: urn:example:orders
ce-type: com.example.order.created.v1
ce-tenantid: tenant-a

{"orderId":42}
```

이 입력을 Kafka binary로 쓰면 ce_id·ce_source 등의 헤더와 주문 JSON value가 된다. 변환만 한 경우 source/id와 data를 유지한다. HTTP 요청을 수신한 시점에 새로운 사건 ID를 발급하는 정책과 구분한다.

## SDK 중계

```java
CloudEvent input = HttpMessageFactory.createReader(httpHeaders, body).toEvent();
RecordHeaders kafkaHeaders = new RecordHeaders();
byte[] kafkaValue = serializer.serialize("orders.events", kafkaHeaders, input);
CloudEvent restored = deserializer.deserialize(
        "orders.events", kafkaHeaders, kafkaValue);
HttpMessageFactory.createWriter(outgoingHeaders::put, sendBody::set)
        .writeBinary(restored);
```

HttpMessageFactory는 HTTP client/server를 직접 구동하지 않는다. 이 조각에서 headers와 body를 얻고 응답을 보내는 일은 사용하는 HTTP 라이브러리의 책임이다. 완전한 브로커 없는 실행 코드는 [검증 실습](cloudevents-labs)에 있다.

## Spring MVC·WebFlux·Messaging

| 구성 요소 | 적용 위치 | 지원 범위 |
| --- | --- | --- |
| CloudEventHttpMessageConverter | MVC message converters | HTTP 요청·응답의 CloudEvent |
| CloudEventHttpMessageReader / Writer | WebFlux codecs | reactive HTTP 입력·출력 |
| CloudEventHttpUtils | HTTP headers와 이벤트 속성 | binary에서 DTO body와 속성 분리 |
| CloudEventMessageConverter | Spring Messaging | Message와 CloudEvent 변환 |
| CloudEventEncoder / Decoder | Spring codec, RSocket 등 | headers가 없는 structured 표현 |

MVC에서는 converter를 WebMvcConfigurer에 등록하고, WebFlux에서는 CodecConfigurer에 reader/writer를 등록한다. MVC용 converter를 WebFlux에 추가하는 것만으로 codec이 활성화되지 않는다. SDK Spring 모듈 외에 web 또는 webflux 의존성도 필요하다.

Spring Messaging converter는 Spring Message 변환 계약이다. **Spring Kafka의 RecordMessageConverter와 같은 인터페이스로 간주해 무조건 주입하지 않는다.** Kafka 직렬화 경로와 연결되는 지점을 선택해야 한다.

출처: [CloudEventMessageConverter 구현](https://github.com/cloudevents/sdk-java/blob/v4.0.1/spring/src/main/java/io/cloudevents/spring/messaging/CloudEventMessageConverter.java).

## HTTP 응답과 Kafka 확정

```mermaid
flowchart LR
    A[HTTP 요청] --> B[인증과 이벤트 파싱]
    B --> C[Kafka 발행]
    C --> D[발행 결과 또는 트랜잭션 확정]
    D --> E[HTTP 응답]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,B,C,E primary
    class D accent
```

위 흐름은 Kafka 기록 이후 성공 응답을 주는 설계 예다. 메모리에 접수한 뒤 즉시 응답하는 API라면 장애 시 유실·재시도 계약이 달라진다. Kafka 성공 뒤 HTTP 응답이 유실되면 클라이언트가 재전송할 수 있으므로 중복 처리가 필요하다.

CloudEvents는 HTTP 성공 응답과 Kafka commit을 원자적으로 묶지 않는다. 중계 지점의 응답·재시도·id 유지 정책을 명시한다.

## 검증 범위

SDK로 HTTP binary → Kafka binary → HTTP binary를 실행해 헤더 이름 변환, source/id·확장·data 보존을 확인했다. 실제 HTTP 서버, 네트워크, Spring MVC/WebFlux, Kafka broker 전송은 실행하지 않았다.

관련 문서: [Kafka binding](cloudevents-kafka-binding), [신뢰성과 복구](cloudevents-reliability), [보안과 관측](cloudevents-security-observability).
