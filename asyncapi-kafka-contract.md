# AsyncAPI와 Kafka 메시지 계약

상위 문서: [이벤트 형식과 연동](kafka-integrations-index)

기준: AsyncAPI 3.0.0 · 확인: 2026-09-06.

## 책임

AsyncAPI는 애플리케이션이 어느 채널로 어떤 메시지를 보내거나 받는지 기술한다. CloudEvents는 이벤트 metadata, Schema Registry는 schema 저장·호환성 관리에 초점을 둔다. 함께 쓸 수 있지만 어느 하나가 나머지를 자동 구성하지 않는다.

## 3.0 구조

| 요소 | 의미 |
| --- | --- |
| servers | 연결할 메시징 서버 |
| channels | 주소와 메시지 집합 |
| messages | header·payload·content type |
| operations | 애플리케이션의 send 또는 receive |
| bindings | Kafka 같은 프로토콜별 추가 정보 |
| components | 재사용할 정의 |

action은 문서가 설명하는 애플리케이션 관점이다. Producer 문서를 Consumer 문서로 바꾸면서 send를 receive로만 뒤집으면 채널·설명·책임이 맞지 않을 수 있다.

## 최소 계약

다음은 주문 발행 애플리케이션의 문서 예다. server 주소는 예시이며 YAML 파싱과 로컬 참조 검사는 별도로 수행한다. broker 연결·코드 생성·실제 메시지 호환성 검증을 의미하지 않는다.

```yaml
asyncapi: 3.0.0
info:
  title: Order Event Publisher
  version: 1.0.0
servers:
  development:
    host: localhost:9092
    protocol: kafka
channels:
  orderEvents:
    address: orders.created
    messages:
      orderCreated:
        $ref: '#/components/messages/OrderCreated'
operations:
  publishOrderCreated:
    action: send
    channel:
      $ref: '#/channels/orderEvents'
    messages:
      - $ref: '#/channels/orderEvents/messages/orderCreated'
components:
  messages:
    OrderCreated:
      name: OrderCreated
      contentType: application/json
      payload:
        type: object
        required: [eventId, orderId]
        properties:
          eventId:
            type: string
          orderId:
            type: string
```

info.version은 이 API 문서의 버전이며 Kafka 버전이나 CloudEvents specversion이 아니다. operation 이름은 업무 동작을 나타내고 topic 주소와 별개다.

## Kafka Binding

파티션·복제 설정, message key와 group 정보 등은 각 binding object가 지원하는 위치와 bindingVersion을 확인해 기술한다. 명세에 적었다고 실제 토픽과 ACL이 자동 생성되는 것은 아니다.

key의 업무 의미도 기록한다. 주문별 순서가 필요하면 orderId를 key로 사용하는 계약과 직렬화 방법, 파티션 변경 영향을 함께 정한다. 예제에 key binding을 생략했다면 payload의 orderId가 자동으로 Kafka key가 되지 않는다.

## 계약 검사

| 검사 | 확인 |
| --- | --- |
| YAML 문법 | 문서 파싱 |
| AsyncAPI parser | 해당 명세 버전의 구조와 참조 |
| payload 검사 | 정상·잘못된 입력의 schema 검증 |
| 환경 대조 | topic, key, serializer, 실제 권한 |
| 변경 검사 | 생산자·소비자·DLT decoder 영향 |

문법 통과만으로 런타임 계약 일치를 선언하지 않는다. CI에서는 명세 parser, 실제 serializer round-trip, 소비자 호환성 검사를 구분한다. 이 페이지의 예제는 YAML과 내부 참조 정적 검사 범위이며 정식 AsyncAPI parser 및 broker 연동은 미실행이다.

## DLT 계약

원본 메시지의 성공 채널과 실패 복구 채널을 구분한다. 원시 bytes가 실릴 수 있는 DLT를 원본 JSON payload schema로 무조건 검증하면 역직렬화 실패 원문을 잃을 수 있다.

DLT 계약에는 원본 위치·오류 metadata·payload 표현·담당 시스템·재투입 정책을 설명한다. 민감 정보와 대용량 stack trace를 어디에 보존하는지도 별도 결정한다. [DLT 헤더와 보존](dlt-recovery-lifecycle)

근거: [AsyncAPI 3.0 명세](https://www.asyncapi.com/docs/reference/specification/v3.0.0), [Kafka bindings](https://www.asyncapi.com/docs/tutorials/kafka/bindings-with-kafka), [Kafka binding 명세](https://github.com/asyncapi/bindings/tree/master/kafka).
