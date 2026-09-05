# CloudEvents 외부 시스템 연동

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: 확인일의 Debezium 3.6 문서와 Knative 공식 문서 · 확인일: 2026-09-06

공식 근거: [Debezium CloudEvents](https://debezium.io/documentation/reference/stable/integrations/cloudevents.html), [Knative Eventing](https://knative.dev/docs/eventing/), [Knative Triggers](https://knative.dev/docs/eventing/triggers/)

> **외부 도구는 DB 변경을 CloudEvents로 만들거나, 이벤트를 속성으로 분기해 서비스에 전달하는 실행 기능을 제공한다.**

## 역할 비교

| 구성 | 맡는 일 | CloudEvents 코어와의 차이 |
| --- | --- | --- |
| Java SDK | 객체·바이트 변환 | broker나 구독 서버를 띄우지 않음 |
| Debezium converter | DB 변경 record의 이벤트 표현 | CDC와 Connect 구성 필요 |
| Knative Eventing | Source·Broker·Trigger·Sink 연결 | Kubernetes 실행 플랫폼 |
| 자체 Spring 서비스 | HTTP/Kafka 중계·업무 처리 | 복구와 계약을 직접 구현 |

## Debezium CDC

Debezium의 CloudEventsConverter는 Kafka Connect value converter다. SDK CloudEventSerializer와 같은 설정 위치에 넣는 클래스가 아니다. 확인한 3.6 문서는 CloudEvents 지원을 **incubating**으로 표시하고, structured mapping을 지원한다.

```json
{
  "value.converter": "io.debezium.converters.CloudEventsConverter",
  "value.converter.serializer.type": "json",
  "value.converter.data.serializer.type": "json"
}
```

기존 connector 설정에 추가하는 조각이다. 연결 정보, key converter, 토픽, connector별 설정은 생략했다. Envelope와 data의 format을 별도 선택할 수 있으며 JSON·Avro 조합에 따라 소비자의 decoder와 registry 설정이 달라진다.

DB 변경의 before/after와 Debezium 메타데이터가 업무 도메인 이벤트와 자동으로 동일해지는 것은 아니다. Outbox 변환처럼 앞단에서 메타데이터를 제거하면 converter가 필요한 source/op/transaction 정보를 헤더 등으로 보존하는 구성이 필요하다.

근거: [Debezium 설정과 metadata.source](https://debezium.io/documentation/reference/stable/integrations/cloudevents.html#_configuration_of_sources_of_metadata_and_some_cloudevents_fields).

## Knative Eventing

```mermaid
flowchart LR
    A[Event Source] --> B[Knative Broker]
    B --> C[Trigger 속성 필터]
    C --> D[HTTP Sink]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,D primary
    class B,C accent
```

Source가 이벤트를 만들고 Broker가 수신하며 Trigger가 구독 조건을 표현한다. Sink는 HTTP POST로 CloudEvent를 받을 수 있다. Broker 구현이 Kafka를 사용할 수 있어도 Knative Broker와 Kafka broker는 같은 API 객체가 아니다.

## Trigger 예

아래는 설치된 Eventing과 준비된 default Broker·order-handler 서비스가 있다는 가정의 구성 예다.

```yaml
apiVersion: eventing.knative.dev/v1
kind: Trigger
metadata:
  name: order-created
spec:
  broker: default
  filters:
    - exact:
        type: com.example.order.created.v1
  subscriber:
    ref:
      apiVersion: v1
      kind: Service
      name: order-handler
```

현재 문서는 exact·prefix·suffix·all·any·not·cesql 조건을 설명한다. Knative 1.15+의 CESQL은 1.0 기준이다. 실제 설치 버전·Broker 구현의 지원을 확인해야 하며 YAML은 이번 작업에서 배포하지 않았다.

기존 `filter.attributes`와 새 `filters`를 함께 지정했을 때의 우선순위도 공식 문서에 있다. 새 구성은 혼용하지 않고 하나의 방식으로 관리하는 편이 명확하다.

## 연결 전 확인

- 실제 생산물의 headers와 value가 SDK가 기대하는 binding에 맞는가.
- CDC type과 업무 type을 그대로 공유할지 변환할지 정했는가.
- key·partition·source/id가 중계 후에도 의도한 의미인가.
- schema 또는 registry wire 형식을 decoder가 지원하는가.
- 구독 실패·DLT·replay 정책을 어느 시스템이 맡는가.

관련 문서: [Kafka Connect](kafka-connect-intro), [필터링과 CESQL](cloudevents-routing), [HTTP 중계](cloudevents-http-spring), [스키마 변경](cloudevents-schema-evolution).
