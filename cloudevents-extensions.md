# CloudEvents 확장 속성과 분산 추적

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: 명세 1.0.2와 해당 태그의 확장 문서, 별도 표시 항목은 확인일의 문서 · 확인일: 2026-09-06

공식 근거: [확장 속성 목록과 지위](https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/README.md), [코어 확장 규칙](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#extension-context-attributes)

> **확장 속성은 공통 메타데이터에 업무·전달 문맥을 더하며, 그 값을 실제 동작에 사용하는 기능은 별도로 연결한다.**

## 확장의 계약

확장 사용은 선택이다. 문서화된 확장 목록은 코어와 같은 필수 기능 목록이 아니며 변경될 수 있다. 명세의 이름·타입·직렬화 규칙은 그대로 따른다. 객체형 추가 정보가 필요하다고 확장에 임의 JSON 객체를 넣지 않는다.

이벤트를 중계할 때 알지 못하는 확장을 제거하면 이후 소비자의 라우팅·추적 계약을 잃을 수 있다. 반대로 외부 입력의 모든 확장을 신뢰한 업무 권한으로 사용해서도 안 된다. 보존과 신뢰 판단은 서로 다른 정책이다.

## 가능한 작업

| 속성 | 용도 | 자동으로 해주지 않는 일 |
| --- | --- | --- |
| partitionkey | 관련 이벤트의 분할 기준 전달 | Kafka partition 강제 지정 |
| traceparent / tracestate | 사건의 추적 문맥 전달 | span 생성·수집·저장 |
| dataref | 외부 저장 payload 참조 | 객체 다운로드와 인증 |
| sequence / sequencetype | source가 부여한 사건 순서 표현 | Kafka 전달 순서 복구 |
| expirytime | 만료 시각 전달 | Kafka 레코드 삭제나 소비 차단 |
| tenantid 등 자체 확장 | 조직 간 합의한 필터·분류 | 테넌트 접근권한 증명 |

expirytime과 확장 목록은 확인일의 비버전 문서를 참고한다. 나머지 아래 상세 근거는 1.0.2 태그를 사용한다.

## Partitioning

`partitionkey`는 이 확장을 사용하는 이벤트에서 비어 있지 않은 문자열이다. SDK interceptor를 opt-in하면 Kafka key로 연결할 수 있다. 명시적 partition 번호가 있으면 SDK 4.0.1 interceptor는 그 번호를 유지한다.

같은 주문 ID로 grouping한다고 모든 장애·재시도 경로의 순서가 복원되지는 않는다. retry topic이나 파티션 수 변경은 별도로 다룬다.

근거: [Partitioning extension](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/partitioning.md), [Kafka binding](cloudevents-kafka-binding).

## Distributed Tracing

```json
{
  "specversion": "1.0",
  "id": "evt-42",
  "source": "urn:example:orders",
  "type": "com.example.order.created.v1",
  "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
}
```

이 확장을 사용하면 traceparent가 필요하고 tracestate는 선택이다. Kafka binary에서는 ce_traceparent, HTTP binary에서는 ce-traceparent로 표현된다. 일반 HTTP traceparent 헤더와 CloudEvent의 ce-traceparent를 구분한다.

**여러 홉을 거치는 사건의 확장에는 전송 시작의 추적 문맥을 유지하며, 홉마다의 추적 정보로 계속 덮어쓰지 않는다.** 개별 홉의 계측은 전송 계층과 tracing 도구의 역할이다. SDK가 문자열을 운반했다는 것과 span이 backend에 기록되었다는 것은 다른 결과다.

근거: [Distributed Tracing extension](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/distributed-tracing.md).

## Dataref와 큰 payload

`dataref`를 사용하면 payload를 객체 저장소에 두고 위치만 이벤트로 전달할 수 있다. data와 dataref가 함께 있다면 같은 정보를 가리켜야 한다. 소비자의 접근권한, 객체 보존 기간, replay 기간을 함께 정한다.

예를 들어 이벤트를 30일 재처리할 수 있는데 객체는 하루 뒤 삭제된다면 참조만으로 재처리가 완성되지 않는다. URI를 수신했다고 임의 호스트에서 자동 다운로드하도록 구현하지 않는다.

근거: [Dataref](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/dataref.md).

## 순서와 만료

Sequence 확장은 사건의 상대 순서를 설명한다. sequencetype이 없으면 해석 계약을 외부에서 합의해야 한다. 정의된 Integer 방식에는 시작값·증분·32비트 wrap 규칙이 있으므로 단순 Kafka offset 대체 필드로 사용하지 않는다.

expirytime은 소비 여부를 판단할 정보다. 사용자가 만료 이벤트를 무시하려면 소비 코드나 플랫폼에서 그 정책을 구현해야 한다. TTL을 쓰지 않는 Kafka 토픽이 확장 속성만 보고 레코드를 제거하지 않는다.

근거: [Sequence](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/extensions/sequence.md), [Expiry Time](https://github.com/cloudevents/spec/blob/main/cloudevents/extensions/expirytime.md).

관련 문서: [필터링](cloudevents-routing), [보안과 관측](cloudevents-security-observability), [스키마 변경](cloudevents-schema-evolution).
