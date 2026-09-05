# CloudEvents 스키마와 버전 변경

연동 문서: [Registry 등록과 호환성](schema-registry), [AsyncAPI 메시지 계약](asyncapi-kafka-contract)

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CloudEvents 1.0.2와 Primer · 확인일: 2026-09-06

공식 근거: [dataschema 계약](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md#dataschema), [Primer 버전 관리](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md#versioning-of-cloudevents)

> **이벤트 계약 변경은 envelope 버전, 사건 종류, payload 스키마를 나누어 관리한다.**

## 세 가지 버전

| 구분 | 의미 | 변경 예 |
| --- | --- | --- |
| specversion | CloudEvents 공통 모델 | 1.0; 업무 버전으로 바꾸지 않음 |
| type | 사건의 의미와 소비자 계약 | com.example.order.created.v1 |
| dataschema | data가 따르는 스키마 | https://schemas.example/orders/created-v1.json |

type 이름의 v1은 이 문서의 설계 예다. 모든 type에 버전 suffix가 필수라는 명세 규칙은 없다. 같은 schema URI를 사용해도 SDK가 그 URI에서 파일을 가져와 검사하는 것은 아니다.

## 변경 판단

| 변경 | 검토 항목 | 예시 정책 |
| --- | --- | --- |
| 선택 필드 추가 | 기존 소비자가 미지 필드를 허용하는가 | 같은 계약 유지 가능성 확인 |
| 필드 제거·이름 변경 | 기존 소비자가 필수를 기대하는가 | 새 schema/type 또는 전환기 |
| 수치 → 문자열 | 파서·비교·정밀도가 달라지는가 | 새 계약 검토 |
| 사건 의미 변경 | 같은 이벤트를 구독해도 되는가 | 새로운 type |
| 추적 확장 추가 | 미지원 소비자가 보존·무시 가능한가 | 코어 버전 유지 |

위 판단은 운영 정책 예시다. 실제 호환성은 사용하는 JSON/Avro/Protobuf 스키마와 소비 코드에 따라 다르다. 명세는 호환되지 않는 schema 변경을 다른 URI로 반영하도록 권고한다.

## 데이터 계약 예

```json
{
  "specversion": "1.0",
  "id": "evt-42",
  "source": "urn:example:orders",
  "type": "com.example.order.created.v2",
  "dataschema": "https://schemas.example/orders/created-v2.json",
  "datacontenttype": "application/json",
  "data": {"orderId": 42, "total": {"currency": "KRW", "value": 12000}}
}
```

기존 amount 숫자를 통화가 있는 total 객체로 바꾸는 예다. 예시 URI는 실제 다운로드 주소가 아니다. 소비자는 type별로 해석 경로를 선택하고 해당 data 계약을 검증한다.

## Registry와 serializer

Schema Registry는 CloudEvents의 dataschema와 결합할 수 있으나 동일한 기능이 아니다. Registry 등록 ID, wire prefix, Avro schema 해석, serializer 설정은 선택한 제품과 통합 규칙에 따른다.

Avro data가 있다고 envelope도 Avro인 것은 아니다. JSON CloudEvent 안에 바이너리 data를 넣는 경로와 Avro envelope를 쓰는 경로의 decoder를 구분한다. [외부 연동](cloudevents-ecosystem)의 Debezium converter가 이 두 선택을 별도로 제공한다.

## 기존 JSON 도입

1. 기존 사건의 식별 정보와 source 범위를 정한다.
2. 기존 JSON을 data로 유지할지 도메인 스키마도 바꿀지 분리한다.
3. 구형 소비자와 새 소비자가 읽을 토픽·format을 정한다.
4. 변환 서비스의 중복·실패·DLT 경로를 준비한다.
5. 필드 누락, 미지원 type, 과거 이벤트 replay를 검증한다.
6. 소비자 전환을 확인한 뒤 구형 경로를 종료한다.

한 토픽에 일반 JSON과 CloudEvent를 섞으면 단일 CloudEventDeserializer가 일반 JSON에서 실패할 수 있다. 별도 토픽, 명시적 구분 또는 raw-byte 파싱 경로를 선택한다.

## Replay와 보존

과거 schema의 이벤트는 retention 기간이나 외부 보관소에 계속 남는다. 현재 producer만 새 schema를 보낸다는 이유로 오래된 decoder를 즉시 제거하지 않는다. DLT 재처리 시에도 당시 type·dataschema를 보존한다.

같은 사건을 다른 format으로 재인코딩하는 것과 새 의미의 사건을 만드는 것을 구분한다. source/id 유지 여부를 코드 변경과 함께 검토한다.

관련 문서: [데이터와 포맷](cloudevents-formats), [재시도와 DLT](cloudevents-reliability), [속성과 식별](cloudevents-attributes).
