# CloudEvents 데이터와 이벤트 포맷

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: 명세·JSON format 1.0.2, Java SDK 4.0.1 · 확인일: 2026-09-06

공식 근거: [JSON format](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md), [Protobuf format](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/protobuf-format.md)

> **포맷은 이벤트 전체를 바이트로 표현하고, datacontenttype은 그 안의 업무 데이터 형식을 설명한다.**

## 세 가지 선택

| 선택 | 예 | 결정하는 부분 |
| --- | --- | --- |
| content mode | binary / structured | 메타데이터를 전송 헤더에 둘지 envelope에 둘지 |
| event format | JSON / Protobuf | structured 이벤트 전체 표현 |
| data 형식 | JSON 주문 / Avro 데이터 / 이미지 바이트 | 업무 payload 표현 |

Binary mode에서 JSON format 라이브러리를 무조건 사용해야 하는 것은 아니다. 이미 인코딩한 data 바이트를 Kafka value로 보낼 수 있다. Structured JSON을 쓰려면 JSON event format 구현이 필요하다.

## JSON 표현

```json
{
  "specversion": "1.0",
  "id": "evt-42",
  "source": "urn:example:orders",
  "type": "com.example.order.created.v1",
  "datacontenttype": "application/json",
  "tenantid": "tenant-a",
  "data": {"orderId": 42, "amount": 12000}
}
```

확장 속성은 별도 `extensions` 객체 안이 아니라 최상위 속성으로 표현한다. JSON data는 객체뿐 아니라 배열·문자열·수치 등 JSON 값일 수 있다. 주문 객체를 문자열로 두 번 JSON 인코딩하면 소비자가 기대하는 구조가 달라진다.

JSON format에서는 datacontenttype을 생략한 data를 JSON으로 해석하는 규칙이 있다. 이 기본값을 임의의 바이너리 data에 적용하지 않는다. 다른 format이나 binding으로 중계할 때는 이 암묵적 의미도 보존해야 한다.

## 바이너리 data

```json
{
  "specversion": "1.0",
  "id": "blob-1",
  "source": "urn:example:files",
  "type": "com.example.file.created.v1",
  "datacontenttype": "application/octet-stream",
  "data_base64": "AQID"
}
```

`data_base64`와 `data`는 동시에 넣지 않는다. Base64는 암호화가 아니다. 위 내용은 1, 2, 3 바이트를 표현한다. JSON envelope를 읽는 것과 안의 바이트를 도메인 타입으로 해석하는 것은 서로 다른 단계다.

## data 생략과 Kafka null

CloudEvent는 data 없이도 유효할 수 있다. 그러나 Kafka binary mode에서 data가 없으면 record value가 null이 될 수 있다. **로그 컴팩션 토픽에서는 null value의 tombstone 의미까지 고려해야 한다.**

SDK 4.0.1 실습에서 data 없는 binary 이벤트는 null value와 CloudEvents 헤더로 표현되었고 다시 이벤트로 읽혔다. 반면 null CloudEvent 객체를 serializer에 직접 넘긴 것은 예외가 발생했다. data 없는 이벤트와 null 객체를 구분한다. 삭제 이벤트를 계속 보존해야 하는 토픽이라면 structured envelope 또는 명시적 삭제 data 등 업무 계약을 정한다.

출처: [SDK Kafka writer](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/impl/BaseKafkaMessageWriterImpl.java), [Kafka tombstone 문서](spring-kafka-tombstone-records).

## 다른 포맷과 batch

- JSON은 범용 텍스트 상호운용에 적합하고 JSON 모듈로 직렬화한다.
- Protobuf event format은 이벤트 envelope 자체의 바이너리 표현이다.
- Avro event format과 Avro Compact는 같은 이름의 별칭이 아니다.
- Java SDK의 모듈 존재와 명세의 안정화 상태는 별도로 확인한다.

JSON format은 batch 표현도 정의하지만 **Kafka binding 1.0.2에는 batch content mode가 없다.** Kafka client의 배치 전송, Spring batch listener, 여러 이벤트를 하나의 JSON 배열로 포장하는 작업을 같은 기능으로 취급하지 않는다.

공식 근거: [JSON batch](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md#4-json-batch-format), [Kafka binding](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md), [포맷 상태표](https://github.com/cloudevents/spec/blob/main/README.md).

관련 문서: [Java SDK](cloudevents-java-sdk), [Kafka binding](cloudevents-kafka-binding), [검증 실습](cloudevents-labs).
