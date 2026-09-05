# 스키마 등록과 SerDes

상위 문서: [Schema Registry](schema-registry)

## ID와 Subject

Schema ID는 스키마 조회에 사용하고 subject는 호환성·버전 이력을 관리하는 이름이다. Subject 안의 version 번호와 schema ID를 같은 값으로 사용하지 않는다. 서로 다른 Registry 환경의 숫자 ID가 동일한 스키마를 뜻한다고 가정하지 않는다.

| 전략 | value subject 형태 | 계약 범위 |
| --- | --- | --- |
| TopicNameStrategy | orders-value | 토픽의 value |
| RecordNameStrategy | com.example.OrderCreated | 동일 레코드 이름 |
| TopicRecordNameStrategy | orders-com.example.OrderCreated | 토픽과 레코드 이름 조합 |

하나의 토픽에 여러 이벤트 타입을 넣으려면 subject와 consumer의 타입 구분 방법을 함께 정한다. 이름 전략을 바꾸면 호환성 검사의 범위도 달라진다.

## Avro 예

다음은 등록할 스키마 파일 order-v1.avsc의 예다.

```json
{
  "type": "record",
  "name": "OrderCreated",
  "namespace": "com.example",
  "fields": [
    {"name": "eventId", "type": "string"},
    {"name": "orderId", "type": "string"},
    {"name": "amountMinor", "type": "long"}
  ]
}
```

amountMinor가 통화의 최소 단위라는 의미와 currency의 적용 범위는 업무 계약에도 명시한다. 구조상 long으로 읽히는 것과 금액의 의미가 일치하는 것은 다르다.

## 등록 요청

로컬 실습 Registry를 가정한 PowerShell 예다. 인증·TLS는 생략했으며 실제로 실행하지 않았다.

```powershell
$schemaText = Get-Content -Raw ./order-v1.avsc
$registrationBody = @{schemaType='AVRO'; schema=$schemaText} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri 'http://localhost:8081/subjects/orders-value/versions' -ContentType 'application/vnd.schemaregistry.v1+json' -Body $registrationBody
Invoke-RestMethod -Uri 'http://localhost:8081/subjects/orders-value/versions/latest'
```

등록 응답의 ID와 subject version을 따로 기록한다. 운영에서는 누가 어떤 schema를 배포하는지 관리하고, 애플리케이션의 자동 등록 허용 여부를 정한다.

## 직렬화 경로

Confluent의 일반적인 payload prefix 방식은 식별 바이트와 schema ID를 payload에 포함한다. Protobuf는 메시지 인덱스 정보도 고려해야 한다. 최신 제품에는 header 기반 식별 선택지도 있으므로 사용 중인 serializer와 wire 방식을 고정한다. 단순 JSON Consumer로 Avro 바이트를 읽을 수는 없다.

Avro는 GenericRecord 또는 생성한 SpecificRecord, Protobuf는 해당 메시지와 schema reference, JSON Schema는 JSON 데이터와 스키마 검증을 함께 다룬다. 세 포맷의 호환성 규칙과 반환 타입이 같지는 않다.

기본 Generic Avro reader는 writer schema로 읽으며 Registry의 latest를 자동 적용하지 않는다. 후속 [실습](schema-registry-labs)에서 v2를 등록해도 v1 바이트의 기본 읽기 결과에는 새 필드가 없었고, 명시적 v2 reader를 전달해야 default가 적용되는 것을 확인했다.

## Spring 연동

ProducerFactory와 ConsumerFactory의 key/value serializer·deserializer 및 schema.registry.url을 맞춘다. 인증 설정은 Kafka broker 접속과 Registry 접속을 각각 확인한다. 클래스 이름만 교체해도 기존 String payload가 자동으로 Avro record로 바뀌지는 않는다.

DLT로 raw bytes를 보내는 경로는 정상 Avro serializer 경로와 구분한다. 복구 시 원문을 다시 serialize하면 이중 인코딩이 될 수 있다. [CloudEvents 원문 보존](cloudevents-reliability)

## 검증 범위

- 등록 schema ID로 실제 writer schema를 조회한다.
- 같은 입력을 serializer와 deserializer로 왕복한다.
- Registry 연결 실패와 cache가 없는 새 schema를 구분한다.
- raw bytes DLT를 복원하고 원래 event ID를 확인한다.
- 다른 환경으로 이전할 때 ID와 schema의 매핑을 검증한다.

후속 [실습](schema-registry-labs)에서 ID 조회·Avro 왕복·실제 Kafka 바이트 보존을 검증했다. Registry 장애와 cache, 실제 DLT 라우팅, 환경 간 ID 이전은 미검증이다. 위 PowerShell 예제 자체 대신 실습의 Java HTTP 클라이언트로 등록 API를 실행했다.

근거: [SerDes와 subject 전략](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html), [Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html).
