# Schema Registry

상위 문서: [이벤트 형식과 연동](kafka-integrations-index)

CloudEvents의 dataschema 설명에서 이어서, 실제 스키마 등록·직렬화·호환성 검사를 다룬다. 여기서는 Confluent Schema Registry의 공식 current 문서를 기준으로 한다. 다른 Registry 구현이 동일한 wire format·API·호환성 정책을 제공한다고 가정하지 않는다. 확인: 2026-09-06.

## 문서

- [등록과 SerDes 연동](schema-registry-serdes)
- [호환성과 배포·DLT 복구](schema-registry-evolution)
- [실제 Registry와 Avro 검증](schema-registry-labs)

## 책임 구분

| 구성 | 책임 |
| --- | --- |
| 스키마 | 레코드 구조와 읽기 규칙 |
| Registry | 스키마·subject·버전·호환성 관리 |
| Serializer | 객체를 계약에 맞춰 바이트로 변환 |
| Deserializer | writer schema를 확인하고 데이터 복원 |
| 업무 검증 | 금액 단위·상태 전이·이벤트 의미 확인 |

스키마가 등록됐다는 사실만으로 모든 Producer가 올바른 데이터를 보내는 것은 아니다. Registry 사용을 우회한 클라이언트, 제품별 broker 검증 기능, 애플리케이션 검증을 구분한다.

## 기존 문서

- [CloudEvents 스키마 변경](cloudevents-schema-evolution)
- [Spring 직렬화와 변환](spring-kafka-serialization-deserialization-message-conversion)
- [재실행 안전성](dlt-replay-safety)

후속 [실습](schema-registry-labs)은 Confluent Schema Registry 8.3.1과 Kafka 4.1.2에서 등록·호환성·Avro 왕복·Kafka 바이트 전송 21개 검사를 실행했다. 현재 프로젝트의 의존성·serializer는 변경하지 않았으며 Spring·다른 schema 포맷·운영 장애는 별도 검증 범위다.

근거: [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html).
