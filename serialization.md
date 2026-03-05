# Serialization

Serializer와 Deserializer는 “저장 형식”과 “호환성”을 동시에 결정한다.

<br>
## 처리 흐름

```mermaid
flowchart LR
  O["Object"] --> S["Serializer"] --> B["bytes"]
  B --> D["Deserializer"] --> O2["Object"]
```

<br>
## 포맷 선택

| 포맷 | 장점 | 유의점 |
|---|---|---|
| JSON | 디버깅이 쉬움 | 스키마 변경 시 호환성 관리 필요 |
| Avro | 스키마 중앙관리 | Registry 운영 필요 |
| Protobuf | 바이트 효율성 | 초기 도입 비용 있음 |

<br>
## 프로젝트 구성

- producer: `JsonSerializer`
- consumer: `JsonDeserializer`
- `spring.json.trusted.packages`, `spring.json.value.default.type`을 application 설정에서 고정

```properties
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.properties.spring.json.trusted.packages=com.study.messaging.dto
```

<br>
## 운영 주의

- 역직렬화 실패는 흔한 DLT 원인이다.
- 메시지 스키마를 바꿀 때는 이전 버전과의 하위 호환을 먼저 검증한다.
- `value` 형식 변경은 소비자 버전을 함께 갱신한다.

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/design/
- https://docs.spring.io/spring-kafka/reference/
