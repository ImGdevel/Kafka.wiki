# Serialization

직렬화는 통신 규격과 호환성의 핵심이다.

<br />
## 처리 흐름

```mermaid
flowchart LR
  O["Object"] --> S["Serializer"]
  S --> B["bytes"]
  B --> B2["Deserializer"]
  B2 --> O2["Object"]
```

<br />
## 권장 포맷

- JSON은 디버깅이 빠르다.
- Avro는 스키마 관리가 쉬워 장기 운영에 적합하다.
- 프로토콜 타입은 바이트 효율이 높다.

<br />
## 설정 예시

```properties
spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer
```

<br />
## 운영 체크

- producer와 consumer의 직렬화 타입은 일치해야 한다.
- 스키마 변경은 소비자 반영 시점과 순서를 맞춘다.
- 역직렬화 실패는 별도 DLQ 경로로 수집한다.
