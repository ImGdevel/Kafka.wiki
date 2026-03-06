# 직렬화와 역직렬화

Kafka에는 바이트만 저장된다.

그래서 프로듀서 직렬화 설정과 컨슈머 역직렬화 설정이 맞지 않으면, 소비 단계에서 바로 실패한다.

<br />

## 【현재 프로젝트 직렬화 구성】

application.yaml 기준 값:

- 키 직렬화: StringSerializer
- 값 직렬화: JsonSerializer
- 키 역직렬화: StringDeserializer
- 값 역직렬화: JsonDeserializer
- JSON 신뢰 패키지 설정(spring.json.trusted.packages): com.study.messaging.dto
- JSON 기본 타입 설정(spring.json.value.default.type): com.study.messaging.dto.MessagePayload

설정 위치:
- [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

DTO 타입:
- [MessagePayload.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/messaging/dto/MessagePayload.java)

<br />

## 【발행과 소비에서 타입이 맞는 지점】

- 발행: MessagePayload 객체를 전송
- 소비: ConsumerRecord<String, MessagePayload>로 수신

관련 코드:
- [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)
- [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- [DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)

<br />

## 【이 구성이 필요한 이유】

### 키는 문자열 그대로 유지

키는 파티션 결정과 순서 보장에 쓰이고, 문자열이면 운영 중 확인이 쉽다.

### 값은 JSON 객체로 전달

메시지 본문은 DTO로 다루는 쪽이 코드 안정성이 높다.
String 기반 수동 파싱보다 리스너 시그니처가 명확해진다.

### trusted.packages와 default.type

JsonDeserializer는 신뢰할 패키지를 제한해야 한다.
기본 타입을 맞춰두면 헤더 타입 정보가 없거나 달라도 수신 타입을 고정하기 쉽다.

<br />

## 【실습으로 확인하는 최소 절차】

```bash
docker compose up -d
./gradlew bootRun
```

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"hello-json","key":"user-1"}'
```

정상 동작이면 리스너 로그에서 아래를 함께 확인한다.

- value: DTO 내부 message 값
- key: 전송한 key 값
- partition / offset

<br />

## 【실패가 자주 나는 지점】

### trusted.packages 누락

- JsonDeserializer가 타입 신뢰 검증에서 실패한다.
- 증상: 역직렬화 예외로 리스너 진입 전 실패

### default.type 오타 또는 타입 불일치

- MessagePayload가 아닌 타입으로 파싱을 시도해 실패한다.
- 증상: payload 필드 접근 전에 역직렬화 예외

### producer/consumer 포맷 불일치

- 프로듀서는 JSON, 컨슈머는 String 역직렬화처럼 포맷이 다르면 깨진다.

<br />

## 【트랜잭션 설정과의 연결점】

이 프로젝트는 transaction-id-prefix를 사용해 트랜잭션 발행을 켜둔 상태다.
그래서 발행 코드는 executeInTransaction 경계 안에서 직렬화가 수행된다.

직렬화 자체는 트랜잭션을 보장하지 않지만, 트랜잭션 안에서 실패하면 해당 발행 단위는 abort 경로로 간다.

EOS 전체 맥락은 다음 문서와 같이 본다.
[멱등 프로듀서와 EOS 트랜잭션](idempotent-producer-exactly-once)

<br />

## 【정리】

직렬화 문서는 설정 나열보다 타입 일치 확인이 핵심이다.

- producer value serializer와 consumer value deserializer가 같은 포맷인지
- trusted.packages와 default.type이 실제 DTO와 맞는지
- 리스너 시그니처가 DTO 타입과 맞는지

여기서 어긋나면 메시지는 브로커에 들어가도 소비 단계에서 바로 막힌다.

## Reference
- https://docs.spring.io/spring-kafka/reference/kafka/serdes.html
- https://kafka.apache.org/41/generated/producer_config.html
- https://kafka.apache.org/41/generated/consumer_config.html
