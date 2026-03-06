# 키 기반 파티셔닝과 순서 보장

순서 보장은 “토픽 전체”가 아니라 “파티션 내부” 기준이다.

그래서 key 설계가 곧 순서 보장 범위 설계가 된다.

<br />

## 【같은 key가 중요한 이유】

- 같은 key는 보통 같은 파티션으로 간다.
- 같은 파티션 안에서는 offset이 증가하는 순서로 기록된다.
- 따라서 같은 엔티티를 같은 key로 보내면 순서 추적이 쉬워진다.

반대로 key가 없으면 분산은 되지만, 엔티티 단위 순서 제어는 약해진다.

<br />

## 【프로젝트 코드에서 key가 전달되는 지점】

- 요청 바디: [MessageRequest.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageRequest.java)
- API 수신: [MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- Kafka 발행: [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

key가 비어 있지 않으면 ops.send(topic, key, payload) 경로를 탄다.

<br />

## 【실습으로 확인하는 절차】

```bash
docker compose up -d
./gradlew bootRun
```

같은 key로 연속 발행:

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"key":"user-1","message":"m1"}'

curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"key":"user-1","message":"m2"}'
```

로그에서 확인:

- key=user-1 두 메시지의 partition 값이 같은지
- offset이 증가 순서(m1 < m2)인지

<br />

## 【테스트 코드로 이미 검증된 항목】

통합 테스트 sameKeyGoesToSamePartitionAndKeepsOrder가 아래를 검증한다.

- 두 레코드 key가 동일한지
- 두 레코드 partition이 동일한지
- 첫 레코드 offset이 두 번째보다 작은지

테스트 위치:
- [KafkaMessagingIntegrationTest.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/test/java/com/study/kafka/KafkaMessagingIntegrationTest.java)

<br />

## 【파티션 수 변경 시 주의】

파티션 수를 늘리면 key 해시 모듈로 결과가 달라질 수 있다.
즉 과거와 동일 key라도 새 파티션으로 매핑될 수 있다.

그래서 파티션 증가 작업은 아래를 같이 본다.

- 순서 보장이 필요한 key 목록
- 소비자 상태 저장소(있다면) 재배치 영향
- 롤링 배포 시점의 리밸런싱 영향

<br />

## 【정리】

키 전략은 단순 라우팅 옵션이 아니다.

- 순서 범위
- 병렬성
- 장애 시 재처리 추적 난이도

이 세 가지를 동시에 결정한다.

관련 문서:
- [Producer 기초](producer)
- [컨슈머 리밸런싱](consumer-rebalancing)

## Reference
- https://kafka.apache.org/documentation/
