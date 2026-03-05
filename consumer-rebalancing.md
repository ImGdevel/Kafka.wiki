# 컨슈머 리밸런싱

컨슈머 리밸런싱은 Consumer Group 내 파티션 소유권을 다시 배분하는 과정이다.

<br />

## 【리밸런싱 발생 조건】
- 컨슈머 인스턴스 추가
- 컨슈머 인스턴스 제거(정상 종료/장애)
- session.timeout.ms 초과(heartbeat 미수신)
- max.poll.interval.ms 초과(poll() 호출 지연)
- 토픽 파티션 수 변경

<br />

## 【관련 설정】

| 설정 | 기본값 | 영향 |
|---|---|---|
| session.timeout.ms | 45000ms | heartbeat 없이 이 시간 경과 시 컨슈머 제거 |
| heartbeat.interval.ms | 3000ms | heartbeat 전송 주기 |
| max.poll.interval.ms | 300000ms | poll() 간격 초과 시 그룹 제외 |

heartbeat.interval.ms는 session.timeout.ms보다 충분히 작게 유지한다(보통 1/3 이하).

<br />

## 【할당 방식 비교】

### 【Eager (RangeAssignor, RoundRobinAssignor)】
- 리밸런싱 시 전체 파티션 반납 후 재할당
- 재할당 구간에 그룹 전체 처리 중단 발생

### 【Cooperative (CooperativeStickyAssignor)】
- 이동이 필요한 파티션만 단계적으로 재할당
- 이동 대상이 아닌 파티션은 계속 처리

```mermaid
flowchart LR
  ES["Eager 시작"] --> ER["전체 파티션 반납"]
  ER --> EA["전체 재할당"]

  CS["Cooperative 시작"] --> CM["이동 대상 파티션만 선택"]
  CM --> CA["부분 재할당"]
  CM --> CK["이동 없는 파티션은 처리 지속"]

  classDef primary fill:#1f2937,stroke:#1f2937,color:#e5e7eb;
  classDef surface fill:#e5e7eb,stroke:#1f2937,color:#1f2937;
  classDef accent fill:#9ca3af,stroke:#1f2937,color:#1f2937;
  class ES,ER,EA surface;
  class CS,CM,CA accent;
  class CK primary;
```

<br />

## 【CooperativeStickyAssignor 설정】

```yaml
spring:
  kafka:
    consumer:
      group-id: study-group
      partition-assignment-strategy:
        - org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

<br />

## 【Eager -> Cooperative 전환 절차】
1. CooperativeStickyAssignor를 두 번째 assignor로 추가
2. 모든 인스턴스 재시작
3. 기존 assignor 제거 후 재시작

혼합 상태(Eager/Cooperative 동시 운영)를 길게 유지하지 않는다.

<br />

## 【로그 관찰】

### 【컨슈머 2개 실행】

```bash
# 터미널 1
./gradlew :kafka-study:bootRun

# 터미널 2
SERVER_PORT=8081 ./gradlew :kafka-study:bootRun
```

### 【파티션 배정 로그 예시】

```text
INFO  Assigned partitions: [study-topic-0, study-topic-1]
INFO  Assigned partitions: [study-topic-2]
```

### 【한 인스턴스 종료 후 로그 예시】

```text
INFO  Partitions revoked: [study-topic-0, study-topic-1]
INFO  Assigned partitions: [study-topic-0, study-topic-1, study-topic-2]
```

<br />

## 【리밸런싱 중 발행 확인】

```bash
for i in {1..10}; do
  curl -s -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d "{\"message\":\"msg-$i\"}" &
done
wait
```

지연 확인 문서: [Consumer Lag 모니터링](monitoring-consumer-lag)

<br />

## 【커밋 타이밍】

리밸런싱 직전 커밋되지 않은 메시지는 새 컨슈머에서 재처리될 수 있다.

```java
@KafkaListener(topics = "${app.kafka.topic}")
public void listen(String message, Acknowledgment ack,
                   @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
    try {
        processMessage(message);
        ack.acknowledge();
    } catch (Exception e) {
        log.error("처리 실패 partition={}: {}", partition, message);
    }
}
```

<br />

## 【Eager VS Cooperative】

| 항목 | Eager | Cooperative |
|---|---|---|
| 재할당 방식 | 전체 반납 후 재할당 | 이동 파티션만 재할당 |
| 처리 중단 범위 | 그룹 전체 | 이동 파티션 중심 |
| 설정 | 기본 제공 assignor 사용 | assignor 명시 필요 |
