# 성능 튜닝

처리량을 올리면 지연이 늘고, 지연을 줄이면 네트워크/CPU 비용이 커진다.

이 문서는 프로듀서와 컨슈머에서 실제로 먼저 만지는 설정을 기준으로 튜닝 순서를 정리한다.

<br />

## 【튜닝 시작 전에 보는 기준값】

튜닝은 설정부터 건드리지 말고 현재 수치부터 잡아두는 게 낫다.

- 메시지 크기 분포: 평균/상위 p95, p99
- 초당 처리량: 발행 건수와 소비 건수
- 엔드투엔드 지연: 발행 시각부터 소비 완료까지
- 컨슈머 랙: 그룹별 누적 지연

현재 프로젝트에서 바로 보는 위치:
- 앱 로그: [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- 발행 경로: [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

<br />

## 【프로듀서에서 먼저 만지는 설정】

### 배치 크기 설정(batch.size) + 배치 대기 설정(linger.ms)

이 두 값이 처리량과 지연을 같이 바꾼다.

- `linger.ms`를 올리면 더 모아서 보낸다.
- 배치가 커지면 압축 효율과 네트워크 효율이 좋아진다.
- 대신 개별 메시지 대기 시간이 늘 수 있다.

실무에서 보통 먼저 하는 조정:
- 기본값 대비 `linger.ms`를 작은 단위로 올려 본다.
- `batch.size`는 메시지 평균 크기보다 충분히 큰지 확인한다.

### 압축 방식 설정(compression.type)

- 처리량이 막히고 네트워크가 먼저 차면 압축 이득이 크다.
- CPU가 이미 바쁘면 압축이 오히려 병목을 만들 수 있다.

평가 기준:
- 처리량 증가 폭
- 프로듀서 CPU 사용량
- 브로커 네트워크 사용량

### 버퍼 크기 설정(buffer.memory) + 블로킹 한도 설정(max.block.ms)

- 발행량 급증 시 버퍼가 먼저 차는지 본다.
- 버퍼가 자주 차면 발행 API 대기 시간이 늘어난다.

이 구간에서 확인할 증상:
- 전송 지연 급증
- 발행 스레드 블로킹
- 재시도 증가

<br />

## 【컨슈머에서 먼저 만지는 설정】

### fetch 최소 바이트 설정(fetch.min.bytes) + fetch 최대 대기 설정(fetch.max.wait.ms)

- `fetch.min.bytes`를 키우면 한번에 더 크게 받아 처리량이 올라간다.
- `fetch.max.wait.ms`가 크면 지연 상한이 같이 증가한다.

트래픽이 안정적일 때는 fetch 크기를 키우는 쪽이 유리하고, 실시간 응답이 중요하면 대기 상한을 낮게 둔다.

### poll 배치 개수 설정(max.poll.records) + poll 간격 제한(max.poll.interval.ms)

- `max.poll.records`를 키우면 한번에 많이 처리하지만, 처리 시간이 길어져 리밸런싱 위험이 커진다.
- 처리 로직이 무거울수록 poll 배치 개수는 보수적으로 잡는다.

리밸런싱 문서와 같이 봐야 하는 이유가 여기 있다.
[컨슈머 리밸런싱](consumer-rebalancing)

<br />

## 【지금 프로젝트 기준으로 바로 가능한 실험】

프로젝트는 트랜잭션 발행(`KafkaTemplate.executeInTransaction`)을 사용한다.
같은 부하에서 배치/압축 설정을 바꿔도 트랜잭션 경계 비용이 같이 영향을 준다.

실험 절차:

1. baseline 설정으로 1차 측정
2. `linger.ms`만 조정해 2차 측정
3. `compression.type` 추가 조정으로 3차 측정
4. 컨슈머 측 `max.poll.records` 조정으로 4차 측정
5. 각 단계에서 처리량/지연/오류 로그 비교

측정 명령 예시:

```bash
docker compose up -d
./gradlew bootRun

for i in {1..1000}; do
  curl -s -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d "{\"message\":\"msg-$i\"}" > /dev/null
done
```

<br />

## 【튜닝 중 흔한 실패 패턴】

- 프로듀서 배치만 키우고 소비 처리 시간은 안 보면서 `max.poll.interval.ms` 초과
- 압축만 키우고 CPU 여유를 안 보면서 전체 지연 증가
- 파티션 수를 늘렸지만 컨슈머 동시성/배포 수를 안 맞춰서 처리량 개선 없음
- 단일 브로커 로컬 성능 수치를 클러스터 기준으로 그대로 해석

<br />

## 【로컬 환경에서 해석할 때 주의점】

현재 로컬은 단일 브로커 + 단일 노드 실습 환경이다.

- 복제 비용이 거의 없어서 실제 운영보다 낙관적일 수 있다.
- 브로커 네트워크 홉이 단순해 지연이 작게 나올 수 있다.
- ISR/리더 페일오버 비용이 반영되지 않는다.

그래서 로컬 튜닝 결과는 절대값보다 추세 비교 용도로 쓰는 게 맞다.

<br />

## 【정리】

튜닝은 설정 암기가 아니라 병목 순서 확인 작업이다.

- 프로듀서: batch.size, linger.ms, compression.type, buffer.memory
- 컨슈머: fetch.min.bytes, fetch.max.wait.ms, max.poll.records
- 운영 판단: 처리량 상승폭과 지연 증가폭을 함께 본다

다음은 랙 지표와 운영 관측으로 이어진다.
[Consumer Lag 모니터링](monitoring-consumer-lag)

## Reference
- https://kafka.apache.org/41/generated/producer_config.html
- https://kafka.apache.org/41/generated/consumer_config.html
