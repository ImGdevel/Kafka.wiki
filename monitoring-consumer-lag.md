# Consumer Lag 모니터링

lag는 “현재 처리 속도와 생산 속도의 차이”를 보여주는 1차 지표다.

<br>
## 개념

`log end offset`에서 현재 consumer가 커밋한 offset을 뺀 값이 lag다.  
처리량 하락, 외부 의존 느려짐, 리밸런싱 반복을 함께 진단해야 한다.

```mermaid
flowchart LR
  A["log end offset"] --> L["Lag"]
  B["committed offset"] --> L
```

<br>
## 확인 명령

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group study-group --describe
```

```text
GROUP           TOPIC       PARTITION  LAG   CONSUMER-ID
study-group     study-topic 0          0     consumer-1
```

<br>
## 원인 분기

- lag만 빠르게 커지고 처리 시간이 늘면 비즈니스 로직 병목
- 파티션별 편차가 큰데 특정 파티션만 높으면 key skew 또는 partition hot spot
- lag 증가와 함께 rebalancing 로그가 반복되면 timeout 설정 점검

<br>
## 대응 순서

- 가장 높은 파티션 lag부터 확인
- 컨슈머 로그에서 `partitions revoked` 빈도 확인
- `max.poll.records`, `batch`, `heartbeat` 설정 동시 조정
- 필요 시 앱 인스턴스 수 증가로 수평 확장

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/operations/monitoring/
- https://kafka.apache.org/42/configuration/consumer-configs/
