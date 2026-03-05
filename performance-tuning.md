# 성능 튜닝

## Producer
- `batch.size`
- `linger.ms`
- `compression.type`
- `buffer.memory`

## Consumer
- `fetch.min.bytes`
- `fetch.max.wait.ms`
- `max.poll.records`
- `fetch.max.bytes`

## 운영 절차
1. 기준 트래픽으로 baseline 측정
2. 설정 하나만 변경
3. 처리량/지연/오류율 비교
4. 다음 설정 적용

관련 문서: [Consumer Lag 모니터링](monitoring-consumer-lag)
