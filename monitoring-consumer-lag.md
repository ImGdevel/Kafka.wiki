# Consumer Lag 모니터링

## 정의
- `lag = log end offset - committed offset`

## CLI 확인
```bash
docker exec -it kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group study-group
```

## 해석 기준
- 지속 증가: 처리량 부족 또는 장애
- 급증 후 회복: 일시적 지연
- 장시간 고정: 병목/오류 점검 필요

## 우선 점검
- consumer 오류 로그
- 외부 DB/API 지연
- `max.poll.interval.ms` 초과 여부
