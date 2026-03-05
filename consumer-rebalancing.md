# 컨슈머 리밸런싱

## 언제 발생하나
- consumer 인스턴스 추가/종료
- heartbeat 타임아웃
- `max.poll.interval.ms` 초과

## 영향
- partition 재할당 동안 처리 공백 발생
- 커밋 타이밍이 잘못되면 중복 처리 증가

## 점검 항목
- `session.timeout.ms`
- `heartbeat.interval.ms`
- `max.poll.interval.ms`

## 운영 팁
- 처리 시간이 긴 로직은 배치 크기를 줄인다.
- 외부 I/O 지연 구간을 별도로 측정한다.

관련 문서: [Consumer Lag 모니터링](monitoring-consumer-lag)
