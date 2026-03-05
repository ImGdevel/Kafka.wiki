# Consumer

## 핵심 설정
- `enable.auto.commit`
- `max.poll.records`
- `max.poll.interval.ms`
- `session.timeout.ms`
- `heartbeat.interval.ms`

## 전달 보장
- at-most-once: 유실 위험
- at-least-once: 중복 가능
- exactly-once: 추가 설계 필요

## 이 프로젝트 코드
- 리스너: [kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)

## 확인 포인트
- 커밋 시점과 재처리 동작
- 처리 지연 시 리밸런싱 발생

관련 문서:
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [Consumer Lag 모니터링](monitoring-consumer-lag)
