# kafka-notification 2단계 설계

## 범위

- Producer 요청/상태 영속화
- Outbox Pattern 도입
- Worker `processed_notifications` 도입
- MANUAL ack + retry/backoff 구성
- PostgreSQL / Flyway / EmbeddedKafka + H2 테스트 확장

## 구조

- Producer DB
  - `notification_requests`
  - `outbox_events`
- Worker DB
  - `processed_notifications`
- `OutboxRelay`가 미발행 이벤트를 Kafka로 릴레이

## 메모

- 요청 저장과 Kafka 발행 경로가 분리됨
- Worker 중복 소비 차단 경로가 DB로 이동함
- Outbox 발행과 `markPublished` 사이 원자성 보강은 다음 단계 대상

## 링크

- [2단계 아키텍처](notification-phase-2-architecture)
- [Outbox Pattern 구현](notification-outbox-pattern)
- [PR #3](https://github.com/ImGdevel/spring_kafka/pull/3)
