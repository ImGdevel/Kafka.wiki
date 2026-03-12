# kafka-notification 3단계 설계

## 범위

- `OutboxRelay` Kafka TX 보강
- Producer 결과 상태 멱등 UPDATE 가드 추가
- `SentNotificationStore` 인터페이스 분리
- `DbSentNotificationStore` 연결
- EOS 보강 포인트와 남은 failure window 정리

## 구조

- Producer
  - `read_committed`
  - `transaction-id-prefix`
  - 최종 상태 가드
- Worker
  - `processed_notifications`
  - `SentNotificationStore`

## 메모

- `send + markPublished` 경계가 강화됨
- 결과 이벤트 재전달 시 불필요한 중복 UPDATE를 줄임
- 분산 환경용 stronger dedup 저장소는 후속 과제

## 링크

- [3단계 아키텍처](notification-phase-3-architecture)
- [EOS 구현 검토 및 개선 기록](notification-eos-analysis)
- [PR #4](https://github.com/ImGdevel/spring_kafka/pull/4)
