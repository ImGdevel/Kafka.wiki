# kafka-notification 1단계 설계

## 범위

- Producer App / Worker App 분리
- `notification.requested`, `notification.sent`, `notification.failed` 토픽 구성
- Email / Slack 샌드박스 전송
- 상태 조회 API와 기본 통합 테스트

## 구조

- 요청 접수는 Producer App
- 실제 전송은 Worker App
- 앱 간 연결은 Kafka 이벤트
- 상태 저장은 Producer 메모리 projection

## 메모

- DLT는 토픽만 준비된 상태
- 영속 저장소 없음
- 중복 소비와 재시작 복구는 다음 단계 대상

## 링크

- [1단계 아키텍처](notification-phase-1-architecture)
- [비동기 아키텍처 개요](notification-architecture)
- [PR #2](https://github.com/ImGdevel/spring_kafka/pull/2)
