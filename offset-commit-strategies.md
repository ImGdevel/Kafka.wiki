# 오프셋 커밋 전략

## 선택 기준
- 처리 성공 이후 커밋: 중복 가능, 유실 낮음
- 처리 이전 커밋: 유실 위험

## Spring Kafka 관점
- `AckMode`로 커밋 시점을 제어한다.
- 실무 기본은 `at-least-once + 멱등 처리` 조합이 많다.

## 체크 항목
- `enable.auto.commit` 사용 여부
- `ack-mode` 설정값
- 장애 시 재처리 동작

관련 문서:
- [멱등/트랜잭션](idempotent-producer-exactly-once)
- [에러 처리 + DLT](error-handling-ack-dlt)
