# DLT 복구 운영

상위 문서: [전체 문서 인덱스](README)

DLT에 도착한 실패 이벤트를 선별하고, 현재 업무 상태를 확인한 뒤 재투입하거나 격리하는 운영을 다룬다. Redrive, Parking Lot, 복구 상태와 SLO는 이 문서에서 제안하는 애플리케이션 설계다. Kafka나 Spring이 자동 제공하는 워크플로를 뜻하지 않는다.

## 문서

| 주제 | 내용 |
| --- | --- |
| [선별 재투입과 진행 상태](dlt-redrive) | 대상 고정, 실행 ID, checkpoint, 완료 확인 |
| [재실행 안전성과 순서](dlt-replay-safety) | 업무 상태, 멱등 키, 버전, 오래된 이벤트 |
| [재시도 예산과 장애 격리](dlt-recovery-capacity) | rate limit, circuit breaker, quarantine |
| [헤더·보존·복구 지표](dlt-recovery-lifecycle) | 헤더 누적, 보존, 감사 이력, 복구 SLO |
| [프로세스 종료와 재투입 실습](dlt-recovery-labs) | 실제 broker의 종료 전후 복구 검사 12개와 실행 코드 |

## 기존 문서와 경계

- DLT로 보내는 설정: [Spring DLT 전략](spring-kafka-retry-dlt-strategies)
- 입력 offset과 DLT의 결합: [트랜잭션 재시도와 DLT](transaction-retry-dlt)
- 실패한 파티션 라우팅: [DLT 파티션 문제](notification-clustering-dlt)
- 원문과 이벤트 식별자: [CloudEvents 재시도](cloudevents-reliability)

## 복구의 완료

DLT 재발행 성공은 복구 완료와 다르다. 재투입 토픽에 전달된 상태와 실제 업무가 완료된 상태를 구분한다. 원래 처리가 더 이상 유효하지 않아 폐기하는 결정도 이유와 담당자를 남긴다.

설계 페이지의 정책과 [실행 실습](dlt-recovery-labs)을 구분한다. 실습은 Kafka 4.1.2에서 worker JVM을 commit 전후에 종료하고 재개를 검사했다. 업무 DB·영속 중복 판별·다중 파티션·운영 Redrive 서비스 전체 검증은 포함하지 않는다. Spring API 설명은 기존 Wiki의 4.1.1 기준 소스와 연결한다. 확인일: 2026-09-06.
