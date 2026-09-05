# Kafka 트랜잭션

상위 문서: [Kafka 기본과 처리 보장](kafka-fundamentals-index)

Kafka 트랜잭션의 보장 범위부터 Producer·Consumer API, 내부 프로토콜, Spring, 복구와 실습까지 연결한다. Kafka 4.1 문서와 Java client·broker 4.1.2, Spring Kafka 4.1.1을 기준으로 정리했다. 확인일은 2026-09-06이다.

이 버전은 기존 Wiki와 실행 검증의 기준이며 최신 버전이라는 뜻은 아니다. 프로젝트의 Spring Boot 3.5.9 의존성을 변경하거나 Spring 4.1.1과의 호환성을 검증한 작업은 아니다.

## 기능과 경계

| 가능한 일 | 조건 | 보장 밖의 항목 |
| --- | --- | --- |
| 여러 토픽·파티션 출력 함께 확정 | 같은 클러스터·Producer 트랜잭션 | 모든 소비자의 동시 업무 완료 |
| 입력 위치와 출력 함께 확정 | 다음 오프셋과 그룹 메타데이터 포함 | 처리 코드의 단 한 번 실행 |
| 중단된 출력 숨기기 | 하위 소비자의 read committed | read uncommitted 소비 경로 |
| 이전 Producer 요청 차단 | 논리적 ID·epoch와 소유권 관리 | 같은 업무의 독립적인 두 번 발행 |
| Spring 리스너 출력·오프셋 결합 | 트랜잭션 컨테이너와 같은 ProducerFactory | 외부 DB·HTTP 원자성 |
| DLT와 복구 오프셋 결합 | 새 복구 트랜잭션·발행 성공 확인 | 다른 클러스터의 DLT |
| Streams 상태·출력·진행 결합 | exactly_once_v2와 관련 내구성 설정 | 외부 서비스 부수 효과 |

## 보장과 내부 동작

- [보장 범위와 선택 기준](transaction-overview)
- [기존 개요와 시작 흐름](transaction-quickstart)
- [코디네이터와 커밋 프로토콜](transaction-internals)
- [트랜잭션 ID와 fencing](transaction-fencing)
- [읽기 격리와 LSO](transaction-isolation)

## Java API와 설정

- [Producer 트랜잭션 API](transaction-producer)
- [입력 오프셋과 EOS](transaction-offsets)
- [설정과 용량](transaction-configuration)
- [예외와 완료 결과 불명](transaction-errors)

## Spring과 외부 시스템

- [Spring Producer와 트랜잭션 경계](transaction-spring-producer)
- [Spring 리스너 컨테이너](transaction-spring-container)
- [DB 동기화와 Outbox](transaction-database-outbox)
- [재시도와 DLT 복구](transaction-retry-dlt)
- [Kafka Streams와 EOS](transaction-streams)

기존 프레임워크 Reference는 [Spring 트랜잭션](spring-kafka-transactions)과 [Spring EOS](spring-kafka-exactly-once-semantics)에 유지한다.

## 운영과 검증

- [모니터링과 운영 조회](transaction-monitoring)
- [실제 브로커 검증 13개 항목과 실행 코드](transaction-labs)
- [프로젝트 멱등 Producer와 EOS](idempotent-producer-exactly-once)
- [CloudEvents 재시도와 중복](cloudevents-reliability)

실습은 독립 단일 브로커에서 commit/abort, LSO, 입력 오프셋, local position, fencing을 실행했다. 복제 장애·응답 유실·Spring·DB·Streams 통합은 별도 검증 범위다.
