# 예외와 완료 결과 불명

상위 문서: [Kafka 트랜잭션](kafka-transactions)
기준: Java client 4.1.2 · 확인: 2026-09-06

## 실패 단계

같은 timeout이라도 초기화, 전송, 커밋, 중단 중 어디에서 발생했는지에 따라 대응이 다르다. 예외 이름만 기록하면 업무 결과를 판별하기 어렵다. API 단계·transactional ID·입력 범위·업무 ID를 함께 남긴다.

| 상황 | 기본 대응 | 하지 않을 일 |
| --- | --- | --- |
| initTransactions의 timeout | 같은 초기화 재시도 또는 종료 | 초기화 성공 전에 begin |
| 업무 처리의 취소 가능한 실패 | 중단 후 입력 위치 복구 | 출력 일부를 성공 처리로 간주 |
| 그룹 소유권 상실에 따른 CommitFailedException | 현재 트랜잭션 중단, 재할당 처리 | 오래된 그룹 정보로 계속 진행 |
| ProducerFencedException | 이전 Producer 종료, ID 소유권 점검 | 같은 인스턴스로 begin 반복 |
| 권한·지원 버전 문제 | 설정과 권한 수정, 필요한 재생성 | 무한 transient 재시도 |
| commit의 TimeoutException | 같은 commit 재시도 또는 종료 | abort로 반대 결정 시도 |
| abort의 TimeoutException | 같은 abort 재시도 또는 종료 | commit으로 반대 결정 시도 |

표는 대표적인 분류다. 포괄적인 KafkaException 하나로 모든 복구 경로를 결정하지 않는다. 호출별 계약과 원인 예외를 확인한다.

## commit 응답 유실

브로커가 커밋을 처리했지만 응답이 지연되거나 유실될 수 있다. 호출 timeout은 “중단되었다”는 증거가 아니다.

```text
commit 시도
  성공: 완료
  TimeoutException / InterruptException:
    같은 commit 재시도, 또는 Producer 종료 후 결과 복구
  기타 예외:
    해당 API의 fatal / abortable 계약에 따라 처리
```

commit 재시도에 새 send나 새 begin을 끼워 넣지 않는다. 중단 응답이 유실된 경우도 동일하게 같은 abort를 계속하거나 종료한다. 재시도 횟수와 전체 대기 예산을 정하되, 예산 소진을 중단 성공으로 기록하지 않는다.

## 종료 후 복구

발행 전용 업무는 입력 그룹 오프셋이 없으므로 업무 저장소나 이벤트 ID로 결과를 추적할 경로가 필요하다. 종료 후 같은 요청을 무조건 다시 발행하면 이미 커밋된 결과와 중복될 수 있다.

consume-transform-produce는 같은 논리적 소유자의 초기화·그룹 재가입·확정 오프셋을 기준으로 재개한다. 커밋된 출력과 오프셋은 함께 진행하며, 중단된 입력은 다시 처리한다. 기존 Consumer의 전진한 로컬 위치를 그대로 재사용하면 이 복구 논리가 깨진다.

## 예외를 삼키는 경로

리스너가 예외를 catch한 뒤 정상 반환하면 프레임워크가 정상 처리로 판단할 수 있다. 실패를 DLT로 보냈더라도 DLT 발행 실패를 무시하면 입력만 완료되는 상황을 만들 수 있다.

send 콜백의 업무 예외도 반드시 commit 실패로 전파되는 것은 아니다. 완료 경계까지 업무 실패가 전달되는지 확인한다. [Spring 재시도와 DLT](transaction-retry-dlt)는 프레임워크 복구 경계를 별도로 설명한다.

## 실패 주입

| 주입 | 관측해야 할 것 |
| --- | --- |
| 처리 중 명시적 중단 | 출력 비가시성, 그룹 오프셋, 로컬 position |
| 동일 ID의 새 Producer | 이전 소유자 fencing, 새 소유자 진행 |
| 완료 응답 경로 차단 | 응답 불명 상태와 복구 결정 |
| 입력 처리 지연 | poll 소유권과 트랜잭션 제한 시간 |
| coordinator 장애 | 완료 지연과 회복 후 상태 |
| DB 커밋 후 Kafka 실패 | DB 잔존 상태와 재발행 경로 |

앞의 두 항목은 [브로커 실습](transaction-labs)에서 실행했다. 응답 유실·coordinator 장애·DB 실패는 이 문서 작성 중 실행하지 않았으며 별도 통합 검증 항목이다.

## 근거

- [commit/abort의 메서드별 계약](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)
- [ProducerFencedException](https://kafka.apache.org/41/javadoc/org/apache/kafka/common/errors/ProducerFencedException.html)
- [CommitFailedException](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/CommitFailedException.html)
- [트랜잭션 상태 구현](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java)
