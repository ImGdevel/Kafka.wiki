# Kafka Streams와 Exactly Once

[Kafka 트랜잭션](kafka-transactions)

기준: Kafka Streams 4.1.2 구현과 Kafka 4.1 공식 문서. Streams는 입력 오프셋, 출력 레코드, 상태 복구용 Kafka 로그의 트랜잭션 처리를 프레임워크에서 관리한다.

## 설정

다음은 토폴로지에 전달할 설정 예시다. 실제 브로커에서 실행한 결과는 아니다.

```properties
application.id=billing-aggregation-v1
bootstrap.servers=localhost:9092
processing.guarantee=exactly_once_v2
```

4.1.2에서 처리 보장 설정의 허용 값은 `at_least_once`와 `exactly_once_v2`다. EOS v2에는 브로커 2.5 이상이 필요하다. 구형 예제의 `exactly_once`나 `exactly_once_beta`를 4.1.2 설정에 그대로 넣지 않는다. [4.1.2 설정 검증 구현](https://github.com/apache/kafka/blob/4.1.2/streams/src/main/java/org/apache/kafka/streams/StreamsConfig.java), [4.1 설정 목록](https://kafka.apache.org/41/configuration/kafka-streams-configs/)

Streams의 EOS v2 이름과 브로커 `transaction.version=2`는 서로 다른 기능 축이다. 전자는 Streams 처리 모드이며, 후자는 Kafka 4.x 트랜잭션 프로토콜 feature 수준이다. EOS v2를 설정했다는 사실만으로 Kafka 4.x 프로토콜 사용을 의미하지 않는다.

## 보장 범위

| 처리 | 트랜잭션 관점 |
|---|---|
| Kafka 입력에서 읽어 Kafka 출력에 쓰기 | 입력 오프셋과 출력을 함께 확정 |
| 상태 저장 집계 | 상태 복구용 changelog와 처리 진행의 일관성 관리 |
| repartition 토픽을 거치는 연산 | Kafka 내부 처리 경로에 포함 |
| HTTP 호출·메일 발송·외부 DB 쓰기 | Kafka 트랜잭션 밖의 부수 효과 |
| 독립 producer로 직접 전송 | Streams가 관리하는 트랜잭션에 자동 편입되지 않음 |

한 입력이 실패 후 다시 실행되는 일은 발생할 수 있다. EOS는 처리 함수가 물리적으로 한 번만 호출된다는 뜻이 아니다. Kafka에서 관측되는 커밋된 결과와 상태·진행의 일관성을 목표로 한다. 외부 API를 호출한 직후 트랜잭션이 abort되면 재실행 시 API가 중복 호출될 수 있다. [처리 보장 설계](https://kafka.apache.org/41/design/design/), [Streams 핵심 개념](https://kafka.apache.org/41/streams/core-concepts/)

## 프레임워크가 관리하는 설정

Streams는 auto commit을 끄고 자체 그룹과 파티션 할당을 관리한다. EOS에서는 소비자의 `read_committed`와 producer의 멱등성을 적용하며 사용자가 이를 깨는 값으로 덮어쓰는 것을 허용하지 않는다. 트랜잭션 ID도 애플리케이션 ID와 내부 식별자를 바탕으로 생성한다.

따라서 일반 Java producer 예제를 보고 모든 Streams 인스턴스에 동일한 `producer.transactional.id`를 지정하지 않는다. Streams 내부 producer에서 `beginTransaction()`이나 `commitTransaction()`을 직접 호출하는 방식으로 업무 경계를 만들지도 않는다. [Streams 설정 구현](https://github.com/apache/kafka/blob/4.1.2/streams/src/main/java/org/apache/kafka/streams/StreamsConfig.java)

## 커밋 주기와 지연

EOS 활성화 시 기본 `commit.interval.ms`는 100ms이며, 기본 at-least-once 모드에서는 30000ms다. 이는 모든 입력이 정확히 100ms 뒤에 보인다는 SLA가 아니다. 처리 시간, 캐시·배치, Kafka 요청, 리밸런스, 마커 처리와 후속 소비 지연이 추가된다.

짧은 주기는 커밋 요청 비용을 늘릴 수 있고, 긴 주기는 결과 가시성과 실패 시 재처리 범위를 키울 수 있다. 레코드 처리율뿐 아니라 최종 결과 지연, abort 빈도, 처리 배치 크기와 함께 조정한다. [Streams 설정](https://kafka.apache.org/41/configuration/kafka-streams-configs/)

## 상태와 재시작

로컬 상태 저장소는 Kafka 토픽 자체와 다른 저장 위치다. 장애 후 Streams가 changelog·오프셋을 사용해 상태를 복구한다. 로컬 파일이 남아 있다는 사실만으로 그 안의 모든 데이터가 커밋된 업무 결과라고 판정하지 않는다.

운영 내구성은 출력뿐 아니라 입력, changelog, repartition, `__consumer_offsets`, `__transaction_state`의 복제 설정에 함께 의존한다. 단일 브로커에서 트랜잭션 API가 작동하는 것과 브로커 손실에도 커밋된 데이터를 보존하는 것은 다른 검증이다. [Streams 애플리케이션 설정](https://kafka.apache.org/41/streams/developer-guide/config-streams/)

## 외부 시스템 연동

메일·결제·DB 호출을 토폴로지에 넣는 경우 업무 키 기반 멱등성을 별도로 둔다. 대안은 외부 작업 명령을 Kafka 출력으로 먼저 커밋하고, 별도 소비자가 해당 명령을 처리하면서 대상 시스템의 idempotency key나 중복 처리 기록을 사용하는 구조다. 이것도 외부 시스템과 Kafka를 하나의 원자적 커밋으로 합치지는 않는다.

예외 처리기가 오류를 삼키고 CONTINUE를 선택하면 해당 레코드를 처리하지 않은 채 진행하도록 애플리케이션 정책이 바뀔 수 있다. EOS 설정은 이런 의도적 건너뛰기를 업무 성공으로 바꿔 주지 않는다. 별도 producer로 DLT를 전송했다면 원본 오프셋과 DLT 전송의 원자성도 따로 검토한다. [Streams 예외 처리 설정](https://kafka.apache.org/41/streams/developer-guide/config-streams/)

## 검증 범위

| 검증 | 확인 가능한 내용 | 추가로 필요한 검증 |
|---|---|---|
| 토폴로지 단위 테스트 | 변환·집계·시간 처리 로직 | 실제 coordinator, fencing, 리밸런스 |
| 브로커 통합 테스트 | commit/abort 후 출력과 상태 복구 | 복제본 손실·장시간 네트워크 단절 |
| 장애 주입 | 처리 도중 종료와 재시작, 중복 외부 호출 | 실제 운영 구성과 동일한 권한·복제 조건 |

검증 시 read_committed 출력 개수뿐 아니라 입력 오프셋, 집계값, 재시작 후 상태, 외부 호출 횟수를 각각 비교한다. 이 페이지의 설정·검증 표는 설계 지침이며 Streams 통합 테스트 실행 보고서가 아니다.

## 연결 문서

- [코디네이터와 프로토콜](transaction-internals)
- [모니터링과 운영 조회](transaction-monitoring)
- [멱등 Producer와 Exactly Once](idempotent-producer-exactly-once)
