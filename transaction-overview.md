# 트랜잭션의 보장 범위

상위 문서: [Kafka 트랜잭션](kafka-transactions)
기준: Apache Kafka 4.1.2 · 확인: 2026-09-06

## 세 가지 보장

멱등 Producer는 네트워크 재시도로 같은 전송이 중복 기록되는 것을 막는다. Kafka 트랜잭션은 여러 파티션의 기록과 포함한 소비 오프셋의 확정 여부를 묶는다. EOS는 이 기능을 읽기 격리 및 재처리와 연결한 처리 보장이다.

| 요구 | 적용 방식 | 추가 설계 |
| --- | --- | --- |
| 응답 유실 후 Producer 내부 재시도 | 멱등성 | 애플리케이션의 중복 호출 식별 |
| 주문 이벤트와 감사 이벤트 함께 발행 | 같은 Producer 트랜잭션에 두 출력 포함 | 두 소비자의 업무 완료 시점은 별개 |
| 입력 변환 후 출력 발행 | 출력과 다음 입력 오프셋 함께 커밋 | 입력 재처리와 그룹 소유권 처리 |
| DB 갱신 후 이벤트 발행 | DB/Kafka 동기화 또는 Outbox | 두 자원의 실패 창과 재발행 |
| HTTP 결제 호출 | 외부 서비스의 멱등 키 | Kafka 중단으로 결제를 되돌릴 수 없음 |
| 두 클러스터에 동시 발행 | 각각의 클러스터 트랜잭션 | 클러스터 간 정합성·복구 정책 |

Kafka 트랜잭션을 사용해도 업무 코드가 한 번만 실행되는 것은 아니다. 입력 처리 후 중단되면 코드는 다시 실행될 수 있다. 출력과 입력 오프셋을 같은 트랜잭션에 포함하면, 실패한 시도의 출력은 read committed 소비자에게 노출되지 않고 입력은 다시 처리된다.

## 중복의 종류

| 상황 | 중복 판별 기준 | Kafka 멱등성으로 해결 |
| --- | --- | --- |
| 전송 요청 응답 유실로 내부 재시도 | Producer ID·epoch·파티션 sequence | 가능 |
| 같은 업무 이벤트를 새 send 호출로 두 번 발행 | 업무 이벤트 ID | 불가 |
| 중단한 입력을 다시 변환 | 입력 오프셋과 출력의 트랜잭션 | EOS 구성으로 확정 결과를 제어 |
| 이미 완료한 입력을 수동 rewind | 업무 재처리 정책 | 새 정상 트랜잭션도 커밋될 수 있음 |

CloudEvents의 source와 id는 업무 중복 식별에 활용할 수 있지만 Kafka가 이 속성으로 자동 중복 제거하지는 않는다. [CloudEvents 재시도](cloudevents-reliability)와 [멱등 Producer](idempotent-producer-exactly-once)를 함께 구분한다.

## 주문 처리 예

입력 orders의 offset 42를 읽고 payments와 audit에 각각 출력한다고 하자. 다음 소비 위치 43을 출력과 함께 커밋하면, 정상 복구 시 소비자는 43부터 진행한다. 중단하면 두 출력은 read committed에서 제외되고 그룹의 확정 위치는 이전 값에 머문다.

이 흐름 안에서 외부 결제 API를 호출했다면 결제 자체는 남을 수 있다. 트랜잭션을 재시도하기 전에 결제 멱등 키나 처리 상태를 확인해야 한다. Kafka 내부 보장과 외부 업무의 중복 방지를 서로 대체하지 않는다.

## 원자성과 가시성

원자성은 참여 레코드와 오프셋의 커밋/중단 결정을 묶는다는 의미다. 서로 다른 파티션의 결과를 한 번의 poll로 받거나, 여러 소비자가 같은 순간에 처리한다는 의미가 아니다. 트랜잭션은 Kafka 로그 순서를 대체하지 않으며 파티션 간 전역 순서를 만들지 않는다.

read uncommitted 소비자는 실패한 트랜잭션의 출력도 읽을 수 있다. Kafka 결과를 사용하는 모든 하위 소비자의 격리 수준을 확인해야 한다.

## 선택 기준

발행 한 건의 재시도 중복만 문제라면 멱등성을 먼저 확인한다. 여러 출력을 하나의 결정으로 묶거나 입력 오프셋과 출력의 불일치를 없애려면 트랜잭션을 사용한다. DB 변경의 이벤트 발행 누락이 문제라면 [DB와 Outbox](transaction-database-outbox)의 저장·전달 경계를 설계한다.

## 근거와 연결

- [Kafka 전달 보장](https://kafka.apache.org/41/design/design/)
- [Producer 4.1.2 멱등성과 트랜잭션 계약](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java)
- [읽기 격리](transaction-isolation)
- [오프셋과 EOS](transaction-offsets)
