# 입력 오프셋과 EOS

상위 문서: [Kafka 트랜잭션](kafka-transactions)
기준: Java client 4.1.2 · 확인: 2026-09-06

## 함께 확정할 상태

consume-transform-produce에서는 출력만 트랜잭션으로 묶어도 충분하지 않다. 출력 커밋 뒤 입력 오프셋을 별도 저장하다 죽으면 같은 입력이 다시 실행된다. 반대로 입력 오프셋을 먼저 저장하면 출력 실패 때 입력이 건너뛰어진다.

출력과 해당 입력의 다음 소비 위치를 같은 트랜잭션에 넣으면 이 두 상태의 결정을 함께 처리한다.

| 처리 순서 | 중간 실패 결과 |
| --- | --- |
| 출력 커밋 → 별도 오프셋 커밋 | 출력은 있는데 입력을 재처리할 수 있음 |
| 오프셋 커밋 → 출력 커밋 | 출력 없이 입력만 완료될 수 있음 |
| 출력과 오프셋 같은 트랜잭션 | 둘의 결정이 함께 커밋 또는 중단 |

## 다음 위치

커밋 오프셋은 마지막 처리한 레코드의 위치가 아니라 다음에 읽을 위치다. offset 42를 완료했다면 단순한 연속 예에서는 43을 저장한다. 실제 Kafka 로그에는 제어 레코드와 필터된 레코드가 있어 숫자가 연속하지 않을 수 있다.

전체 poll 결과를 성공적으로 처리했다면 4.1의 ConsumerRecords.nextOffsets를 사용할 수 있다. 이 API는 leader epoch도 포함한다. 일부만 처리했거나 비동기 작업이 아직 남았다면 전체 nextOffsets를 전달해서는 안 된다.

```text
records = consumer.poll(...)
producer.beginTransaction()
for each record in records:
    process and producer.send(output)
producer.sendOffsetsToTransaction(
    records.nextOffsets(),
    consumer.groupMetadata())
producer.commitTransaction()
```

성공 경로 의사 코드다. enable.auto.commit은 false이며 별도 commitSync/commitAsync를 하지 않는 구성이다.

## 그룹 메타데이터

실제 Consumer에서 얻은 groupMetadata를 전달하면 그룹 세대와 멤버 정보를 함께 사용한다. 그룹 이름만 새 객체에 넣는 방식보다 소유권 검증 정보가 풍부하다. 메타데이터는 보관해 재사용하기보다 현재 처리에 연결된 Consumer에서 가져온다.

리밸런스로 입력 파티션 소유권을 잃으면 이전 멤버가 출력과 입력 위치를 확정하려는 시도가 거절될 수 있다. 해당 트랜잭션을 중단하고 새 할당 기준으로 처리한다. 다른 멤버가 이어받은 파티션에 대해 이전 멤버가 계속 seek하거나 offset을 커밋하지 않도록 한다.

## 중단 후 재처리

poll이 반환한 시점에 로컬 position은 이미 전진한다. abort는 그룹의 트랜잭션 오프셋을 취소하지만 로컬 position을 되돌리지 않는다.

| 상태 | abort 후 |
| --- | --- |
| 출력 레코드 | read committed에서 제외 |
| 트랜잭션에 포함한 그룹 오프셋 | 확정되지 않음 |
| Consumer 로컬 position | 자동 복구되지 않음 |
| 외부 DB·HTTP 작업 | Kafka가 취소하지 않음 |

직접 Consumer를 쓰는 경우 현재 소유권이 유지된 파티션을 처리 시작 위치로 seek하거나, Consumer를 재생성해 저장된 위치에서 다시 시작할 수 있다. 첫 소비여서 저장된 위치가 없다면 auto.offset.reset 정책까지 고려한다. 무조건 seekToBeginning하면 이미 완료한 전체 이력이 재처리된다.

[검증 실습](transaction-labs)은 중단 직후 committed offset이 없는데도 local position은 전진한 상태를 검사한다.

## 병렬 처리

한 파티션에서 10, 11, 12를 비동기 처리하며 10과 12만 끝났다면 13을 커밋할 수 없다. 11을 잃기 때문이다. 완료된 연속 구간만 확정하거나 poll 배치 전체가 끝난 뒤 커밋한다. 애플리케이션 스레드 간 작업 완료와 KafkaConsumer 접근 제한도 함께 관리한다.

max.poll.interval.ms 안에 다시 poll할 수 있도록 배치 크기와 업무 시간을 조절한다. 트랜잭션 제한 시간만 늘려도 그룹 소유권 상실이 해결되지는 않는다.

## 근거와 연결

- [ConsumerRecords의 다음 오프셋](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/ConsumerRecords.html)
- [KafkaConsumer 위치·커밋·스레드 계약](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java)
- [Producer offset API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/Producer.html)
- [Spring 컨테이너](transaction-spring-container)
