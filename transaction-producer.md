# Producer 트랜잭션 API

상위 문서: [Kafka 트랜잭션](kafka-transactions)
기준: Java client 4.1.2 · 확인: 2026-09-06

## 수명

Producer 인스턴스의 수명과 개별 트랜잭션의 수명은 다르다. 인스턴스를 초기화한 뒤 여러 트랜잭션을 순차 실행한다. 건마다 Producer를 만들면 연결·메타데이터·트랜잭션 초기화 비용이 반복된다.

| API | 역할 | 주의 |
| --- | --- | --- |
| initTransactions | 이전 소유자의 미완료 상태 정리와 ID/epoch 준비 | 성공한 초기화는 인스턴스당 한 번 |
| beginTransaction | 새 트랜잭션 시작 | 같은 Producer에 중첩 불가 |
| send | 현재 트랜잭션에 출력 추가 | 전송 성공은 트랜잭션 커밋 성공과 다름 |
| sendOffsetsToTransaction | 입력 그룹의 다음 소비 위치 추가 | 발행 전용 트랜잭션에는 불필요 |
| commitTransaction | 미전송 기록을 보내고 커밋 진행 | 성공 여부 불명인 timeout 별도 처리 |
| abortTransaction | 현재 트랜잭션 중단 | Consumer의 로컬 위치는 유지 |
| close | 클라이언트 자원 정리 | 성공 커밋을 대신하지 않음 |

## 발행 성공 경로

다음은 예외 분류를 생략한 API 순서 예제다. 실패 정책은 [예외와 timeout](transaction-errors)을 적용한다. 실제 컴파일·브로커 실행 코드는 [검증 실습](transaction-labs)에 있다.

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("transactional.id", "orders-worker-0");
try (KafkaProducer<String, String> producer = new KafkaProducer<>(
        props, new StringSerializer(), new StringSerializer())) {
    producer.initTransactions();
    producer.beginTransaction();
    producer.send(new ProducerRecord<>("payments", "order-42", "paid"));
    producer.send(new ProducerRecord<>("audit", "order-42", "payment-created"));
    producer.commitTransaction();
}
```

같은 시점에 실행되는 다른 Producer가 동일한 ID를 쓰지 않게 한다. 이 예제의 고정 ID는 단일 실행을 전제로 한다. 재시작·스케일아웃 정책은 [식별과 fencing](transaction-fencing)에 둔다.

## 전송 완료와 커밋 완료

send의 Future가 성공하면 해당 기록의 전송이 확인된 것이다. 이후 트랜잭션이 중단될 수 있으므로 외부 업무에 “확정 완료”를 알리는 근거로 삼지 않는다. flush도 미전송 버퍼를 처리할 뿐 트랜잭션을 커밋하지 않는다.

commit은 전송 실패를 확인하고 미전송 기록을 처리한다. 성공 경로에서 매 send마다 get을 호출할 의무는 없다. 다만 실습처럼 어느 단계가 실패했는지 분리하거나, 실패를 더 일찍 처리하려는 경우 Future를 확인할 수 있다.

전송 콜백 안에서 던진 애플리케이션 예외가 트랜잭션 중단 신호가 되지는 않는다. 콜백 내부 업무 실패를 공유 상태나 Future 등으로 전달하고 commit 전에 명시적으로 판단해야 한다.

## 스레드와 경계

Producer 자체는 thread safe지만, 트랜잭션은 스레드마다 독립적으로 열리지 않는다. A 스레드가 시작한 트랜잭션에 B 스레드의 send가 섞일 수 있다. 한 인스턴스의 begin부터 완료까지는 하나의 업무 단위가 소유하도록 설계한다.

동시에 여러 트랜잭션이 필요하면 독립 Producer 또는 프레임워크가 관리하는 풀을 사용한다. [Spring Producer 관리](transaction-spring-producer)는 이 풀과 트랜잭션 경계의 관계를 다룬다.

## 자주 생기는 오해

- transactional.id를 설정한 Producer는 트랜잭션 밖에서 일반 send를 실행하는 용도가 아니다.
- begin 호출 자체가 모든 출력 파티션을 미리 등록하지 않는다. 실제 전송 대상에 따라 참여 범위가 정해진다.
- Producer를 닫은 뒤 새 Producer로 같은 업무를 무조건 다시 발행하면 커밋 결과 불명 시 중복이 생길 수 있다.
- 트랜잭션 안의 null 값도 일반 Kafka tombstone 의미를 가진다. 중단된 tombstone은 read committed에 반환되지 않는다.

## 근거

- [Producer API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/Producer.html)
- [KafkaProducer 4.1.2](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java)
- [ProducerRecord API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/ProducerRecord.html)
