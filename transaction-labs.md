# 트랜잭션 브로커 검증 실습

상위 문서: [Kafka 트랜잭션](kafka-transactions)

## 실행 환경

2026-09-06에 독립 Docker 컨테이너에서 실행했다. 기존 프로젝트 브로커나 토픽은 사용하지 않았다.

| 항목 | 값 |
| --- | --- |
| 브로커 | apache/kafka:4.1.2, 단일 KRaft broker/controller |
| 이미지 digest | sha256:5cc2a2fd93fa2687b44015eee04fb2c3edd9e526bd64bf8bec5ff1e268772e0e |
| Java client | 컨테이너 배포본의 kafka-clients-4.1.2.jar |
| 컴파일 | Corretto JDK 24.0.2, --release 17 |
| 실행 JVM | 컨테이너 Temurin 21.0.10 |
| feature | metadata.version=4.1-IV1, transaction.version=2 |
| 토픽 | 실행마다 UUID prefix, 파티션 1, 복제 1 |
| 입력 그룹 | 실행마다 UUID group, auto commit false |
| 전송 | 성공 확인을 위해 Future.get 사용 |

기능 검증용으로 내부 토픽 복제 설정을 1로 완화했다. 복제 장애 내구성, 운영 처리량, Spring 컨테이너·DB·Streams 통합은 이 검사로 증명하지 않는다.

## 결과

| 번호 | 검사 | 관측 결과 |
| --- | --- | --- |
| 1–2 | 두 토픽에 commit/abort | 각 토픽에서 commit만 read committed에 반환 |
| 3 | read uncommitted | 중단한 값도 반환 |
| 4 | 열린 트랜잭션 뒤 일반 send | read committed가 뒤의 일반 레코드도 보류 |
| 5 | 진행 중 데이터의 read uncommitted | 열린 값과 뒤의 일반 값 모두 반환 |
| 6 | 열린 트랜잭션 중단 | 일반 레코드는 반환되고 중단 값은 제외 |
| 7 | 출력+입력 오프셋 중단 | 그룹의 committed offset 미설정 상태 유지 |
| 8 | 같은 중단 직후 local position | 이미 다음 입력 위치로 전진한 상태 |
| 9 | 중단 출력 확인 | read committed 결과 없음 |
| 10 | seek 후 재처리·커밋 | 입력 다음 오프셋 확정 |
| 11 | 재처리 출력 | 커밋된 출력 한 건만 반환 |
| 12 | 같은 ID 새 Producer 초기화 | 이전 Producer의 커밋이 fencing 오류 |
| 13 | 소유자 교체 후 읽기 | 이전 미완료 출력 제외, 새 출력 반환 |

실제 마지막 출력:

```text
RESULT 13 checks passed; prefix=tx-wiki-72904916-1be8-4b7a-8a5d-62ce306b4799
```

운영 조회에서도 multi/open은 CompleteAbort, eos/fence는 CompleteCommit 상태를 확인했다. 이 조회 결과는 해당 실행 시점의 상태이며 감사 이력 저장소가 아니다.

## 기동과 실행

아래는 PowerShell 실행 절차다. Docker와 JDK 17 이상이 필요하다. 작업 폴더에 아래 Java 코드를 TransactionChecks.java로 저장한다. 컨테이너 이름이 이미 존재하면 기존 소유자를 확인하고 다른 이름을 사용한다.

```powershell
docker pull apache/kafka:4.1.2
docker run --detach --name kafka-wiki-tx-20260906 --memory 1g -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:4.1.2
docker logs kafka-wiki-tx-20260906 --tail 10
docker cp kafka-wiki-tx-20260906:/opt/kafka/libs/kafka-clients-4.1.2.jar ./kafka-clients-4.1.2.jar
javac --release 17 -cp ./kafka-clients-4.1.2.jar TransactionChecks.java
docker cp ./TransactionChecks.class kafka-wiki-tx-20260906:/tmp/TransactionChecks.class
docker exec kafka-wiki-tx-20260906 java -cp "/opt/kafka/libs/*:/tmp" TransactionChecks
```

로그의 Kafka Server started를 확인한 뒤 실행한다. 호스트 포트를 공개하지 않으며 테스트 프로그램이 컨테이너 안에서 localhost:9092로 접속한다. 이 이미지에 환경 설정을 직접 주는 경우 KRaft 필수 설정도 함께 명시한다.

## 실행 코드

다음은 실제로 컴파일하고 실행한 전체 소스다. 예외 발생 시 즉시 검사를 실패시키는 검증 프로그램이며 운영 재시도 구현은 아니다. 양성·음성 읽기 검사는 각각 제한된 시간 동안 poll한 관측이다.

```java
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.serialization.*;

public class TransactionChecks {
    static final String BOOT = "localhost:9092";
    static final String RUN = "tx-wiki-" + UUID.randomUUID();
    static int checks;
    static Properties producerProps(String id) {
        Properties p = new Properties();
        p.put("bootstrap.servers", BOOT);
        p.put("key.serializer", StringSerializer.class.getName());
        p.put("value.serializer", StringSerializer.class.getName());
        p.put("max.block.ms", "15000");
        p.put("transaction.timeout.ms", "30000");
        if (id != null) p.put("transactional.id", id);
        return p;
    }
    static KafkaProducer<String,String> producer(String id) {
        KafkaProducer<String,String> p = new KafkaProducer<>(producerProps(id));
        if (id != null) p.initTransactions();
        return p;
    }
    static KafkaConsumer<String,String> consumer(String group, String isolation) {
        Properties p = new Properties();
        p.put("bootstrap.servers", BOOT);
        p.put("group.id", group);
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", StringDeserializer.class.getName());
        p.put("enable.auto.commit", "false");
        p.put("auto.offset.reset", "earliest");
        p.put("isolation.level", isolation);
        p.put("max.poll.interval.ms", "120000");
        return new KafkaConsumer<>(p);
    }
    static void check(boolean ok, String label) {
        if (!ok) throw new AssertionError(label);
        System.out.println("PASS " + (++checks) + " " + label);
    }
    static void send(KafkaProducer<String,String> p, String topic, String value) throws Exception {
        p.send(new ProducerRecord<>(topic, 0, "key", value)).get(15, TimeUnit.SECONDS);
    }
    static List<String> read(String topic, String isolation, int seconds) {
        try (KafkaConsumer<String,String> c = consumer(RUN + "-probe", isolation)) {
            TopicPartition tp = new TopicPartition(topic, 0);
            c.assign(List.of(tp));
            c.seekToBeginning(List.of(tp));
            List<String> values = new ArrayList<>();
            long end = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
            while (System.nanoTime() < end)
                for (ConsumerRecord<String,String> r : c.poll(Duration.ofMillis(100))) values.add(r.value());
            return values;
        }
    }
    static ConsumerRecords<String,String> pollNonEmpty(KafkaConsumer<String,String> c) {
        long end = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < end) {
            ConsumerRecords<String,String> r = c.poll(Duration.ofMillis(200));
            if (!r.isEmpty()) return r;
        }
        throw new AssertionError("input poll timeout");
    }
    public static void main(String[] args) throws Exception {
        String a=RUN+"-a", b=RUN+"-b", lso=RUN+"-lso", input=RUN+"-in", output=RUN+"-out";
        try (Admin admin=Admin.create(Map.of("bootstrap.servers", BOOT))) {
            admin.createTopics(List.of(a,b,lso,input,output).stream()
                .map(t -> new NewTopic(t,1,(short)1)).toList()).all().get(20,TimeUnit.SECONDS);
        }
        try (KafkaProducer<String,String> tx=producer(RUN+"-multi")) {
            tx.beginTransaction(); send(tx,a,"commit"); send(tx,b,"commit"); tx.commitTransaction();
            tx.beginTransaction(); send(tx,a,"abort"); send(tx,b,"abort"); tx.abortTransaction();
        }
        check(read(a,"read_committed",2).equals(List.of("commit")), "topic A commit visible, abort hidden");
        check(read(b,"read_committed",2).equals(List.of("commit")), "topic B commit visible, abort hidden");
        check(read(a,"read_uncommitted",2).equals(List.of("commit","abort")), "read_uncommitted includes abort");
        try (KafkaProducer<String,String> tx=producer(RUN+"-open");
             KafkaProducer<String,String> plain=producer(null)) {
            tx.beginTransaction(); send(tx,lso,"open"); send(plain,lso,"after-open");
            check(read(lso,"read_committed",2).isEmpty(), "LSO blocks later nontransactional record");
            check(read(lso,"read_uncommitted",2).equals(List.of("open","after-open")), "uncommitted sees open record");
            tx.abortTransaction();
            check(read(lso,"read_committed",2).equals(List.of("after-open")), "abort releases LSO, plain record visible");
        }
        try (KafkaProducer<String,String> plain=producer(null)) { send(plain,input,"input"); }
        TopicPartition tp=new TopicPartition(input,0);
        String group=RUN+"-group";
        try (KafkaConsumer<String,String> c=consumer(group,"read_committed");
             KafkaProducer<String,String> tx=producer(RUN+"-eos")) {
            c.subscribe(List.of(input));
            ConsumerRecords<String,String> records=pollNonEmpty(c);
            long next=records.nextOffsets().get(tp).offset();
            tx.beginTransaction(); send(tx,output,"aborted-output");
            tx.sendOffsetsToTransaction(records.nextOffsets(),c.groupMetadata()); tx.abortTransaction();
            check(c.committed(Set.of(tp)).get(tp)==null, "abort does not commit input offset");
            check(c.position(tp)==next, "abort does not rewind local consumer position");
            check(read(output,"read_committed",2).isEmpty(), "aborted output invisible");
            c.seek(tp,records.records(tp).get(0).offset());
            records=pollNonEmpty(c);
            tx.beginTransaction(); send(tx,output,"committed-output");
            tx.sendOffsetsToTransaction(records.nextOffsets(),c.groupMetadata()); tx.commitTransaction();
            check(c.committed(Set.of(tp)).get(tp).offset()==next, "commit advances offset with output");
            check(read(output,"read_committed",2).equals(List.of("committed-output")), "reprocessing has one committed output");
        }
        try (KafkaProducer<String,String> old=producer(RUN+"-fence")) {
            old.beginTransaction(); send(old,a,"old-owner");
            try (KafkaProducer<String,String> replacement=producer(RUN+"-fence")) {
                boolean fenced=false;
                try { old.commitTransaction(); }
                catch (ProducerFencedException | InvalidProducerEpochException expected) { fenced=true; }
                check(fenced,"new owner fences old producer");
                replacement.beginTransaction(); send(replacement,a,"new-owner"); replacement.commitTransaction();
            }
        }
        check(read(a,"read_committed",2).equals(List.of("commit","new-owner")), "old transaction aborted, new owner committed");
        System.out.println("RESULT " + checks + " checks passed; prefix=" + RUN);
    }
}
```

## 운영 조회와 정리

```powershell
docker exec kafka-wiki-tx-20260906 /opt/kafka/bin/kafka-features.sh --bootstrap-server localhost:9092 describe
docker exec kafka-wiki-tx-20260906 /opt/kafka/bin/kafka-transactions.sh --bootstrap-server localhost:9092 list
docker stop kafka-wiki-tx-20260906
docker rm kafka-wiki-tx-20260906
```

컨테이너에는 별도 영속 볼륨을 연결하지 않는다. 컨테이너를 제거하면 이 실습의 브로커 데이터도 제거된다. 다운로드한 이미지는 다른 실습에 재사용할 수 있다.

## 추가 장애 검증

이 실행은 성공·명시적 중단·소유권 교체를 다룬다. commit 응답 유실, coordinator 강제 종료, ISR 축소, 리밸런스 도중 완료, Spring DLT 발행 실패, DB 선행 커밋 후 Kafka 장애는 별도 장애 주입이 필요하다.

검사가 통과해도 전체 운영 시스템의 EOS를 선언하지 않는다. 실제 토픽·권한·복제·컨테이너·외부 업무 경계까지 동일한 조건으로 검증한다.

## 근거

- [공식 Docker 이미지](https://kafka.apache.org/41/getting-started/docker/)
- [Producer API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)
- [Consumer API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [트랜잭션 프로토콜](https://kafka.apache.org/41/operations/transaction-protocol/)
