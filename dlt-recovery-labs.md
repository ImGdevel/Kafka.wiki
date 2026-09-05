# DLT 재투입과 프로세스 종료 실습

상위 문서: [DLT 복구 운영](dlt-recovery)

2026-09-06에 독립 Kafka 브로커에서 실행했다. 재투입 worker를 별도 JVM으로 시작하고 commit 전·후에 강제 종료했다. Kafka 전달 경계와 예시 정책의 결과를 검사한 실습이며 운영 Redrive 서비스 전체를 구현한 것은 아니다.

## 환경

| 항목 | 값 |
| --- | --- |
| 브로커·클라이언트 | Apache Kafka 4.1.2 |
| 실행 | 단일 KRaft broker/controller, Docker |
| 컴파일 | Corretto 24.0.2, --release 17 |
| 컨테이너 JVM | Temurin 21.0.10 |
| feature | metadata.version=4.1-IV1, transaction.version=2 |
| 토픽 | DLT·recovery·audit·quarantine, 각각 1파티션·복제 1 |
| 소비 | read_committed, auto commit false, 실행별 고유 그룹 |
| 종료 주입 | 자식 JVM의 Runtime.halt, 종료 코드 42·43 |

호스트 포트나 영속 볼륨을 연결하지 않았다. 내부 토픽의 복제·최소 ISR을 1로 낮춘 기능 시험이며 브로커 손실 내구성을 검사한 것은 아니다. 기존 프로젝트와 다른 컨테이너·토픽을 사용했다.

## 고정 입력

값은 eventId|version|expiresAt|error 형식이다. 업무 key는 모두 order-A다. 고정 논리 시간 1000과 초기 상태 버전 9를 사용하는 정책 예다. 실제 시각이나 DB의 주문 상태를 조회하지 않는다.

| DLT offset | 값 | 재개 시 결정 |
| --- | --- | --- |
| 0 | e1, v10, 만료 2000, fixed | 재투입 |
| 1 | e1, v10, 만료 2000, fixed | 같은 배치의 중복 |
| 2 | e2, v7, 만료 2000, fixed | 오래된 상태 갱신 |
| 3 | e3, v11, 만료 900, fixed | 만료 |
| 4 | e4, v12, 만료 2000, unfixed | 원문 격리 |
| 5 | e5, v13, 만료 2000, fixed | 이번 범위 밖, 다음 실행에 남김 |

처음 다섯 건을 넣고 상한을 5로 저장한 뒤 여섯 번째를 추가한다. Manifest는 [0, 5)이며 파티션의 다음 offset 5를 경계로 사용한다. 이 고정 입력은 비트랜잭션 레코드여서 offset이 연속한다.

## 종료와 재개

1. 첫 worker가 offset 0의 recovery 출력·audit 기록을 보내고, 다음 offset 1을 트랜잭션에 추가한다.
2. commit 전에 halt(42)로 JVM을 종료한다. close나 shutdown hook에 의존하지 않는다.
3. 같은 logical owner의 새 Producer가 초기화하여 미완료 트랜잭션을 정리한다.
4. read committed에서 첫 시도의 출력·audit가 없고 그룹 offset도 미확정임을 확인한다.
5. 새 worker가 같은 그룹으로 재개해 manifest의 다섯 입력을 분류한다.
6. recovery·audit·quarantine 출력과 다음 offset 5를 같은 트랜잭션으로 commit한다.
7. commit 성공 직후 halt(43)으로 종료하고, 새 Consumer가 offset 5의 e5부터 읽는지 확인한다.

Kafka에 이미 커밋된 작업은 프로세스가 정상 종료되지 않아도 남는다. 반대로 send와 offset 추가가 성공했어도 commit하지 않은 작업은 확정되지 않는다.

## 결과

| 검사 | 관측 |
| --- | --- |
| 1 | manifest 상한 5 |
| 2 | commit 전 worker 실제 종료 코드 42 |
| 3 | 종료한 시도의 그룹 offset 미확정 |
| 4–5 | 종료한 시도의 recovery·audit 미노출 |
| 6 | 재개 worker의 commit 후 종료 코드 43 |
| 7 | 확정 그룹 offset은 5 |
| 8 | 새 Consumer가 범위 밖 e5부터 재개 |
| 9 | recovery에는 e1 한 건 |
| 10 | 원래 key·payload의 event ID·DLT offset·run ID 보존 |
| 11 | 다섯 입력 각각의 결정 audit 한 건 |
| 12 | 미해결 e4 원문은 quarantine에 보존 |

실제 출력의 마지막 행:

```text
RESULT 12 checks passed; run=redrive-29bdab24-df82-42f6-b02f-57be10ee90b6
```

Audit 결과는 FORWARDED, DUPLICATE, STALE, EXPIRED, QUARANTINED 순서다. FORWARDED는 복구 토픽 전달이며 외부 업무 완료를 뜻하지 않는다.

## 오프셋 경계

poll이 여섯 번째 레코드까지 반환할 수 있으므로 전체 ConsumerRecords.nextOffsets를 커밋하면 안 된다. 이번 작업이 처리한 manifest 상한만 추가한다. 일반 구현은 파티션별 처리 위치·leader epoch·리밸런스 소유권을 관리해야 한다.

선별에서 제외한 unfixed 입력은 원문을 quarantine에 저장하고 그 결정을 audit에 남긴 뒤 진행한다. 나머지 제외 결정도 audit에 남기며, 원본 DLT는 해당 retention 동안 유지된다. 레코드별 완료 flag처럼 group offset을 사용하지 않는다.

## 재현

Docker와 JDK 17 이상이 필요하다. 아래 전체 Java 코드를 작업 폴더의 RedriveChecks.java로 저장한다. PowerShell 명령이다.

```powershell
docker run --detach --name kafka-wiki-redrive-20260906 --memory 1g -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 apache/kafka:4.1.2
docker logs kafka-wiki-redrive-20260906 --tail 10
docker cp kafka-wiki-redrive-20260906:/opt/kafka/libs/kafka-clients-4.1.2.jar ./kafka-clients-4.1.2.jar
javac --release 17 -cp ./kafka-clients-4.1.2.jar RedriveChecks.java
docker cp ./RedriveChecks.class kafka-wiki-redrive-20260906:/tmp/RedriveChecks.class
docker exec kafka-wiki-redrive-20260906 java -cp "/opt/kafka/libs/*:/tmp" RedriveChecks
```

Kafka Server started 로그를 확인한 뒤 실행한다. 같은 컨테이너 이름이 있다면 소유자를 확인하고 다른 이름을 사용한다. 프로그램은 자식 JVM만 종료하며 부모 검증 프로그램과 broker는 계속 실행된다.

## 전체 코드

실제로 컴파일·실행한 소스다. 고정 형식 입력과 한 파티션을 위한 검사 프로그램으로, 파싱 오류·권한 오류·응답 유실의 운영 복구 루프는 포함하지 않는다.

```java
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.*;
import org.apache.kafka.common.serialization.*;

public class RedriveChecks {
    static int checks;
    static String run;
    static final long NOW = 1000;
    static String topic(String suffix) { return run + "-" + suffix; }
    static TopicPartition input() { return new TopicPartition(topic("dlt"), 0); }
    static KafkaProducer<String,String> producer(boolean transactional) {
        Properties p = new Properties();
        p.put("bootstrap.servers","localhost:9092");
        p.put("key.serializer",StringSerializer.class.getName());
        p.put("value.serializer",StringSerializer.class.getName());
        p.put("max.block.ms","15000");
        p.put("transaction.timeout.ms","30000");
        if (transactional) p.put("transactional.id",topic("owner"));
        KafkaProducer<String,String> result = new KafkaProducer<>(p);
        if (transactional) result.initTransactions();
        return result;
    }
    static KafkaConsumer<String,String> consumer(String group) {
        Properties p = new Properties();
        p.put("bootstrap.servers","localhost:9092");
        p.put("group.id",group);
        p.put("key.deserializer",StringDeserializer.class.getName());
        p.put("value.deserializer",StringDeserializer.class.getName());
        p.put("enable.auto.commit","false");
        p.put("auto.offset.reset","earliest");
        p.put("isolation.level","read_committed");
        p.put("session.timeout.ms","6000");
        p.put("heartbeat.interval.ms","2000");
        p.put("max.poll.interval.ms","120000");
        return new KafkaConsumer<>(p);
    }
    static void send(KafkaProducer<String,String> p,String suffix,String value) throws Exception {
        p.send(new ProducerRecord<>(topic(suffix),0,"order-A",value)).get(15,TimeUnit.SECONDS);
    }
    static void forward(KafkaProducer<String,String> p,String suffix,
                        ConsumerRecord<String,String> record) throws Exception {
        ProducerRecord<String,String> out = new ProducerRecord<>(topic(suffix),0,record.key(),record.value());
        out.headers().add("recovery-run",run.getBytes(StandardCharsets.UTF_8));
        out.headers().add("dlt-offset",Long.toString(record.offset()).getBytes(StandardCharsets.UTF_8));
        p.send(out).get(15,TimeUnit.SECONDS);
    }
    static ConsumerRecords<String,String> poll(KafkaConsumer<String,String> c) {
        long deadline=System.nanoTime()+Duration.ofSeconds(20).toNanos();
        while(System.nanoTime()<deadline) {
            ConsumerRecords<String,String> records=c.poll(Duration.ofMillis(200));
            if(!records.isEmpty()) return records;
        }
        throw new AssertionError("poll timeout");
    }
    static List<ConsumerRecord<String,String>> read(String suffix) {
        try(KafkaConsumer<String,String> c=consumer(topic("probe"))) {
            TopicPartition tp=new TopicPartition(topic(suffix),0);
            c.assign(List.of(tp)); c.seekToBeginning(List.of(tp));
            List<ConsumerRecord<String,String>> result=new ArrayList<>();
            long deadline=System.nanoTime()+Duration.ofSeconds(2).toNanos();
            while(System.nanoTime()<deadline) c.poll(Duration.ofMillis(100)).forEach(result::add);
            return result;
        }
    }
    static void check(boolean ok,String label) {
        if(!ok) throw new AssertionError(label);
        System.out.println("PASS "+(++checks)+" "+label);
    }
    static int child(String mode,long upper) throws Exception {
        Process process=new ProcessBuilder(
            Path.of(System.getProperty("java.home"),"bin","java").toString(),
            "-cp",System.getProperty("java.class.path"),"RedriveChecks",
            mode,run,Long.toString(upper)).inheritIO().start();
        if(!process.waitFor(45,TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("child timeout");
        }
        return process.exitValue();
    }
    static void work(String mode,long upper) throws Exception {
        // This state is deliberately batch-local, not a durable business database.
        Set<String> accepted=new HashSet<>();
        long version=9;
        try(KafkaProducer<String,String> p=producer(true);
            KafkaConsumer<String,String> c=consumer(topic("group"))) {
            c.subscribe(List.of(topic("dlt")));
            long next=0;
            p.beginTransaction();
            while(next<upper) {
                for(ConsumerRecord<String,String> r:poll(c)) {
                    if(r.offset()>=upper) break;
                    String[] f=r.value().split("\\|");
                    String decision;
                    if(!f[3].equals("fixed")) {
                        decision="QUARANTINED"; forward(p,"quarantine",r);
                    } else if(Long.parseLong(f[2])<=NOW) {
                        decision="EXPIRED";
                    } else if(accepted.contains(f[0])) {
                        decision="DUPLICATE";
                    } else if(Long.parseLong(f[1])<=version) {
                        decision="STALE";
                    } else {
                        decision="FORWARDED";
                        forward(p,"recovery",r);
                        accepted.add(f[0]); version=Long.parseLong(f[1]);
                    }
                    send(p,"audit",r.offset()+":"+decision);
                    next=r.offset()+1;
                    if(mode.equals("before-commit")) {
                        p.sendOffsetsToTransaction(Map.of(input(),new OffsetAndMetadata(next)),c.groupMetadata());
                        System.out.println("INJECT before commit at offset "+next);
                        Runtime.getRuntime().halt(42);
                    }
                }
            }
            // Never commit poll.nextOffsets(): poll may also have fetched the later record.
            p.sendOffsetsToTransaction(Map.of(input(),new OffsetAndMetadata(upper)),c.groupMetadata());
            p.commitTransaction();
            System.out.println("INJECT after commit at offset "+upper+" policyVersion="+version);
            Runtime.getRuntime().halt(43);
        }
    }
    public static void main(String[] args) throws Exception {
        run=args.length>1?args[1]:"redrive-"+UUID.randomUUID();
        if(args.length>0) { work(args[0],Long.parseLong(args[2])); return; }
        try(Admin admin=Admin.create(Map.of("bootstrap.servers","localhost:9092"))) {
            admin.createTopics(List.of("dlt","recovery","audit","quarantine").stream()
                .map(s->new NewTopic(topic(s),1,(short)1)).toList()).all().get(20,TimeUnit.SECONDS);
        }
        try(KafkaProducer<String,String> p=producer(false)) {
            for(String value:List.of("e1|10|2000|fixed","e1|10|2000|fixed",
                    "e2|7|2000|fixed","e3|11|900|fixed","e4|12|2000|unfixed")) send(p,"dlt",value);
        }
        long upper;
        try(KafkaConsumer<String,String> c=consumer(topic("manifest"))) {
            upper=c.endOffsets(List.of(input())).get(input());
        }
        Files.writeString(Path.of("/tmp",run+".manifest"),topic("dlt")+":0:[0,"+upper+")");
        check(upper==5,"manifest upper bound is five");
        try(KafkaProducer<String,String> p=producer(false)) { send(p,"dlt","e5|13|2000|fixed"); }
        check(child("before-commit",upper)==42,"worker process halted before commit");
        // Same logical owner resolves the crashed worker's unfinished transaction.
        try(KafkaProducer<String,String> p=producer(true);
            KafkaConsumer<String,String> c=consumer(topic("group"))) {
            check(c.committed(Set.of(input())).get(input())==null,"crashed offset not committed");
        }
        check(read("recovery").isEmpty(),"crashed recovery output hidden");
        check(read("audit").isEmpty(),"crashed audit output hidden");
        check(child("after-commit",upper)==43,"resumed worker halted after successful commit");
        try(KafkaConsumer<String,String> c=consumer(topic("group"))) {
            check(c.committed(Set.of(input())).get(input()).offset()==upper,"only manifest boundary committed");
            c.subscribe(List.of(topic("dlt")));
            List<ConsumerRecord<String,String>> pending=new ArrayList<>();
            poll(c).forEach(pending::add);
            check(pending.size()==1 && pending.get(0).offset()==upper
                && pending.get(0).value().startsWith("e5|"),"new worker resumes at later unselected input");
        }
        List<ConsumerRecord<String,String>> output=read("recovery");
        check(output.size()==1 && output.get(0).value().equals("e1|10|2000|fixed"),
            "one valid output, duplicate stale and expired excluded");
        check(output.get(0).key().equals("order-A")
            && new String(output.get(0).headers().lastHeader("dlt-offset").value(),StandardCharsets.UTF_8).equals("0")
            && new String(output.get(0).headers().lastHeader("recovery-run").value(),StandardCharsets.UTF_8).equals(run),
            "key original identity and recovery metadata preserved");
        List<String> audit=read("audit").stream().map(ConsumerRecord::value).toList();
        check(audit.equals(List.of("0:FORWARDED","1:DUPLICATE","2:STALE","3:EXPIRED","4:QUARANTINED")),
            "every manifest input has one committed decision");
        List<ConsumerRecord<String,String>> quarantine=read("quarantine");
        check(quarantine.size()==1 && quarantine.get(0).value().equals("e4|12|2000|unfixed"),
            "unfixed event preserved in quarantine");
        System.out.println("RESULT "+checks+" checks passed; run="+run);
    }
}
```

## 확인한 범위와 남은 범위

| 구분 | 범위 |
| --- | --- |
| 실제 broker 검증 | 자식 프로세스 종료, 트랜잭션 복구, audit·quarantine·출력과 offset 결합 |
| 실행한 정책 예 | 배치 내 중복, 낮은 버전, 만료, 미해결 오류 분류 |
| 미검증 | 업무 DB·HTTP 결과, 영속 중복 판별, 동시 worker, 다중 파티션·리밸런스 |
| 미검증 | commit 응답 유실, broker 장애, rate limit, 장기 retention, Schema Registry |

중복 set과 버전은 배치 내 메모리 상태다. 중단된 배치를 처음부터 다시 판단하는 이번 시험에는 맞지만 다른 실행·배치에 걸친 업무 멱등성을 증명하지 않는다. 정책 조회와 외부 변경 사이의 동시성도 검증하지 않았다.

부모 프로그램이 manifest를 저장하고 worker를 다시 시작한다. 부모 자체의 종료·manifest 유실·운영 scheduler의 복구는 다루지 않는다. 단일 Kafka 트랜잭션의 audit를 영구 감사 저장소로 사용하는 운영 정책도 별도다.

## 정리

```powershell
docker stop kafka-wiki-redrive-20260906
docker rm kafka-wiki-redrive-20260906
```

이번 실행에 사용한 컨테이너는 검사 후 정리했다. 컨테이너의 실습 토픽과 manifest도 함께 제거되며 기존 프로젝트 데이터는 사용하지 않았다.

근거: [Producer 초기화와 트랜잭션](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html), [Consumer 위치와 커밋](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html), [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/).
