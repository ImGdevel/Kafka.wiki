# Streams 상태 복구 브로커 실습

상위 문서: [Kafka Streams 심화](kafka-streams-deep-dive)

실행: 2026-09-06 · Apache Kafka / Streams 4.1.2 · RocksDB JNI 9.7.3 · 컨테이너 JRE Temurin 21.0.10.

실제 브로커와 영속 상태 저장소를 사용해 **13개 검사를 통과**했다. 정상 종료 후 같은 application.id와 새 빈 state.dir로 인스턴스를 다시 만들었다. 로컬 상태를 재사용할 수 없는 조건에서 changelog 복원, 입력 offset, 출력 수, 후속 집계를 함께 확인한다.

## 복구 조건

| 항목 | 설정 |
| --- | --- |
| 브로커 | 단일 KRaft 노드, 실습 전용 Docker 컨테이너 |
| 입력·출력 | 각각 1파티션, 복제 계수 1 |
| 토폴로지 | 키별 count → 출력 토픽 |
| 상태 | counts라는 영속 RocksDB 저장소, changelog 활성 |
| 처리 보장 | at_least_once |
| 캐시·커밋 | 캐시 0, commit interval 100ms |
| 첫 실행 | a, a, b, a, b 입력 후 정상 종료 |
| 재시작 | 같은 application.id·토폴로지, 다른 빈 상태 디렉터리 |
| 후속 입력 | a 한 건 |

첫 인스턴스의 파일은 보존하고 재시작 인스턴스에는 다른 경로를 지정했다. 실제 파일 삭제나 프로세스 강제 종료를 주입한 실험은 아니다. 두 인스턴스는 한 JVM에서 순차적으로 생성·종료된다.

Kafka Streams는 상태 변경을 changelog에 기록하고 로컬 상태가 없으면 이를 읽어 복원한다. 원본 입력 재처리와 상태 복원은 서로 다른 경로이므로 저장소 값만 확인하지 않고 복원 이벤트와 입력 offset도 대조한다. [공식 아키텍처](https://kafka.apache.org/41/streams/architecture/).

## 관찰 결과

| 검사 | 결과 |
| --- | --- |
| 최초 집계 | a=3, b=2 |
| 최초 입력 commit offset | 5 — 다음에 읽을 위치 |
| 최초 출력 | 5건 |
| 첫 상태 디렉터리 / 새 디렉터리 | 파일 존재 / 비어 있음 |
| 재시작 복원 콜백 | counts changelog offset 0..5, 복원 5건 |
| 복원 완료 후 저장소 | a=3, b=2 |
| 복원 완료 후 입력 offset | 5 유지 |
| 복원 완료 후 출력 | 5건 유지 |
| 새 a 입력 후 저장소 | a=4, b=2 |
| 새 입력 처리 후 offset / 출력 | 6 / 6건 |

복원은 원본 입력을 count 연산에 다시 흘려보낸 결과가 아니다. 복원 완료 콜백에서 실제 changelog 레코드를 확인했고, 기존 출력도 다시 늘어나지 않았다. 다만 이 결과를 at_least_once의 모든 실패 상황에서 중복이 없다는 보장으로 확대하지 않는다.

5건은 이번 작은 실습에서 관찰한 복원 레코드 수다. 키는 두 개지만 변경 기록은 다섯 개였으며, compaction이 진행된 뒤에도 항상 5건이어야 한다는 assertion은 두지 않았다. 코드는 복원 건수 > 0과 최종 상태를 검사한다.

복원 콜백은 start 이전에 등록하고 스레드 간 집계에 AtomicLong을 사용했다. [StateRestoreListener API](https://kafka.apache.org/41/javadoc/org/apache/kafka/streams/processor/StateRestoreListener.html). 문서 경로의 Javadoc 표시는 4.1.1이며, 실행 API는 이미지에 포함된 4.1.2 라이브러리로 검증했다.

## 재현 환경

빈 폴더에 아래 전체 코드를 RestoreChecks.java로 저장한다. 호스트에는 Docker와 JDK 17 이상이 필요하다. 호스트에서 컴파일한 클래스는 컨테이너의 Kafka 라이브러리와 함께 실행한다. 실제 컴파일 환경은 Windows / Corretto 24.0.2, 대상 바이트코드는 Java 17이다.

```powershell
$ErrorActionPreference = 'Stop'
docker run -d --name kafka-wiki-streams-restore `
  -e KAFKA_NODE_ID=1 `
  -e KAFKA_PROCESS_ROLES=broker,controller `
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 `
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 `
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER `
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT `
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 `
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 `
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 `
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 `
  apache/kafka:4.1.2
if ($LASTEXITCODE -ne 0) { throw 'Broker start failed' }

docker exec -u 0 kafka-wiki-streams-restore apk add --no-cache libstdc++
if ($LASTEXITCODE -ne 0) { throw 'Native dependency install failed' }

$ready = $false
for ($attempt = 0; $attempt -lt 30; $attempt++) {
    docker exec kafka-wiki-streams-restore /opt/kafka/bin/kafka-topics.sh `
      --bootstrap-server localhost:9092 --list
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $ready) { throw 'Broker not ready' }

New-Item -ItemType Directory -Force libs | Out-Null
foreach ($artifact in @('kafka-clients', 'kafka-streams')) {
    docker cp "kafka-wiki-streams-restore:/opt/kafka/libs/$artifact-4.1.2.jar" libs/
    if ($LASTEXITCODE -ne 0) { throw 'JAR copy failed' }
}
javac --release 17 -cp 'libs/*' RestoreChecks.java
if ($LASTEXITCODE -ne 0) { throw 'Compilation failed' }
Get-ChildItem -Filter 'RestoreChecks*.class' | ForEach-Object {
    docker cp $_.FullName 'kafka-wiki-streams-restore:/tmp/'
    if ($LASTEXITCODE -ne 0) { throw 'Class copy failed' }
}
docker exec kafka-wiki-streams-restore java -cp '/tmp:/opt/kafka/libs/*' RestoreChecks
if ($LASTEXITCODE -ne 0) { throw 'Checks failed' }
```

호스트 포트를 노출하지 않으며 Java 프로그램과 브로커가 같은 컨테이너의 localhost를 사용한다. 입력·출력·application.id에는 실행별 UUID가 붙는다. 기존 애플리케이션의 토픽이나 consumer group을 재설정하지 않는다.

최초 시도에서는 이미지에 libstdc++.so.6가 없어 RocksDB 초기화가 실패했다. 실습 컨테이너에 libstdc++를 설치한 뒤 재실행해 통과했다. 위 명령에는 해당 단계를 포함했다. 이미지에는 javac가 없으므로 컴파일은 호스트에서 수행한다.

## 전체 코드

```java
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.state.*;

public class RestoreChecks {
    static int passed;
    static final String ID = "restore-" + UUID.randomUUID();
    static final String IN = ID + "-in", OUT = ID + "-out", LOG = ID + "-counts-changelog";
    static void check(String name, boolean ok) {
        if (!ok) throw new AssertionError(name);
        System.out.println("PASS " + (++passed) + " " + name);
    }
    interface Condition { boolean ready() throws Exception; }
    static void await(String name, Condition condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (System.nanoTime() < deadline) {
            if (condition.ready()) return;
            Thread.sleep(100);
        }
        throw new AssertionError("timeout: " + name);
    }
    static long end(Admin admin, String topic) throws Exception {
        var tp = new TopicPartition(topic, 0);
        return admin.listOffsets(Map.of(tp, OffsetSpec.latest())).all().get(10, TimeUnit.SECONDS).get(tp).offset();
    }
    static long committed(Admin admin) throws Exception {
        var offset = admin.listConsumerGroupOffsets(ID).partitionsToOffsetAndMetadata()
            .get(10, TimeUnit.SECONDS).get(new TopicPartition(IN, 0));
        return offset == null ? -1 : offset.offset();
    }
    static boolean counts(KafkaStreams s, long a, long b) {
        if (s.state() != KafkaStreams.State.RUNNING) return false;
        try {
            var store = s.store(StoreQueryParameters.fromNameAndType("counts",
                QueryableStoreTypes.<String, Long>keyValueStore()));
            return Objects.equals(a, store.get("a")) && Objects.equals(b, store.get("b"));
        } catch (InvalidStateStoreException e) { return false; }
    }
    static KafkaStreams streams(Path dir, AtomicLong restored) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.<String, String>stream(IN, Consumed.with(Serdes.String(), Serdes.String()))
            .groupByKey().count(Materialized.<String, Long>as(Stores.persistentKeyValueStore("counts"))
                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
            .toStream().to(OUT, Produced.with(Serdes.String(), Serdes.Long()));
        Properties p = new Properties();
        p.put(StreamsConfig.APPLICATION_ID_CONFIG, ID);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        p.put(StreamsConfig.STATE_DIR_CONFIG, dir.toString());
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L);
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100L);
        p.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);
        KafkaStreams s = new KafkaStreams(builder.build(), p);
        s.setGlobalStateRestoreListener(new StateRestoreListener() {
            public void onRestoreStart(TopicPartition tp, String name, long start, long end) {
                System.out.println("RESTORE START " + tp + " " + start + ".." + end);
            }
            public void onBatchRestored(TopicPartition tp, String name, long end, long count) {}
            public void onRestoreEnd(TopicPartition tp, String name, long total) {
                if (name.equals("counts") && tp.topic().equals(LOG)) restored.addAndGet(total);
                System.out.println("RESTORE END " + tp + " records=" + total);
            }
        });
        return s;
    }
    public static void main(String[] args) throws Exception {
        System.out.println("RUN " + ID);
        Path root = Files.createTempDirectory("streams-restore-");
        Path first = Files.createDirectory(root.resolve("first"));
        Path fresh = Files.createDirectory(root.resolve("fresh"));
        Properties pp = new Properties();
        pp.put("bootstrap.servers", "localhost:9092");
        pp.put("key.serializer", StringSerializer.class);
        pp.put("value.serializer", StringSerializer.class);
        pp.put("acks", "all");
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", "localhost:9092"));
             KafkaProducer<String, String> producer = new KafkaProducer<>(pp)) {
            admin.createTopics(List.of(new NewTopic(IN, 1, (short) 1), new NewTopic(OUT, 1, (short) 1)))
                .all().get(30, TimeUnit.SECONDS);
            try (KafkaStreams s = streams(first, new AtomicLong())) {
                s.start();
                for (String key : List.of("a", "a", "b", "a", "b"))
                    producer.send(new ProducerRecord<>(IN, key, "event")).get(10, TimeUnit.SECONDS);
                await("initial state", () -> counts(s, 3, 2));
                check("initial-state-a3-b2", counts(s, 3, 2));
                await("input commit", () -> committed(admin) == 5);
                check("input-offset-committed-5", committed(admin) == 5);
            }
            long before = end(admin, OUT);
            check("initial-output-five-records", before == 5);
            check("changelog-has-records", end(admin, LOG) > 0);
            try (var files = Files.list(first.resolve(ID))) {
                check("first-local-state-exists", files.findAny().isPresent());
            }
            try (var files = Files.list(fresh)) {
                check("replacement-state-dir-empty", files.findAny().isEmpty());
            }
            AtomicLong restored = new AtomicLong();
            try (KafkaStreams s = streams(fresh, restored)) {
                s.start();
                await("restoration", () -> counts(s, 3, 2) && restored.get() > 0);
                check("changelog-restore-callback-positive", restored.get() > 0);
                check("restored-state-a3-b2", counts(s, 3, 2));
                check("input-offset-still-5", committed(admin) == 5);
                check("restore-does-not-reemit-output", end(admin, OUT) == before);
                System.out.println("RESTORED RECORDS " + restored.get());
                producer.send(new ProducerRecord<>(IN, "a", "next")).get(10, TimeUnit.SECONDS);
                await("continued state", () -> counts(s, 4, 2));
                check("next-event-continues-a4-b2", counts(s, 4, 2));
                await("next commit", () -> committed(admin) == 6);
                check("input-offset-advances-6", committed(admin) == 6);
            }
            check("one-new-output-after-restart", end(admin, OUT) == before + 1);
        }
        System.out.println("ALL " + passed + " CHECKS PASSED");
    }
}
```

## 실행 기록

성공 실행 ID: restore-fe59ee7d-6a2e-404a-981f-2a2514df1ab5.

```text
PASS 1 initial-state-a3-b2
PASS 2 input-offset-committed-5
PASS 3 initial-output-five-records
PASS 4 changelog-has-records
PASS 5 first-local-state-exists
PASS 6 replacement-state-dir-empty
PASS 7 changelog-restore-callback-positive
PASS 8 restored-state-a3-b2
PASS 9 input-offset-still-5
PASS 10 restore-does-not-reemit-output
RESTORED RECORDS 5
PASS 11 next-event-continues-a4-b2
PASS 12 input-offset-advances-6
PASS 13 one-new-output-after-restart
ALL 13 CHECKS PASSED
```

코드는 상태 조회 가능 여부와 예상값을 최대 60초 동안 확인한다. 복구 시간 벤치마크나 SLA 측정은 아니다. 출력은 토픽의 end offset으로 개수를 대조했으며, 별도 consumer로 출력 payload 전체를 읽어 대조하는 검사는 포함하지 않았다.

## 정리

결과 확인 후 이번 실습에서 만든 컨테이너만 제거한다. 토픽과 임시 상태 디렉터리도 이 컨테이너에 속한다.

```powershell
docker rm -f -v kafka-wiki-streams-restore
```

## 남은 검증

| 항목 | 이번 실습과 다른 조건 |
| --- | --- |
| 비정상 종료 | 미커밋 입력·출력·changelog가 있는 순간에 프로세스 종료 |
| 다중 인스턴스 | 실제 task 이동, 파티션별 상태 복원과 쿼리 라우팅 |
| standby | 복제 지연과 active 승격 후 상태 준비 시간 |
| 브로커 장애 | 다중 브로커, ISR 변화와 changelog 가용성 |
| EOS | exactly_once_v2와 실패 주입, 트랜잭션 단위 출력·offset 대조 |
| 대규모 복원 | compaction, 많은 키·파티션, 복원 속도·디스크 사용 |

관련 문서: [시간과 조인 단위 실습](streams-time-join-labs), [조인과 상태 복구](streams-joins-state), [Streams EOS](transaction-streams).
