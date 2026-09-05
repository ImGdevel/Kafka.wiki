# Streams 시간과 조인 검증 실습

상위 문서: [Kafka Streams 심화](kafka-streams-deep-dive)

기준·실행: 2026-09-06 · Kafka Streams 4.1.2 · TopologyTestDriver · Windows / Amazon Corretto 24.0.2.

명시적인 timestamp로 윈도우 경계·grace·최종 결과 공개와 두 조인 모델을 검사했다. 아래 코드는 **21개 assertion을 실제 통과한 전체 소스**다. 브로커 없이 테스트 드라이버에서 실행했으며 상태 저장소는 메모리 방식이다.

## 검증 범위

| 대상 | 이번 실행 |
| --- | --- |
| 10초 tumbling window, 5초 grace | 경계, 역순 도착, 종료 후 제외 |
| 최종 집계 suppression | 벽시계와 stream time 차이 |
| 비버전 Stream–Table left join | 테이블 갱신, 다음 사건, tombstone |
| Table–Table 기본 키 inner join | 양쪽 갱신, 결과 삭제 |
| Stream–Stream / GlobalTable / 외래 키 / 버전 조인 | 실행하지 않음 |
| 실제 파티션 배치·리밸런스·changelog 복원·EOS | 실행하지 않음 |

테스트 드라이버는 입력을 토폴로지에 전달하고 결과 및 상태를 검사하는 도구다. 실제 consumer의 파티션 간 스케줄링이나 Kafka 복구 과정을 대신하지 않는다. [공식 테스트 문서](https://kafka.apache.org/41/streams/developer-guide/testing/).

## 윈도우 입력과 결과

시각은 epoch 기준 밀리초다. 같은 입력 토픽을 순서대로 넣었으며, 표의 count는 키 a에 대한 값이다.

| 순서 | 키·timestamp | 결과 |
| --- | --- | --- |
| 1 | a, 1,000 | [0, 10,000) count 1 |
| 2 | a, 9,999 | 같은 윈도우 count 2 |
| 3 | a, 10,000 | [10,000, 20,000) count 1 |
| 4 | a, 2,000 | 역순 입력 허용, 첫 윈도우 count 3 |
| 5 | wall clock만 1일 전진 | 최종 결과 없음 |
| 6 | tick, 14,999 | 첫 윈도우 최종 결과 없음 |
| 7 | tick, 15,000 | 첫 윈도우 최종 결과 a@0 = 3 |
| 8 | a, 3,000 | 만료 윈도우 입력 제외, 추가 갱신·최종 결과 없음 |

윈도우 끝 10,000ms는 다음 윈도우에 속한다. 이 토폴로지에서는 stream time이 end + grace에 도달한 15,000ms에 첫 윈도우 최종 결과를 관찰했다. [4.1.2 TimeWindows 정의](https://github.com/apache/kafka/blob/4.1.2/streams/src/main/java/org/apache/kafka/streams/kstream/TimeWindows.java).

상태 retention을 1분으로 설정했기 때문에 마지막 검사에서도 첫 윈도우 count 3을 조회할 수 있었다. 상태가 남아 있다는 사실과 늦은 입력을 받아들이는 조건은 다르다. 이 실습은 retention 만료 시점의 삭제를 검사하지 않는다.

tick은 **이 테스트의 stream time 진행용 일반 레코드**다. 실제 집계에 들어가며 운영용 heartbeat 설계가 아니다. 미래 시각 하나로 다른 키의 과거 윈도우도 닫힐 수 있다는 점을 관찰한다.

## 최종 결과와 메모리

원래 집계는 updates 출력으로 중간 갱신을 보내고, suppression 뒤는 finals 출력으로 닫힌 윈도우 결과를 보낸다. 벽시계만 전진시켜도 finals는 비어 있었고, timestamp 15,000 입력으로 집계 경로가 진행된 뒤 결과가 나왔다.

예제의 unbounded buffer는 소량의 결정적 입력을 위한 설정이다. 실제 적용에는 예상 활성 키·윈도우 수, 메모리 한도, 초과 시 종료 정책을 별도로 설계한다. 최종 결과만 허용하는 strict buffer에 조기 방출 정책을 임의로 대입하지 않는다. [4.1.2 Suppressed 정의](https://github.com/apache/kafka/blob/4.1.2/streams/src/main/java/org/apache/kafka/streams/kstream/Suppressed.java).

## 조인 입력과 결과

| 모델 | 입력 | 관찰 |
| --- | --- | --- |
| Stream–Table left | profile A → order-1 | order-1:A |
| Stream–Table left | profile B만 갱신 | 출력 없음 |
| Stream–Table left | order-2 | order-2:B |
| Stream–Table left | profile tombstone | 출력 없음 |
| Stream–Table left | order-3 | order-3:null |
| Table–Table inner | L1만 입력 | 출력 없음 |
| Table–Table inner | R1 입력 → R2 갱신 | L1:R1 → L1:R2 |
| Table–Table inner | L2 갱신 | L2:R2 |
| Table–Table inner | 오른쪽 tombstone | 조인 결과 tombstone |

Stream–Table은 새 사건 처리 때 현재 테이블을 조회한다. 참조 데이터 변경으로 기존 결과도 고쳐야 하는 요구라면 Table–Table의 갱신 모델과 비교한다. 이 실습의 KTable은 비버전 저장소이며, 사건 발생 당시 상태를 조회하는 temporal join 검증은 아니다. [공식 조인 DSL](https://kafka.apache.org/41/streams/developer-guide/dsl-api/).

order-3:null은 문자열 결합 결과다. Table–Table 마지막 출력의 null은 실제 Kafka 값 null에 해당하는 삭제 표식이며 두 결과를 혼동하지 않는다.

## 재현

별도의 빈 폴더에 아래 코드를 StreamsChecks.java로 저장한다. JDK 17 이상과 PowerShell에서 다음 명령을 실행한다. 검증한 런타임은 위에 명시한 Corretto 24.0.2다.

```powershell
$ErrorActionPreference = 'Stop'
New-Item -ItemType Directory -Force libs | Out-Null
$artifacts = @(
    'org/apache/kafka/kafka-streams/4.1.2/kafka-streams-4.1.2',
    'org/apache/kafka/kafka-streams-test-utils/4.1.2/kafka-streams-test-utils-4.1.2',
    'org/apache/kafka/kafka-clients/4.1.2/kafka-clients-4.1.2',
    'org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36',
    'org/slf4j/slf4j-simple/1.7.36/slf4j-simple-1.7.36'
)
foreach ($artifact in $artifacts) {
    $file = ($artifact.Split('/')[-1]) + '.jar'
    Invoke-WebRequest "https://repo.maven.apache.org/maven2/$artifact.jar" -OutFile "libs/$file"
}
javac --release 17 -cp 'libs/*' StreamsChecks.java
if ($LASTEXITCODE -ne 0) { throw 'Compilation failed' }
java '-Dorg.slf4j.simpleLogger.defaultLogLevel=warn' -cp '.;libs/*' StreamsChecks
if ($LASTEXITCODE -ne 0) { throw 'Checks failed' }
```

메모리 저장소와 문자열 SerDes만 사용하는 이번 실행에 필요한 JAR 목록이다. 일반 Streams 애플리케이션의 전체 의존성 구성으로 복사하지 않는다. 프로젝트에 통합할 때는 빌드 도구로 Streams와 test-utils 버전을 맞추고 전이 의존성을 해석한다.

캐시를 0으로 설정해 중간 갱신을 관찰한다. 실제 배포의 캐시·commit interval 설정에서 출력 레코드 수가 이 실습과 같다고 가정하지 않는다. bootstrap 주소는 테스트 드라이버 설정용이며 네트워크 연결을 만들지 않는다.

## 전체 코드

```java
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.*;
import org.apache.kafka.streams.kstream.*;
import org.apache.kafka.streams.state.Stores;

public class StreamsChecks {
    private static int passed;

    private static void check(String name, Object expected, Object actual) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(name + ": expected=" + expected + ", actual=" + actual);
        }
        System.out.println("PASS " + (++passed) + " " + name);
    }

    private static TopologyTestDriver driver(StreamsBuilder builder, String id) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "streams-lab-" + id);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0L);
        return new TopologyTestDriver(builder.build(), props, Instant.EPOCH);
    }

    private static TestInputTopic<String, String> input(TopologyTestDriver d, String topic) {
        return d.createInputTopic(topic, Serdes.String().serializer(), Serdes.String().serializer());
    }

    private static TestOutputTopic<String, String> output(TopologyTestDriver d, String topic) {
        return d.createOutputTopic(topic, Serdes.String().deserializer(), Serdes.String().deserializer());
    }

    private static void put(TestInputTopic<String, String> in, String key, String value, long ms) {
        in.pipeInput(key, value, Instant.ofEpochMilli(ms));
    }

    private static void windows() {
        StreamsBuilder b = new StreamsBuilder();
        var counts = b.<String, String>stream("events")
            .groupByKey()
            .windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofSeconds(10), Duration.ofSeconds(5)))
            .count(Materialized.<String, Long>as(Stores.inMemoryWindowStore(
                "counts", Duration.ofMinutes(1), Duration.ofSeconds(10), false))
                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()));
        counts.toStream().map((k, v) -> KeyValue.pair(k.key() + "@" + k.window().start(), v.toString()))
            .to("updates", Produced.with(Serdes.String(), Serdes.String()));
        counts.suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()).withName("final-counts"))
            .toStream().map((k, v) -> KeyValue.pair(k.key() + "@" + k.window().start(), v.toString()))
            .to("finals", Produced.with(Serdes.String(), Serdes.String()));
        try (var d = driver(b, "windows")) {
            var in = input(d, "events");
            var updates = output(d, "updates");
            var finals = output(d, "finals");
            put(in, "a", "one", 1000);
            check("initial-count", List.of(KeyValue.pair("a@0", "1")), updates.readKeyValuesToList());
            put(in, "a", "boundary-before", 9999);
            check("last-millisecond-in-window", List.of(KeyValue.pair("a@0", "2")), updates.readKeyValuesToList());
            put(in, "a", "boundary-at", 10000);
            check("end-is-exclusive", List.of(KeyValue.pair("a@10000", "1")), updates.readKeyValuesToList());
            put(in, "a", "out-of-order", 2000);
            check("late-within-grace", List.of(KeyValue.pair("a@0", "3")), updates.readKeyValuesToList());
            check("no-final-before-close", true, finals.isEmpty());
            d.advanceWallClockTime(Duration.ofDays(1));
            check("wall-clock-does-not-close", true, finals.isEmpty());
            put(in, "tick", "advance", 14999);
            updates.readKeyValuesToList();
            check("one-ms-before-close", true, finals.isEmpty());
            put(in, "tick", "advance", 15000);
            updates.readKeyValuesToList();
            check("final-at-end-plus-grace", List.of(KeyValue.pair("a@0", "3")), finals.readKeyValuesToList());
            put(in, "a", "too-late", 3000);
            check("closed-window-no-update", true, updates.isEmpty());
            check("closed-window-no-second-final", true, finals.isEmpty());
            check("retained-state-not-reopened", 3L,
                d.<String, Long>getTimestampedWindowStore("counts").fetch("a", 0L).value());
        }
    }

    private static void streamTable() {
        StreamsBuilder b = new StreamsBuilder();
        var table = b.table("profiles", Consumed.with(Serdes.String(), Serdes.String()),
            Materialized.<String, String>as(Stores.inMemoryKeyValueStore("profiles-store")));
        b.<String, String>stream("orders").leftJoin(table, (order, profile) -> order + ":" + profile)
            .to("enriched", Produced.with(Serdes.String(), Serdes.String()));
        try (var d = driver(b, "stream-table")) {
            var profiles = input(d, "profiles");
            var orders = input(d, "orders");
            var out = output(d, "enriched");
            put(profiles, "u", "A", 1000);
            put(orders, "u", "order-1", 2000);
            check("stream-reads-table-A", List.of("order-1:A"), out.readValuesToList());
            put(profiles, "u", "B", 3000);
            check("table-update-no-stream-replay", true, out.isEmpty());
            put(orders, "u", "order-2", 4000);
            check("next-stream-reads-table-B", List.of("order-2:B"), out.readValuesToList());
            put(profiles, "u", null, 5000);
            check("table-delete-no-stream-replay", true, out.isEmpty());
            put(orders, "u", "order-3", 6000);
            check("left-join-after-tombstone", List.of("order-3:null"), out.readValuesToList());
        }
    }

    private static void tableTable() {
        StreamsBuilder b = new StreamsBuilder();
        var left = b.table("left", Consumed.with(Serdes.String(), Serdes.String()),
            Materialized.<String, String>as(Stores.inMemoryKeyValueStore("left-store")));
        var right = b.table("right", Consumed.with(Serdes.String(), Serdes.String()),
            Materialized.<String, String>as(Stores.inMemoryKeyValueStore("right-store")));
        left.join(right, (l, r) -> l + ":" + r).toStream()
            .to("joined", Produced.with(Serdes.String(), Serdes.String()));
        try (var d = driver(b, "table-table")) {
            var l = input(d, "left");
            var r = input(d, "right");
            var out = output(d, "joined");
            put(l, "u", "L1", 1000);
            check("inner-join-missing-right", true, out.isEmpty());
            put(r, "u", "R1", 2000);
            check("right-update-creates-result", List.of("L1:R1"), out.readValuesToList());
            put(r, "u", "R2", 3000);
            check("right-update-revises-result", List.of("L1:R2"), out.readValuesToList());
            put(l, "u", "L2", 4000);
            check("left-update-revises-result", List.of("L2:R2"), out.readValuesToList());
            put(r, "u", null, 5000);
            check("table-join-tombstone", List.of(KeyValue.<String, String>pair("u", null)), out.readKeyValuesToList());
        }
    }

    public static void main(String[] args) {
        windows();
        streamTable();
        tableTable();
        System.out.println("ALL " + passed + " CHECKS PASSED");
    }
}
```

## 실행 기록

```text
PASS 1 initial-count
PASS 2 last-millisecond-in-window
PASS 3 end-is-exclusive
PASS 4 late-within-grace
PASS 5 no-final-before-close
PASS 6 wall-clock-does-not-close
PASS 7 one-ms-before-close
PASS 8 final-at-end-plus-grace
PASS 9 closed-window-no-update
PASS 10 closed-window-no-second-final
PASS 11 retained-state-not-reopened
PASS 12 stream-reads-table-A
PASS 13 table-update-no-stream-replay
PASS 14 next-stream-reads-table-B
PASS 15 table-delete-no-stream-replay
PASS 16 left-join-after-tombstone
PASS 17 inner-join-missing-right
PASS 18 right-update-creates-result
PASS 19 right-update-revises-result
PASS 20 left-update-revises-result
PASS 21 table-join-tombstone
ALL 21 CHECKS PASSED
```

마지막 과거 입력에서는 만료 윈도우를 건너뛴다는 WARN도 관찰했다. 해당 레코드는 예외로 중단되지 않았으며 별도 DLT 발행 경로도 없다. “늦은 입력 제외”를 복구 대상으로 보관해야 한다면 입력 분류·감사 기록·재계산 경로를 추가로 설계하고 검증한다.

## 후속 브로커 검증

위 단위 실습으로 확인하지 않은 항목이다. 로컬 상태가 없는 재시작은 별도의 [상태 복구 브로커 실습](streams-state-restore-labs)에서 정상 종료 후 빈 state.dir로 검증했다.

| 실험 | 필요한 증거 |
| --- | --- |
| 다중 파티션의 입력 시각·순서 차이 | task별 진행과 결과, 실제 co-partition 확인 |
| 로컬 state 디렉터리 손실 후 재기동 | changelog 복원 완료, 복원 전후 상태 대조 |
| 처리 중 인스턴스 종료·task 이동 | 중복·누락, 상태 준비 시간, 출력 대조 |
| EOS와 실패 주입 | 입력 offset·상태·출력의 트랜잭션 경계 |
| 캐시·suppression 부하 | 메모리 사용, 출력 지연, 한도 초과 동작 |

관련 문서: [시간과 윈도우](streams-time-windows), [조인과 상태 복구](streams-joins-state), [Streams EOS](transaction-streams).
