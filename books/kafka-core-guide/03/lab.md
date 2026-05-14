# 실습: 정말 그렇게 동작하는가?

3장에서 읽은 내용을 직접 코드로 확인하는 실습이다. 각 실습은 이론에서 배운 개념 하나를 실제로 측정하거나 검증하는 방식으로 구성되어 있다.

## 환경

| 항목 | 값 |
|------|-----|
| 브로커 | 3-broker KRaft 클러스터 (Docker Compose) |
| 포트 | localhost:9092, 9094, 9095 |
| RF | 3 (Replication Factor) |
| min.insync.replicas | 2 |
| auto.create.topics | false (AdminClient로 직접 생성) |

```bash
# 클러스터 실행
docker-compose up -d

# 전체 실습 실행
./gradlew :kafka-study:test -Dgroups=lab --info

# 개별 실습 실행
./gradlew :kafka-study:test -Dgroups=lab -Dtest=Lab01AcksTest --info
```

> Docker Kafka가 실행되지 않은 상태에서 실습을 실행하면 `Assumptions.assumeTrue()` 조건에 의해 자동으로 건너뛴다.

## 공통 유틸: LabHelper

모든 실습이 공유하는 유틸리티 클래스다. AdminClient로 토픽을 생성/삭제하고, KafkaConsumer로 결과를 검증한다.

```java
class LabHelper {

    static final String BOOTSTRAP_SERVERS = "localhost:9092,localhost:9094,localhost:9095";

    static boolean isKafkaAvailable() {
        try (Socket ignored = new Socket("localhost", 9092)) {
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    static void createTopic(String name, int partitions, short replication) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        try (AdminClient admin = AdminClient.create(props)) {
            try {
                admin.deleteTopics(List.of(name)).all().get();
                Thread.sleep(1000);
            } catch (Exception ignored) {}
            admin.createTopics(List.of(new NewTopic(name, partitions, replication))).all().get();
            Thread.sleep(500);
        }
    }

    static List<ConsumerRecord<String, String>> consumeAll(
            String topic, String groupId, int expectedCount, long timeoutMs) {
        // AUTO_OFFSET_RESET=earliest 로 처음부터 읽음
        // expectedCount개를 받거나 timeoutMs 초과 시 반환
        ...
    }
}
```

---

## Lab 01 — acks 설정별 처리량 비교

**검증 명제:** acks=0이 정말 더 빠른가? acks=all은 얼마나 느린가?

### 실습 코드

배치 효과를 제거(`linger.ms=0`, `batch.size=1`)해서 acks 설정의 차이만 측정한다.

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab01AcksTest {

    private static final String TOPIC = "lab01-acks";
    private static final int MSG_COUNT = 1000;

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(isKafkaAvailable(), "Docker Kafka가 실행되지 않아 실습을 건너뜁니다.");
        createTopic(TOPIC, 3, (short) 3);
    }

    @Test @Order(1) void acks_zero() throws Exception {
        Properties props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "0");
        printResult("acks=0", MSG_COUNT, sendAndMeasure(props));
    }

    @Test @Order(2) void acks_one() throws Exception {
        Properties props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        printResult("acks=1", MSG_COUNT, sendAndMeasure(props));
    }

    @Test @Order(3) void acks_all() throws Exception {
        Properties props = baseProps();
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        printResult("acks=all", MSG_COUNT, sendAndMeasure(props));
    }

    private long sendAndMeasure(Properties props) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(MSG_COUNT);
        long start = System.currentTimeMillis();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < MSG_COUNT; i++) {
                final int seq = i;
                producer.send(
                    new ProducerRecord<>(TOPIC, String.valueOf(seq % 3), "msg-" + seq),
                    (meta, ex) -> latch.countDown()
                );
            }
            producer.flush();
        }
        latch.await(30, TimeUnit.SECONDS);
        return System.currentTimeMillis() - start;
    }

    private Properties baseProps() {
        Properties props = new Properties();
        props.put(BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(LINGER_MS_CONFIG, "0");    // 배치 효과 제거
        props.put(BATCH_SIZE_CONFIG, "1");   // 배치 최소화
        props.put(RETRIES_CONFIG, "0");      // 재시도 없음
        return props;
    }
}
```

### 실행 결과 (2026-05-14 측정)

```
  [acks=0                   ]  1,000 msgs /  115ms →    8,695 msg/sec
  [acks=1 (리더만)          ]  1,000 msgs /  302ms →    3,311 msg/sec
  [acks=all (모든 ISR)      ]  1,000 msgs / 2243ms →      445 msg/sec
```

### 분석

| | 예상 | 실제 |
|---|---|---|
| 속도 순서 | acks=0 > acks=1 > acks=all | ✓ 일치 |
| acks=0 소요 | ~43ms | 115ms |
| acks=1 소요 | ~280ms | 302ms (거의 일치) |
| acks=all 소요 | ~420ms | **2,243ms (5배 느림)** |

**acks=all이 예상보다 훨씬 느린 이유:**

`min.insync.replicas=2` 설정에서 acks=all은 리더 + 팔로워 1개가 복제를 완료해야 ACK가 반환된다. `batch.size=1`로 메시지를 하나씩 보냈기 때문에 각 메시지마다 복제 대기 RTT가 누적된다.

```
1,000개 메시지 × 메시지당 ~2ms 복제 대기 = 약 2초
```

acks=0과 acks=1의 차이(115ms vs 302ms)는 리더 ACK 대기 시간이고, acks=1과 acks=all의 차이(302ms vs 2243ms)는 ISR 복제 대기 시간이다.

**종단 지연(end-to-end latency)은 세 설정이 동일하다.** 카프카는 모든 ISR 복제가 완료된 후에만 컨슈머에게 레코드를 노출한다. 프로듀서가 빨리 보낸다고 컨슈머가 일찍 읽을 수 있는 것이 아니다.

---

## Lab 02 — 전송 방식 3가지 성능 비교

**검증 명제:** Sync 전송이 정말 Async보다 압도적으로 느린가?

### 실습 코드

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab02SendMethodsTest {

    private static final int MSG_COUNT = 500;
    private static long timeFireAndForget, timeSync, timeAsync;

    @Test @Order(1) void fireAndForget() {
        long start = System.currentTimeMillis();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(baseProps())) {
            for (int i = 0; i < MSG_COUNT; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "fire-" + i));
                // Future를 무시한다. 성공/실패를 알 방법이 없다.
            }
            producer.flush();
        }
        timeFireAndForget = System.currentTimeMillis() - start;
        printResult("Fire and Forget", MSG_COUNT, timeFireAndForget);
    }

    @Test @Order(2) void synchronous() throws Exception {
        long start = System.currentTimeMillis();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(baseProps())) {
            for (int i = 0; i < MSG_COUNT; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "sync-" + i)).get();
                // .get()으로 블로킹 → 응답이 올 때까지 다음 메시지 전송 불가
            }
        }
        timeSync = System.currentTimeMillis() - start;
        printResult("Synchronous (.get())", MSG_COUNT, timeSync);
    }

    @Test @Order(3) void asynchronous() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(MSG_COUNT);
        long start = System.currentTimeMillis();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(baseProps())) {
            for (int i = 0; i < MSG_COUNT; i++) {
                producer.send(
                    new ProducerRecord<>(TOPIC, "async-" + i),
                    (meta, ex) -> latch.countDown()
                    // 콜백: I/O 스레드에서 비동기 호출됨
                );
            }
            producer.flush();
        }
        latch.await(30, TimeUnit.SECONDS);
        timeAsync = System.currentTimeMillis() - start;
        printResult("Asynchronous (Callback)", MSG_COUNT, timeAsync);
    }
}
```

### 실행 결과 (2026-05-14 측정)

```
  [Fire and Forget          ]    500 msgs /   19ms →   26,315 msg/sec
  [Synchronous (.get())     ]    500 msgs /  715ms →      699 msg/sec
  [Asynchronous (Callback)  ]    500 msgs /   15ms →   33,333 msg/sec

  Sync vs Async:        47.7x 차이
  Sync vs Fire&Forget:  37.6x 차이
```

### 분석

예상보다 더 극적인 차이가 나왔다 (예상 29.5x → 실제 47.7x). Sync는 매 메시지마다 RTT를 직렬로 기다리기 때문에 브로커가 조금이라도 느려지면 차이가 크게 벌어진다.

| 방식 | 동작 | 에러 처리 | 처리량 |
|------|------|----------|--------|
| Fire and Forget | send() 후 무시 | 불가 | 최고 |
| Asynchronous | send() + Callback | 가능 (비동기) | 최고 |
| Synchronous | send().get() | 즉시 (동기) | 최저 |

**Fire and Forget과 Async의 처리량이 비슷한 이유:** 두 방식 모두 I/O 스레드가 비동기로 전송을 처리하고 호출 스레드는 바로 다음 메시지를 큐에 넣을 수 있다. 차이는 성능이 아니라 에러를 알 수 있는지 여부다.

---

## Lab 03 — linger.ms 설정과 배치 효율

**검증 명제:** linger.ms를 주면 정말 처리량이 올라가는가?

### 실습 코드

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab03BatchingTest {

    private static final int MSG_COUNT = 5000;

    @Test @Order(1) void noLinger() throws InterruptedException {
        Properties props = baseProps();
        props.put(ProducerConfig.LINGER_MS_CONFIG, "0");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "200");  // 매우 작은 배치
        // → 메시지가 들어오는 즉시 전송 (배치 안 묶임)

        Map<MetricName, ? extends Metric> metrics;
        CountDownLatch latch = new CountDownLatch(MSG_COUNT);
        long start = System.currentTimeMillis();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < MSG_COUNT; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "msg-" + i),
                        (meta, ex) -> latch.countDown());
            }
            producer.flush();
            metrics = producer.metrics();
        }
        timeNoLinger = System.currentTimeMillis() - start;
        requestRateNoLinger = getMetric(metrics, "request-rate");
        System.out.printf("  [linger.ms=0 ] 소요: %4dms | request-rate: %.1f req/s%n",
                timeNoLinger, requestRateNoLinger);
    }

    @Test @Order(2) void withLinger() throws InterruptedException {
        Properties props = baseProps();
        props.put(ProducerConfig.LINGER_MS_CONFIG, "50");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "65536");  // 64KB 배치
        // → 50ms 동안 메시지를 모아 한 번에 전송

        // ... (동일 구조)
        System.out.printf("  [linger.ms=50] 소요: %4dms | request-rate: %.1f req/s%n",
                timeLinger, requestRateLinger);
    }
}
```

### 실행 결과 (2026-05-14 측정)

```
  [linger.ms=0 ] 소요:  204ms | request-rate: 0.0 req/s
  [linger.ms=50] 소요:   20ms | request-rate: 0.0 req/s
```

### 분석

처리 시간은 예상대로 linger=50이 10배 빠르다. 단, request-rate 메트릭이 0.0으로 측정됐다.

**request-rate가 0.0으로 나오는 이유:**

KafkaProducer의 `request-rate` 메트릭은 지수 이동 평균(EMA)으로 계산된다. `producer.flush()` 완료 후 프로듀서가 닫히는 시점에 메트릭을 읽으면, 전송이 끝난 뒤 짧은 시간이 흘러 EMA가 0에 수렴해버린다.

```
flush() 완료 → 프로듀서 close() → (수 ms 경과) → metrics() 호출
                                                    → EMA가 이미 0에 근접
```

정확한 request-rate를 읽으려면 `flush()` 이전에 메트릭을 캡처하거나, JMX/Prometheus 같은 외부 수집기를 사용해야 한다.

**처리 시간으로 읽는 배치 효과:**

linger.ms=0 + batch.size=200: 5,000개 메시지가 거의 개별 요청으로 나간다 → 요청당 고정 오버헤드(헤더, 네트워크 처리)가 5,000번 발생

linger.ms=50 + batch.size=65536: 5,000개 메시지가 수십 개의 대형 배치로 묶인다 → 고정 오버헤드를 여러 메시지가 나눠 부담

---

## Lab 04 — 파티셔너 동작 확인

**검증 명제:** 같은 키는 정말 항상 같은 파티션으로 가는가?

### 실습 코드

```java
@Tag("lab")
class Lab04PartitionerTest {

    private static final String TOPIC = "lab04-partitioner";
    private static final int MSG_PER_KEY = 50;

    @Test
    void keyed_messages_go_to_same_partition() throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            for (int i = 0; i < MSG_PER_KEY; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "A", "A-" + i), callback);
            }
            for (int i = 0; i < MSG_PER_KEY; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "B", "B-" + i), callback);
            }
            for (int i = 0; i < MSG_PER_KEY; i++) {
                producer.send(new ProducerRecord<>(TOPIC, null, "null-" + i), callback);
                // null 키 → 스티키 파티셔너가 배치 경계에서 파티션 전환
            }
            producer.flush();
        }

        List<ConsumerRecord<String, String>> records =
                consumeAll(TOPIC, "lab04-group-" + System.currentTimeMillis(), totalMessages, 15_000);

        Map<String, Set<Integer>> keyToPartitions = new LinkedHashMap<>();
        for (ConsumerRecord<String, String> r : records) {
            String key = r.key() == null ? "null" : r.key();
            keyToPartitions.computeIfAbsent(key, k -> new HashSet<>()).add(r.partition());
        }

        Set<Integer> aPartitions = keyToPartitions.get("A");
        assertThat(aPartitions).hasSize(1);  // A는 정확히 1개 파티션에만

        Set<Integer> bPartitions = keyToPartitions.get("B");
        assertThat(bPartitions).hasSize(1);  // B도 정확히 1개 파티션에만
    }
}
```

### 실행 결과 (2026-05-14 측정)

```
  ── 파티션 분포 ────────────────────────────────────
  key="A"    → partition1=50개
  key="B"    → partition1=50개
  key="null" → partition1=50개

  ── 검증 결과 ──────────────────────────────────────
  ✓ key="A": 항상 파티션 [1] 에만 저장됨
  ✓ key="B": 항상 파티션 [1] 에만 저장됨
  ✓ key=null: 1개 파티션에 분산됨 → [1]
```

### 분석

어설션은 모두 통과했지만, 두 가지 의외의 결과가 나왔다.

**A와 B가 같은 파티션(1번)으로 간 이유:**

카프카는 murmur2 해시를 사용한다. `murmur2("A") % 3 = 1`, `murmur2("B") % 3 = 1`이어서 두 키가 같은 파티션에 매핑됐다. 이는 해시 충돌이며, 파티션 3개짜리 토픽에서는 발생 가능한 정상 결과다. 핵심 명제("같은 키는 항상 같은 파티션")는 확인됐다.

**key=null이 1개 파티션에만 들어간 이유:**

Kafka 2.4+ 스티키 파티셔너는 배치가 꽉 차거나 `linger.ms` 만료 시 파티션을 전환한다. 50개 × 메시지 크기 < `batch.size=16384`(기본값)이어서 배치가 채워지지 않았고, 전송 중 파티션을 전환할 기회가 없었다. 메시지 수나 batch.size 설정에 따라 분산 양상이 달라진다.

> **주의:** 파티션 수를 변경하면 기존 키의 파티션 매핑이 깨진다. 키 기반 라우팅이 중요한 토픽은 파티션 수를 처음부터 신중하게 결정해야 한다.

---

## Lab 05 — enable.idempotence 동작 확인

**검증 명제:** enable.idempotence는 무엇을 방지하는가?

### 실습 코드

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab05IdempotenceTest {

    // Q1: 잘못된 설정 조합은 ConfigException을 일으키는가?
    @Test @Order(1)
    void wrong_config_throws_exception() {
        Properties badProps = new Properties();
        // ...
        badProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        badProps.put(ProducerConfig.ACKS_CONFIG, "1");  // acks=all 이어야 함

        assertThatThrownBy(() -> new KafkaProducer<>(badProps))
                .isInstanceOf(Exception.class);

        Properties badProps2 = new Properties();
        // ...
        badProps2.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        badProps2.put(ProducerConfig.ACKS_CONFIG, "all");
        badProps2.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "10");  // 5 초과

        assertThatThrownBy(() -> new KafkaProducer<>(badProps2))
                .isInstanceOf(Exception.class);
    }

    // Q2: 애플리케이션 코드에서 직접 중복으로 send()하면 어떻게 되는가?
    @Test @Order(2)
    void app_level_duplicates_are_not_prevented() throws Exception {
        int sendCount = 5;
        Properties props = idempotentProps();  // enable.idempotence=true

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < sendCount; i++) {
                // 같은 내용을 5번 send() → 각각 새로운 sequence number 부여
                producer.send(new ProducerRecord<>(TOPIC, "dup-key", "중복-메시지"), callback);
            }
            producer.flush();
        }

        // Consumer로 확인 → 5개 모두 저장됨 (idempotence로 막히지 않음)
        long count = records.stream()
                .filter(r -> "중복-메시지".equals(r.value())).count();
        assertThat(count).isEqualTo(sendCount);
    }

    // Q3: idempotence는 max.in.flight=5에서도 순서를 보장하는가?
    @Test @Order(3)
    void idempotence_guarantees_ordering() throws Exception {
        Properties props = idempotentProps();
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");
        props.put(ProducerConfig.RETRIES_CONFIG, "3");

        // 0000~0099 순서로 전송
        for (int i = 0; i < 100; i++) {
            producer.send(new ProducerRecord<>(TOPIC, "order-key", String.format("%04d", i)), callback);
        }

        // Consumer로 읽어서 순서 확인
        boolean inOrder = true;
        for (int i = 0; i < values.size() - 1; i++) {
            if (values.get(i).compareTo(values.get(i + 1)) >= 0) { inOrder = false; break; }
        }
        assertThat(inOrder).isTrue();
    }

    private Properties idempotentProps() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        // enable.idempotence=true 는 아래를 자동 강제한다:
        // acks=all, retries=Integer.MAX_VALUE, max.in.flight<=5
        return props;
    }
}
```

### 실행 결과 (2026-05-14 측정)

**Q1: 잘못된 설정 조합 → 예외 발생**
```
  ✓ acks=1 + idempotence=true → 예외 발생 (올바른 동작)
  ✓ max.in.flight=10 + idempotence=true → 예외 발생 (올바른 동작)
```

`enable.idempotence=true`의 필수 조건:

| 설정 | 요구 조건 | 이유 |
|------|----------|------|
| `acks` | `all` | 브로커가 sequence number를 확인하려면 ACK가 있어야 함 |
| `retries` | 1 이상 | 재전송이 없으면 idempotence의 의미가 없음 |
| `max.in.flight` | 5 이하 | 브로커가 순서 보장을 위해 추적하는 in-flight 창의 한계 |

**Q2: 애플리케이션 레벨 중복 → 막히지 않음**
```
  send() 호출 횟수: 5회
  Consumer 수신 횟수: 5개
  → 중복이 발생했다 (예상된 결과)
```

idempotence는 **프로토콜 레벨 재전송 중복**만 방지한다. 브로커가 같은 `(ProducerID, Partition, SequenceNumber)` 조합을 두 번 받으면 두 번째를 버린다. 그러나 애플리케이션 코드에서 `send()`를 명시적으로 5번 호출하면 각각 다른 SequenceNumber가 부여되어 5개가 모두 저장된다.

**Q3: max.in.flight=5에서도 순서 보장**
```
  전송: 100개 / 수신: 100개
  순서 유지: ✓ 유지됨
```

idempotence가 없고 `retries > 0`, `max.in.flight > 1`이면 첫 번째 배치가 실패했다가 재전송에 성공할 때, 이미 성공한 두 번째 배치보다 뒤에 기록될 수 있다. idempotence는 브로커가 sequence number로 순서를 추적하기 때문에 이 상황에서도 순서를 보장한다.

---

## 전체 결과 요약

| 실습 | 검증 명제 | 결과 | 핵심 발견 |
|------|-----------|------|-----------|
| Lab 01 | acks=0 > acks=1 > acks=all 순서 | ✓ | acks=all이 예상보다 5배 느림 (min.insync.replicas=2 + 메시지당 RTT 누적) |
| Lab 02 | Sync가 압도적으로 느림 | ✓ | 47.7x 차이 (예상 29.5x보다 극적) |
| Lab 03 | linger.ms=50이 더 빠름 | ✓ | 10배 빠름, request-rate 메트릭은 flush 후 EMA 문제로 수집 실패 |
| Lab 04 | 같은 키 → 항상 같은 파티션 | ✓ | A와 B가 같은 파티션(해시 충돌), null은 스티키로 단일 파티션 유지 |
| Lab 05 | idempotence 보장 범위 | ✓ | Q1/Q2/Q3 모두 예측과 완전히 일치 |

**BUILD SUCCESSFUL** (31초, 2026-05-14)

---

## 실습 코드 위치

```
kafka-study/src/test/java/com/study/kafka/lab/
  ├── LabHelper.java            공통 유틸 (토픽 생성/삭제, Consumer, 메트릭)
  ├── Lab01AcksTest.java        acks 설정별 처리량
  ├── Lab02SendMethodsTest.java 전송 방식 3가지 성능 비교
  ├── Lab03BatchingTest.java    linger.ms 배치 효율
  ├── Lab04PartitionerTest.java 파티셔너 동작 확인
  └── Lab05IdempotenceTest.java enable.idempotence 동작 확인
```
