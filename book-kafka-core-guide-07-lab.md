# 7장 실습

상위 문서: [07장 목차](book-kafka-core-guide-07)

## 환경

| 항목 | 값 |
|------|-----|
| 브로커 | 3-broker KRaft 클러스터 (Docker Compose) |
| 포트 | localhost:9092, 9094, 9095 |
| RF | 3 (Replication Factor) |
| min.insync.replicas | 2 (클러스터 기본값) |
| auto.create.topics | false (AdminClient로 직접 생성) |

<details>
<summary>실행 명령어</summary>

```bash
# 클러스터 실행
docker-compose up -d

# 7장 전체 실습 실행
./gradlew :kafka-study:test -Dgroups=lab -Dtest="Lab08ReplicationFactorTest+Lab09MinInsyncReplicasTest+Lab10UncleanLeaderElectionTest+Lab11PreferredLeaderElectionTest" --info

# 개별 실습 실행
./gradlew :kafka-study:test -Dgroups=lab -Dtest=Lab08ReplicationFactorTest --info
./gradlew :kafka-study:test -Dgroups=lab -Dtest=Lab09MinInsyncReplicasTest --info
./gradlew :kafka-study:test -Dgroups=lab -Dtest=Lab10UncleanLeaderElectionTest --info
./gradlew :kafka-study:test -Dgroups=lab -Dtest=Lab11PreferredLeaderElectionTest --info
```

</details>

> Docker Kafka가 실행되지 않은 상태에서 실습을 실행하면 `Assumptions.assumeTrue()` 조건에 의해 자동으로 건너뛴다.

---

## Lab 08 — 복제 팩터와 ISR 상태 확인

**검증 명제:** 클러스터가 정상일 때 ISR 크기는 항상 RF와 같은가?

<details>
<summary>실습 코드</summary>

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab08ReplicationFactorTest {

    @BeforeAll
    static void setUp() throws Exception {
        assumeTrue(isKafkaAvailable(), "Docker Kafka가 실행되지 않아 실습을 건너뜁니다.");
        createTopic("lab08-rf1", 3, (short) 1);
        createTopic("lab08-rf2", 3, (short) 2);
        createTopic("lab08-rf3", 3, (short) 3);
    }

    @Test @Order(1) void isr_size_equals_replication_factor() throws Exception {
        // RF=1·2·3 토픽을 describeTopics()로 조회
        // 각 파티션의 ISR 크기 == RF 검증
        Map<String, TopicDescription> descriptions =
            admin.describeTopics(List.of(RF1, RF2, RF3)).allTopicNames().get();

        for (TopicPartitionInfo p : desc.partitions()) {
            assertThat(p.isr().size()).isEqualTo(p.replicas().size());
        }
    }

    @Test @Order(2) void replicas_are_distributed_across_brokers() throws Exception {
        // RF=3 토픽의 각 파티션에서 레플리카 브로커 ID가 모두 다른지 확인
        Set<Integer> uniqueBrokers = p.replicas().stream()
            .map(Node::id).collect(toSet());
        assertThat(uniqueBrokers).hasSize(3);
    }

    @Test @Order(3) void no_out_of_sync_replicas_in_healthy_cluster() throws Exception {
        // out-of-sync = replicas - ISR
        Set<Integer> oos = new HashSet<>(replicaIds);
        oos.removeAll(isrIds);
        assertThat(oos).isEmpty();
    }
}
```

</details>

### 실행 결과

```
  Q1: RF별 ISR 크기 확인

  토픽                 파티션  RF    ISR   ISR=RF? 리더
  ------------------------------------------------------------
  lab08-rf1            0       1     1     ✓       broker-2
  lab08-rf1            1       1     1     ✓       broker-3
  lab08-rf1            2       1     1     ✓       broker-1
  lab08-rf2            0       2     2     ✓       broker-2
  lab08-rf2            1       2     2     ✓       broker-3
  lab08-rf2            2       2     2     ✓       broker-1
  lab08-rf3            0       3     3     ✓       broker-1
  lab08-rf3            1       3     3     ✓       broker-2
  lab08-rf3            2       3     3     ✓       broker-3

  Q2: RF=3 레플리카 분산 확인

  파티션   레플리카 브로커 목록              분산?
  --------------------------------------------------
  0        broker-1, broker-2, broker-3    ✓
  1        broker-2, broker-3, broker-1    ✓
  2        broker-3, broker-1, broker-2    ✓

  전체 파티션에서 사용된 브로커 ID: broker-1, broker-2, broker-3

  Q3: 아웃오브싱크 레플리카 확인

  토픽                 파티션  레플리카수  ISR수        OOS수
  ----------------------------------------------------------------
  lab08-rf1            0       1           1            0 ✓
  lab08-rf1            1       1           1            0 ✓
  lab08-rf1            2       1           1            0 ✓
  lab08-rf2            0       2           2            0 ✓
  lab08-rf2            1       2           2            0 ✓
  lab08-rf2            2       2           2            0 ✓
  lab08-rf3            0       3           3            0 ✓
  lab08-rf3            1       3           3            0 ✓
  lab08-rf3            2       3           3            0 ✓

  전체 out-of-sync 레플리카 수: 0
```

### 분석

| 검증 항목 | 예상 | 실제 |
|-----------|------|------|
| ISR == RF (정상 클러스터) | true | ✓ 일치 |
| RF=3 레플리카 분산 | 3개 다른 브로커 | ✓ 일치 |
| OOS 레플리카 수 | 0 | ✓ 일치 |

**ISR이 RF보다 작아지는 조건:**

- 브로커 오프라인: 해당 브로커의 모든 팔로워 레플리카가 ISR에서 제거
- 팔로워 지연: `replica.lag.time.max.ms`(기본 30초) 안에 리더를 따라잡지 못하면 제거
- 네트워크 파티션: 브로커 간 통신 단절 시 팔로워가 ISR에서 제거

**ISR 축소의 연쇄 영향:**

```
브로커 1대 장애 (RF=3, min.insync.replicas=2)
  → ISR: 3 → 2 (여전히 min.isr 충족)
  → acks=all 쓰기: 계속 가능

브로커 2대 장애 (RF=3, min.insync.replicas=2)
  → ISR: 3 → 1 (min.isr 미충족)
  → acks=all 쓰기: NotEnoughReplicasException 발생
```

**레플리카 분산이 중요한 이유:** RF=3이어도 3개 레플리카가 같은 브로커에 있으면 브로커 1대 장애로 모두 소실된다. Kafka는 토픽 생성 시 레플리카를 서로 다른 브로커에 자동으로 분산하고, `broker.rack` 설정으로 랙(Rack) 단위 분산도 지원한다.

---

## Lab 09 — min.insync.replicas와 쓰기 제한

**검증 명제:** min.insync.replicas가 현재 ISR보다 크면 acks=all 쓰기는 거부되는가?

<details>
<summary>실습 코드</summary>

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab09MinInsyncReplicasTest {

    // RF=3, min.insync.replicas=2 → ISR(3) >= min.isr(2) → 충족
    private static final String TOPIC_SUFFICIENT = "lab09-min-isr-ok";
    // RF=1, min.insync.replicas=2 → ISR 최대 1 → 미충족 (Kafka 3.7.0 동작 검증)
    private static final String TOPIC_RESTRICTED = "lab09-min-isr-block";

    @Test @Order(1) void acks_all_succeeds_when_isr_meets_min_isr() throws Exception {
        // min.insync.replicas=2, ISR=3 → 충족 → 성공
        RecordMetadata meta = producer.send(record).get();  // acks=all
        assertThat(meta.offset()).isGreaterThanOrEqualTo(0);
    }

    @Test @Order(2) void kafka370_caps_min_isr_at_replication_factor() throws Exception {
        // RF=1, 저장된 min.insync.replicas=2 이지만 Kafka 3.7.0은 쓰기 시 min(minIsr, RF)를 사용
        String storedMinIsr = describeTopicConfig(TOPIC_RESTRICTED, "min.insync.replicas");
        RecordMetadata meta = producer.send(record).get();  // acks=all → 성공!
        assertThat(storedMinIsr).isEqualTo("2");            // 설정은 2로 저장됨
        assertThat(meta.offset()).isGreaterThanOrEqualTo(0); // 실제 쓰기는 성공
    }

    @Test @Order(3) void acks_one_ignores_min_insync_replicas() throws Exception {
        // RF=1 + min.isr=2여도 acks=1은 리더만 확인 → 성공
        RecordMetadata meta = producer.send(record).get();  // acks=1
        assertThat(meta.offset()).isGreaterThanOrEqualTo(0);
    }
}
```

</details>

### 실행 결과

```
  Q1: min.insync.replicas=2 (충족) — acks=all 성공 여부
  조건: RF=3, ISR=3, min.insync.replicas=2 → ISR(3) ≥ min.isr(2)

  전송 결과: 파티션=0, 오프셋=0 → ✓ 성공

  Q2: Kafka 3.7.0 KRaft — min.insync.replicas 상한 제한 확인
  조건: RF=1, 토픽 설정 min.insync.replicas=2

  저장된 min.insync.replicas 설정값 : 2
  RF=1 + acks=all 전송 결과         : 파티션=0, 오프셋=0 → ✓ 성공

  Q3: acks=1은 min.insync.replicas에 영향받지 않음
  조건: TOPIC_RESTRICTED (RF=1, min.insync.replicas=2)에 acks=1로 전송

  전송 결과: 파티션=0, 오프셋=1 → ✓ 성공

  +-------+----------------------+--------------------------+
  | acks  | min.insync.replicas  | 동작                     |
  +-------+----------------------+--------------------------+
  | 0     | 무관                 | 확인 없음 (Fire & Forget) |
  | 1     | 무관                 | 리더 ACK만 대기           |
  | all   | 적용                 | ISR >= min.isr 확인 후 ACK|
  +-------+----------------------+--------------------------+
```

### 분석

| 검증 항목 | 예상 | 실제 |
|-----------|------|------|
| min.isr=2, ISR=3 → acks=all 성공 | 성공 | ✓ 성공 |
| RF=1 + min.isr=2 → acks=all 실패 예상 | 실패 예상 | **성공 (예상 빗나감)** |
| acks=1은 min.isr 무관 | 성공 | ✓ 성공 |

**Kafka 3.7.0 KRaft 실제 동작 — min.insync.replicas는 RF에 의해 상한 제한된다:**

`min.insync.replicas` 설정값은 토픽에 그대로 저장되지만, 브로커가 쓰기를 허용할지 결정할 때 실제로 사용하는 유효값은 `min(configuredMinIsr, replicationFactor)`이다.

```
RF=1, configuredMinIsr=2: 유효 min.isr = min(2,1) = 1 → ISR(1) >= 1 → 성공
RF=3, configuredMinIsr=4: 유효 min.isr = min(4,3) = 3 → ISR(3) >= 3 → 성공
RF=3, configuredMinIsr=2: 유효 min.isr = min(2,3) = 2 → ISR(3) >= 2 → 성공
RF=3, configuredMinIsr=3: 유효 min.isr = min(3,3) = 3 → ISR(2) >= 3 → 실패 (브로커 1대 장애 시)
```

**NotEnoughReplicasException을 실제로 발생시키려면:**  
`min.insync.replicas ≤ replication.factor` 조합에서 **실제 ISR이 감소해야 한다.** 즉, 브로커 장애나 복제 지연으로 ISR이 줄어드는 상황이 필요하다. 단순히 설정값만 높게 지정하는 것으로는 Kafka 3.7.0 KRaft에서 강제할 수 없다.

```
가장 일반적인 실 발생 시나리오:
  RF=3, min.insync.replicas=2 (권장 설정)
  → 브로커 2대 장애 → ISR=1 < 2 → NotEnoughReplicasException
```

---

## Lab 10 — 언클린 리더 선출 설정 제어

**검증 명제:** 토픽 레벨 `unclean.leader.election.enable`이 브로커 기본값을 오버라이드하는가?

<details>
<summary>실습 코드</summary>

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab10UncleanLeaderElectionTest {

    @BeforeAll
    static void setUp() throws Exception {
        // 토픽 레벨 설정 오버라이드
        createTopicWithConfig("lab10-unclean-true",  1, (short) 3, Map.of("unclean.leader.election.enable", "true"));
        createTopicWithConfig("lab10-unclean-false", 1, (short) 3, Map.of("unclean.leader.election.enable", "false"));
    }

    @Test @Order(1) void broker_default_unclean_leader_election_is_false() throws Exception {
        // 브로커 레벨 설정 조회: ConfigResource(Type.BROKER, brokerId)
        ConfigEntry entry = config.get("unclean.leader.election.enable");
        assertThat(entry.value()).isEqualTo("false");
    }

    @Test @Order(2) void topic_level_config_overrides_broker_default() throws Exception {
        // 토픽 레벨 설정 조회: ConfigResource(Type.TOPIC, topicName)
        assertThat(valueTrue).isEqualTo("true");
        assertThat(valueFalse).isEqualTo("false");
    }

    @Test @Order(3) void dynamic_config_change_via_incremental_alter_configs() throws Exception {
        // incrementalAlterConfigs()로 토픽 설정 동적 변경
        AlterConfigOp op = new AlterConfigOp(
            new ConfigEntry("unclean.leader.election.enable", "false"),
            AlterConfigOp.OpType.SET
        );
        admin.incrementalAlterConfigs(Map.of(resource, List.of(op))).all().get();
        assertThat(afterValue).isEqualTo("false");
    }
}
```

</details>

### 실행 결과

```
  Q1: 브로커 기본값 확인

  브로커 ID   unclean.leader.election.enable          소스
  ----------------------------------------------------------------
  broker-1    false                                    STATIC_BROKER_CONFIG
  broker-2    false                                    STATIC_BROKER_CONFIG
  broker-3    false                                    STATIC_BROKER_CONFIG

  Q2: 토픽 레벨 unclean.leader.election.enable 설정 확인

  토픽                           설정값   소스
  ----------------------------------------------------------------
  lab10-unclean-true             true     DYNAMIC_TOPIC_CONFIG
  lab10-unclean-false            false    DYNAMIC_TOPIC_CONFIG

  Q3: 동적 설정 변경 (incrementalAlterConfigs)

  변경 전: unclean.leader.election.enable = true
  변경 후: unclean.leader.election.enable = false
```

### 분석

| 검증 항목 | 예상 | 실제 |
|-----------|------|------|
| 브로커 기본값 | false (DEFAULT_CONFIG 예상) | ✓ false (**STATIC_BROKER_CONFIG**) |
| 토픽 레벨 오버라이드 (true) | true | ✓ true |
| 동적 설정 변경 | true → false | ✓ 즉시 적용 |

**Q1의 소스가 `DEFAULT_CONFIG`가 아닌 `STATIC_BROKER_CONFIG`인 이유:**

`STATIC_BROKER_CONFIG`는 브로커 시작 시 `server.properties`(또는 환경변수)에 명시적으로 지정된 값을 의미한다. 이 클러스터는 `docker-compose.yml`에서 `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE=false`를 명시했기 때문이다.

```
소스 종류별 의미:
  DEFAULT_CONFIG        → 코드에 내장된 Kafka 기본값 (명시 설정 없음)
  STATIC_BROKER_CONFIG  → server.properties / 환경변수로 브로커 시작 시 지정
  DYNAMIC_BROKER_CONFIG → AdminClient.alterConfigs()로 동적 변경
  DYNAMIC_TOPIC_CONFIG  → 토픽 생성 또는 alterConfigs()로 토픽에 지정
```

**언클린 리더 선출(Unclean Leader Election)이란:**

```
정상 상태:          리더(브로커 1) ← ISR: [브로커1, 브로커2, 브로커3]
브로커1, 2 장애 →   리더 없음 (ISR: [브로커3만 남아있지만 브로커3은 뒤처진 상태))

unclean.leader.election.enable=false (기본):
  → 파티션 오프라인 (쓰기/읽기 불가)
  → 데이터 일관성 유지: 브로커1,2가 복구되면 손실 없이 재개

unclean.leader.election.enable=true:
  → 브로커3이 out-of-sync 상태여도 리더로 선출
  → 파티션은 즉시 살아남 (가용성 유지)
  → 데이터 손실 발생: 브로커1,2에만 있던 메시지가 소실
  → 오프셋 충돌: 브로커3은 오프셋 100까지만 알고,
                 브로커1,2는 오프셋 150까지 기록했다면
                 오프셋 101~150의 데이터가 다른 내용으로 덮어쓰일 수 있음
```

**언제 `true`를 허용할까:**

| 토픽 유형 | 권장 설정 | 이유 |
|-----------|-----------|------|
| 결제·주문 | `false` | 데이터 손실 절대 불가 |
| 사용자 이벤트 로그 | `false` | 분석용 데이터의 일관성 중요 |
| 실시간 모니터링 지표 | `true` 허용 | 일부 손실보다 가용성이 중요 |
| 임시 알림 메시지 | `true` 허용 | 재전송 가능, 중복보다 가용성 우선 |

**설정 변경 시점:** `incrementalAlterConfigs()`로 변경한 설정은 이후 리더 선출 이벤트부터 적용된다. 이미 진행 중인 선출에는 영향을 주지 않는다.

---

## Lab 11 — 선호 리더 선출

**검증 명제:** `electLeaders(PREFERRED)` 호출 후 리더가 선호 리더(replica 목록의 첫 번째)와 일치하는가?

<details>
<summary>실습 코드</summary>

```java
@Tag("lab")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class Lab11PreferredLeaderElectionTest {

    @BeforeAll
    static void setUp() throws Exception {
        createTopic("lab11-preferred-leader", 6, (short) 3); // 브로커당 2 파티션
    }

    @Test @Order(1) void first_replica_is_preferred_leader() throws Exception {
        // replicas[0] = 선호 리더
        int preferredLeaderId = p.replicas().get(0).id();
    }

    @Test @Order(2) void elect_preferred_leaders_restores_balance() throws Exception {
        // 선호 리더 선출 요청
        Set<TopicPartition> partitions = desc.partitions().stream()
            .map(p -> new TopicPartition(TOPIC, p.partition()))
            .collect(toSet());
        admin.electLeaders(ElectionType.PREFERRED, partitions).all().get();

        // 선출 후 현재 리더 == 선호 리더 검증
        assertThat(p.leader().id()).isEqualTo(p.replicas().get(0).id());
    }

    @Test @Order(3) void auto_leader_rebalance_broker_settings() throws Exception {
        // 브로커 설정에서 자동 균형화 관련 설정 조회
        ConfigEntry entry = config.get("auto.leader.rebalance.enable");
        assertThat(entry.value()).isEqualTo("true");
    }
}
```

</details>

### 실행 결과

```
  Q1: 선호 리더 식별

  파티션   레플리카 순서         선호 리더        현재 리더
  ----------------------------------------------------------
  0        b3→b1→b2             broker-3         broker-3 ✓
  1        b1→b2→b3             broker-1         broker-1 ✓
  2        b2→b3→b1             broker-2         broker-2 ✓
  3        b1→b2→b3             broker-1         broker-1 ✓
  4        b2→b3→b1             broker-2         broker-2 ✓
  5        b3→b1→b2             broker-3         broker-3 ✓

  브로커별 선호 리더 파티션 수:
    broker-1 : 2 파티션
    broker-2 : 2 파티션
    broker-3 : 2 파티션

  Q2: 선호 리더 강제 선출

  선호 리더 선출 전:
    파티션   선호 리더         현재 리더         일치?
    --------------------------------------------------
    0        broker-3          broker-3          ✓
    1        broker-1          broker-1          ✓
    2        broker-2          broker-2          ✓
    3        broker-1          broker-1          ✓
    4        broker-2          broker-2          ✓
    5        broker-3          broker-3          ✓

  (모든 파티션이 이미 선호 리더 상태 → ElectionNotNeededException = 정상)

  선호 리더 선출 후:
    (변화 없음, 모든 파티션 선호 리더 상태 유지)

  Q3: 자동 선호 리더 재균형 설정

  설정 키                                        값               소스
  ----------------------------------------------------------------------------------
  auto.leader.rebalance.enable                   true             DEFAULT_CONFIG
  leader.imbalance.check.interval.seconds        300              DEFAULT_CONFIG
  leader.imbalance.per.broker.percentage         10               DEFAULT_CONFIG
```

### 분석

| 검증 항목 | 예상 | 실제 |
|-----------|------|------|
| replicas[0] = 선호 리더 | true | ✓ |
| 6파티션 / 3브로커 균등 분산 | 브로커당 2 파티션 | ✓ broker-1/2/3 각 2개 |
| electLeaders(PREFERRED) 호출 | 성공 | ✓ (ElectionNotNeededException → 정상 처리) |
| auto.leader.rebalance.enable | true | ✓ DEFAULT_CONFIG |

**선호 리더 편중(Leader Imbalance)이 발생하는 과정:**

```
초기 상태 (균등):
  파티션0 → 리더: broker-1   파티션3 → 리더: broker-1
  파티션1 → 리더: broker-2   파티션4 → 리더: broker-2
  파티션2 → 리더: broker-3   파티션5 → 리더: broker-3

broker-1 장애 발생:
  파티션0 → 리더: broker-2 (ISR에서 다음 브로커로 선출)
  파티션3 → 리더: broker-3

broker-1 복구:
  파티션0 → 리더: broker-2 (자동으로 돌아오지 않음!)
  파티션3 → 리더: broker-3
  → broker-2, broker-3에 리더가 편중됨

electLeaders(PREFERRED) 호출 후:
  파티션0 → 리더: broker-1 (선호 리더로 복원)
  파티션3 → 리더: broker-1 (선호 리더로 복원)
  → 균등 분산 복원
```

**`auto.leader.rebalance.enable=true`의 동작:**

컨트롤러가 `leader.imbalance.check.interval.seconds`(기본 5분)마다 불균형을 감지하고, `leader.imbalance.per.broker.percentage`(기본 10%)를 초과하면 자동으로 `electLeaders(PREFERRED)`를 수행한다. 대규모 운영 환경에서는 자동 균형화 중 리더 전환에 의한 짧은 지연이 발생할 수 있다는 점을 고려해야 한다.

---

## 전체 결과 요약

| 실습 | 검증 명제 | 결과 | 핵심 발견 |
|------|-----------|------|-----------|
| Lab 08 | ISR 크기 == RF (정상 클러스터) | ✓ | RF=3 → 3개 다른 브로커에 자동 분산, OOS=0 |
| Lab 09 | min.isr > ISR → acks=all 실패 여부 | **예상 빗나감** | Kafka 3.7.0 KRaft는 min.isr을 RF로 상한 제한 → NotEnoughReplicasException은 실제 브로커 장애로만 발생 |
| Lab 10 | 토픽 레벨 설정이 브로커 기본값 오버라이드 | ✓ | 브로커 소스는 STATIC_BROKER_CONFIG (docker-compose 명시 설정), 동적 변경 즉시 적용 |
| Lab 11 | electLeaders(PREFERRED) → 리더==선호리더 | ✓ | ElectionNotNeededException = 이미 균등 상태, auto-rebalance 기본 활성화 |

**신뢰성 설정 조합 정리:**

| 시나리오 | acks | min.insync.replicas | unclean.leader.election | 결과 |
|----------|------|---------------------|-------------------------|------|
| 최대 처리량 | 0 | 1 | true | 데이터 손실 위험, 최고 성능 |
| 일반 균형 | 1 | 2 | false | 리더 손실 허용, 팔로워 손실 방지 |
| **권장 설정** | **all** | **2** | **false** | **RF=3 기준 브로커 1대 장애 허용** |
| 최강 보수 | all | 3 | false | 브로커 전체 정상일 때만 쓰기 가능 |


---

## 참조

https://github.com/ImGdevel/Kafka/tree/main/kafka-study/src/test/java/com/study/kafka/lab
