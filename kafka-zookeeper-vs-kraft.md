# ZooKeeper vs KRaft — 역할, 이벤트 영속성, 차이점

## 1. ZooKeeper의 역할 (Kafka 3.x까지의 ZooKeeper 모드)

ZooKeeper는 Kafka 클러스터의 외부 조율자(Coordinator)로, 아래 네 가지 역할을 담당했다.

### 1.1 클러스터 메타데이터 저장

| ZooKeeper 경로 | 저장 내용 |
|---|---|
| `/brokers/ids/{id}` | 브로커 생존 여부, 호스트, 포트 |
| `/brokers/topics/{topic}` | 파티션 수, 복제 구성 |
| `/brokers/topics/{topic}/partitions/{p}/state` | 파티션 리더, ISR 목록 |
| `/controller` | 현재 Controller 브로커 ID |
| `/config/topics/{topic}` | 토픽별 설정 오버라이드 |

### 1.2 Controller 브로커 선출

```
1. 모든 브로커가 기동 시 /controller znode 생성을 시도
2. 먼저 생성에 성공한 브로커 → Controller 승격
3. Controller 브로커 다운 → ZooKeeper가 ephemeral node 자동 삭제
4. 나머지 브로커들이 다시 /controller 생성 경쟁 → 새 Controller 선출
```

### 1.3 브로커 생존 상태 감지

브로커가 기동되면 ZooKeeper에 ephemeral node(`/brokers/ids/{id}`)를 등록한다.
브로커와 ZooKeeper 사이에 세션이 끊기면 (session timeout 초과) ZooKeeper가 해당 node를 자동으로 삭제한다.
Controller는 이 삭제 이벤트를 watch로 감지하여 해당 브로커의 파티션 리더를 재선출한다.

### 1.4 컨슈머 그룹 오프셋 저장 (초기 버전)

초기 Kafka에서는 컨슈머 그룹의 오프셋을 ZooKeeper에 저장했다.
이후 Kafka 내부 토픽 `__consumer_offsets`로 이전되었으며, 현재는 ZooKeeper를 사용하지 않는다.

---

## 2. KRaft의 역할 (Kafka 3.x 이후, 현재 프로젝트)

KRaft(Kafka Raft)는 ZooKeeper 없이 Kafka 자체 Raft 합의 알고리즘으로 클러스터를 관리한다.

### 2.1 메타데이터 내부화

ZooKeeper가 담당하던 클러스터 메타데이터를 Kafka 내부 메타데이터 로그(`__cluster_metadata` 파티션)에 이벤트 로그로 저장한다. 이것은 일반 클라이언트가 읽고 쓰는 사용자 토픽으로 이해하면 안 된다.

```
__cluster_metadata 메타데이터 파티션 (단일 리더):
  offset 0: BrokerRegistration(broker-1, host=kafka-1, port=29092)
  offset 1: BrokerRegistration(broker-2, host=kafka-2, port=29092)
  offset 2: TopicRecord(topic=study-topic, partitions=3, rf=3)
  offset 3: PartitionRecord(topic=study-topic, partition=0, leader=1, isr=[1,2,3])
  ...
```

브로커는 이 메타데이터 로그의 최신 상태를 로컬 캐시에 반영한다. 그래서 클라이언트의 Metadata 요청을 처리할 때 ZooKeeper를 매번 조회하지 않고, 브로커가 가진 메타데이터 캐시로 응답할 수 있다.

### 2.2 컨트롤러 쿼럼 (Controller Quorum)

Raft 알고리즘에 따라 과반수(n/2 + 1) 투표로 리더 컨트롤러를 선출한다.

```
3개 컨트롤러 쿼럼 (현재 구성):
  과반수 = 2표 필요
  → 1개 컨트롤러 장애 시: 나머지 2개로 정상 운영
  → 2개 컨트롤러 장애 시: 쿼럼 구성 불가 → 클러스터 중단
```

### 2.3 운영 모드

| 모드 | 설명 | 현재 구성 |
|---|---|---|
| **combined** | 브로커 + 컨트롤러 역할 겸임 | 현재 프로젝트 (3개 노드 전부) |
| **dedicated** | 컨트롤러 전용 노드 분리 | 프로덕션 대규모 환경 권장 |

```yaml
KAFKA_PROCESS_ROLES: broker,controller   # combined mode
KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
KAFKA_LISTENERS: INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093
```

---

## 3. Kafka 이벤트 저장과 영속성 보장

### 3.1 로그 세그먼트 파일

```
/kafka-data/
└── study-topic-0/
    ├── 00000000000000000000.log
    ├── 00000000000000000000.index
    ├── 00000000000000000000.timeindex
    └── 00000000000000001000.log
```

- 기존 메시지는 수정되지 않는다 — append-only 구조
- 세그먼트 파일은 `log.segment.bytes` (기본 1GB) 또는 `log.roll.hours` (기본 168h) 초과 시 롤링

### 3.2 복제 (Replication)

```
study-topic 파티션 0:
  리더: broker-1
  팔로워: broker-2, broker-3

프로듀서 → broker-1 (리더) 쓰기
broker-2 → broker-1 fetch
broker-3 → broker-1 fetch
ISR = [1, 2, 3]  (모두 최신 상태 유지)
```

**ISR (In-Sync Replicas)**: 리더와 동기화된 팔로워 목록.
팔로워가 `replica.lag.time.max.ms` 이내에 fetch를 완료하지 못하면 ISR에서 제거된다.

### 3.3 내구성 수준 (acks 설정)

| acks | 동작 | 내구성 |
|---|---|---|
| `0` | 응답 대기 없음 | 최하 (유실 가능) |
| `1` | 리더 로컬 저장 확인 | 중간 (리더 장애 시 유실) |
| `all` (`-1`) | ISR 전체 저장 확인 | 최고 (ISR 모두 복제 후 응답) |

### 3.4 min.insync.replicas와 acks=all 조합

```
현재 프로젝트 설정:
  acks=all (프로듀서)
  min.insync.replicas=2 (브로커/토픽)

→ ISR 2개 이상 확보 시에만 쓰기 성공
→ ISR 1개로 줄어들면 NotEnoughReplicasException
→ 데이터 유실보다 에러 반환을 선택하는 전략
```

### 3.5 보존 정책 (Retention)

| 정책 | 설정 | 기본값 |
|---|---|---|
| 시간 기반 | `retention.ms` | 7일 |
| 크기 기반 | `retention.bytes` | 무제한 (-1) |
| 압축 정책 | `log.cleanup.policy` | `delete` |

---

## 4. ZooKeeper vs KRaft 비교

| 항목 | ZooKeeper 방식 | KRaft 방식 |
|---|---|---|
| **메타데이터 저장** | ZooKeeper 외부 프로세스 (ZNode 트리) | `__cluster_metadata` 메타데이터 로그 (Kafka 내부, 일반 사용자 토픽 아님) |
| **컨트롤러 선출** | ZooKeeper ephemeral node 경쟁 | Raft 합의 투표 (과반수) |
| **의존성** | Kafka + ZooKeeper 별도 운영 | Kafka 단독 운영 |
| **장애 복구 속도** | 느림 — ZK 상태 → Controller 동기화 필요 | 빠름 — 메타데이터가 이미 복제된 상태 |
| **확장성** | ZooKeeper 병목 (수만 파티션 이후 성능 저하) | 수백만 파티션 지원 목표 |
| **운영 복잡도** | ZooKeeper 클러스터 별도 설치·모니터링 필요 | 단일 시스템 관리 |
| **지원 버전** | Kafka 3.x까지 지원, 4.0 이상 제거 | Kafka 2.8+ preview, 3.3+ GA, 4.0 이상 필수 |

### 4.1 메타데이터 업데이트 흐름 비교

**ZooKeeper 방식**:
```
브로커 장애 감지:
  ZooKeeper (세션 타임아웃 감지)
  → Controller (ZK watch 수신)
  → Controller가 ZK에 새 리더 기록
  → Controller가 관련 브로커에 LeaderAndIsrRequest 전송
  → Controller가 브로커들에 UpdateMetadataRequest 전송
  → 브로커들이 받은 메타데이터로 로컬 캐시 갱신
  단점: ZK 상태와 Controller, 브로커 캐시를 맞추는 단계가 필요
```

**KRaft 방식**:
```
브로커 장애 감지:
  Active Controller (하트비트 타임아웃 감지)
  → Controller가 메타데이터 로그(__cluster_metadata 파티션)에 변경 이벤트 기록 (Raft 커밋)
  → 브로커들이 메타데이터 로그를 따라가며 로컬 캐시 갱신
  장점: 단일 로그 소스, 동기화 단계 제거
```

---

## 5. 현재 프로젝트 구성

```
kafka-1 (broker + controller, port 9092)
kafka-2 (broker + controller, port 9094)
kafka-3 (broker + controller, port 9095)

Controller Quorum: kafka-1, kafka-2, kafka-3
Active Controller: 3개 중 Raft 투표로 1개 선출
```

관련 문서:
- [Kafka 클러스터링 설계](notification-clustering)
- [클러스터 시나리오 테스트 결과](notification-clustering-test-results)
