# Kafka 클러스터링 — 3-브로커 KRaft 구성

## 1. 배경과 목표

기존 단일 KRaft 브로커 환경을 **3-브로커 클러스터**로 확장해 아래 개념을 직접 실험한다.

- KRaft 쿼럼 기반 리더 선출
- ISR(In-Sync Replica) 관리와 min.insync.replicas 동작
- unclean.leader.election 비활성화에 따른 데이터 일관성 우선 전략
- 멀티 파티션 환경에서의 메시지 순서 보장 (key 기반 파티셔닝)
- CooperativeStickyAssignor 기반 컨슈머 그룹 리밸런싱

---

## 2. 클러스터 구성

### 2.1 브로커 정보

| 브로커 | NODE_ID | 호스트 포트 | Docker 내부 포트 |
|---|---|---|---|
| kafka-1 | 1 | `localhost:9092` | `kafka-1:29092` |
| kafka-2 | 2 | `localhost:9094` | `kafka-2:29092` |
| kafka-3 | 3 | `localhost:9095` | `kafka-3:29092` |

모든 브로커는 `broker + controller` 역할을 겸한다 (KRaft combined mode).

### 2.2 리스너 구조

```
KAFKA_LISTENERS=INTERNAL://:29092,EXTERNAL://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka-N:29092,EXTERNAL://localhost:909X
KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL
KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
```

- **INTERNAL**: 브로커 간 복제, Spring 앱(Docker 내부)
- **EXTERNAL**: 호스트 머신에서 직접 접근 (테스트/검증용)
- **CONTROLLER**: KRaft 쿼럼 투표 전용

### 2.3 핵심 브로커 설정

| 설정 | 값 | 이유 |
|---|---|---|
| `KAFKA_CLUSTER_ID` | `_ylp8HbfTJupBfiKFBj97A` | 3개 브로커 동일 값 필수 |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093` | 홀수 쿼럼 → split-brain 방지 |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `3` | `__consumer_offsets` 내부 토픽 RF |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `3` | `__transaction_state` 내부 토픽 RF |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | `2` | 트랜잭션 상태 로그 최소 ISR |
| `KAFKA_MIN_INSYNC_REPLICAS` | `2` | 브로커 기본 최소 ISR |
| `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE` | `false` | ISR 외 브로커 리더 승격 차단 |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | 토픽은 KafkaConfig에서 명시 생성 |

---

## 3. 토픽 설정

### 3.1 study-topic / study-topic-dlt

| 항목 | 값 |
|---|---|
| 파티션 수 | 3 |
| Replication Factor | 3 |
| min.insync.replicas | 2 |

### 3.2 notification 토픽 4종

`notification.requested`, `notification.sent`, `notification.failed`, `notification.requested.dlt`:

| 항목 | 값 |
|---|---|
| 파티션 수 | 3 (기존: 1) |
| Replication Factor | 3 (기존: 1) |
| min.insync.replicas | 2 |

---

## 4. 해결하는 문제

### 4.1 리더 파티션 승격 문제 (unclean.leader.election)

**문제**: ISR에 없는 팔로워가 리더가 되면 커밋되지 않은 메시지가 유실된다.

**해결**: `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE=false`

```
정상 시나리오 (ISR: broker-1, 2, 3):
  broker-1 다운 → ISR 잔여: broker-2, broker-3 (2개)
  min.insync.replicas=2 충족 → broker-2가 새 리더로 선출
  acks=all 메시지는 이미 broker-2에 복제 완료 → 유실 없음

이중 장애 시나리오 (ISR: 1개만 남은 경우):
  min.insync.replicas=2 미충족 → NotEnoughReplicasException
  → 프로듀싱 차단 (데이터 유실보다 에러 반환 선택)
```

### 4.2 메시지 순서 보장 문제 (멀티 파티션)

**원칙**: Kafka는 파티션 내 순서만 보장한다. 전역(토픽 레벨) 순서는 보장하지 않는다.

**전략**: `notificationId`를 key로 사용 → 동일 key → 동일 파티션 → 파티션 내 순서 보장

| 발행 지점 | key |
|---|---|
| `OutboxRelay.relay()` | `notificationId` |
| `NotificationWorkerService` (성공) | `notificationId` |
| `NotificationWorkerService` (실패) | `notificationId` |

### 4.3 컨슈머 그룹 리밸런싱

**Eager Rebalancing**: 리밸런싱 시작 시 모든 컨슈머가 파티션을 전부 반납 → Stop-The-World

**CooperativeStickyAssignor**: 이동이 필요한 파티션만 점진적으로 재할당 → 소비 중단 없음

### 4.4 KRaft Split-brain 방지

```
3개 컨트롤러 중 과반(2개) 투표 시에만 리더 선출 가능
  → 네트워크 분할로 1개 브로커 고립 시:
     고립 브로커 (1표) → 과반 미달 → 리더 선출 불가
     나머지 2개 브로커 (2표) → 과반 달성 → 기존 리더 유지
```

---

## 5. bootstrap-servers

| 환경 | bootstrap-servers |
|---|---|
| 호스트 (로컬 실행) | `localhost:9092,localhost:9094,localhost:9095` |
| Docker 내부 | `kafka-1:29092,kafka-2:29092,kafka-3:29092` |

클라이언트는 목록 중 아무 브로커 1개에 접속해 전체 클러스터 메타데이터를 가져온다.
여러 주소를 등록하면 1개 브로커 다운 시에도 나머지로 bootstrap이 성공한다.

---

## 6. 기동 절차

```bash
# 1. 기존 단일 브로커 볼륨 삭제 (볼륨 충돌 방지 — 필수)
docker compose down -v

# 2. 3-브로커 클러스터 기동
docker compose up -d

# 3. notification E2E 포함 기동
docker compose --profile notification up --build -d
```

---

## 7. 검증 명령

```bash
# KRaft quorum 상태
docker exec kafka-kafka-1-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status

# 토픽 상세: RF=3, ISR=3, min.insync.replicas=2 확인
docker exec kafka-kafka-1-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic notification.requested

# 리더 선출 실험
docker stop kafka-kafka-3-1
docker exec kafka-kafka-1-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic notification.requested

# 컨슈머 그룹 파티션 할당 및 lag 확인
docker exec kafka-kafka-1-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --group notification-worker-group
```

---

## 8. 추가 고려사항

| 문제 | 발생 조건 | 상세 문서 |
|---|---|---|
| DLT 파티션 라우팅 | 원본 토픽과 DLT 토픽 파티션 수 불일치 | [notification-clustering-dlt](notification-clustering-dlt) |
| 컨슈머 리밸런싱 | 인스턴스 추가/제거/재시작 시 | [notification-clustering-rebalancing](notification-clustering-rebalancing) |
| 프로듀서 Epoch 충돌 | 동일 transactional.id 다중 인스턴스 | [notification-clustering-producer-epoch](notification-clustering-producer-epoch) |
| 컨슈머 Lag 모니터링 | 처리 속도 < 발행 속도 누적 | [notification-clustering-consumer-lag](notification-clustering-consumer-lag) |

---

## 9. 관련 문서

- [ZooKeeper vs KRaft](kafka-zookeeper-vs-kraft)
- [클러스터 시나리오 테스트 결과](notification-clustering-test-results)
- [notification-producer-app 4단계 설계](notification-phase-4-design)
- [notification-producer-app 4단계 아키텍처](notification-phase-4-architecture)
