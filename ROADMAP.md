# Kafka 문서 로드맵

Kafka 문서 인덱스.
각 문서는 현재 프로젝트(`kafka/`) 코드 기준으로 정리했다.

---

## 기초 (완료)

> 범위: Kafka 기본 구성, 로컬 실행, 메시지 생산/소비 흐름

| 파일 | 핵심 내용 |
|---|---|
| [Kafka 개요](overview) | Kafka 필요 배경 |
| [핵심 개념: 토픽/파티션/복제/오프셋](core-concepts) | 토픽·파티션·오프셋 관계 |
| [Producer 기초](producer) | acks/retries/배치 설정 포인트 |
| [Consumer 기초](consumer) | 오프셋 커밋과 전달 보장 관계 |
| [로컬 실행: docker-compose(KRaft)](local-dev-docker-kraft) | KRaft 단일 노드 로컬 실행 구조 |
| [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project) | Strategy 패턴 적용 지점 |
| [키 기반 파티셔닝과 순서 보장](key-partition-ordering) | key 기반 라우팅과 순서 보장 범위 |
| [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt) | 실패 메시지 보존(DLT) 처리 흐름 |

---

## 중급 (실습 완료)

> 범위: 멱등/트랜잭션, 리밸런싱, 오프셋 제어, 로그 저장 방식, 직렬화

| 파일 | 핵심 내용 | 실습 |
|---|---|---|
| [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once) | 정확히 한 번 처리의 구현 범위 | ✅ |
| [컨슈머 리밸런싱](consumer-rebalancing) | 컨슈머 장애 시 파티션 재할당 흐름 | ✅ (CooperativeStickyAssignor) |
| [오프셋 커밋 전략](offset-commit-strategies) | AckMode 선택 기준 | ✅ (MANUAL_IMMEDIATE) |
| [로그 컴팩션](log-compaction) | 최신 상태 유지용 로그 컴팩션 | - |
| [직렬화/역직렬화](serialization) | 객체 직렬화/역직렬화 방식 | ✅ (JsonSerializer + MessagePayload) |

### 중급 실습 적용 내용 요약

4가지 설정을 누적 적용해 동작 검증했다.

| 설정 | 위치 | 결과 |
|---|---|---|
| `CooperativeStickyAssignor` | consumer.partition-assignment-strategy | 리밸런싱 시 Stop-the-world 최소화 |
| `transaction-id-prefix: study-tx-` | producer | `POST /api/messages/transaction` 커밋/롤백 확인 |
| `ack-mode: MANUAL_IMMEDIATE` | listener | `ack.acknowledge()` 명시 후 즉시 오프셋 커밋 |
| `JsonSerializer` / `JsonDeserializer` | producer / consumer | `MessagePayload` 객체 직접 발행·소비 |

**발견한 주의사항**: `transaction-id-prefix` 설정 시 일반 `send()`도 반드시 `executeInTransaction`으로 래핑해야 한다. 동일 prefix의 인스턴스 2개를 동시 실행하면 `ProducerFencedException` 발생.

---

## 심화

> 범위: 성능 조정, 고가용성, Streams·Connect

| 파일 | 핵심 내용 |
|---|---|
| [성능 튜닝](performance-tuning) | 처리량/지연 트레이드오프 조정 |
| [복제와 ISR](replication-isr) | 장애 시 메시지 보존 메커니즘 |
| [Kafka Streams 입문](kafka-streams-intro) | 애플리케이션 내부 스트림 처리 구성 |
| [Kafka Connect 입문](kafka-connect-intro) | DB→Kafka→S3 파이프라인 연결 방식 |

---

## 실습 시나리오

> 범위: 운영 관측과 기술 선택 비교

| 파일 | 핵심 내용 |
|---|---|
| [Consumer Lag 모니터링](monitoring-consumer-lag) | 컨슈머 지연 감지와 확인 절차 |
| [Redis Streams vs Kafka 비교](redis-streams-vs-kafka) | Kafka/Redis Streams 선택 기준 |

---

## 빠른 실습 명령

```bash
# Kafka 기동
docker compose up -d

# 앱 빌드 후 실행 (포트 8080이 다른 앱에 점유된 경우 --server.port=8082 등 변경)
./gradlew :kafka-study:build -x test
java -jar kafka-study/build/libs/kafka-study-*.jar --server.port=8082

# 정상 메시지 (JSON 직렬화)
curl -X POST http://localhost:8082/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"hello kafka","key":null}'

# 실패 시나리오 (DLT로 이동)
curl -X POST http://localhost:8082/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"please fail","key":null}'

# 트랜잭션 커밋
curl -X POST http://localhost:8082/api/messages/transaction \
  -H "Content-Type: application/json" \
  -d '{"messages":["tx-msg1","tx-msg2"],"rollback":false}'

# 트랜잭션 롤백 (소비자 로그에 메시지 없어야 함)
curl -X POST http://localhost:8082/api/messages/transaction \
  -H "Content-Type: application/json" \
  -d '{"messages":["will-rollback"],"rollback":true}'
```
