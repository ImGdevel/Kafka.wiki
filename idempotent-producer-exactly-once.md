# 멱등 프로듀서와 EOS 트랜잭션

이 문서는 중복 전송을 줄이는 멱등성과, 트랜잭션 경계로 커밋/롤백을 제어하는 EOS 흐름을 현재 프로젝트 코드 기준으로 정리한다.

핵심은 세 가지다.

- 멱등 설정(enable.idempotence)
- 트랜잭션 ID prefix 설정(transaction-id-prefix)
- 컨슈머 격리 수준 설정(isolation.level=read_committed)

<br />

## 【현재 프로젝트에 이미 들어간 설정】

application.yaml 기준으로 아래 값이 활성화되어 있다.

- 멱등 설정(enable.idempotence): true
- 트랜잭션 ID prefix 설정(transaction-id-prefix): study-tx-
- 컨슈머 격리 수준 설정(isolation.level): read_committed

설정 위치:
- [application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

<br />

## 【멱등성과 트랜잭션이 각각 막는 문제】

- 멱등성: 재시도 중복 저장을 줄인다.
- 트랜잭션: 여러 레코드를 한 단위로 commit 또는 abort 한다.
- read_committed 소비: abort된 레코드를 소비하지 않는다.

세 가지를 합치면, 발행-소비 경로에서 중복과 중간 실패 영향을 줄일 수 있다.

<br />

## 【프로젝트 코드에서 트랜잭션 경계가 잡히는 위치】

### 일반 발행 경로

KafkaMessagePublisher.publish()는 executeInTransaction으로 감싸서 발행한다.

- [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

### 테스트용 트랜잭션 엔드포인트

/api/messages/transaction은 메시지 목록을 트랜잭션으로 보내고, rollback=true면 예외를 던져 abort를 확인한다.

- [MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- [TransactionRequest.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/TransactionRequest.java)

<br />

## 【커밋/롤백 흐름】

```mermaid
flowchart TD
  A["요청 수신"]
  B["executeInTransaction 시작"]
  C["메시지 send 반복"]
  D{"rollback 값이 true 인가"}
  E["예외 발생"]
  F["트랜잭션 abort"]
  G["트랜잭션 commit"]
  H["Consumer read_committed로 소비"]
  N1["설정 <br /> transaction-id-prefix"]
  N2["설정 <br /> isolation.level=read_committed"]

  A --> B
  B --> C
  C --> D
  D --> E
  D --> G
  E --> F
  G --> H
  B --> N1
  H --> N2

  classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
  classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
  classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
  class A,B,C,E,F,G,H primary
  class D accent
  class N1,N2 note
```

<br />

## 【실습 절차: commit 과 abort 확인】

```bash
docker compose up -d
./gradlew bootRun
```

commit 시나리오:

```bash
curl -X POST http://localhost:8080/api/messages/transaction \
  -H "Content-Type: application/json" \
  -d '{"messages":["tx-msg1","tx-msg2"],"rollback":false}'
```

abort 시나리오:

```bash
curl -X POST http://localhost:8080/api/messages/transaction \
  -H "Content-Type: application/json" \
  -d '{"messages":["tx-will-rollback"],"rollback":true}'
```

로그 확인 포인트:

- commit 시나리오에서는 메시지 소비 로그가 남는다.
- abort 시나리오에서는 해당 메시지 소비 로그가 남지 않는다.

<br />

## 【운영에서 주의할 지점】

### 동일 트랜잭션 ID prefix를 가진 인스턴스 중복 실행

트랜잭션 producer는 fencing에 걸릴 수 있다.
같은 트랜잭션 ID prefix 설정(transaction-id-prefix)을 다중 인스턴스에서 겹치게 쓰면 ProducerFencedException이 발생할 수 있다.

### 트랜잭션 상태 토픽 내구성

단일 브로커 실습 환경에서는 트랜잭션 상태 토픽 복제 관련 환경 변수가 1로 내려가 있다.
운영 클러스터는 복제 내구성을 별도로 잡아야 한다.

- [docker-compose.yml](https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml)

### read_committed 해석

read_committed는 abort 레코드를 숨겨주지만, 외부 DB까지 포함한 완전한 전역 exactly-once를 자동으로 보장하지는 않는다.
DB 연동까지 묶는 구간은 Outbox 같은 별도 설계가 필요하다.

<br />

## 【정리】

현재 프로젝트는 EOS 학습에 필요한 핵심 축을 이미 켜둔 상태다.

- enable.idempotence=true
- transaction-id-prefix 사용
- read_committed 소비

실전에서는 트랜잭션 경계보다 운영 제약(인스턴스 배포, fencing, 다운스트림 멱등 처리)이 더 큰 이슈가 된다.

## Reference
- https://docs.spring.io/spring-kafka/reference/kafka/transactions.html
- https://docs.spring.io/spring-kafka/reference/kafka/exactly-once.html
- https://kafka.apache.org/41/configuration/producer-configs/
