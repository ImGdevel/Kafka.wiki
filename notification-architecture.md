# kafka-notification 비동기 아키텍처

이 문서는 kafka-notification 모듈의 전체 비동기 아키텍처를 기록한다.
설계 의도, 모듈 구조, 런타임 흐름, 토픽 설계, DB 스키마, HTTP API를 다룬다.

<br />

## 1. 왜 이 구조인가

### 문제 상황

알림 전송은 느리고 실패율이 높다.
HTTP 요청 핸들러에서 직접 전송하면 다음 문제가 생긴다.

- 외부 전송 지연이 응답 지연으로 직결된다.
- 전송 실패 시 재시도 로직이 HTTP 레이어에 얽힌다.
- 트랜잭션 커밋과 외부 전송의 원자성을 보장하기 어렵다.

### 설계 원칙

```
HTTP 요청 처리(빠름)  ←→  Kafka  ←→  알림 전송(느림, 실패 가능)
```

1. **책임 분리**: 요청 접수(Producer)와 전송(Worker)을 별도 앱으로 분리한다.
2. **Outbox Pattern**: DB 트랜잭션과 Kafka 발행을 원자적으로 묶는다.
3. **EOS(Exactly-Once Semantics)**: 5-Pillar 구조로 중복/유실 없는 전송을 보장한다.

<br />

## 2. 모듈 구조

### 2.1 모듈 목록

| 모듈 | 종류 | 역할 |
|---|---|---|
| `notification-domain` | java-library | 채널, 대상, 내용, 전송 결과 등 순수 도메인 타입 |
| `notification-contract` | java-library | Kafka 이벤트 DTO, 토픽/헤더 상수 |
| `notification-provider-sandbox` | java-library | 샌드박스 Email/Slack 전송기 구현 |
| `notification-producer-app` | Spring Boot | HTTP 요청 수신, Outbox 릴레이, 상태 조회 |
| `notification-worker-app` | Spring Boot | Kafka 소비, 전송 실행, 결과 이벤트 발행 |

### 2.2 의존 방향

```
notification-producer-app ──▶ notification-contract ──▶ notification-domain
notification-producer-app ──▶ notification-domain

notification-worker-app ──▶ notification-contract ──▶ notification-domain
notification-worker-app ──▶ notification-provider-sandbox ──▶ notification-domain
```

규칙:
- `notification-domain`은 Spring/Kafka 의존성이 없다. 순수 Java 타입만 포함한다.
- `notification-contract`는 Kafka 이벤트 DTO만 포함한다. 비즈니스 로직이 없다.
- Producer와 Worker는 `notification-contract`를 통해서만 통신한다. 직접 의존하지 않는다.

<br />

## 3. 런타임 흐름

### 3.1 성공 경로

```
Client
  │ POST /api/notifications
  ▼
NotificationController
  │ accept(request)
  ▼
NotificationProducerService                   [DB TX]
  ├── notification_requests 저장 (ACCEPTED)
  └── outbox_events 저장 (published=false)
                                              [커밋]
  ▼ (비동기, 1초 주기)
OutboxRelay                                   [Kafka TX]
  ├── outbox_events 조회 (PESSIMISTIC_WRITE)
  ├── Kafka send → notification.requested
  └── outbox.markPublished()
                                              [TX 커밋]
  ▼
NotificationRequestedListener (Worker)        [MANUAL ack + Kafka TX]
  │ listen(record, ack)
  ▼
NotificationWorkerService
  ├── Pillar 3: existsByNotificationId? → skip
  ├── 채널 선택 (EMAIL or SLACK)
  ├── Pillar 4: sentStore.hasSent()? → skip
  ├── sender.send()
  ├── processedRepository.save(SENT)
  ├── kafkaTemplate.send(notification.sent)
  └── ack.acknowledge()
                                              [JPA TX commit → Kafka TX commit]
  ▼
NotificationResultListener (Producer)
  │ listenSent(event)
  ▼
NotificationQueryService
  └── notification_requests UPDATE → SENT
```

### 3.2 실패 경로 (templateCode=FAIL_ALWAYS)

```
OutboxRelay → notification.requested (templateCode=FAIL_ALWAYS)
  ▼
NotificationWorkerService
  ├── sender.send() → IllegalStateException (1차 시도)
  ├── sender.send() → IllegalStateException (2차 시도, maxAttempts=2)
  ├── processedRepository.save(FAILED)
  ├── kafkaTemplate.send(notification.failed)
  └── ack.acknowledge()
  ▼
NotificationResultListener (Producer)
  └── notification_requests UPDATE → FAILED
```

### 3.3 시퀀스 다이어그램

```mermaid
sequenceDiagram
    participant C as Client
    participant P as ProducerApp
    participant DB_P as ProducerDB
    participant K as Kafka
    participant W as WorkerApp
    participant DB_W as WorkerDB

    C->>P: POST /api/notifications
    P->>DB_P: INSERT notification_requests(ACCEPTED) + outbox_events
    P-->>C: 202 Accepted {notificationId}

    loop OutboxRelay (1s)
        P->>DB_P: SELECT outbox_events WHERE published=false FOR UPDATE
        P->>K: [Kafka TX] SEND notification.requested
        P->>DB_P: UPDATE outbox_events SET published=true
    end

    K->>W: notification.requested
    W->>DB_W: existsByNotificationId? (Pillar 3)
    W->>W: select sender by channel
    W->>W: sender.send() (with retry)
    W->>DB_W: INSERT processed_notifications(SENT)
    W->>K: [Kafka TX] SEND notification.sent + COMMIT offset
    K->>P: notification.sent
    P->>DB_P: UPDATE notification_requests SET status=SENT
    C->>P: GET /api/notifications/{id}
    P-->>C: 200 {status: SENT}
```

<br />

## 4. Kafka 토픽 설계

| 토픽 | 발행자 | 소비자 | 파티션 | 용도 |
|---|---|---|---|---|
| `notification.requested` | Producer (OutboxRelay) | Worker | 1 | 알림 처리 요청 |
| `notification.sent` | Worker | Producer (ResultListener) | 1 | 전송 성공 결과 |
| `notification.failed` | Worker | Producer (ResultListener) | 1 | 전송 실패 결과 |
| `notification.requested.dlt` | (예약) | (미구현) | 1 | DLT (향후 확장) |

### 격리 수준

```yaml
# Worker: notification.requested 소비
isolation.level: read_committed

# Producer: notification.sent/failed 소비
isolation.level: read_committed
```

- Worker는 Producer의 Kafka TX가 커밋된 메시지만 읽는다.
- Producer는 Worker의 Kafka TX가 커밋된 결과 이벤트만 읽는다.
- 미완료 TX의 중간 상태는 소비되지 않는다.

### 트랜잭션 ID 접두사

| 앱 | transaction-id-prefix | 역할 |
|---|---|---|
| Producer (OutboxRelay) | `notification-outbox-tx-` | Outbox 릴레이 Kafka TX |
| Worker | `notification-worker-tx-` | consume + produce + offset 원자화 |

<br />

## 5. DB 스키마

### 5.1 Producer DB (`notification_producer`)

#### `notification_requests`

```sql
CREATE TABLE notification_requests (
    notification_id VARCHAR(36)   PRIMARY KEY,
    trace_id        VARCHAR(36)   NOT NULL,
    channel         VARCHAR(20)   NOT NULL,
    recipient       VARCHAR(255)  NOT NULL,
    subject         VARCHAR(500)  NOT NULL,
    body            TEXT          NOT NULL,
    template_code   VARCHAR(100)  NOT NULL,
    status          VARCHAR(20)   NOT NULL DEFAULT 'ACCEPTED',  -- ACCEPTED | SENT | FAILED
    provider        VARCHAR(100),
    reason          TEXT,
    created_at      TIMESTAMP     NOT NULL DEFAULT now(),
    updated_at      TIMESTAMP     NOT NULL DEFAULT now()
);
```

상태 전이: `ACCEPTED` → `SENT` 또는 `FAILED`

#### `outbox_events`

```sql
CREATE TABLE outbox_events (
    id               BIGSERIAL    PRIMARY KEY,
    notification_id  VARCHAR(36)  NOT NULL,
    topic            VARCHAR(100) NOT NULL,
    payload          TEXT         NOT NULL,
    published        BOOLEAN      NOT NULL DEFAULT false,
    created_at       TIMESTAMP    NOT NULL DEFAULT now(),
    published_at     TIMESTAMP
);

CREATE INDEX idx_outbox_unpublished ON outbox_events (published, id)
    WHERE published = false;
```

`OutboxRelay`가 `published=false` 레코드를 폴링하여 Kafka에 발행하고 `published=true`로 갱신한다.

### 5.2 Worker DB (`notification_worker`)

#### `processed_notifications`

```sql
CREATE TABLE processed_notifications (
    notification_id  VARCHAR(36)   PRIMARY KEY,
    result           VARCHAR(20)   NOT NULL,  -- SENT | FAILED
    provider         VARCHAR(100),
    reason           TEXT,
    processed_at     TIMESTAMP     NOT NULL DEFAULT now()
);
```

PK UNIQUE 제약이 Pillar 3 멱등 소비의 DB 레벨 방어선이 된다.
동일 `notification_id`로 두 번 `INSERT`를 시도하면 DB가 차단한다.

<br />

## 6. HTTP API

### POST /api/notifications

알림 요청을 접수한다. 전송은 비동기로 처리된다.

**요청:**
```http
POST /api/notifications HTTP/1.1
Content-Type: application/json

{
  "channel": "EMAIL",
  "recipient": "user@example.com",
  "subject": "환영합니다",
  "body": "가입을 축하합니다.",
  "templateCode": "WELCOME"
}
```

| 필드 | 타입 | 제약 |
|---|---|---|
| `channel` | `EMAIL` \| `SLACK` | 필수. `app.notification.producer.allowed-channels` 허용 목록 검증 |
| `recipient` | String | 필수 |
| `subject` | String | 필수 |
| `body` | String | 필수 |
| `templateCode` | String | 필수. `FAIL_ALWAYS` 지정 시 실패 강제 |

**응답: 202 Accepted**
```json
{
  "notificationId": "550e8400-e29b-41d4-a716-446655440000",
  "traceId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
  "status": "ACCEPTED"
}
```

### GET /api/notifications/{notificationId}

현재 처리 상태를 조회한다.

**응답: 200 OK**
```json
{
  "notificationId": "550e8400-...",
  "traceId": "6ba7b810-...",
  "channel": "EMAIL",
  "recipient": "user@example.com",
  "subject": "환영합니다",
  "templateCode": "WELCOME",
  "status": "SENT",
  "provider": "SandboxEmailSender",
  "reason": null
}
```

`status` 값:

| 값 | 의미 |
|---|---|
| `ACCEPTED` | 접수 완료, 아직 처리 중 |
| `SENT` | Worker가 전송 성공 후 결과 이벤트 수신 완료 |
| `FAILED` | Worker가 2회 시도 후 실패, 결과 이벤트 수신 완료 |

<br />

## 7. 채널 선택 전략 (Strategy Pattern)

Worker는 `NotificationSender` 인터페이스 구현체를 채널 기준으로 선택한다.

```java
// NotificationSender (domain)
public interface NotificationSender {
    NotificationSendResult send(NotificationTarget, NotificationContent, NotificationTemplate);
    NotificationChannel channel();
}

// Worker가 List<NotificationSender>를 주입받아 Map으로 인덱싱
Map<NotificationChannel, NotificationSender> senderMap = senders.stream()
    .collect(toMap(NotificationSender::channel, s -> s));
```

채널 추가 시:
1. `NotificationChannel` enum 확장
2. `NotificationSender` 구현체 추가
3. `NotificationWorkerConfig`에 Bean 등록
4. `app.notification.producer.allowed-channels`에 채널 추가

<br />

## 8. 로컬 실행

### 호스트에서 직접 실행

```bash
# 1. Kafka 브로커 기동 (KRaft, localhost:9092)
docker compose up -d

# 2. Producer DB (PostgreSQL 5432)
# Worker DB (PostgreSQL 5433)
# → 별도 설정 필요 또는 docker-compose.notification.yml 참조

# 3. Producer 앱 실행
./gradlew :kafka-notification:notification-producer-app:bootRun

# 4. Worker 앱 실행
./gradlew :kafka-notification:notification-worker-app:bootRun
```

### Docker E2E 실행 (권장)

```bash
docker compose -f docker-compose.notification.yml up --build -d
```

포함 서비스:
- Kafka (KRaft, `kafka:29092`)
- postgres-producer (5432)
- postgres-worker (5433)
- notification-producer-app (HTTP 8082)
- notification-worker-app (no HTTP)

### 테스트

```bash
# 알림 요청 접수
curl -X POST http://localhost:8082/api/notifications \
  -H "Content-Type: application/json" \
  -d '{"channel":"EMAIL","recipient":"user@example.com","subject":"test","body":"hello","templateCode":"WELCOME"}'

# 상태 조회
curl http://localhost:8082/api/notifications/{notificationId}

# 실패 강제
curl -X POST http://localhost:8082/api/notifications \
  -d '{"channel":"EMAIL","recipient":"test@test.com","subject":"fail","body":"fail","templateCode":"FAIL_ALWAYS"}'
```

<br />

## 9. 관련 문서

- [EOS 구현 검토 및 개선 기록](notification-eos-analysis) — 5-Pillar 보장 수준 분석, 개선 전/후 비교
- [Outbox Pattern 구현](notification-outbox-pattern) — Outbox 설계 상세, OutboxRelay 동작, 장애 시나리오
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once) — Kafka EOS 개념
- [오프셋 커밋/재처리 + 에러 핸들링(DLT)](error-handling-ack-dlt) — MANUAL ack 전략
