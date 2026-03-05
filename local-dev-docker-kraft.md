# 로컬 KRaft 가이드

KRaft 단일 스택으로 브로커 상태와 기본 동작을 빠르게 점검한다.

<br />
## 실행 순서

```mermaid
flowchart LR
  U["docker compose up -d"] --> B["브로커 준비"]
  B --> T["토픽 생성"]
  T --> V["메시지 전송/수신 검증"]
```

<br />
## 빠른 실행

```bash
docker compose up -d
docker compose logs -f
```

<br />
## 토픽 생성/확인

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic study-topic --partitions 3 --replication-factor 1
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

<br />
## 핵심 환경

- `KAFKA_PROCESS_ROLES`은 controller,broker를 함께 잡아야 한다.
- `KAFKA_NODE_ID`와 `KAFKA_CONTROLLER_QUORUM_VOTERS`는 일치해야 한다.
- `KAFKA_LISTENERS`/`KAFKA_ADVERTISED_LISTENERS`는 내부·외부 경로 분리한다.

<br />
## 종료

```bash
docker compose down -v
```

<br />
## 운영 체크

- 재기동 후 토픽 존재 여부를 먼저 본다.
- 환경변수 변경은 compose 파일과 컨테이너 상태를 함께 비교한다.
