# Docker Compose 운영 가이드

브로커 스택을 재현 가능한 상태로 운영하기 위한 문서다.

<br />
## 기본 구성

```mermaid
flowchart LR
  C["docker-compose.yml"] --> K["Kafka"]
  K --> Z["Schema/보조 서비스"]
  K --> A["Application"]
```

<br />
## 실행/정지

```bash
docker compose up -d
docker compose ps
docker compose down
```

<br />
## 체크리스트

- compose 서비스 간 의존 순서가 안정적인지 확인한다.
- 포트 노출 충돌 여부를 먼저 점검한다.
- 볼륨 경로를 고정해 로컬/CI 차이를 줄인다.

<br />
## 토픽/리소스 관리

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create --topic study-topic --partitions 3 --replication-factor 1
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic study-topic
```

<br />
## 운영 포인트

- 임시 환경변수는 compose에 남기지 않는다.
- 재현이 필요한 수정은 파일 단위로 커밋한다.
- 로그는 롤링 정책이 없으면 디스크 위험이 커진다.
