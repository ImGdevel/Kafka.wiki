# 로컬 KRaft 가이드

단일 브로커 기준으로 Kafka 기본 동작을 빠르게 재현한다.

<br>
## 실행 순서

```bash
docker compose up -d
docker compose ps
docker compose logs -f kafka
```

<br>
## 토픽 준비

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --create \
  --topic study-topic --partitions 3 --replication-factor 1

docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic study-topic
```

<br>
## 송수신 확인

```bash
docker exec -it kafka kafka-console-producer --bootstrap-server localhost:9092 --topic study-topic
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic study-topic --from-beginning
```

<br>
## 동작 구조

```mermaid
flowchart LR
  K["KRaft Kafka 1개"] --> T["study-topic"]
  T --> P["Producer/Consumer 테스트"]
  P --> L["로그 관찰"]
```

<br>
## KRaft 핵심 env

- `KAFKA_PROCESS_ROLES=broker,controller`
- `KAFKA_NODE_ID=1`
- `KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093`
- `KAFKA_LISTENERS` / `KAFKA_ADVERTISED_LISTENERS`
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE=true`(학습용)

<br>
## 종료

```bash
docker compose down -v
```

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/getting-started/docker/
- https://kafka.apache.org/42/
