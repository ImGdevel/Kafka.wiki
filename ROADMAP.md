# Kafka 학습 로드맵

## 1단계: 실행 가능한 최소 흐름
- [로컬 실행](local-dev-docker-kraft)
- [프로젝트 코드 읽기](spring-kafka-in-this-project)
- [Producer](producer)
- [Consumer](consumer)

완료 기준:
- Kafka 기동
- `POST /api/messages` 요청 성공
- 컨슈머 로그 확인

## 2단계: 전달 보장 이해
- [핵심 개념](core-concepts)
- [키/파티션/순서](key-partition-ordering)
- [오프셋 커밋 전략](offset-commit-strategies)
- [컨슈머 리밸런싱](consumer-rebalancing)
- [에러 처리 + DLT](error-handling-ack-dlt)
- [멱등/트랜잭션](idempotent-producer-exactly-once)

완료 기준:
- 재처리/중복/유실 차이 설명 가능
- 리밸런싱 발생 시 로그 해석 가능

## 3단계: 저장/성능/운영
- [로그 컴팩션](log-compaction)
- [직렬화/역직렬화](serialization)
- [성능 튜닝](performance-tuning)
- [복제/ISR](replication-isr)
- [Consumer Lag 모니터링](monitoring-consumer-lag)

완료 기준:
- 주요 설정 변경 시 부작용 설명 가능
- Lag 원인 분류 가능

## 4단계: 확장 구성
- [Kafka Streams 입문](kafka-streams-intro)
- [Kafka Connect 입문](kafka-connect-intro)
- [Redis Streams vs Kafka](redis-streams-vs-kafka)

완료 기준:
- 서비스 요구사항 기준으로 도구 선택 가능

## 공통 실습 명령
```bash
docker compose up -d
./gradlew :kafka-study:bootRun
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"hello kafka"}'
```
