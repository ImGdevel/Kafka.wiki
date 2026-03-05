# Redis Streams vs Kafka

## 비교 기준
- 보존 기간
- 처리량/지연
- 운영 복잡도
- 재처리 방식

## Kafka 선택
- 장기 보존 필요
- 다수 consumer group 독립 소비
- 고처리량 파이프라인

## Redis Streams 선택
- 이미 Redis 인프라 사용 중
- 소규모 작업 큐
- 운영 단순성 우선

## 이 프로젝트 기준
- Kafka 경로와 Redis 경로를 같은 인터페이스로 비교 가능
- 코드 기준 설명은 [이 프로젝트 코드 읽기](spring-kafka-in-this-project)
