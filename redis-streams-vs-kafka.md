# Redis Streams vs Kafka

둘 다 이벤트 로그를 다루지만 운영 철학이 다르다.  
선택 전에 보존 기간, 소비 방식, 재처리 범위를 먼저 고른다.

<br>
## 비교

| 항목 | Redis Streams | Kafka |
|---|---|---|
| 저장 특성 | 메모리 + AOF/RDB | 디스크 기반 로그 중심 |
| 다중 소비 | consumer group 지원 | consumer group + offset 정합성 |
| 순서 보장 | stream 단위 | partition 단위 |
| 장기 보존 | 제한적 | 강점 |
| 재처리 | 가능 | 강점 |

<br>
## 선택 기준

- 장기 보존/재처리가 중요하면 Kafka
- 초단기 대기열이 목적이면 Redis Stream
- 이벤트를 여러 시스템에서 독립적으로 재생해야 하면 Kafka

<br>
## 운영 메모

- Redis와 Kafka를 같이 쓸 때 event id/trace id를 통일해 교차 분석을 쉽게 둔다.
- 보존 기간과 dead-letter 정책을 도메인별로 분리해 둔다.

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/design/
