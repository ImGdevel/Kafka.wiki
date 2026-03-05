# Kafka Streams

Kafka Streams는 애플리케이션 내부에서 토픽 데이터를 변환·집계하는 경량 처리 엔진이다.

<br>
## 처리 구조

```mermaid
flowchart LR
  I["Input Topic"] --> T["Topology"]
  T --> S["State Store"]
  T --> O["Output Topic"]
```

<br>
## 주요 구성요소

- `application.id`: 애플리케이션 인스턴스 식별
- `bootstrap.servers`: 브로커 연결
- `state.dir`: 상태 저장 경로
- `processing.guarantee`: 처리 보장 수준

<br>
## 자주 쓰는 연산

- map/filter
- groupByKey + count
- windowed aggregate
- join

<br>
## 운영 체크

- 상태 저장소 디스크 사용량 확인
- 토폴로지 변경 시 배포 순서를 고정
- changelog 토픽이 쌓이는 속도와 compaction 정책 확인

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/streams/developer-guide/config-streams/
- https://kafka.apache.org/42/design/
