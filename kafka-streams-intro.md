# Kafka Streams

토픽 스트림을 상태 기반 파이프라인으로 처리한다.

<br />
## 기본 구조

```mermaid
flowchart LR
  In["Input"] --> K["Serde"] --> T["Topology"] --> A["Aggregate"]
  T --> Out["Output"]
  T --> S["State Store"]
```

<br />
## 핵심 패턴

- `map`, `filter`, `groupByKey` 중심으로 토폴로지를 구성한다.
- 상태 연산은 state store와 changelog로 복구한다.
- 윈도우 연산은 시간 경계가 핵심이다.

<br />
## 운영 포인트

- application.id는 배포 시 변경되지 않는다.
- 상태 저장소 크기를 확인해야 롤링 장애를 줄인다.
- 토폴로지 변경은 순차 배포로 적용한다.
