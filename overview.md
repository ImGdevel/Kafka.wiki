# Kafka 개요

Kafka는 이벤트 로그를 저장하고 소비하는 플랫폼이다.

## 기본 구성
- Producer: 메시지 발행
- Broker: 메시지 저장/복제
- Consumer: 메시지 소비
- Topic/Partition: 저장 단위와 병렬 처리 단위

## 기본 동작
- Producer가 topic으로 기록한다.
- Consumer group이 partition을 나눠 읽는다.
- Consumer는 offset 커밋으로 처리 위치를 기록한다.

```mermaid
flowchart LR
  P["Producer"] --> T["Topic"]
  T --> B["Partition 0..N"]
  B --> C["Consumer Group"]
```

## 실습에서 먼저 확인할 항목
- topic 이름: `study-topic`
- group id: `study-group`
- bootstrap servers: `localhost:9092`

다음 문서: [핵심 개념](core-concepts)
