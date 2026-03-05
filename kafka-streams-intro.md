# Kafka Streams 입문

## 언제 쓰나
- 토픽 간 변환/집계
- 상태 저장 처리(state store)
- 실시간 파이프라인

## 기본 흐름
```mermaid
flowchart LR
  IN["input-topic"] --> APP["streams app"]
  APP --> OUT["output-topic"]
```

## 체크 항목
- state store 복구 시간
- repartition 토픽 생성 여부
- 처리 지연

관련 문서: [Kafka Connect 입문](kafka-connect-intro)
