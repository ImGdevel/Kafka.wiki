# Kafka Streams 심화

상위 문서: [이벤트 형식과 연동](kafka-integrations-index)

기준: Kafka Streams 4.1 문서 · 확인: 2026-09-06.

입문과 EOS는 기존 문서에 유지하고 시간·조인·상태 복구를 분리한다.

| 문서 | 내용 |
| --- | --- |
| [시간과 윈도우](streams-time-windows) | event time, stream time, grace, 늦은 입력 |
| [조인과 상태 복구](streams-joins-state) | co-partition, repartition, changelog, 복구 |

## 기존 문서

- [Streams 입문](kafka-streams-intro)
- [Streams EOS](transaction-streams)
- [키와 파티션 순서](key-partition-ordering)

## 검증 기준

시간 경계·조인 결과는 명시적인 timestamp를 가진 입력으로 검사한다. TopologyTestDriver의 로직 검증과 실제 broker의 상태 복구·리밸런스 검증을 구분한다. 아래 심화 문서의 시나리오는 설계용이며 이번 문서 작성에서 Streams 실행 검증을 수행하지 않았다.
