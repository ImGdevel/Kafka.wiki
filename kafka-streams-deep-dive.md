# Kafka Streams 심화

상위 문서: [이벤트 형식과 연동](kafka-integrations-index)

기준: Kafka Streams 4.1 문서 · 확인: 2026-09-06.

입문과 EOS는 기존 문서에 유지하고 시간·조인·상태 복구를 분리한다.

| 문서 | 내용 |
| --- | --- |
| [시간과 윈도우](streams-time-windows) | event time, stream time, grace, 늦은 입력 |
| [조인과 상태 복구](streams-joins-state) | co-partition, repartition, changelog, 복구 |
| [시간과 조인 검증 실습](streams-time-join-labs) | 4.1.2 실행 코드, 윈도우·grace·테이블 조인 21개 검사 |
| [상태 복구 브로커 실습](streams-state-restore-labs) | 빈 상태 디렉터리, changelog 복원, offset·출력 대조 13개 검사 |

## 기존 문서

- [Streams 입문](kafka-streams-intro)
- [Streams EOS](transaction-streams)
- [키와 파티션 순서](key-partition-ordering)

## 검증 기준

시간 경계·조인 결과는 [단위 실습](streams-time-join-labs)에서 Kafka Streams 4.1.2와 TopologyTestDriver로 21개를 검사했다. [브로커 실습](streams-state-restore-labs)에서는 정상 종료 후 빈 상태 디렉터리에서의 복원을 13개 검사로 확인했다. 비정상 종료·다중 인스턴스 task 이동·EOS 실패 주입은 미검증이다.
