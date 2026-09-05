# 알림 시스템 설계와 실습

상위 문서: [전체 문서 인덱스](README)

## 아키텍처와 처리 보장

- [비동기 아키텍처](notification-architecture)
- [Outbox 패턴](notification-outbox-pattern)
- [EOS 구현 검토](notification-eos-analysis)

## 단계별 구성

| 단계 | 설계 | 아키텍처 |
| --- | --- | --- |
| 1단계 | [1단계 설계](notification-phase-1-design) | [1단계 아키텍처](notification-phase-1-architecture) |
| 2단계 | [2단계 설계](notification-phase-2-design) | [2단계 아키텍처](notification-phase-2-architecture) |
| 3단계 | [3단계 설계](notification-phase-3-design) | [3단계 아키텍처](notification-phase-3-architecture) |
| 4단계 | [클러스터 구성](notification-clustering) | [시나리오 테스트 결과](notification-clustering-test-results) |

## 클러스터 장애 기록

- [DLT 파티션 라우팅](notification-clustering-dlt)
- [컨슈머 리밸런싱](notification-clustering-rebalancing)
- [Producer Epoch 충돌](notification-clustering-producer-epoch)
- [Consumer Lag 모니터링](notification-clustering-consumer-lag)

## 관련 실험

- [CommonErrorHandler DLT 트랜잭션 실험](spring-kafka-common-error-handler-dlt-transaction-experiment)
- [책 03장 Producer 실습](book-kafka-core-guide-03-lab)
- [책 07장 신뢰성 실습](book-kafka-core-guide-07-lab)
