# Streams 조인과 상태 복구

상위 문서: [Kafka Streams 심화](kafka-streams-deep-dive)

## 조인 모델

| 조인 | 의미 | 입력 배치 |
| --- | --- | --- |
| KStream–KStream | 시간 범위 안의 사건 결합 | 일반적으로 co-partition 필요 |
| KStream–KTable | 사건 처리 시 테이블 상태 조회 | 일반 키 조인은 co-partition 필요 |
| KStream–GlobalKTable | 각 인스턴스의 전체 테이블 조회 | 동일 파티션 수 요구 없음 |
| KTable–KTable 기본 키 | 두 현재 상태의 결합·갱신 | co-partition 필요 |
| KTable 외래 키 | 다른 key로 테이블 연결 | 내부 재배치 경로와 제약 확인 |

일반 비버전 KTable 조회를 이벤트 발생 당시의 역사적 상태 조회로 해석하면 안 된다. 그런 요구에는 버전 상태 저장소와 해당 조인의 지원 조건, 보존 범위를 검토한다.

## Co-partitioning

같은 join key가 같은 task에서 만날 수 있어야 한다. 파티션 수가 같아도 key serialization이나 partitioner가 다르면 성립하지 않는다. 입력 소유 서비스 간 계약에 key 표현과 파티션 변경 정책을 포함한다.

selectKey 같은 연산으로 key를 바꾼 뒤 key 기반 연산에서 repartition이 필요할 수 있다. 토폴로지의 내부 토픽을 확인하고, 사용자 정의 Processor 뒤의 key 변경은 자동 분석에 맡겨도 되는지 확인한다.

GlobalKTable은 재배치 부담을 줄일 수 있지만 각 인스턴스가 전체 데이터를 보유한다. 큰 참조 데이터를 무조건 전역 테이블로 바꾸면 디스크·복구 비용이 커진다.

## 조인 결과 시점

Stream–Stream의 left/outer join은 창과 grace, 사용하는 API에 따라 짝이 없는 결과의 방출 시점이 달라진다. 옛 API 예제의 즉시 null 결과를 새 API의 동작에 그대로 적용하지 않는다.

일반 Stream–Table 조인은 테이블 갱신만으로 과거 stream 이벤트의 결과를 모두 재계산하지 않는다. 계속 갱신되는 두 상태의 결합이 요구라면 Table–Table 모델이 더 맞는지 검토한다.

## 상태 저장과 복원

집계·조인은 로컬 state store를 사용할 수 있다. Changelog는 그 상태를 복원하는 Kafka 기록이다. Repartition topic은 처리 배치를 바꾸는 중간 데이터이며 changelog와 목적이 다르다.

| 장애·변경 | 확인 |
| --- | --- |
| 인스턴스 종료 | 새 task 소유자의 상태 복원 시간 |
| 로컬 상태 손실 | changelog 보존·가용성 |
| standby 사용 | 대기 복제 비용과 복구 지연 |
| application.id 변경 | 새 그룹·내부 토픽·재처리 의미 |
| 토폴로지 변경 | store 이름·serde·내부 토픽 호환성 |

상태가 복원되기 전에 조회 API가 준비됐다고 알리지 않는다. Interactive Queries의 외부 라우팅과 네트워크 API는 애플리케이션 책임이다. EOS 설명은 [기존 문서](transaction-streams)를 사용한다.

## 검증

키와 파티션 수가 일치하는 입력·불일치 입력, 역순 도착, 테이블 갱신만 발생한 경우를 각각 검사한다. 이후 별도 broker 환경에서 로컬 상태 손실과 task 이동을 시험한다. 단위 테스트 통과를 복제·리밸런스 복구 증거로 사용하지 않는다.

[시간과 조인 검증 실습](streams-time-join-labs)에는 비버전 Stream–Table left join과 Table–Table 기본 키 inner join의 실행 결과가 있다. 테이블 갱신만으로 과거 stream 결과가 재발행되지 않는 동작, 양쪽 테이블 갱신과 tombstone 전파를 확인했다. 파티션 배치와 상태 복원은 미검증이다.

[상태 복구 브로커 실습](streams-state-restore-labs)은 별도의 키별 count 토폴로지로 복원을 확인한다. 정상 종료 후 같은 application.id와 빈 state.dir에서 changelog를 읽어 상태를 복구하고 후속 집계를 이어갔다. 조인 저장소 자체의 복원이나 다중 인스턴스 task 이동을 검증한 것은 아니다.

근거: [조인 DSL](https://kafka.apache.org/41/streams/developer-guide/dsl-api/), [Streams 아키텍처](https://kafka.apache.org/41/streams/architecture/), [Interactive Queries](https://kafka.apache.org/41/streams/developer-guide/interactive-queries/).
