# 트랜잭션 코디네이터와 커밋 프로토콜

[Kafka 트랜잭션](kafka-transactions)

기준: Apache Kafka 4.1 문서와 4.1.2 구현. 애플리케이션 API와 브로커 내부 상태 전이는 서로 다른 단계다. 전송 성공, 커밋 결정, 소비자 가시성을 구분한다.

## 상태의 위치

| 구성 요소 | 저장·관리 대상 | 구분 |
|---|---|---|
| Transaction coordinator | Producer ID·epoch, timeout, 참여 파티션, 트랜잭션 상태 | `transactional.id` 단위 |
| `__transaction_state` | 코디네이터 상태 변경 로그 | 사용자 레코드 본문을 저장하지 않음 |
| 사용자 토픽 파티션 | 실제 데이터 배치와 commit/abort 제어 배치 | 데이터 리더가 처리 |
| Group coordinator와 `__consumer_offsets` | 컨슈머 그룹 오프셋 | 트랜잭션 참여 시 출력과 함께 결과 확정 |

트랜잭션 ID를 해시해 내부 상태 토픽의 파티션을 선택한다. 해당 파티션의 리더 브로커가 코디네이터를 맡는다. 따라서 컨트롤러가 모든 트랜잭션을 직접 처리하는 구조가 아니다. 코디네이터 변경 시 새 소유자가 상태 로그를 읽고 미완료 처리를 이어간다. 파티션 계산과 로그 적재는 [상태 관리자 4.1.2](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/coordinator/transaction/TransactionStateManager.scala)에서 확인한다.

## 커밋 단계

```mermaid
flowchart TD
    A[트랜잭션 초기화와 Producer ID 확보] --> B[참여 파티션 등록과 데이터 기록]
    B --> C[출력과 컨슈머 오프셋 준비]
    C --> D[코디네이터의 커밋 결정 기록]
    D --> E[각 파티션으로 커밋 마커 전송]
    E --> F[마커 복제와 안정 오프셋 전진]
    F --> G[완료 상태 기록]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px;
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px;
    class A,B,C,E,F,G primary;
    class D accent;
```

도식은 책임과 순서를 나타낸다. 모든 파티션에서 동시에 한 번에 실행되는 RPC를 의미하지 않는다.

1. 초기화는 이전 세션의 미완료 상태를 정리하고 Producer ID·epoch를 확보한다.
2. 데이터는 커밋 전에 파티션 로그에 기록될 수 있다. 따라서 전송 콜백 성공은 트랜잭션 커밋 성공과 다르다.
3. 코디네이터가 커밋 결정을 상태 로그에 기록한다. 중단 경로에서는 abort 결정을 기록한다.
4. 각 참여 파티션에 결정 마커를 보낸다. 소비자는 이 정보로 중단된 트랜잭션을 걸러낸다.
5. 마커 처리가 완료되면 코디네이터가 완료 상태를 기록한다.

4.1.2 코디네이터는 결정 로그 기록 성공 후 클라이언트에 성공 응답을 보내고 마커 전송을 계속할 수 있다. 따라서 `commitTransaction()` 반환 직후 모든 파티션의 소비자가 즉시 데이터를 받는다는 가정은 틀리다. 결과는 이미 커밋으로 결정되었으나 마커 전달·복제에 시간이 더 필요할 수 있다. [코디네이터 구현](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/coordinator/transaction/TransactionCoordinator.scala)

## 안정 오프셋

High Watermark는 복제 측면의 가시성 경계다. Last Stable Offset(LSO)은 여기에 트랜잭션 완료 조건을 적용한 경계다. `read_committed` 소비자는 LSO 미만의 레코드 중 중단된 트랜잭션을 제외한 데이터를 받는다.

완료되지 않은 트랜잭션의 첫 레코드가 offset 100이고 High Watermark가 150이면, 그 뒤의 정상 레코드도 트랜잭션이 해소되기 전에는 읽히지 않을 수 있다. 한 파티션의 긴 트랜잭션이 같은 파티션의 다른 producer 데이터까지 지연시키는 이유다.

브로커는 아직 결정되지 않은 트랜잭션뿐 아니라 완료 마커가 High Watermark를 넘어서 아직 안정적으로 복제되지 않은 트랜잭션도 추적한다. “commit 마커를 리더에 썼다”만으로 LSO 전진을 단정하지 않는다. [Producer 상태 관리 4.1.2](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateManager.java)

## 원자성과 읽기 범위

여러 파티션에 대한 트랜잭션 결과는 하나의 commit 또는 abort로 결정된다. 하지만 컨슈머의 `poll()` 결과는 파티션별 fetch·할당·배치 크기에 따라 나뉜다. 한 트랜잭션의 모든 레코드를 하나의 poll이나 하나의 소비자 콜백에 묶어 주는 기능은 없다.

중단된 데이터와 제어 배치도 로그 공간과 offset을 차지한다. 소비한 offset 사이에 간격이 있다는 이유만으로 데이터 유실을 판정하면 안 된다. `read_uncommitted` 소비자는 중단될 데이터도 볼 수 있으므로, 해당 소비 경로에는 동일한 결과 가시성 보장이 적용되지 않는다. [메시지 전달 설계](https://kafka.apache.org/41/design/design/)

## Kafka 4.x 프로토콜

Kafka 4.0부터 도입된 KIP-890 경로는 producer client 4.0 이상과 서버의 `transaction.version=2` 활성화가 함께 필요하다. 이 경로는 트랜잭션마다 producer epoch를 올리고 파티션 등록을 서버 측에서 수행해 이전 트랜잭션의 지연 요청이 다음 트랜잭션에 섞이는 상황을 방어한다.

구형 클라이언트가 연결됐거나 feature 수준이 내려간 클러스터에는 같은 요청 흐름을 적용하지 않는다. 업그레이드를 인식한 producer는 진행 중인 트랜잭션 중간이 아닌 다음 트랜잭션에서 전환한다. 서버 바이너리 버전만 확인해서 적용 여부를 판단하지 않는다. [4.1 트랜잭션 프로토콜](https://kafka.apache.org/41/operations/transaction-protocol/)

## 연결 문서

- [ID와 fencing](transaction-fencing)
- [모니터링과 운영 조회](transaction-monitoring)
- [Kafka Streams의 EOS](transaction-streams)
