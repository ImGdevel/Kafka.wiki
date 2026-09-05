# 트랜잭션 모니터링과 운영 조회

[Kafka 트랜잭션](kafka-transactions)

기준: Apache Kafka 4.1 모니터링 문서와 4.1.2 CLI·Java client 구현. 다음 명령은 운영 조회 예시이며 이 페이지 작성 과정에서 실제 클러스터에 실행한 결과가 아니다.

## 관측 단위

| 관측 대상 | 수집 항목 | 구분할 문제 |
|---|---|---|
| 애플리케이션 | 전체 트랜잭션 시간, commit·abort 횟수, 처리한 입력 수, 예외 유형 | 업무 처리 지연과 Kafka 요청 지연 |
| Producer | 초기화·오프셋 전송·commit·abort API 소요 시간 | 지연이 발생한 단계 |
| Coordinator | ID별 상태·시작 시간·참여 파티션 | 장시간 진행 또는 완료 대기 |
| 데이터 파티션 | 복제 상태, High Watermark, LSO | 복제 지연과 트랜잭션 가시성 지연 |
| Consumer | 소비 위치, 커밋 위치, lag, 마지막 정상 처리 시각 | poll 진행과 실제 업무 완료 |

## Producer 메트릭

아래 속성은 `kafka.producer:type=producer-metrics,client-id=<id>` MBean에 노출된다.

| 속성 | 의미 |
|---|---|
| `txn-init-time-ns-total` | 트랜잭션 초기화에 사용한 누적 시간 |
| `txn-begin-time-ns-total` | begin API에 사용한 누적 시간 |
| `txn-send-offsets-time-ns-total` | 오프셋을 트랜잭션에 보내는 API 누적 시간 |
| `txn-commit-time-ns-total` | commit API 누적 시간 |
| `txn-abort-time-ns-total` | abort API 누적 시간 |
| `record-error-rate`, `record-retry-rate` | 레코드 오류와 재시도 발생률 |
| `record-queue-time-avg`, `request-latency-avg` | 송신 대기와 요청 응답 지연 |

시간 누적값은 성공 횟수나 지연 percentile이 아니다. 두 시점의 차이로 구간 소요 시간을 구할 수 있지만, commit p95나 성공률은 호출별 결과·시간을 따로 기록해야 한다. begin API 시간에는 begin 이후 애플리케이션이 수행한 전체 업무 시간이 포함되지 않는다. [공식 모니터링 목록](https://kafka.apache.org/41/operations/monitoring/)

## 읽기 전용 CLI

Kafka 4.1.2 배포본의 셸 명령 예시다. 인증 설정은 `client.properties`에 둔다. Windows에서도 Linux 컨테이너 내부 셸에서 동일 명령 형태를 사용할 수 있다.

```bash
bin/kafka-transactions.sh --bootstrap-server localhost:9092 --command-config client.properties list
bin/kafka-transactions.sh --bootstrap-server localhost:9092 --command-config client.properties list --duration-filter 30000
bin/kafka-transactions.sh --bootstrap-server localhost:9092 --command-config client.properties describe --transactional-id billing-prod-worker-0
```

`--duration-filter` 단위는 밀리초다. 두 번째 명령은 지정 시간보다 오래 진행 중인 트랜잭션을 대상으로 한다. describe 결과에는 코디네이터, Producer ID·epoch, 상태, timeout, 시작 시각·지속 시간, 참여 토픽 파티션이 포함된다. 시작 시각이 없는 상태에서는 지속 시간이 `None`일 수 있다. [CLI 구현과 옵션 4.1.2](https://github.com/apache/kafka/blob/4.1.2/tools/src/main/java/org/apache/kafka/tools/TransactionsCommand.java)

목록·상세 결과는 관측 시점의 상태다. 조회 중 트랜잭션이 끝나거나 코디네이터가 바뀔 수 있으므로 두 호출 결과가 완전히 같은 순간의 스냅샷이라고 가정하지 않는다. 목록은 과거 모든 커밋의 감사 로그가 아니며 업무별 처리 이력을 대체하지 않는다.

## Admin API

다음은 기존 Admin 인스턴스를 사용하는 코드 조각이다. 컴파일·실행 가능한 독립 프로그램이나 실측 결과는 아니다.

```java
var active = admin.listTransactions().all().get();
var detail = admin.describeTransactions(
        java.util.List.of("billing-prod-worker-0"))
    .description("billing-prod-worker-0").get();
System.out.println(detail.state());
System.out.println(detail.topicPartitions());
```

API는 future로 결과를 반환한다. 운영 애플리케이션에서는 무제한 대기 예시를 그대로 사용하지 말고 요청 timeout, 호출 주기, 권한 오류·코디네이터 변경 처리를 정한다. 목록과 상세 조회에는 해당 클러스터의 인증·인가 정책이 적용된다. [Admin API 4.1.2](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/Admin.html)

강제 abort나 transactional ID fencing은 상태를 변경하는 복구 작업이다. 단순히 “오래 보인다”는 이유로 자동 실행하지 않는다. 소유 애플리케이션과 coordinator 상태, 장애 원인을 먼저 확인한다.

## LSO와 Lag

4.1.2 소비자의 파티션 lag 계산은 `read_committed`이면 LSO, `read_uncommitted`이면 High Watermark를 기준으로 한다. `read_committed` 소비자의 lag가 0이어도 열린 트랜잭션 뒤에 아직 읽을 수 없는 데이터가 쌓여 있을 수 있다. [소비 위치 계산 구현](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/SubscriptionState.java)

운영 도구의 “lag” 값도 기준을 확인한다. 그룹 커밋 위치와 로그 끝을 비교한 값, 소비자 메트릭의 현재 위치와 LSO를 비교한 값은 같은 숫자가 아니다. 하나의 lag 그래프로 처리 지연·미커밋 처리·트랜잭션 가시성 정체를 모두 판정하지 않는다.

## 장애 분류

| 증상 | 먼저 확인할 근거 | 해석 |
|---|---|---|
| 출력이 기록됐지만 소비되지 않음 | ID 상태, LSO, 소비자의 isolation | 진행 중·마커 복제 대기·소비 필터 구분 |
| 초기화 timeout | coordinator 연결, 내부 토픽 ISR, 기존 동일 ID | 시작 단계 장애 |
| 반복 fencing | 동시 인스턴스 ID, 배포 로그 | ID 충돌 또는 잘못된 소유권 회복 |
| commit 시간 증가 | 입력 크기, send 실패, coordinator 요청, 참여 파티션 수 | commit 단계에 누적된 전송 대기 포함 가능 |
| abort 증가 | 업무 예외, poll 간격, 트랜잭션 timeout | 데이터 오류와 시간 예산 초과 구분 |
| consumer lag 0인데 최종 결과가 오래 없음 | HW와 LSO 차이, 마지막 업무 완료 시각 | 읽기 가능한 범위가 멈췄을 가능성 |

새 트랜잭션 프로토콜에서는 이전 마커 완료를 기다리는 재시도의 시간이 서버 Produce 지연에 포함될 수 있다. Produce latency 증가를 전체 트랜잭션 처리량 저하와 동일시하지 않고 begin부터 commit까지의 시간도 함께 비교한다. [프로토콜 성능 설명](https://kafka.apache.org/41/operations/transaction-protocol/)

## 연결 문서

- [코디네이터와 프로토콜](transaction-internals)
- [ID와 fencing](transaction-fencing)
