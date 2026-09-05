# 트랜잭션 ID와 Fencing

[Kafka 트랜잭션](kafka-transactions)

기준: Apache Kafka 4.1.2 Java producer와 Kafka 4.1 프로토콜. Fencing은 이전 producer의 요청을 차단하는 소유권 보호 장치다. 비즈니스 이벤트 중복 제거 키와는 목적이 다르다.

## 식별자

| 식별자 | 역할 | 애플리케이션의 책임 |
|---|---|---|
| `transactional.id` | 재시작을 포함한 논리적 producer 식별 | 동시 실행 간 충돌 방지, 재시작 정책 결정 |
| Producer ID | 브로커가 발급하는 producer 식별 | 직접 생성하지 않음 |
| Producer epoch | 오래된 세션·트랜잭션 요청 거부 | 클라이언트와 브로커가 관리 |
| 레코드 sequence | 파티션 내 producer 배치 재전송 판별 | 비즈니스 중복 판별로 사용하지 않음 |
| `client.id` | 로그와 메트릭 식별 | 운영 관측용 이름 |
| `group.instance.id` | 컨슈머의 정적 그룹 멤버 식별 | producer fencing ID와 별개 |

`transactional.id`는 한 번의 주문이나 단일 트랜잭션 번호가 아니다. 같은 producer가 여러 트랜잭션을 순차적으로 수행하면서 재사용한다. 초기화는 같은 ID를 사용한 이전 인스턴스의 미완료 트랜잭션을 해소한다. [Producer 4.1.2 API](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)

## 중복 인스턴스

| 순서 | Producer A | Producer B |
|---|---|---|
| 1 | ID `billing-worker-0`으로 초기화 | 미실행 |
| 2 | 트랜잭션 진행 중 일시 정지 | 같은 ID로 초기화 요청 |
| 3 | 이전 소유권으로 다시 요청 | 새 소유권으로 동작 |
| 결과 | 이전 epoch 요청이 거부될 수 있음 | 이전 인스턴스와 동시에 정상 소유자로 유지되지 않음 |

`ProducerFencedException`은 같은 producer 객체로 abort 후 계속 처리하는 복구 대상이 아니다. 해당 producer를 닫고 소유권 충돌 원인을 해소해야 한다. 무조건 새 producer를 생성하는 재시작 루프는 두 인스턴스가 서로를 반복해서 fence하는 장애를 만든다. [초기화와 예외 계약](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java)

## 배포와 확장

다음은 운영 설계 예시이며 Kafka가 자동 생성하는 이름 규칙은 아니다.

| 배포 방식 | ID 예시 | 검토 사항 |
|---|---|---|
| 고정 worker slot | `billing-prod-worker-0` | 재시작 후 같은 slot ID 재사용, 같은 slot의 중복 기동 통제 |
| 인스턴스별 producer pool | `billing-prod-node-a-0` | 인스턴스 prefix와 pool suffix 모두 충돌 방지 |
| 매 기동 새 UUID | `billing-prod-<uuid>` | 동시 충돌은 줄지만 이전 ID의 미완료 작업을 새 초기화가 즉시 해소하지 못함 |
| 개발·운영 공용 Kafka | 환경명을 포함한 ID | 토픽 이름이 달라도 ID namespace가 충돌할 수 있음 |

고정 ID는 재시작 복구에 유리하지만 rolling 배포 중 같은 slot의 구·신 인스턴스가 겹치면 의도적인 fencing이 발생한다. 배포가 이 동작을 허용하는지와 오래된 인스턴스가 종료되는지를 함께 확인한다. Spring producer pool의 prefix·suffix 정책은 [Spring 트랜잭션](spring-kafka-transactions)과 연결된다.

## ID 만료와 트랜잭션 시간 제한

`transactional.id.expiration.ms`는 장시간 업데이트되지 않은 트랜잭션 ID 상태를 코디네이터가 만료시키는 설정이다. `transaction.timeout.ms`는 하나의 진행 중 트랜잭션을 관리하는 시간 제한이다. 둘은 같은 타이머가 아니다.

오랫동안 사용하지 않은 producer를 pool에서 재사용하는 시스템은 ID 만료보다 짧은 producer 교체 정책을 검토한다. 만료를 해결한다며 모든 트랜잭션의 timeout을 늘려도 idle producer 수명 문제는 해결되지 않는다. 반대로 트랜잭션 timeout을 늘리면 실패한 producer가 남긴 미완료 데이터의 가시성 지연이 길어질 수 있다. [브로커 설정](https://kafka.apache.org/41/configuration/broker-configs/), [Producer 설정](https://kafka.apache.org/41/configuration/producer-configs/)

## Epoch의 버전 차이

Kafka 4.1에서 새 프로토콜이 활성화된 4.0 이상 producer는 트랜잭션마다 epoch를 증가시킨다. 따라서 운영 조회에서 epoch가 바뀌었다고 모두 인스턴스 충돌이나 재시작으로 판정하면 안 된다. client 버전, 서버 feature 수준, fencing 예외 발생 여부를 함께 확인한다. [트랜잭션 프로토콜](https://kafka.apache.org/41/operations/transaction-protocol/)

## 보장 밖의 중복

새로운 업무 요청으로 같은 주문을 두 번 처리하고 두 트랜잭션 모두 정상 커밋했다면 fencing은 이를 중복 업무로 알 수 없다. 입력 오프셋을 포함한 Kafka 처리 원자성, 주문 ID 기반 업무 멱등성, 외부 결제 API의 idempotency key를 각각 설계해야 한다. Producer ID나 CloudEvents ID를 만들었다는 사실만으로 외부 부수 효과가 한 번으로 제한되지는 않는다.

## 연결 문서

- [코디네이터와 프로토콜](transaction-internals)
- [모니터링과 운영 조회](transaction-monitoring)
- [CloudEvents의 신뢰성](cloudevents-reliability)
