# 트랜잭션 설정과 용량

상위 문서: [Kafka 트랜잭션](kafka-transactions)
기준: Apache Kafka 4.1.2 · 확인: 2026-09-06

## Producer 조건

| 설정 | 역할 | 점검 |
| --- | --- | --- |
| transactional.id | 트랜잭션 활성화와 소유자 식별 | 동시에 실행되는 Producer 간 충돌 방지 |
| enable.idempotence | 재시도 중복 방지 | 명시 true이면 충돌 설정을 오류로 확인 |
| acks | 복제 확인 조건 | 멱등성은 all 요구 |
| retries | 내부 재시도 | 멱등성은 0보다 커야 함 |
| max.in.flight.requests.per.connection | 연결당 미확인 요청 수 | 멱등성은 5 이하 |
| delivery.timeout.ms | 레코드 전송 완료 제한 | 배치 대기·재시도까지 포함 |
| max.block.ms | 주요 blocking API의 대기 제한 | 트랜잭션 전체 수명과 다름 |
| transaction.timeout.ms | coordinator가 허용할 트랜잭션 시간 | broker 최대값 이내 |

멱등성은 호환되는 기본 설정에서 활성화되지만, 명시하지 않은 상태에서 충돌 설정을 넣으면 꺼질 수 있다. transactional.id를 사용하면서 멱등성을 끄는 구성은 허용되지 않는다. 설정 파일의 선언만 보지 말고 실제로 적용된 클라이언트 설정과 초기화 오류를 확인한다.

## 서로 다른 시간 제한

| 제한 | 초과의 의미 | 대응 |
| --- | --- | --- |
| delivery.timeout.ms | 레코드 전송 성공을 얻지 못함 | 트랜잭션 상태와 전송 실패 분류 |
| max.block.ms | 호출자가 제한 시간 안에 완료 응답을 얻지 못함 | commit/abort 결과 불명 처리 |
| transaction.timeout.ms | 서버 관점의 진행 시간 초과 | 처리량·외부 호출·배치 크기 조정 |
| max.poll.interval.ms | 입력 Consumer가 poll 간격을 초과 | 그룹 소유권과 리밸런스 확인 |

begin 호출 직후부터 로컬에서 단순한 stopwatch 하나가 돈다고 가정하지 않는다. 서버가 트랜잭션 참여를 인지하는 시점과 API의 로컬 상태 전환은 다르다. 실행 시간 측정은 업무 구간과 브로커의 열린 트랜잭션 구간을 함께 남긴다.

## 운영 내구성

트랜잭션 상태는 내부 토픽에 저장한다. 4.1의 transaction.state.log.replication.factor 기본값은 3, transaction.state.log.min.isr 기본값은 2다. 입력 그룹 오프셋을 함께 사용하면 __consumer_offsets 가용성도 필요하다.

업무 토픽도 별도의 replication factor와 min.insync.replicas를 가진다. 내부 상태 토픽만 복제했다고 업무 데이터 내구성이 같아지지 않는다. ISR 부족 상황에서 쓰기 실패를 허용할지, 복제 조건을 낮출지는 데이터 보호 정책과 연결한다.

단일 브로커 실습은 내부 토픽 복제 계수와 최소 ISR을 1로 낮춘다. 이는 기능 재현용 설정이며 브로커 손실을 견디는 운영 구성이 아니다.

## 처리량과 지연

작은 트랜잭션은 결과 공개가 빠르지만 완료 요청과 마커의 비중이 커진다. 큰 트랜잭션은 비용을 분산하지만 중단 시 재처리량과 LSO 대기 시간이 커진다.

| 조정 | 기대 효과 | 함께 측정할 비용 |
| --- | --- | --- |
| poll 배치 축소 | 짧은 처리 단위 | commit 빈도 증가 |
| 트랜잭션당 출력 증가 | 완료 비용 분산 | 결과 가시성 지연·복구 범위 |
| Producer 병렬화 | 동시 처리 확대 | ID·연결·coordinator 부하 |
| 외부 호출을 처리 경로에 추가 | 업무 연동 | poll·transaction timeout 위험 |

오래 걸리는 HTTP 호출을 포함한 전체 업무를 한 트랜잭션으로 감싸기 전에 결과 공개 지연과 외부 부작용 복구를 확인한다.

## 보안

인증 성공과 트랜잭션 권한은 별개다. Producer는 대상 토픽과 transactional ID에 필요한 권한이 있어야 하고, 입력 오프셋을 함께 처리하는 경우 그룹 권한도 점검한다. prefix 기반 ID를 쓴다면 ACL 범위가 새 인스턴스의 ID까지 포함하는지 확인한다.

권한 거절을 transient timeout처럼 무한 재시도하지 않는다. 대상 리소스와 principal을 확인하고 필요한 범위의 권한을 수정한다.

## 근거

- [Producer 설정](https://kafka.apache.org/41/configuration/producer-configs/)
- [ProducerConfig 4.1.2 검증 구현](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java)
- [Broker 설정](https://kafka.apache.org/41/configuration/broker-configs/)
- [Consumer 설정](https://kafka.apache.org/41/configuration/consumer-configs/)
- [Kafka ACL](https://kafka.apache.org/41/security/authorization-and-acls/)
