# 읽기 격리와 LSO

상위 문서: [Kafka 트랜잭션](kafka-transactions)
기준: Apache Kafka 4.1.2 · 확인: 2026-09-06

## 두 격리 수준

| 로그 기록 | read uncommitted | read committed |
| --- | --- | --- |
| 커밋된 트랜잭션 | 반환 | 안정 경계 안에서 반환 |
| 중단된 트랜잭션 | 반환 가능 | 제외 |
| 진행 중 트랜잭션 | 반환 가능 | 완료까지 보류 |
| 비트랜잭션 기록 | 반환 | 앞선 열린 트랜잭션에 막힐 수 있음 |
| 트랜잭션 제어 레코드 | 일반 ConsumerRecord로 반환하지 않음 | 동일 |

기본값은 read_uncommitted다. 트랜잭션 Producer 설정만 바꾸고 하위 Consumer를 그대로 두면 실패한 출력도 처리할 수 있다.

```properties
isolation.level=read_committed
```

이 설정은 데이터 읽기의 격리를 바꾼다. 입력 오프셋과 출력을 묶으려면 별도로 [오프셋 트랜잭션](transaction-offsets)을 구성한다.

## LSO 경계

LSO는 아직 완료되지 않은 트랜잭션과 복제 상태를 고려한 안정 경계다. read committed 소비자는 이 경계 이전의 기록을 읽는다. 열린 트랜잭션이 없다면 경계는 high watermark까지 진행할 수 있다.

예를 들어 한 파티션에서 offset 100의 트랜잭션 T1이 열려 있고, 그 뒤 101에 비트랜잭션 기록이 저장되었다고 하자. 101이 복제되었어도 read committed는 100을 건너뛰어 먼저 반환하지 않는다. T1이 커밋 또는 중단되어야 경계가 이동한다.

중단이면 100의 기록은 제외되고 101의 비트랜잭션 기록은 반환된다. [실제 브로커 검사](transaction-labs)에서 이 상황을 재현했다.

## 순서와 다중 파티션

격리는 파티션의 offset 순서 안에서 작동한다. 여러 파티션에 참여한 트랜잭션의 커밋 결정은 함께 관리되지만, 마커 전파·fetch·poll 배치 크기가 달라 출력들이 한 번에 반환되지는 않는다.

토픽 A의 결과를 본 즉시 토픽 B의 소비자가 이미 업무 처리를 끝냈다고 판단할 수 없다. 다운스트림의 업무 완료를 함께 확인해야 하면 별도 집계 상태와 완료 조건이 필요하다.

## 끝 위치와 지연

read committed의 endOffsets와 seekToEnd는 LSO를 기준으로 한다. “끝까지 읽었다”가 물리적 로그 끝의 모든 기록을 읽었다는 뜻은 아니다.

| 관찰 | 가능한 원인 | 추가 확인 |
| --- | --- | --- |
| poll이 비는데 Producer 전송은 성공 | 열린 트랜잭션 | 트랜잭션 나이·완료 실패 |
| read uncommitted만 데이터가 보임 | 미완료 또는 중단 기록 | commit/abort 결과와 격리 설정 |
| 처리량 저하 없이 데이터가 지연 | LSO 정체 | 오래 열린 트랜잭션과 coordinator |
| offset 숫자에 간격 | 제어 레코드·중단 데이터 등 | 숫자 간격만으로 유실 판단 금지 |

Consumer가 보고하는 지연의 기준과 운영 도구가 사용하는 끝 위치를 구분한다. 지연이 작아도 LSO 뒤에 업무 데이터가 대기할 수 있다.

## 시간 범위

read committed는 DB의 repeatable read처럼 여러 poll을 하나의 읽기 트랜잭션으로 묶지 않는다. 애플리케이션이 읽는 동안 새 커밋은 계속 추가된다. 범위 조회의 스냅샷이나 여러 토픽의 동시 조회 시점이 필요하다면 별도 요구 사항으로 설계한다.

## 근거와 연결

- [Consumer 격리 설정](https://kafka.apache.org/41/configuration/consumer-configs/#isolation.level)
- [KafkaConsumer endOffsets 계약](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
- [로그 레코드 형식](https://kafka.apache.org/41/implementation/message-format/)
- [내부 프로토콜](transaction-internals)
- [관측과 진단](transaction-monitoring)
