# Debezium CDC와 복구

상위 문서: [이벤트 형식과 연동](kafka-integrations-index)

범위: Debezium PostgreSQL connector의 공식 stable 문서, 확인 2026-09-06. stable 링크는 갱신되므로 실제 배포에서는 connector·PostgreSQL 버전을 고정한다. MySQL binlog 복구와 PostgreSQL WAL 복구에 같은 설정을 적용하지 않는다.

## 세 가지 위치

| 위치 | 의미 | 혼동하지 않을 대상 |
| --- | --- | --- |
| DB WAL의 LSN | DB 변경 로그의 위치 | Kafka topic offset |
| Connect source offset | connector가 재개할 원본 진행 정보 | 최종 소비자의 업무 완료 |
| Kafka group offset | downstream 소비 진행 | DB 로그 보존 상태 |

DB 변경이 Kafka에 도착한 것과 소비자가 업무를 완료한 것은 다른 단계다. [Kafka Connect 입문](kafka-connect-intro)과 [Outbox](transaction-database-outbox)는 기존 문서에 둔다.

## 초기 Snapshot

처음 시작할 때 WAL에 전체 과거 데이터가 남아 있지 않을 수 있으므로 기존 행의 일관된 기준 상태를 읽고 이후 로그 변경과 연결한다. Snapshot의 read 이벤트를 신규 업무 생성과 동일하게 해석할지 소비 정책에서 정한다.

초기 스냅샷은 DB 전체의 모든 과거 사건을 복원하지 않는다. 현재 남은 행을 읽는 것으로 삭제된 이력이나 당시의 도메인 이벤트를 재구성할 수는 없다.

스냅샷 중 종료한 경우의 재시작 동작은 snapshot mode와 connector 버전에 따라 확인한다. 실패했다고 source offset과 replication slot을 임의로 지우는 절차를 기본 복구로 사용하지 않는다.

## 증분 Snapshot

증분 snapshot은 테이블을 작은 chunk로 나눠 읽고 로그 스트리밍과 조정한다. 진행 중 변경과 스냅샷 행의 충돌 처리는 connector가 제공하는 snapshot window 알고리즘을 따른다.

| 항목 | 결정 |
| --- | --- |
| 대상 | 전체 또는 선택 테이블 |
| 시작 | 해당 버전이 지원하는 signaling 채널 |
| chunk 크기 | 메모리·DB 부하·완료 시간 균형 |
| 진행 | 중단·재개 상태와 완료 신호 |
| downstream | read 이벤트의 upsert·중복 처리 정책 |

현재 상태를 보충하는 snapshot을 누락된 과거 변경 로그와 동일하게 취급하지 않는다. 재집계나 감사 이력 요구는 snapshot으로 충족되지 않을 수 있다.

## Replication Slot과 WAL

PostgreSQL slot은 소비에 필요한 WAL 보존과 연결된다. connector가 오래 멈추면 필요한 WAL이 쌓여 DB 디스크를 압박할 수 있다. 반대로 보존 제한으로 필요한 구간을 잃으면 저장된 offset만 있어도 연속 재개가 불가능할 수 있다.

모니터링에서 restart_lsn, confirmed_flush_lsn, 남은 디스크와 slot 상태를 함께 본다. 서로 다른 LSN의 차이가 모두 Kafka consumer lag를 뜻하는 것은 아니다. 저활동 DB의 진행과 heartbeat 설정도 실제 환경에 맞춰 확인한다.

## 복구 판단

| 상태 | 대응 방향 |
| --- | --- |
| connector만 종료, slot·WAL 유효 | 보존된 source offset에서 재개 검증 |
| Kafka 장애로 송신 지연 | DB WAL 증가와 저장 공간 감시 |
| 필요한 WAL 유실 | 실패 구간 판단 후 재스냅샷·대조 계획 |
| source offset 유실 | slot 상태만으로 임의 최신 위치 재개 금지 |
| DB primary 교체 | 서버 버전·slot failover 지원·실제 slot 동기화 확인 |

Primary 교체 후의 slot 연속성은 PostgreSQL와 Debezium 버전 및 구성을 따른다. 모든 환경에 “snapshot always로 재시작”을 적용하면 과거 이력 유실 여부를 가리고 대량 read 이벤트를 만들 수 있다.

복구 계획은 멈춘 구간, 보존된 원본, 현재 테이블과 Kafka 결과의 차이, 중복 허용 범위를 기록한다. 필요한 WAL을 잃었다면 “현재 상태 복원”과 “모든 변경 사건 복원” 중 무엇을 달성했는지 명시한다.

## 삭제와 이벤트 변환

Delete 이벤트와 뒤따를 수 있는 tombstone은 목적이 다르다. SMT로 envelope를 평탄화하면 before/after와 원본 metadata가 어떻게 남는지 확인한다. 복구용 원문이 필요하면 변환 이전 데이터의 보존 정책도 정한다.

Outbox Event Router는 업무 발행 의도를 이벤트로 변환하는 별도 패턴이다. 일반 테이블 CDC를 도메인 이벤트와 동일하게 명명하기 전에 업무 의미를 검토한다.

## 검증 시나리오

1. 기존 행이 있는 상태에서 최초 snapshot과 이후 변경을 연결한다.
2. 동일 행을 snapshot 도중 수정하고 최종 상태를 비교한다.
3. connector만 재시작하고 중복·누락과 source offset을 확인한다.
4. Kafka를 중단하고 WAL 증가 및 회복을 관측한다.
5. 별도 폐기 가능한 DB에서 WAL 유실·primary 교체를 시험한다.

이 문서는 공식 동작과 복구 절차를 정리한 것이며 DB·connector를 실행하거나 slot을 변경하지 않았다.

근거: [PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), [Debezium signaling](https://debezium.io/documentation/reference/stable/configuration/signalling.html), [PostgreSQL replication slots](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html).
