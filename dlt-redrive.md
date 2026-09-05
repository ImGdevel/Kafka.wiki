# DLT 선별 재투입

상위 문서: [DLT 복구 운영](dlt-recovery)

## 대상 고정

DLT 전체를 원본 토픽에 다시 보내면 원인이 해결되지 않은 이벤트와 이미 처리한 업무까지 반복할 수 있다. 실행 전에 대상 범위를 고정한 manifest를 만든다. 아래 항목은 애플리케이션 설계 예다.

| 항목 | 예 | 목적 |
| --- | --- | --- |
| 실행 ID | recovery-20260906-01 | 재투입 작업 식별 |
| 원본 위치 | topic, partition, offset | 입력 추적 |
| DLT 위치 | DLT topic, partition, offset | 이번에 읽을 정확한 레코드 |
| 업무 ID | event ID, order ID | 중복과 현재 상태 확인 |
| 선택 조건 | 오류 유형, 배포 버전, 발생 기간 | 해결된 오류만 선별 |
| 상한 위치 | 파티션별 종료 offset | 실행 중 새로 들어오는 DLT와 분리 |
| 대상 | 원본 또는 전용 복구 토픽 | 처리 경로 고정 |

Kafka offset은 파티션별 위치다. 토픽 전체에 단일 시작·종료 번호를 사용할 수 없다. 이벤트 시각과 DLT에 들어온 시각도 구분한다. 과거에 생성된 이벤트가 오늘 실패할 수 있다.

## 실행 상태

```mermaid
flowchart LR
    A[대상 고정] --> B[업무 상태 검증]
    B --> C[재투입 대기]
    C --> D[전송 확인]
    D --> E[업무 완료 확인]
    B --> F[격리 또는 폐기 결정]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    class A,B,C,D,E,F primary
```

상태 저장소에는 실행 ID, 대상 레코드, 마지막 시도, 전송 결과, 업무 결과를 기록한다. “전송 확인”을 “업무 완료”로 변경하는 근거는 소비자의 완료 이벤트나 업무 DB 확인이어야 한다. 네트워크 timeout으로 결과를 모르면 성공·실패로 임의 확정하지 않고 불명 상태를 둔다.

## Checkpoint와 원자성

DLT에서 읽어 같은 Kafka 클러스터의 복구 토픽에 보내는 경우 출력과 DLT 소비 그룹 offset을 Kafka 트랜잭션으로 묶을 수 있다. 이는 전달 진행과 출력의 결합이며 외부 감사 DB나 최종 업무 완료까지 원자적으로 묶지 않는다. [입력 오프셋과 EOS](transaction-offsets)

DB에 진행 상태를 저장하는 별도 작업은 Kafka 전송 성공 후 DB 저장 실패 시 중복 발행될 수 있다. 따라서 실행을 재개해도 같은 이벤트를 판별할 수 있어야 한다. 메모리의 성공 목록만으로 재시작을 처리하지 않는다.

선별되지 않은 입력의 offset도 주의한다. 그룹 offset은 레코드별 완료 flag가 아니라 파티션의 다음 위치다. 처리하지 않을 입력을 건너뛰려면 제외 이유와 추후 처리 경로를 먼저 보존한다.

## 재투입 경로

| 경로 | 장점 | 확인 |
| --- | --- | --- |
| 원본 토픽 | 기존 소비 흐름 재사용 | 정상 트래픽과 혼합, 같은 오류로 DLT 재진입 |
| 전용 복구 토픽 | 별도 속도·권한·소비자 | 원본 처리 로직과 차이, 키·순서 |
| 직접 업무 API | 명시적 복구 기능 활용 | Kafka와 외부 API의 중복·결과 불명 |

전용 복구 토픽은 원본 파티션의 과거 위치에 이벤트를 삽입하지 않는다. 원본 event ID는 유지하고 recoveryRunId와 시도 횟수는 별도 운영 metadata로 관리한다.

## 실행 절차

1. 오류 수정과 재처리 가능한 버전을 확인한다.
2. 대상 목록과 파티션별 상한을 저장한다.
3. 업무 상태를 검사하고 소량으로 시작한다.
4. 최종 업무 성공률과 정상 트래픽 지연을 확인하며 속도를 조정한다.
5. 반복 실패는 자동 순환시키지 않고 격리한다.
6. 성공·불명·제외·미처리 수를 대상 총수와 대조한다.

중지는 새 작업 투입을 멈추는 것과 진행 중 전송을 강제 종료하는 것을 구분한다. checkpoint와 결과 불명 상태를 남긴 뒤 재개한다.

## 검증

후속 [실행 실습](dlt-recovery-labs)에서 출력·offset 추가 후 commit 전 종료와 commit 성공 직후 종료를 재현했다. 대상 상한, Kafka 결과와 재개 위치를 확인했다. 전송 전 종료, 별도 DB checkpoint, 최종 외부 업무 효과는 이 실습 범위 밖이다.

근거: [KafkaConsumer 위치와 커밋](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html), [KafkaProducer 트랜잭션](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html). Manifest와 상태 모델은 이 API의 실패 경계를 바탕으로 한 설계 제안이다.
