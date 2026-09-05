# CloudEvents 재시도와 DLT

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CloudEvents 1.0.2, Java SDK 4.0.1, Spring Kafka 4.1.1 문서 · 확인일: 2026-09-06

공식 근거: [Primer](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md), [Spring 오류 처리](https://docs.spring.io/spring-kafka/reference/4.1/kafka/annotation-error-handling.html), [ErrorHandlingDeserializer](https://docs.spring.io/spring-kafka/reference/4.1/kafka/serdes.html)

> **복구 경로는 읽을 수 없는 바이트와 읽은 뒤 처리에 실패한 이벤트를 구분하고, 재전송의 식별자와 소비 위치를 관리한다.**

## 실패 위치

| 실패 | 예 | 복구 입력 |
| --- | --- | --- |
| Kafka 통신 | broker 연결·인증 실패 | 클라이언트 오류와 전송 상태 |
| CloudEvent 파싱 | 필수 속성 누락·미지원 format | raw bytes와 원래 headers |
| data 해석 | Order schema 불일치 | CloudEvent와 data |
| 업무 처리 | 외부 API timeout·상태 충돌 | 사건 ID와 처리 상태 |
| DLT 발행 | byte[]를 CloudEvent serializer에 전달 | DLT 전송 예외 |

필수 속성이 없는 바이트에 임의 id를 붙여 성공한 이벤트처럼 처리하면 원문과 복구 이력이 섞인다. 파싱 불가 자료는 원시 입력을 보관하고, 필요하면 별도의 오류 이벤트를 만들되 원문을 대신한다고 주장하지 않는다.

## Spring 오류 경로

```mermaid
flowchart TD
    A[Kafka record] --> B[ErrorHandlingDeserializer]
    B --> C[정상 CloudEvent]
    C --> D[Listener 업무 처리]
    B --> E[역직렬화 실패와 원시 바이트]
    E --> F[컨테이너 오류 처리기]
    D --> G[업무 처리 실패]
    G --> F
    F --> H[재시도 또는 DLT]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    class A,C,D,G,H primary
    class B,E,F accent
```

Record listener 기준으로 ErrorHandlingDeserializer가 실패 원인을 헤더에 남기면 컨테이너는 오류 처리기로 전달한다. 기본 경로에서 해당 레코드는 정상 listener에 전달되지 않는다. 배치 listener나 대체값 함수는 별도 처리 계약을 확인한다.

DeadLetterPublishingRecoverer는 역직렬화 실패 자료를 발행할 때 원시 byte[]를 복원한다. 그러므로 DLT template은 byte[]와 정상 객체를 모두 직렬화할 수 있어야 한다. [Spring Kafka 구성](cloudevents-spring-kafka)

## DLT 보관 항목

| 항목 | 목적 |
| --- | --- |
| 원래 topic·partition·offset | 입력 위치 추적 |
| 원시 key·value·필요한 headers | 동일 입력 재현 |
| 실패 종류·시각·처리 버전 | 원인 분류 |
| 파싱된 경우 source/id/type | 사건과 업무 이력 연결 |
| 재처리 결과와 횟수 | 무한 재시도·중복 통제 |

위 표는 설계 기준이다. 모든 항목이 CloudEvents 표준 필드로 자동 생성되지는 않는다. 예외 헤더에는 데이터나 시스템 정보가 포함될 수 있어 접근·보존 정책을 둔다.

## 재발행 헤더와 모드

정상 이벤트를 새로 serialize할 때 입력 ce_* 헤더를 그대로 복사하면 SDK 4.0.1에서 중복 헤더가 생긴다. 특히 binary 입력의 content-type을 남긴 채 structured로 바꾸면 중복 content-type 문제가 생길 수 있다.

원문 DLT는 bytes를 유지하고, 이벤트 재생성 경로는 CloudEvents 헤더를 새 serializer가 한 번 쓰도록 한다. topic·partition·offset 같은 Kafka 정보는 CloudEvent의 사건 ID를 대체하지 않는다.

## 중복 처리

동일 사건 재전송에는 같은 source/id를 유지할 수 있다. 하지만 그 조합이 자동 dedup 저장소는 아니다. DB 부작용을 막으려면 처리 이력의 유일성 제약과 업무 갱신을 같은 DB 트랜잭션에 묶는 등의 정책이 필요하다.

처리 전에 이력만 기록하고 업무 갱신이 실패하면 재시도에서 정상 업무가 누락될 수 있다. 반대로 업무 갱신 후 이력 기록 전에 실패하면 중복 부작용이 생길 수 있다. 이력과 업무 변경의 경계를 함께 설계한다.

## Kafka 트랜잭션

Kafka 출력과 입력 offset을 묶는 원자성은 Kafka의 기능이다. CloudEvents 속성은 이를 켜지 않는다. 외부 DB·이메일·HTTP 호출까지 Kafka 트랜잭션으로 되돌릴 수 없다.

Spring의 non-blocking retry와 container transaction도 지원 제약이 있다. CloudEvent payload를 쓴다고 그 제약이 달라지지 않는다. [Spring 트랜잭션](spring-kafka-transactions), [재시도 제약](spring-kafka-non-blocking-retries)

## 복구 검증

- 필수 헤더 제거 후 listener 이전 오류를 확인한다.
- data schema 실패와 일시적 업무 실패를 다르게 분류한다.
- 원문 bytes의 DLT 발행과 재생을 비교한다.
- 동일 source/id를 두 번 보내 업무 부작용을 확인한다.
- DLT publish 자체가 실패해도 입력을 잃지 않는지 확인한다.

SDK 파싱 실패와 헤더 중복은 [검증 실습](cloudevents-labs)에서 실행했다. DLT broker·Spring container 복구 시나리오는 이 작업에서 실행하지 않았다.
