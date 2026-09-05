# CloudEvents 개요와 기능 범위

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CloudEvents 1.0.2, CESQL 1.0.0 · 확인일: 2026-09-06

공식 근거: [문서 목록과 릴리스 상태](https://github.com/cloudevents/spec/blob/main/README.md), [Primer](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md)

> **CloudEvents는 서로 다른 생산자가 만든 이벤트를 공통 속성으로 식별하고, 여러 전송 방식에서 같은 의미로 읽게 한다.**

## 해결하는 문제

주문 서비스가 `eventName`, 결제 서비스가 `kind`, 외부 공급자가 `event_type`을 보내면 소비자는 이벤트 종류를 찾는 코드부터 각각 작성한다. CloudEvents를 적용하면 종류는 `type`, 발생 맥락은 `source`, 사건 식별자는 `id`라는 공통 계약으로 다룬다.

그 위에 라우터는 주문 데이터 구조를 몰라도 종류나 발생지로 분기할 수 있다. HTTP 입력을 Kafka로 중계하는 서비스도 사건 식별 정보를 동일하게 유지할 수 있다. 도메인 payload를 통일하는 작업은 별도다.

## 계층

| 계층 | 정하는 것 | 예 |
| --- | --- | --- |
| 코어 | 이벤트 속성과 타입 | id, source, type, subject |
| 확장 속성 | 특정 용도의 추가 문맥 | partitionkey, traceparent |
| 이벤트 포맷 | 이벤트 전체의 직렬화 표현 | JSON, Protobuf |
| 프로토콜 binding | 전송 메시지에 배치하는 규칙 | Kafka headers/value, HTTP headers/body |
| SDK | 위 규칙을 코드로 구현 | builder, serializer, message reader |
| 플랫폼·애플리케이션 | 구독, 전달, 복구, 업무 처리 | Knative, Kafka consumer, Outbox |

`data`가 Protobuf라는 사실과 이벤트 전체가 Protobuf event format이라는 사실은 다르다. Kafka binary mode의 value에 Protobuf data를 넣을 수 있고, structured JSON의 내부에 바이너리 data를 넣을 수도 있다. [데이터와 포맷](cloudevents-formats)

## 기능과 구현 책임

| 원하는 작업 | CloudEvents로 가능한 부분 | 추가로 필요한 것 |
| --- | --- | --- |
| 이기종 이벤트 수신 | 공통 속성과 SDK 파싱 | 도메인별 data 해석 |
| HTTP → Kafka 중계 | 같은 이벤트를 다른 binding으로 쓰기 | 인증, 목적지, 재시도, 응답 정책 |
| 종류·테넌트별 분기 | type·확장 속성 기반 조건 | 라우터 또는 필터 엔진 |
| 재전송 중복 판단 | source/id 비교 기준 | 중복 기록 저장과 원자적 처리 |
| 추적 연결 | trace context 속성 전달 | 계측과 tracing backend |
| 큰 데이터 참조 | dataref 확장 모델 | 객체 저장소, 접근권한, 보존 정책 |
| 스키마 변경 안내 | type와 dataschema 식별 | 호환성 검사와 소비자 전환 |
| Kafka EOS | 이벤트를 Kafka 출력으로 사용 | Kafka 트랜잭션과 offset 관리 |

## 정식 명세와 초안

확인일의 공식 목록에서 코어·Kafka/HTTP binding·JSON/Protobuf 포맷은 1.0.2, CESQL은 별도 1.0.0 릴리스다. **Subscriptions는 Working Draft**다. Registry와 Pagination 문서는 xRegistry 저장소로 분리되어 있다.

확장 속성 목록에 등재되었다고 코어의 필수 기능이 되지는 않는다. Java SDK가 XML 또는 Avro Compact 모듈을 제공해도 해당 포맷의 표준화 상태까지 같아지는 것은 아니다. 실제 채택 시 명세 상태와 사용 언어 SDK의 지원을 각각 확인한다.

출처: [공식 문서 상태표](https://github.com/cloudevents/spec/blob/main/README.md), [Java SDK 기능표](https://cloudevents.github.io/sdk-java/).

## 주문 이벤트 설계 예

`type=com.example.order.created.v1`, `source=urn:example:orders`, `subject=orders/42`로 사건을 표현한다. Kafka key는 `order-42`로 따로 결정한다. 결제 완료는 다른 사건이므로 다른 id를 쓴다.

중계 서비스가 전송 프로토콜만 바꾼다면 같은 사건의 source/id를 유지하는 정책이 적합하다. 주문 생성에서 알림 요청이라는 새 사건을 만들면 새 id와 type을 부여하고 필요하면 상관관계 확장을 추가한다. 이는 명세의 사건 식별 모델을 적용한 설계 예다.

관련 문서: [속성과 식별](cloudevents-attributes), [외부 시스템 연동](cloudevents-ecosystem), [재시도와 DLT](cloudevents-reliability).
