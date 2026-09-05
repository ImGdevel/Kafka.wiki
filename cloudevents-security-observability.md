# CloudEvents 보안과 관측

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CloudEvents 1.0.2, Kafka binding 1.0.2 · 확인일: 2026-09-06

공식 근거: [명세 Privacy and Security와 Size Limits](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md), [Kafka binding 보안 범위](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/bindings/kafka-protocol-binding.md#15-security)

> **운영자는 공통 속성으로 사건을 추적하되, 그 속성을 인증 정보로 신뢰하거나 민감한 payload를 무제한 기록하지 않는다.**

## 문맥과 신뢰

type과 source는 발행자가 제시한 값이다. `source=urn:trusted:billing`이라는 문자열만으로 청구 시스템이 발행했다는 증명이 되지 않는다. Kafka ACL·인증된 주체·HTTP 인증과 허용한 source/type 정책을 연결한다.

tenantid도 라우팅 정보로는 쓸 수 있지만 외부 요청의 값을 그대로 권한 경계로 사용하지 않는다. 인증된 tenant와 이벤트 속성이 충돌할 때 거부하거나 격리하는 정책을 둔다. 이는 명세의 인증 기능이 아닌 애플리케이션 설계다.

## 데이터 노출

CloudEvents 문맥 속성은 중계자와 로그 수집기가 볼 수 있다. 명세는 민감 정보를 속성에 싣지 않도록 권고한다. source·subject에 이메일, 접근 토큰, 주민번호 등 민감한 식별값을 직접 넣지 않는다.

| 위치 | 기록 기준 예 |
| --- | --- |
| source/id/type | 사건 추적용; 민감 값 포함 여부 검사 |
| subject·자체 확장 | 허용 목록과 마스킹 |
| data | 기본 전문 로그 대신 필요 시 제한된 보관 |
| 오류·DLT headers | 접근 통제와 보존 기간 |
| dataref URI | 서명 토큰·내부 주소 노출 검토 |

TLS와 Kafka 인증은 전송 경계의 기능이다. payload 암호화가 필요하면 key 관리와 소비자 복호화 계약을 따로 정한다. Base64는 정보 노출을 막지 않는다.

## 크기

명세의 64KB 상호운용 규칙은 **CloudEvents 최대 크기가 64KB라는 뜻이 아니다.** 중계자는 해당 크기 이하를 전달해야 하고 소비자는 적어도 그 크기를 수용하도록 권고된다. 실제 서비스 제한은 별도다.

wire 크기에는 data뿐 아니라 속성·전송 메타데이터·포맷 오버헤드가 포함된다. Binary → structured JSON 중계에서 Base64와 envelope로 크기가 커질 수 있으므로 가장 불리한 전송 경로를 기준으로 판단한다. 큰 payload는 [dataref](cloudevents-extensions)와 객체 보존 정책을 검토한다.

## 관측 항목

다음은 CloudEvents 표준 지표명이 아닌 이 문서의 운영 제안이다.

| 지표·로그 | 확인 목적 |
| --- | --- |
| 파싱 실패 수와 실패 종류 | 형식 변경·헤더 유실·잘못된 생산자 |
| source/type별 수신량 | 생산 누락·예상치 못한 유입 |
| 업무 성공·재시도·DLT 수 | 전달과 업무 처리 분리 |
| 사건 time과 수신 시각 차이 | 이벤트 지연; 시계 오차도 고려 |
| source/id 중복 발생 | 응답 유실·replay·재전송 |
| 헤더 중복과 payload 크기 | 중계·serializer 문제 |
| Kafka topic/partition/offset | 브로커 위치와 사건 연결 |

id나 전체 subject를 metric label로 만들면 사건 수만큼 시계열이 늘어날 수 있다. 고유 식별자는 로그·trace에 두고 metric은 제한된 분류값을 사용한다.

## 장애 확인 순서

1. Kafka 원시 headers와 value의 형식부터 확인한다.
2. content-type과 ce_specversion이 의도한 mode에 맞는지 본다.
3. envelope 파싱과 data 파싱 오류를 분리한다.
4. 같은 source/id의 재처리 기록과 offset을 비교한다.
5. DLT serializer가 실제 실패 타입을 처리하는지 확인한다.
6. 이벤트 time, 전송 시각, 소비 시각을 혼동하지 않는다.

실제 trace 수집은 계측 환경에서 검증해야 한다. 확장 속성 왕복만으로 OpenTelemetry 연동 완료라고 판단하지 않는다.

관련 문서: [확장과 추적](cloudevents-extensions), [재시도와 DLT](cloudevents-reliability), [검증 실습](cloudevents-labs).
