# CloudEvents 속성과 이벤트 식별

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CloudEvents 1.0.2 · 확인일: 2026-09-06

공식 근거: [코어 명세](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md), [Primer의 이벤트 모델](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/primer.md)

> **생산자는 발생한 사건마다 식별자와 문맥을 부여하고, 소비자는 공통 속성으로 사건을 분류한다.**

## 필수 속성

| 속성 | 계약 | 설계 예 |
| --- | --- | --- |
| `id` | source 범위에서 서로 다른 사건을 구분하는 비어 있지 않은 문자열 | evt-42 |
| `source` | 사건 발생 맥락인 URI-reference; 절대 URI 권장 | urn:example:orders |
| `specversion` | 이 명세 계열의 wire 값은 1.0 | 1.0 |
| `type` | 비어 있지 않은 사건 종류; 역방향 DNS 이름 권장 | com.example.order.created.v1 |

명세 문서의 패치 버전 1.0.2를 `specversion` 값으로 보내지 않는다. source는 Kafka 토픽이나 실행 중인 pod 주소로 자동 결정되지 않는다. 여러 생산자가 하나의 source를 공유한다면 id 충돌 방지 방식도 공유해야 한다.

## 선택 속성

| 속성 | 역할 | 주의점 |
| --- | --- | --- |
| `subject` | source 안에서 사건의 대상 식별 | 주문 번호 등; Kafka key와 독립 |
| `time` | 발생 시각, RFC 3339 | Kafka record timestamp·소비 시각과 별도 |
| `datacontenttype` | data의 media type | 이벤트 envelope의 format과 구분 |
| `dataschema` | data가 따르는 스키마 URI | 자동 다운로드나 검증 명령이 아님 |

사건 발생 시각을 알 수 없어 대체 시각을 사용하는 경우 같은 source의 생산자들은 일관된 규칙을 사용한다. 필드가 선택이라는 것은 소비자가 반드시 존재한다고 가정할 수 없다는 뜻이다.

## source·subject·id·key 비교

| 사건 | source | subject | id | Kafka key |
| --- | --- | --- | --- | --- |
| 주문 42 생성 | urn:example:orders | orders/42 | evt-42 | order-42 |
| 같은 사건 재전송 | urn:example:orders | orders/42 | evt-42 | order-42 |
| 주문 42 취소 | urn:example:orders | orders/42 | evt-43 | order-42 |
| 결제 서비스의 별도 사건 | urn:example:payments | payments/7 | evt-42 | order-42 |

마지막 행은 source가 달라 같은 id를 써도 앞 사건과 다른 식별 조합이다. **중복 판정 키를 id 하나로만 만들면 source 간 충돌이 생길 수 있다.** 위 표의 Kafka key는 업무 순서를 위한 선택이며 표준이 강제하지 않는다.

## 타입과 이름

속성 이름은 소문자 영문과 숫자로 구성한다. 20자 이하는 권장 길이이며 임의의 엄격한 최대 길이로 해석하지 않는다. `tenant-id`나 `trace_parent`를 확장 이름으로 쓰지 않는다.

코어 타입 체계에는 Boolean, 32비트 Integer, String, Binary, URI, URI-reference, Timestamp가 있다. 임의의 객체나 배열을 확장 속성으로 넣는 대신 data에 두거나 명시적 계약을 설계한다. Binary와 Timestamp가 HTTP/Kafka 헤더에서 표현될 때는 binding의 문자열 변환 규칙이 적용된다.

## 수신 검증 단계

1. 전송 형식을 식별하고 필수 속성을 복원한다.
2. 속성 이름·타입·필수값을 검사한다.
3. 허용한 source/type 조합인지 확인한다.
4. 해당 type의 data 스키마를 검사한다.
5. 업무 상태와 중복 처리 정책을 적용한다.

1~2는 명세·SDK 영역이고 3~5는 애플리케이션 계약이다. builder가 객체를 만들었다는 사실만으로 생산자의 신뢰성이나 업무 유효성이 검증되지 않는다.

## 실행 사례

[검증 실습](cloudevents-labs)에서 id 없이 만든 이벤트는 SDK 4.0.1 builder가 거부했다. binary·structured 왕복에서는 source/id, tenantid 확장, data를 함께 비교했다. SDK 한 버전의 결과를 모든 언어 구현의 검증 수준으로 일반화하지 않는다.

관련 문서: [확장 속성과 추적](cloudevents-extensions), [스키마 변경](cloudevents-schema-evolution).
