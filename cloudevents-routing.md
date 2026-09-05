# CloudEvents 필터링과 CESQL

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

기준: CESQL 1.0.0, CloudEvents 1.0.2 · 확인일: 2026-09-06

공식 근거: [CloudEvents SQL 1.0.0](https://github.com/cloudevents/spec/blob/cesql@v1.0.0/cesql/spec.md), [명세 상태표](https://github.com/cloudevents/spec/blob/main/README.md)

> **필터는 이벤트 문맥을 조건식으로 검사하고, 실제 전달 대상과 재시도는 라우터가 결정한다.**

## 조건과 실행 위치

| 방법 | 검사 위치 | 필요한 구성 |
| --- | --- | --- |
| Java 조건문 | 수신 애플리케이션 | type·source·확장 접근 |
| Spring RecordFilterStrategy | listener 앞의 필터 단계 | 폐기·ack 정책 |
| CESQL | 이를 구현한 엔진·플랫폼 | parser/evaluator와 오류 정책 |
| Knative Trigger | Broker에서 구독자로 전달 | Knative 배포와 Trigger |

Kafka broker에 CloudEvents를 저장한다고 CESQL이 활성화되지 않는다. consumer group은 이벤트 종류 필터와 별개이며, 동일 토픽의 이벤트를 각각 다른 서비스가 읽을지 다른 토픽으로 라우팅할지는 설계 선택이다.

## 단순 분기

```java
boolean matches(CloudEvent event) {
    return "com.example.order.created.v1".equals(event.getType())
            && "tenant-a".equals(event.getExtension("tenantid"));
}
```

이 코드는 CESQL 구현이 아닌 Java predicate다. 속성을 envelope 바깥의 공통 문맥으로 둔 덕분에 Order DTO로 data를 변환하지 않고 분류할 수 있다. 신뢰하지 않은 tenantid를 인증된 tenant처럼 사용하지 않는다.

## CESQL 표현식

CESQL은 SQL WHERE 절과 유사한 표현 언어다. 저장 테이블에 SELECT를 실행하는 데이터베이스 언어가 아니다. 입력 이벤트를 변경하지 않고 Boolean·Integer·String 값과 오류 집합을 계산한다.

```sql
type = 'com.example.order.created.v1' AND tenantid = 'tenant-a'
```

```sql
source LIKE 'urn:example:%'
```

```sql
EXISTS subject
```

```sql
type IN ('com.example.order.created.v1', 'com.example.order.cancelled.v1')
```

예제는 CESQL 1.0.0 구문 검토를 한 조건식이며 엔진 실행 결과는 아니다.

## 지원과 제한

| 요구 | CESQL 1.0.0 |
| --- | --- |
| type·source 등 공통 속성 비교 | 지원 |
| 확장 속성의 조건 계산 | 지원 |
| 비교·논리·산술·문자열 함수 | 명세 범위에서 지원 |
| 속성 존재 검사 | EXISTS |
| data.order.amount 조회 | 표준 범위 밖 |
| 이벤트 필드 수정 | 지원하지 않음 |
| Kafka 토픽 생성·publish | 엔진 밖의 실행 책임 |

**CESQL은 data payload 탐색을 지원하지 않는다.** 금액을 조건으로 써야 한다면 애플리케이션이 data를 파싱하거나 다른 규칙 엔진을 사용한다. 라우팅용 요약을 확장에 추가한다면 payload와 불일치하지 않도록 생산자가 계약을 관리해야 한다.

## 누락 속성과 오류

없는 속성을 일반 비교식에서 참조하면 단순 SQL NULL 처리로 끝나는 것이 아니라 오류가 발생할 수 있다. 필터로 사용할 때 결과가 Boolean이 아니거나 오류가 있으면 이벤트를 통과시키지 않는다.

누락이 허용된 속성은 EXISTS와 명시적인 정책으로 다룬다. 단락 평가나 오류 제거를 임의로 가정하지 말고 선택한 엔진에서 누락·형변환·잘못된 조건식 테스트를 수행한다. 정상 false와 규칙 실행 실패는 지표에서도 구분한다.

## Spring 필터와 소비 위치

Spring의 listener 필터로 버린 레코드를 이후 같은 group이 반드시 다시 읽는다고 생각하면 안 된다. 필터링·ackDiscarded·offset commit 전략에 따라 소비 진행이 달라진다. 라우팅 실패를 이벤트 폐기로 처리할지 DLT로 보낼지 정한다.

근거: [Spring Kafka Filtering Messages](https://docs.spring.io/spring-kafka/reference/4.1/kafka/receiving-messages/filtering.html), [Wiki 필터링](spring-kafka-filtering-messages).

## 구독 API와의 관계

Subscriptions 명세는 확인일 기준 Working Draft다. CESQL 1.0.0이 릴리스되었다고 공통 구독 서버까지 SDK에 포함되는 것은 아니다. Knative Trigger도 플랫폼 API이며 CloudEvents 코어 API가 아니다.

관련 문서: [외부 연동](cloudevents-ecosystem), [속성과 식별](cloudevents-attributes), [재시도와 DLT](cloudevents-reliability).
