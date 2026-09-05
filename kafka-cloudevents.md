# CloudEvents 문서 인덱스

상위 문서: [전체 문서 인덱스](README) / [이벤트 형식과 연동](kafka-integrations-index)

기준: CloudEvents 1.0.2, CESQL 1.0.0, Java SDK 예제 4.0.1 · 확인일: 2026-09-06

공식 문서: [명세 목록](https://github.com/cloudevents/spec/blob/main/README.md), [Java SDK](https://cloudevents.github.io/sdk-java/)

## 기능별 진입

| 하고 싶은 일 | 문서 | 확인할 내용 |
| --- | --- | --- |
| 전체 범위와 채택 판단 | [개요와 기능 범위](cloudevents-overview) | 명세·SDK·플랫폼의 역할 |
| 첫 이벤트를 읽고 쓰기 | [Kafka 시작 예제](cloudevents-quickstart) | binary·structured 기초 |
| ID·source·type 설계 | [속성과 이벤트 식별](cloudevents-attributes) | 필수값·타입·중복 식별 |
| JSON·바이너리 표현 선택 | [데이터와 이벤트 포맷](cloudevents-formats) | data_base64·batch·null |
| Kafka로 발행·중계 | [Kafka Binding](cloudevents-kafka-binding) | headers·key·partition·모드 |
| Java 객체와 DTO 처리 | [Java SDK](cloudevents-java-sdk) | builder·format provider·mapper |
| KafkaTemplate·listener 연결 | [Spring Kafka](cloudevents-spring-kafka) | serializer·파싱 오류·DLT |
| 웹 요청을 Kafka에 전달 | [HTTP 중계와 Spring Web](cloudevents-http-spring) | MVC·WebFlux·Message 변환 |
| 추적·분할·큰 data 처리 | [확장 속성과 분산 추적](cloudevents-extensions) | traceparent·partitionkey·dataref |
| 사건별 조건 분기 | [필터링과 CESQL](cloudevents-routing) | 문맥 조건식·지원 범위 |
| 기존 JSON과 새 계약 전환 | [스키마와 버전 변경](cloudevents-schema-evolution) | type·dataschema·replay |
| 오류·중복·재처리 처리 | [재시도와 DLT](cloudevents-reliability) | 원문 보관·헤더·offset |
| 운영 로그와 신뢰 경계 | [보안과 관측](cloudevents-security-observability) | 크기·정보 노출·지표 |
| CDC·이벤트 플랫폼 연결 | [외부 시스템 연동](cloudevents-ecosystem) | Debezium·Knative |
| 동작을 직접 재현 | [검증 실습](cloudevents-labs) | 성공·실패·HTTP 왕복 |

## 표준과 데이터

- [개요와 기능 범위](cloudevents-overview)
- [속성과 이벤트 식별](cloudevents-attributes)
- [데이터와 이벤트 포맷](cloudevents-formats)
- [확장 속성과 분산 추적](cloudevents-extensions)
- [스키마와 버전 변경](cloudevents-schema-evolution)

## Kafka와 Spring

- [Kafka 시작 예제](cloudevents-quickstart)
- [Kafka Binding](cloudevents-kafka-binding)
- [Java SDK](cloudevents-java-sdk)
- [Spring Kafka](cloudevents-spring-kafka)
- [HTTP 중계와 Spring Web](cloudevents-http-spring)

## 라우팅과 운영

- [필터링과 CESQL](cloudevents-routing)
- [재시도와 DLT](cloudevents-reliability)
- [보안과 관측](cloudevents-security-observability)
- [외부 시스템 연동](cloudevents-ecosystem)

## 계획과 검증

- [문서 확장 계획](cloudevents-plan)
- [검증 실습](cloudevents-labs)
- [Wiki 문서 구조](wiki-structure)

기준 버전은 각 페이지에 명시한다. 정식 명세·선택 확장·Working Draft·제품 기능을 구분하며, 브로커 없는 SDK 실행과 실제 Spring·플랫폼 통합 검증을 혼동하지 않는다.
