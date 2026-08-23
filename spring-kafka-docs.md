# SPRING KAFKA DOCS

Spring for Apache Kafka 공식 Reference 기반 학습 문서 인덱스.

- 기준 버전: Spring for Apache Kafka 4.1.1
- 기준일: 2026-08-23
- 공식 문서: [Spring for Apache Kafka Reference](https://docs.spring.io/spring-kafka/reference/)

## 범위

- [문서 작성 가이드](spring-kafka-doc-writing-guide)
- [Using Spring for Apache Kafka](spring-kafka-using-spring)
- [Receiving Messages](spring-kafka-receiving-messages)
- [Non-Blocking Retries](spring-kafka-non-blocking-retries)

## 작성 원칙

- 공식 문서의 동작과 제약을 먼저 기록한다.
- 저장소 구현과 연결되는 내용은 [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)에 별도 표기한다.
- Spring Kafka 버전 차이가 있는 항목은 적용 버전을 함께 남긴다.
- 예제는 재현 가능한 설정, 입력, 기대 결과를 포함한다.

## 진행 순서

1. `Using Spring for Apache Kafka`의 연결, 발행, 수신, 컨테이너, 오류 처리 흐름을 정리한다.
2. `Non-Blocking Retries`의 토픽 흐름, 설정, DLT 전략, 제약 사항을 정리한다.
3. 현재 저장소의 DLQ/DLT 구현과 문서 항목을 대조한다.
