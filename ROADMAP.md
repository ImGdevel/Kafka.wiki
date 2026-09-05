# Kafka 문서 로드맵

현재 저장소 실습 문서를 어떤 축으로 관리할지 정리한 메모다.

<br />

## 문서 구조

- [전체 문서 인덱스](README)
- [문서 구조와 인덱스 기준](wiki-structure)

## 우선 보강 대상

1. Consumer Lag 문서에 운영 임계치 예시를 환경별로 추가
2. Connect 문서에 실패 복구 기준(FAILED 상태 처리)을 추가
3. Redis Streams 비교 문서에 PEL 점검 명령 실습을 추가

<br />

## 문서 업데이트 기준

1. 코드 변경이 생기면 관련 위키 문서 링크를 먼저 수정한다.
2. 설정값 설명은 설정명 그대로 두고, 괄호로 의미를 보완한다.
3. 외부 근거를 사용한 문장은 문서 마지막 Reference에 실제 확인한 링크만 남긴다.
4. 다이어그램이 필요할 때만 Mermaid를 사용한다.

## Operation·Transaction / CloudEvents 정리 계획

- 확인일: 2026-09-06
- Operation·Transaction: `KafkaOperations`의 전송 계약과 Kafka 트랜잭션의 확정 범위를 정리한다. 클러스터 운영과 API를 구분하고, 기존 Spring Kafka 트랜잭션 문서에 연결한다.
- CloudEvents: 이벤트 속성, Kafka binding의 binary·structured 표현, Java SDK 사용과 전달 보장의 경계를 정리한다.
- 조사: 기존 Wiki → Context7 문서 탐색 → 공식 Reference·명세 → 버전을 고정한 구현 소스 순으로 확인한다. 관련 설계 해석은 명세의 보장과 구분한다.
- 작성: Wiki 루트에 주제별 페이지를 두고, 기준 버전·입력·처리 결과·제약·근거 링크를 남긴다.
- 검증: API와 설정의 버전 일치, 예제의 전제, 내부 링크, Markdown과 Mermaid 구조를 확인한다. 실행하지 않은 예제를 실행 결과로 표기하지 않는다.
- 반영: 주제별 검토와 커밋 후 공통 인덱스를 연결하고 Wiki 원격 기본 브랜치에 푸시한다.
- 작성 결과: [Kafka Operations](kafka-operations), [Kafka 트랜잭션](kafka-transactions), [Kafka CloudEvents](kafka-cloudevents).
- 검증 결과: 새 페이지 내부 링크와 코드 블록 구조 확인. CloudEvents 예제는 JDK 24.0.2와 SDK 4.0.1로 컴파일·binary/structured 왕복 검증 통과. 브로커 통합 실험은 수행하지 않았다.

<br />

## 빠른 진입 링크

- [Home](Home)
- [README](README)
- [GitHub Wiki](https://github.com/ImGdevel/Kafka/wiki)

## 2026-09-06 탐색 구조 정리

- Home을 네 영역으로 정리하고 사이드바 분류 순서를 맞췄다.
- Kafka·Spring Kafka·책·알림 시스템을 주제별 인덱스로 연결했다.
- 책 페이지를 루트로 옮기고 장별 목차와 실습에 고유 slug를 부여했다.
- 기존 절 페이지 이름과 본문을 유지하고 폴더 상대 링크를 Wiki slug로 바꿨다.

## 2026-09-06 CloudEvents 확장

- 단일 소개를 [주제별 문서 인덱스](kafka-cloudevents)로 확장했다.
- 속성·포맷·Kafka·SDK·Spring·HTTP·확장·필터·스키마·복구·운영·외부 연동을 분리했다.
- [검증 실습](cloudevents-labs)에 SDK 성공·실패 17개 검사와 HTTP/Kafka 왕복 결과를 기록했다.

## 2026-09-06 Kafka 트랜잭션 확장

- [트랜잭션 목차](kafka-transactions)를 보장·내부 동작·API·Spring·외부 시스템·운영으로 분리했다.
- 기존 개요는 [시작 흐름](transaction-quickstart)에 유지하고 상세 문서 16개를 연결했다.
- [브로커 실습](transaction-labs)에서 Kafka 4.1.2로 commit/abort, LSO, 오프셋, fencing 13개 항목을 실행했다.
- CloudEvents의 완료된 확장 계획 페이지와 연결 링크를 제거했다.
