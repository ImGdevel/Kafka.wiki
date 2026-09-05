# DLT 헤더와 보존 정책

상위 문서: [DLT 복구 운영](dlt-recovery)

기준: Spring Kafka 4.1.1과 운영 설계 예 · 확인: 2026-09-06.

## 헤더 누적

재발행마다 원본 위치와 예외 stack trace를 추가하면 payload가 같아도 전체 레코드 크기가 증가한다. 크기 제한을 넘으면 DLT로 보내는 과정 자체가 실패할 수 있다.

| 설정 | 역할 |
| --- | --- |
| appendOriginalHeaders | 기존 원본 정보에 새 원본 정보를 계속 추가할지 |
| stripPreviousExceptionHeaders | 이전 예외 헤더를 제거할지 |
| excludeHeaders | 특정 표준 헤더를 추가 대상에서 제외 |

일반 recoverer의 기본값과 RetryableTopic이 만드는 recoverer의 설정을 동일하게 가정하지 않는다. 기존 [Retry 사용자 정의](spring-kafka-retrytopic-customization)와 연결해 실제 생성 경로를 확인한다.

운영 정책 예는 “최초 원본 위치 + 가장 최근 오류 + 별도 감사 이력”이다. 모든 stack trace를 메시지에 누적할 필요가 없다. 다만 헤더를 줄이면서 원문을 해석하는 schema 정보나 필수 CloudEvents 헤더까지 제거하지 않는다.

근거: [4.1.1 오류 처리 문서](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/annotation-error-handling.adoc), [4.1.1 Retry 헤더 정책](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/retrytopic/features.adoc).

## 보존 기간

| 데이터 | 함께 맞출 기간 |
| --- | --- |
| DLT 원문 | 최대 조사·복구 기간 |
| schema와 decoder | 과거 원문을 읽을 수 있는 기간 |
| 중복 판별 기록 | 가능한 replay 기간 |
| 외부 payload 객체 | DLT가 참조 가능한 기간 |
| 복구 감사 이력 | 완료 판단과 변경 추적 기간 |

DLT의 Kafka retention은 업무 처리 완료 여부를 알지 못한다. 미해결 이벤트도 정책에 따라 삭제될 수 있다. retention 만료 전에 별도 보관·처리 결정을 수행한다. compact 정책을 쓰면 같은 key의 이전 실패 기록이 사라질 수 있으므로 모든 실패 사건의 이력이 필요한지 먼저 정한다.

## 복구 지표

아래 명칭은 제안하는 업무 지표이며 Kafka 기본 metric 이름이 아니다.

| 지표 | 의미 |
| --- | --- |
| 미해결 건수 | 전송 완료가 아닌 업무 미완료 수 |
| 가장 오래된 미해결 시간 | 적체의 최대 나이 |
| 복구 성공률 | 선택된 대상 중 업무 완료 비율 |
| 반복 실패율 | 재투입 뒤 다시 실패한 비율 |
| 결과 불명 건수 | 외부·전송 결과를 확정하지 못한 수 |
| 복구 소요 시간 | 최초 실패부터 최종 결정까지 |
| 보존 만료 임박 건수 | 원문이 사라지기 전 조치할 대상 |

SLO는 오류 유형과 업무 중요도별로 정한다. 일괄적인 수치를 제시하기보다 예를 들어 결제 결과 불명과 만료 알림의 조사 우선순위를 다르게 둔다.

## 감사와 접근

실행자·실행 ID·선별 조건·코드 버전·대상·변경 이유·결과를 기록한다. 오류 헤더와 raw payload에 개인 정보나 내부 주소가 포함될 수 있으므로 원본 토픽보다 넓은 접근 권한을 주지 않는다. 데이터 수정 시 원본을 덮어쓰기보다 변환 이력을 연결한다.

## 검증

반복 재발행의 전체 크기, 필수 header 유지, retention 직전 미해결 대상, 별도 보관 원문의 복원 가능성을 검사한다. 이 문서의 보존·감사·SLO 정책은 제안이며 실제 운영 적용이나 재발행 시험은 수행하지 않았다.

추가 근거: [Kafka 토픽 보존 설정](https://kafka.apache.org/41/configuration/topic-configs/).
