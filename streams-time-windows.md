# Streams 시간과 윈도우

상위 문서: [Kafka Streams 심화](kafka-streams-deep-dive)

## 시간 기준

| 시간 | 의미 | 함정 |
| --- | --- | --- |
| Event time | 사건이 발생한 시각 | 입력의 timestamp 품질에 의존 |
| Processing time | 애플리케이션이 처리하는 시각 | replay 속도에 따라 결과가 달라질 수 있음 |
| Stream time | 처리한 레코드 timestamp에 따라 전진하는 논리 시간 | 입력이 없으면 벽시계처럼 계속 흐르지 않음 |

Stream time은 모든 인스턴스가 공유하는 하나의 전역 시계가 아니다. TimestampExtractor와 입력 파티션 처리 순서, task별 진행을 함께 본다. 미래 timestamp 하나가 논리 시간을 크게 전진시키는 입력 품질 문제도 검사한다.

## 윈도우 선택

| 종류 | 특징 | 예 |
| --- | --- | --- |
| Tumbling | 겹치지 않는 고정 구간 | 분별 주문 수 |
| Hopping | 고정 크기와 이동 간격, 중첩 가능 | 최근 5분을 1분 간격 집계 |
| Sliding | 레코드 간 시간 차이에 따른 구간 | 가까운 시간의 사건 묶음 |
| Session | 비활동 간격으로 구분·병합 | 사용자 방문 세션 |

Sliding을 단순히 이동 간격이 작은 Hopping과 동일하게 구현하지 않는다. Session은 늦은 이벤트가 두 세션을 연결할 수 있어 결과 갱신 방식까지 고려한다.

## Grace와 종료

10:00–10:01 윈도우에 30초 grace를 둔다고 하자. 10:00:20 이벤트가 늦게 도착해도 해당 연산의 stream time이 종료 기준을 넘지 않았다면 반영될 수 있다. 벽시계가 10:01:30이라는 사실만으로 닫혔다고 판단하지 않는다.

Grace는 늦은 입력을 허용할 범위이고 retention은 상태를 유지할 기간이다. 상태를 오래 저장한다고 이미 닫힌 윈도우가 다시 열리는 것은 아니다. 닫힌 윈도우에 대한 입력 제외를 일반 Java 예외와 DLT 전송으로 자동 연결한다고 가정하지 않는다.

## 결과 공개

집계는 KTable의 갱신으로 여러 번 나갈 수 있다. 최종 결과만 필요한 요구와 중간 갱신을 허용하는 요구를 구분한다. Suppression 또는 연산이 제공하는 최종 결과 방식을 고를 때 buffer 크기·초과 정책·stream time 진행을 함께 확인한다.

데이터가 멈췄는데 결과도 나오지 않는다면 논리 시간에 의존하는 종료를 벽시계 스케줄로 오해하지 않았는지 확인한다. Processor API의 stream-time punctuation과 wall-clock punctuation도 다른 기준이다.

## 입력 기반 검증

| 입력 | 확인 |
| --- | --- |
| 같은 키, 같은 윈도우의 두 이벤트 | 예상 집계 |
| 종료 직전·직후 timestamp | 경계의 포함 여부 |
| grace 안의 역순 입력 | 집계 수정 |
| 종료 기준을 충분히 넘긴 뒤 과거 입력 | late 처리 |
| 새 입력 없이 wall clock만 전진 | 결과 공개 조건 |
| 잘못된 미래 timestamp | 후속 과거 데이터 영향 |

허용 오차를 맞추기 위해 임의 sleep에 의존하지 않고 이벤트 timestamp를 명시한다. 실제 결과는 선택한 API와 버전에 맞춰 검사해야 한다.

[시간과 조인 검증 실습](streams-time-join-labs)에서 4.1.2의 10초 윈도우·5초 grace를 실행했다. 9,999/10,000ms 윈도우 경계, stream time 15,000ms에서의 최종 결과, 종료 후 과거 입력 제외를 확인했다. 벽시계만 1일 전진시켰을 때는 최종 결과가 나오지 않았다.

근거: [Streams 핵심 시간 모델](https://kafka.apache.org/41/streams/core-concepts/), [윈도우 DSL](https://kafka.apache.org/41/streams/developer-guide/dsl-api/), [Processor 시간 콜백](https://kafka.apache.org/41/streams/developer-guide/processor-api/).
