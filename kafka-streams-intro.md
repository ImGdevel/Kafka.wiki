# Kafka Streams 입문

심화 문서: [시간·조인·상태 복구](kafka-streams-deep-dive)

Kafka Streams는 컨슈머 코드에서 직접 상태/윈도우/조인을 조립하지 않고, 토폴로지로 스트림 처리를 구성하는 라이브러리다.

현재 이 저장소에는 Streams 모듈이 기본 포함되어 있지 않다.
그래서 이 문서는 “도입 판단 기준”과 “최소 실습 골격”만 남긴다.

<br />

## 【KafkaListener 방식과 다른 점】

- 레코드 핸들러 중심이 아니라 토폴로지 정의 중심
- 상태 저장(State Store)와 윈도우 집계를 내장 API로 제공
- 결과를 다시 Kafka 토픽으로 내보내는 파이프라인 설계에 유리

즉, 단건 소비 로직보다 “연속 변환/집계 파이프라인”에 맞다.

<br />

## 【언제 Streams를 고르는가】

- 입력 토픽을 가공해서 출력 토픽으로 계속 흘려야 할 때
- 윈도우 집계(분/시간 단위 카운트)와 키 기준 상태가 필요할 때
- 외부 DB 왕복 없이 토픽 내부 상태 처리로 끝내고 싶을 때

반대로 단순 consume-then-call 패턴이면 기존 Spring Kafka 리스너가 더 단순하다.

<br />

## 【핵심 타입 3개만 먼저 이해】

- KStream: 이벤트 스트림
- KTable: 키 기준 최신 상태 테이블
- GlobalKTable: 모든 인스턴스가 전체 테이블 사본 보유

KStream은 흐름, KTable은 상태라고 보면 대부분의 입문 시나리오가 정리된다.

<br />

## 【최소 토폴로지 예시】

```java
KStream<String, String> input = builder.stream("word-input");

input
  .flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\s+")))
  .groupBy((key, word) -> word)
  .count()
  .toStream()
  .mapValues(Object::toString)
  .to("word-count-output");
```

이 예시는 word-input 토픽을 받아 단어 카운트를 word-count-output으로 흘린다.

<br />

## 【도입 전에 먼저 점검할 항목】

- 상태 저장소(RocksDB) 디스크 사용량과 복구 시간
- 리파티셔닝이 생기는 연산(groupBy, join) 여부
- 애플리케이션 인스턴스 수 변경 시 상태 재배치 비용
- exactly-once 처리 보장 수준과 처리량 트레이드오프

Streams는 편하지만 상태와 재배치 비용을 같이 관리해야 한다.

<br />

## 【현재 프로젝트에 적용하려면】

기존 모듈과 분리해서 Streams 전용 모듈을 추가하는 방식이 안전하다.

- 기존 API 소비자 로직과 Streams 토폴로지를 한 앱에 과밀하게 섞지 않기
- 입력/출력 토픽 명시적으로 분리
- 운영 지표(처리량, 지연, 재처리 시간) 먼저 설계

Connect와 역할이 겹쳐 보일 수 있으니 같이 비교해두는 편이 낫다.
[Kafka Connect 입문](kafka-connect-intro)

<br />

## Reference
- https://kafka.apache.org/documentation/streams/
