# Kafka 개요

이 프로젝트에서 Kafka는 “비동기 전달 + 재처리 가능한 로그 저장소” 역할을 맡는다.

핵심은 큐처럼 쓰되, 오프셋 기반으로 다시 읽을 수 있다는 점이다.

<br />

## 【현재 프로젝트 흐름 한 장면】

```mermaid
flowchart LR
  A["HTTP 요청 수신"]
  B["Producer 발행"]
  C["토픽 저장"]
  D["Consumer 처리"]
  E["오프셋 커밋"]

  A --> B
  B --> C
  C --> D
  D --> E

  classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
  classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
  class A,B,D,E primary
  class C accent
```

코드 기준:

- 요청 수신: [MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- 발행: [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)
- 소비: [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)

<br />

## 【Kafka를 쓰는 이유를 프로젝트 기준으로 보면】

- 요청 처리와 후속 처리를 분리할 수 있다.
- 메시지를 로그로 남겨 장애 후 재처리할 수 있다.
- 같은 이벤트를 여러 소비자가 각자 처리할 수 있다.

지금 실습에서도 메인 소비와 DLT 소비를 분리해서 운영 관측이 쉬워진다.

<br />

## 【개요에서 먼저 잡아야 하는 개념 4개】

- 토픽: 이벤트 저장 단위
- 파티션: 병렬 처리 단위
- 오프셋: 처리 위치 기준
- 컨슈머 그룹: 병렬 소비와 리밸런싱 단위

개념 자체보다, 이 네 개가 커밋/재처리/장애 대응과 어떻게 연결되는지가 더 중요하다.

<br />

## 【로컬 실습 환경 해석 주의】

현재 docker-compose는 단일 브로커 환경이다.
복제 내구성, 리더 전환 비용, 다중 브로커 네트워크 비용은 운영과 다르게 보인다.

그래서 로컬에서는 절대 성능값보다 동작 흐름 확인이 목적이다.

<br />

## 【다음으로 이어서 보면 좋은 문서】

- [핵심 개념: 토픽, 파티션, 복제, 오프셋](core-concepts)
- [Producer 기초](producer)
- [Consumer 기초](consumer)
- [오프셋 커밋 전략](offset-commit-strategies)

## Reference
- https://kafka.apache.org/intro
- https://kafka.apache.org/documentation/
