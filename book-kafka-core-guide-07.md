# 07장 신뢰성 있는 데이터 전달

상위 문서: [카프카 핵심 가이드](book-kafka-core-guide)

7장은 Kafka를 "빠른 메시지 브로커"가 아니라 "어떤 장애까지 감수하고 데이터를 지킬 것인가를 설정으로 조정하는 분산 로그"로 보는 장이다.

책 제목은 신뢰성 있는 데이터 전달이지만, 실제 핵심은 복제다. Kafka는 메시지를 여러 replica에 남기고, 어느 replica까지 따라왔는지를 ISR로 관리하며, producer가 어떤 수준의 응답을 기다릴지 `acks`로 조정한다. 그래서 신뢰성은 Kafka 브로커 하나의 기능이 아니라 broker 설정, topic 설정, producer 설정, consumer 처리 방식이 합쳐진 결과다.

## Kafka란?

Kafka는 대량의 이벤트를 저장하고 전달하는 분산 이벤트 스트리밍 플랫폼이다. 일반 메시지 큐처럼 producer가 보내고 consumer가 읽는 구조를 제공하지만, 내부 모델은 큐보다 로그에 가깝다.

- 데이터는 topic으로 분류된다.
- topic은 partition으로 나뉜다.
- partition은 append-only log처럼 순서대로 기록된다.
- consumer는 offset을 기준으로 어디까지 읽었는지 관리한다.
- partition replica를 여러 broker에 둬서 장애에도 데이터를 유지한다.

즉 Kafka는 "메시지를 잠깐 넘겨주는 통로"라기보다, 여러 애플리케이션이 같은 이벤트 흐름을 각자 속도로 읽을 수 있게 해 주는 분산 로그 저장소다.

## 책의 흐름

```text
도입: 신뢰성은 Kafka 단독 기능이 아니라 시스템 속성이다
  → 7.1: Kafka가 실제로 보장하는 것은 무엇인가
  → 7.2: 그 보장이 replication과 ISR로 어떻게 구현되는가
  → 7.3: broker/topic 설정으로 신뢰성-가용성-비용을 어떻게 조정하는가
  → 7.4: producer가 어떤 ack와 오류 처리를 해야 전체 시스템이 안전한가
  → 이후 절: consumer와 검증으로 신뢰성 가정을 어떻게 완성하는가
```

이 장은 설정 레퍼런스처럼 읽으면 흐름이 끊긴다. 책의 전개는 먼저 "무엇을 보장한다고 말할 수 있는가"를 정하고, 그 다음 "그 보장을 깨뜨리는 장애 상황에서 어떤 선택지를 갖는가"로 넘어간다.

Kafka에서 신뢰성은 한 설정으로 끝나지 않는다. 예를 들어 replication factor가 3이어도 producer가 `acks=1`이면 leader 장애 시 producer 관점의 데이터 유실이 생길 수 있다. 반대로 `acks=all`을 써도 `min.insync.replicas=1`이면 실제로는 leader 하나에만 기록된 메시지가 성공 처리될 수 있다.

## 이 장의 핵심 연결

| 책의 단계 | 핵심 질문 | 연결되는 설정/개념 |
|---|---|---|
| 신뢰성 보장 | Kafka는 어떤 상황까지 약속하는가 | partition order, committed message, ISR |
| 복제 | commit된 메시지를 어떻게 지키는가 | leader replica, follower replica, ISR, high watermark |
| 복제 팩터 | 몇 벌을 저장할 것인가 | `replication.factor`, rack awareness |
| 언클린 리더 선출 | 데이터 유실을 감수하고라도 빨리 살릴 것인가 | `unclean.leader.election.enable` |
| 최소 ISR | 몇 개 replica가 살아 있어야 쓰기를 받을 것인가 | `min.insync.replicas` |
| producer ack | client가 어디까지 확인해야 성공인가 | `acks=0/1/all`, retry, error handling |

## 문서 목록

- [7.1 신뢰성 보장](7.1-신뢰성-보장)
- [7.2 복제](7.2-복제)
- [7.3 브로커 설정](7.3-브로커-설정)
- [7.4 신뢰성 있는 시스템에서 프로듀서 사용하기](7.4-신뢰성-있는-프로듀서)

## 책 내용과 현재 기준의 차이

책의 일부 설명은 ZooKeeper 기반 Kafka를 전제로 한다. Kafka 4.x 이상에서는 ZooKeeper 모드가 제거되었고 KRaft가 기본이다. 따라서 아래처럼 읽는 편이 맞다.

| 책의 표현 | 현재 기준으로 읽기 |
|---|---|
| ZooKeeper 세션, ZooKeeper heartbeat | broker와 controller quorum 사이의 등록/상태 관리 책임 |
| ZooKeeper 연결 끊김으로 broker 제외 | broker failure detection과 metadata 반영 문제 |
| controller가 ZooKeeper를 통해 상태 관리 | KRaft controller quorum과 metadata log가 상태 관리 |
| replica lag 설정 | follower가 leader를 충분히 따라오는지 판단하는 ISR 유지 기준 |

세부 구현은 바뀌었지만, 이 장의 핵심 질문은 그대로다.

- 몇 개 replica에 기록되어야 성공으로 볼 것인가
- leader가 죽었을 때 어떤 replica를 새 leader로 세울 것인가
- 데이터 유실 가능성을 줄이기 위해 가용성을 어디까지 포기할 것인가
- producer가 실패 응답을 받았을 때 어떻게 재시도할 것인가

## 같이 보면 좋은 문서

- [6.3 복제](6.3-복제)
- [복제와 ISR](replication-isr)
- [Kafka 설정 옵션 레퍼런스](kafka-configurations)
- [멱등 프로듀서 & EOS 트랜잭션](idempotent-producer-exactly-once)

## 실습

- [07장 신뢰성 실습](book-kafka-core-guide-07-lab)
