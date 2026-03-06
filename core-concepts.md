# 핵심 개념: 토픽, 파티션, 복제, 오프셋

Kafka 개념은 많아 보이지만, 운영에서 실제로 계속 보는 건 토픽/파티션/오프셋/복제 4개다.

이 문서는 현재 실습 프로젝트 값과 연결해서 개념을 다시 정리한다.

<br />

## 【토픽과 파티션】

- 토픽: 메시지 저장 단위 이름
- 파티션: 토픽 내부 로그 분할 단위

파티션이 늘어나면 병렬 소비 여지는 늘지만, 순서 보장은 파티션 단위로만 성립한다.
즉 “전체 토픽 순서”가 아니라 “같은 파티션 안 순서”를 다룬다.

현재 프로젝트 토픽 설정:

- 메인 토픽: partitions(3)
- DLT 토픽: partitions(3)

설정 코드:
- [KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java)

<br />

## 【key가 파티션과 순서를 바꾸는 방식】

Producer가 key를 넣으면 같은 key는 보통 같은 파티션으로 라우팅된다.
그래서 key 설계는 곧 순서 보장 범위 설계다.

- key 있음: 엔티티 단위 순서 유지에 유리
- key 없음: 분산은 쉬워지지만 엔티티 단위 추적이 약해짐

이 프로젝트도 MessageRequest.key를 받아 그대로 발행 경로에 전달한다.
- [MessageController.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/web/MessageController.java)
- [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

<br />

## 【복제와 리더】

복제는 장애 시 데이터 보존을 위한 장치다.

- 리더 복제본: 읽기/쓰기 기준
- 팔로워 복제본: 리더를 따라가며 복제
- ISR: 리더와 동기 상태 복제본 집합

현재 실습은 replicas(1)이라 복제 내구성 실험에는 한계가 있다.
로컬 결과를 운영 내구성 지표로 그대로 해석하면 안 되는 이유가 여기 있다.

<br />

## 【오프셋과 커밋】

오프셋은 “메시지 번호”가 아니라 “파티션 로그 위치”다.
컨슈머 커밋은 “어디까지 처리 완료로 볼지”를 기록하는 동작이다.

현재 프로젝트는 리스너 커밋 모드 설정(spring.kafka.listener.ack-mode)으로 MANUAL_IMMEDIATE를 사용한다.
성공 레코드만 ack를 호출하고, 실패 레코드는 에러 핸들러 재시도/ DLT로 넘긴다.

관련 코드:
- [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- [KafkaErrorHandlerConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaErrorHandlerConfig.java)

<br />

## 【Consumer Group에서 실제로 벌어지는 일】

- 같은 그룹 안에서는 파티션을 나눠 가진다.
- 그룹 멤버 변화가 생기면 리밸런싱이 일어난다.
- 리밸런싱 동안 처리 지연/재처리 체감이 생길 수 있다.

결국 그룹 설계는 “병렬 처리량”과 “안정적인 커밋 시점”을 같이 맞추는 작업이다.

<br />

## 【현재 값으로 빠르게 확인할 체크리스트】

- 토픽 파티션 수: 3인지
- 컨슈머 그룹 ID: study-group인지
- key 전달 여부에 따라 파티션 분배가 어떻게 달라지는지
- 실패 메시지에서 DLT로 넘어가는지

이 네 가지가 맞으면 핵심 개념은 코드로 확인된 상태다.

<br />

## 【정리】

핵심 개념은 따로 놀지 않는다.

- 토픽/파티션: 병렬성과 순서 범위
- key: 파티션 라우팅 기준
- 복제/ISR: 내구성 기준
- 오프셋/커밋: 처리 완료 기준

이 네 개를 같이 잡아야 운영에서 지연/중복/유실을 설명할 수 있다.

## Reference
- https://kafka.apache.org/documentation/
- https://kafka.apache.org/41/generated/consumer_config.html
