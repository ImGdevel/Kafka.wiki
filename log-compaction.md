# 로그 컴팩션

로그 컴팩션은 “키별 최신 상태”를 남기는 정책이다.

이 문서는 delete 보존 정책과 compact 보존 정책의 차이를 실습 중심으로 정리한다.

<br />

## 【delete 와 compact 차이】

- delete 정책(cleanup.policy=delete): 시간/용량 기준으로 세그먼트 삭제
- compact 정책(cleanup.policy=compact): 같은 key의 최신 레코드 중심으로 정리
- 혼합 정책(cleanup.policy=delete,compact): 최신 상태를 남기면서 오래된 세그먼트도 정리

핵심은 “이벤트 히스토리 보존”이 필요한지, “최신 상태 복원”이 필요한지다.

<br />

## 【컴팩션이 잘 맞는 데이터】

- 사용자 설정값 최신본
- 서비스별 feature flag 상태
- 캐시 복구용 상태 스냅샷

반대로 모든 이력 보존이 중요한 감사 로그/분석 로그에는 delete 정책이 더 맞다.

<br />

## 【Tombstone 레코드 의미】

compact 토픽에서는 value를 null로 보내면 tombstone으로 취급한다.
해당 키를 삭제된 상태로 표시하고, 이후 정리 과정에서 제거될 수 있다.

즉, “키 삭제 이벤트”를 표현하는 표준 방법이다.

<br />

## 【현재 프로젝트와 연결해서 볼 포인트】

기본 토픽 study-topic은 실습용 일반 토픽이고, 코드에서 compaction 토픽을 따로 생성하지는 않는다.

- 토픽 생성 코드: [KafkaConfig.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/config/KafkaConfig.java)
- 발행 코드: [KafkaMessagePublisher.java](https://github.com/ImGdevel/spring_kafka/blob/main/infra-message-queue/src/main/java/com/study/kafka/infra/kafka/KafkaMessagePublisher.java)

그래서 compaction 실험은 별도 토픽을 CLI로 만들어서 보는 것이 정확하다.

<br />

## 【로컬에서 compact 토픽 만드는 절차】

```bash
docker compose up -d
```

```bash
docker exec -it kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic compacted-topic \
  --partitions 1 \
  --replication-factor 1 \
  --config cleanup.policy=compact
```

토픽 설정 확인:

```bash
docker exec -it kafka kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name compacted-topic \
  --describe
```

<br />

## 【동일 key 갱신 실험】

같은 key로 여러 값을 넣고, from-beginning으로 읽어본다.

```bash
docker exec -it kafka kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic compacted-topic \
  --property parse.key=true \
  --property key.separator=:
```

아래처럼 입력:

```text
user-1:{"name":"kim","age":20}
user-1:{"name":"kim","age":21}
user-1:{"name":"kim","age":22}
```

조회:

```bash
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic compacted-topic \
  --from-beginning \
  --property print.key=true
```

컴팩션 직후 즉시 하나만 보이는 것이 아니라, 정리 시점 이후에 최신 상태 위주로 수렴한다는 점을 같이 확인한다.

<br />

## 【운영에서 자주 생기는 오해】

- compact를 설정하면 히스토리가 즉시 사라진다고 오해
- key 없이 메시지를 넣고 “왜 컴팩션이 안 되지”라고 오해
- compact 토픽을 감사 로그 용도로 써서 과거 분석이 어려워지는 문제

컴팩션은 보관정책의 성격이 다르기 때문에, 토픽 목적부터 먼저 정해야 한다.

<br />

## 【정리】

로그 컴팩션은 키 기반 최신 상태 관리에 맞는 정책이다.

- 히스토리 중심이면 delete
- 상태 복원 중심이면 compact
- 둘 다 필요하면 delete+compact

다음으로는 파티션 키 전략과 함께 보면 설계 판단이 빨라진다.
[키 기반 파티셔닝과 순서 보장](key-partition-ordering)

## Reference
- https://kafka.apache.org/documentation/#compaction
- https://kafka.apache.org/41/generated/topic_config.html
