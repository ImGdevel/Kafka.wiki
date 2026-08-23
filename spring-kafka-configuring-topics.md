# Configuring Topics

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Configuring Topics](https://docs.spring.io/spring-kafka/reference/4.1/kafka/configuring-topics.html)
기준 버전: Spring Kafka **4.1.1**

> **`KafkaAdmin`은 애플리케이션에 선언한 토픽 정의를 읽어 Kafka 브로커에 토픽을 생성하거나 필요한 경우 파티션 수를 늘린다.**

## 사용 시점

애플리케이션이 필요로 하는 토픽 이름·파티션 수·복제 수·토픽 설정을 코드로 선언하고, 시작할 때 해당 토픽을 준비하려면 사용한다. `NewTopic`은 “만들고 싶은 토픽의 명세”이고, `KafkaAdmin`은 그 명세를 브로커에 적용하는 주체다.

- 배포할 애플리케이션과 토픽 정의를 함께 관리할 때 적합하다.
- 브로커의 기본 파티션 수·복제 계수를 그대로 사용하려면 `partitions()` 및 `replicas()`를 생략할 수 있다. <u>이 기능은 Kafka 브로커 2.4.0 이상에서 지원된다.</u>
- 복잡한 관리자 작업이 필요하면 `KafkaAdmin`의 범위를 넘겨 Kafka `AdminClient`를 직접 사용한다.

## 토픽 선언

`KafkaAdmin` 빈과 토픽별 `NewTopic` 빈을 애플리케이션 컨텍스트에 등록한다. `TopicBuilder`는 `NewTopic`을 만들기 위한 빌더이며, 토픽 자체를 만들지는 않는다.

```java
@Bean
KafkaAdmin admin() {
    return new KafkaAdmin(Map.of(
            AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"));
}

@Bean
NewTopic orders() {
    return TopicBuilder.name("orders")
            .partitions(10)
            .replicas(3)
            .config(TopicConfig.COMPRESSION_TYPE_CONFIG, "zstd")
            .build();
}
```

`compact()`는 `cleanup.policy=compact`를 설정하는 편의 메서드다. 특정 broker에 복제본을 배치해야 할 때는 `assignReplicas(partition, brokerIds)`를 사용한다.

Spring Boot를 사용할 때는 `KafkaAdmin` 빈이 자동 등록되므로 `NewTopic` 또는 `KafkaAdmin.NewTopics` 빈만 선언하면 된다. 여러 토픽을 한 빈에 선언하려면 다음처럼 `NewTopics`를 사용한다.

```java
@Bean
KafkaAdmin.NewTopics applicationTopics() {
    return new KafkaAdmin.NewTopics(
            TopicBuilder.name("orders").build(),
            TopicBuilder.name("payments").replicas(1).build());
}
```

## 시작 시 처리 흐름

```mermaid
flowchart LR
    N[NewTopic 또는 NewTopics 빈]:::primary --> A[KafkaAdmin]:::accent
    A --> I[initialize]:::accent
    I --> C[Kafka Admin client]:::accent
    C --> D[기존 토픽 조회]:::primary
    D --> E{토픽 상태}:::note
    E -->|없음| T[토픽 생성]:::primary
    E -->|파티션 부족| P[파티션 수 증가]:::primary
    E -->|충족| K[변경 없음]:::primary

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
```

애플리케이션 컨텍스트의 singleton 초기화가 끝나면 `KafkaAdmin`이 토픽 빈을 찾고 `initialize()`를 호출한다. 이 과정에서 브로커에 없는 토픽은 생성한다. 이미 있는 토픽의 파티션 수가 `NewTopic.numPartitions`보다 적고 브로커가 1.0.0 이상이면 파티션 수를 늘린다.

**기존 토픽의 파티션 수를 줄이지는 않는다.** 선언한 수가 현재보다 작으면 불일치를 로그로 남기며, 변경하지 않는다.

## 브로커 연결 실패와 재시도

기본적으로 초기화 시 브로커에 연결할 수 없으면 오류를 로그에 남기고 애플리케이션 컨텍스트는 계속 올라온다. 브로커가 나중에 준비될 수 있는 환경이면 다음처럼 다시 시도할 수 있다.

```java
boolean configured = admin.initialize();
```

브로커 연결 실패가 애플리케이션 시작 실패가 되어야 한다면 <u>`fatalIfBrokerNotAvailable`을 `true`로 설정</u>한다. 그러면 토픽 확인·생성 중 브로커에 연결할 수 없을 때 컨텍스트 초기화가 실패한다.

```java
KafkaAdmin admin = new KafkaAdmin(configs);
admin.setFatalIfBrokerNotAvailable(true);
```

## 런타임 관리와 대상 선택

`KafkaAdmin`은 런타임에도 다음 작업을 제공한다.

| 메서드 | 역할 |
| --- | --- |
| `createOrModifyTopics(NewTopic...)` | 토픽을 생성하고, 기존 토픽의 파티션 수가 선언보다 작으면 증가시킨다. |
| `describeTopics(String...)` | 지정한 토픽의 설명을 조회한다. |
| `deleteTopics(String...)` | 지정한 토픽을 삭제한다. Spring Kafka 4.0부터 제공된다. |

여러 `KafkaAdmin`이 서로 다른 클러스터를 가리킬 때는 `setCreateOrModifyTopic(Predicate<NewTopic>)`로 각 admin이 처리할 토픽을 선택한다. 기본 predicate는 모든 `NewTopic`을 처리 대상으로 삼는다.

```java
admin.setCreateOrModifyTopic(topic -> !topic.name().equals("do-not-create"));
```

## 라이브러리 소스 확인

[`TopicBuilder`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/TopicBuilder.java)는 `NewTopic`의 대표 생성 도구다. `partitions`와 `replicas`의 초기값을 비어 있는 `Optional`로 두므로, 지정하지 않으면 broker 기본값을 사용한다. `build()`는 빌더 상태를 Kafka 클라이언트의 `NewTopic`으로 옮긴다.

```java
public NewTopic build() {
    NewTopic topic = this.replicasAssignments == null
            ? new NewTopic(this.name, this.partitions, this.replicas)
            : new NewTopic(this.name, this.replicasAssignments);
    if (!this.configs.isEmpty()) {
        topic.configs(this.configs);
    }
    return topic;
}
```

[`KafkaAdmin`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaAdmin.java)은 `SmartInitializingSingleton`을 구현하는 실제 관리자 구현체다. Spring이 `afterSingletonsInstantiated()`를 호출하면 `initialize()`가 `NewTopic`/`NewTopics` 빈을 수집하고 Admin client를 만들어 토픽 생성·수정을 수행한다.

```java
@Override
public void afterSingletonsInstantiated() {
    this.initializingContext = true;
    if (this.autoCreate) {
        initialize();
    }
}
```

호출 관계는 `NewTopic` 빈 → `KafkaAdmin.afterSingletonsInstantiated()` → `initialize()` → `addOrModifyTopicsIfNeeded()` → Kafka Admin client다. `createOrModifyTopics`, `describeTopics`, `deleteTopics`도 같은 `KafkaAdmin` 구현체가 Admin client를 생성해 실행한다.

## 참고

- [Spring Kafka Reference: Configuring Topics](https://docs.spring.io/spring-kafka/reference/4.1/kafka/configuring-topics.html)
- [Spring Kafka 4.1.1 TopicBuilder 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/TopicBuilder.java)
- [Spring Kafka 4.1.1 KafkaAdmin 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaAdmin.java)
