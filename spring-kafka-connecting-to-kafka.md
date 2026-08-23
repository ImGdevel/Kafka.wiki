# Connecting to Kafka

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Connecting to Kafka](https://docs.spring.io/spring-kafka/reference/4.1/kafka/connecting.html)
기준 버전: Spring Kafka 4.1.1

> **애플리케이션은 새 Kafka client를 만들 때 사용할 bootstrap server 목록을 factory에 제공하고, 필요하면 새 연결부터 다른 클러스터로 전환한다.**

## 사용 시점

기본 연결 주소를 `ProducerFactory`, `ConsumerFactory`, `KafkaAdmin`에 제공할 때의 주제다. 특히 primary/secondary Kafka 클러스터를 두고 **새로 만드는 client의 연결 대상만 전환**해야 할 때 `setBootstrapServersSupplier()`와 `ABSwitchCluster`를 사용한다.

이미 만들어져 있는 Producer와 Consumer는 보통 오래 유지된다. 따라서 Supplier 값만 바꾸면 기존 연결은 바뀌지 않는다. <u>Producer는 factory를 `reset()`하고, Consumer는 listener container를 `stop()` 후 `start()`해야</u> 새 bootstrap server로 연결한다.

## 공식 동작

### 연결 정보를 사용하는 세 factory

| 구성 요소 | 역할 | 문서에서의 연결 전환 방법 |
| --- | --- | --- |
| `KafkaAdmin` | topic 등 Kafka 리소스 관리 | bootstrap server Supplier 설정 |
| `ProducerFactory` | Producer 생성 | Supplier 설정 후 `reset()` |
| `ConsumerFactory` | Consumer 생성 | Supplier 설정 후 연결을 가진 container 재시작 |

Spring Kafka 2.5부터 세 구성 요소는 `KafkaResourceFactory`를 상속한다. 이 클래스의 `setBootstrapServersSupplier(Supplier<String>)`에 설정한 Supplier는 **새 연결을 만들 때** bootstrap server 목록을 제공한다.

```mermaid
flowchart LR
    S[bootstrap server Supplier] --> PF[ProducerFactory]
    S --> CF[ConsumerFactory]
    S --> KA[KafkaAdmin]
    PF --> P[새 Producer]
    CF --> C[새 Consumer]
    KA --> A[Admin client]
    P --> K[선택된 Kafka cluster]
    C --> K
    A --> K
```

### 두 클러스터 사이 전환

`ABSwitchCluster`는 primary와 secondary라는 두 bootstrap server 목록 중 하나를 반환하는 `Supplier<String>` 구현체다. `primary()` 또는 `secondary()`로 다음에 만들 client의 대상을 바꾼다.

```java
ABSwitchCluster cluster = new ABSwitchCluster(
        "primary:9092", "secondary:9092");

producerFactory.setBootstrapServersSupplier(cluster);
consumerFactory.setBootstrapServersSupplier(cluster);
kafkaAdmin.setBootstrapServersSupplier(cluster);

cluster.secondary();
producerFactory.reset();
registry.stop();
registry.start();
```

위 순서에서 `secondary()`는 Supplier가 돌려줄 값만 바꾼다. `reset()`은 기존 Producer를 닫아 이후에 새 Producer가 생성되게 한다. `@KafkaListener`를 쓴다면 `KafkaListenerEndpointRegistry`를 stop/start해 Consumer를 다시 만들 수 있다. 직접 등록한 listener container도 각각 stop/start해야 한다.

**클러스터 전환은 기존 Producer/Consumer를 자동으로 이동시키지 않는다.** 전환 대상으로 새 client를 만들도록 생명주기를 명시적으로 갱신하는 것이 이 기능의 핵심이다.

## Factory listener

`DefaultKafkaProducerFactory`와 `DefaultKafkaConsumerFactory`에는 client가 생성되거나 닫힐 때 알림을 받는 `Listener`를 등록할 수 있다.

```java
interface Listener<K, V> {

    default void producerAdded(String id, Producer<K, V> producer) {
    }

    default void producerRemoved(String id, Producer<K, V> producer) {
    }

}
```

Consumer factory의 `Listener`도 같은 형태이며 `consumerAdded`/`consumerRemoved`를 제공한다. `id`는 factory의 bean name과 생성된 client의 `client.id`를 마침표로 이어 만든 값이다. 공식 문서는 이 알림을 새 client용 Micrometer `KafkaClientMetrics`를 생성·등록하고 client 종료 시 닫는 용도로 든다.

## 기본 client ID prefix

Spring Kafka 3.2부터 Spring Boot 애플리케이션에서 `spring.application.name`을 설정하면, 다음 자동 생성 client ID의 기본 prefix로 그 이름을 사용한다.

| client | `spring.application.name=myapp`일 때 예 |
| --- | --- |
| consumer group이 없는 Consumer | `myapp-consumer-1` |
| Producer | `myapp-producer-1` |
| Admin client | `myapp-admin-1` |

Consumer group을 사용하는 Consumer의 client ID에는 이 기본 prefix가 적용되지 않는다. 예를 들어 group이 `mygroup`이면 `consumer-mygroup-1`이다. 이는 broker 쪽에서 client를 식별하거나 quota를 적용할 때 구분을 쉽게 한다.

## 라이브러리 소스 확인

공개 기반 클래스인 [`KafkaResourceFactory`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaResourceFactory.java#L33-L64)는 Supplier를 보관하고, `checkBootstrap()`에서 `bootstrap.servers` 설정을 Supplier 값으로 대체한다. 대표 구현체인 [`ABSwitchCluster`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/ABSwitchCluster.java#L31-L76)는 `primary()`/`secondary()`에 따라 `get()` 결과를 바꾼다.

`DefaultKafkaProducerFactory`와 `DefaultKafkaConsumerFactory`가 이 기반 클래스를 상속한다. Producer factory는 [`createKafkaProducer()`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L801-L834)에서 새 Producer를 만든 뒤 `producerAdded()`를 호출한다. Consumer factory는 [`createKafkaConsumer()`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaConsumerFactory.java#L435-L522)에서 설정을 보완해 Consumer를 만들고 `consumerAdded()`를 호출한다.

호출 관계는 다음과 같다.

```text
Supplier.get()
  → KafkaResourceFactory.checkBootstrap(configs)
  → DefaultKafkaProducerFactory / DefaultKafkaConsumerFactory가 새 client 생성
  → factory Listener의 *Added(...) 호출
```

## 참고

- [공식 Reference: Connecting to Kafka](https://docs.spring.io/spring-kafka/reference/4.1/kafka/connecting.html)
- [`KafkaResourceFactory` 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaResourceFactory.java)
- [`ABSwitchCluster` 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/ABSwitchCluster.java)
