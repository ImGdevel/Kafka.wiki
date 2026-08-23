# Wiring Spring Beans into Producer/Consumer Interceptors

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Wiring Spring Beans into Producer/Consumer Interceptors](https://docs.spring.io/spring-kafka/reference/kafka/interceptors.html)
기준 버전: Spring Kafka 4.1.1

> **Producer 또는 Consumer 인터셉터가 Spring Bean을 써야 하면, Bean을 Kafka 클라이언트 설정에 넣고 인터셉터의 `configure()`에서 꺼내 연결한다.**

## 사용 시점

전송 전 레코드를 보정하거나, 수신한 레코드 묶음을 관찰하는 인터셉터에서 공통 Spring Bean을 사용해야 할 때 적용한다. 예를 들어 인터셉터가 공통 서비스를 호출해야 해도, Kafka가 인터셉터 객체를 만들기 때문에 생성자 주입이나 필드 주입만으로는 연결되지 않는다.

Producer 인터셉터를 Spring이 직접 관리해야 한다면 이 방식이 아니라 다음 항목의 [Producer Interceptor Managed in Spring](spring-kafka-producer-interceptor-managed)을 사용한다.

## 공식 동작

Kafka 클라이언트는 다음 설정으로 인터셉터 클래스를 찾고 인스턴스를 만든다.

| 대상 | 인터셉터 계약 | 클래스 설정 |
| --- | --- | --- |
| Producer | `ProducerInterceptor<K, V>` | `ProducerConfig.INTERCEPTOR_CLASSES_CONFIG` |
| Consumer | `ConsumerInterceptor<K, V>` | `ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG` |

Spring Bean을 설정 맵의 별도 키에 넣으면, Kafka 클라이언트가 인터셉터를 초기화하면서 호출하는 `configure(Map<String, ?>)`가 같은 맵을 받는다. 인터셉터는 이 맵에서 Bean을 꺼내 필드에 보관한 뒤 콜백에서 사용한다.

```java
producerProperties.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
        MyProducerInterceptor.class.getName());
producerProperties.put("some.bean", someBean);
```

```java
public void configure(Map<String, ?> configs) {
    this.bean = (SomeBean) configs.get("some.bean");
}

public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
    this.bean.someMethod("producer interceptor");
    return record;
}
```

Consumer도 `ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG`와 같은 사용자 정의 키를 넣고, `ConsumerInterceptor.configure()`에서 꺼내는 구조가 같다. 이후 `onConsume()`은 받은 `ConsumerRecords`를 반환한다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    B[Spring Bean] --> C[Producer 또는 Consumer 설정 맵]
    C --> F[Default Kafka Factory]
    F --> K[KafkaProducer 또는 KafkaConsumer]
    K --> I[Kafka가 생성한 인터셉터]
    I --> G[configure 설정 맵]
    G --> H[인터셉터 콜백]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class B,H accent
    class C,F,K,I,G primary
```

`DefaultKafkaProducerFactory`와 `DefaultKafkaConsumerFactory`는 설정 맵으로 Kafka 클라이언트를 만든다. 그 뒤 인터셉터 객체의 생성과 `configure()` 호출은 Kafka 클라이언트의 책임이다. 따라서 이 항목의 인터셉터 구현체는 Spring Bean이 아니라 Kafka가 생성한 `ProducerInterceptor` 또는 `ConsumerInterceptor` 구현체다.

## 설정과 제약

- <u>사용자 정의 설정 키와 꺼낼 타입을 producer와 interceptor 양쪽에서 일치</u>시켜야 한다. 키가 없거나 다른 타입이면 `configure()` 또는 이후 콜백에서 실패한다.
- 설정 맵에 들어가는 Bean은 Kafka 클라이언트 설정의 일반적인 문자열·숫자 값과 다르다. 이 방식은 **동일 JVM 안에서 Spring이 만든 factory가 Kafka 클라이언트를 생성하는 경우**에만 의미가 있다.
- `configure()`는 인터셉터 인스턴스별 초기화 지점이다. Bean을 가져오는 코드는 여기서 끝내고, `onSend()`·`onConsume()` 같은 콜백은 해당 Bean을 사용한다.
- Producer와 Consumer에 같은 Bean을 전달할 수 있지만, 인터셉터 인스턴스와 lifecycle은 서로 독립적이다.

## 라이브러리 소스 확인

공식 예제의 핵심 계약은 [ProducerInterceptor](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/ProducerInterceptor.html)와 [ConsumerInterceptor](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/ConsumerInterceptor.html)다. 각각의 `configure()`가 설정 맵을 받고, 구현체는 이후 `onSend()` 또는 `onConsume()`에서 저장한 Bean을 사용한다.

Spring Kafka의 대표 factory 구현체는 [DefaultKafkaProducerFactory](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L833-L835)와 [DefaultKafkaConsumerFactory](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaConsumerFactory.java#L309-L310)다.

Producer factory의 실제 생성 지점은 [설정 맵을 `KafkaProducer` 생성자에 전달](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L950-L978)한다. Consumer factory도 [설정 맵으로 `ExtendedKafkaConsumer`를 만들고](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaConsumerFactory.java#L369-L382), 이 구현체는 [상위 `KafkaConsumer` 생성자에 그 맵을 전달](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaConsumerFactory.java#L457-L471)한다.

즉 호출 관계는 `Spring factory → Kafka client → Kafka가 생성한 interceptor → configure() → interceptor callback`이다.

## 참고

- [공식 Reference 원문](https://docs.spring.io/spring-kafka/reference/kafka/interceptors.html)
- [Spring Kafka 4.1.1 공식 예제 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/interceptors.adoc)
