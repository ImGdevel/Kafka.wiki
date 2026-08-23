# Producer Interceptor Managed in Spring

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Producer Interceptor Managed in Spring](https://docs.spring.io/spring-kafka/reference/kafka/producer-interceptor-managed-in-spring.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: `KafkaTemplate`이 메시지를 전송하기 직전과 broker 응답을 받은 직후에, Spring Bean으로 등록한 producer interceptor를 실행한다.**

## 사용 시점

전송하는 모든 레코드에 공통 정책을 적용해야 할 때 사용한다. 예를 들어 전송 전 헤더를 추가하거나, 전송 성공·실패를 공통적으로 관찰할 때 적합하다.

Apache Kafka producer 설정의 `interceptor.classes`에 클래스 이름만 넣는 방식과 달리, 이 방식은 interceptor를 **Spring Bean으로 만들고 생성자 주입을 사용할 수 있다.** 그러므로 다른 Spring Bean이 필요한 interceptor에 사용한다. 단, 특정 `send()` 호출에만 적용할 로직이라면 interceptor보다 호출부의 로직이 더 직접적일 수 있다.

## 공식 동작

Spring Kafka 3.0부터 producer interceptor를 Spring Bean으로 관리할 수 있다. 이때 <u>`ProducerConfig.INTERCEPTOR_CLASSES_CONFIG`에 interceptor 클래스 이름을 설정하지 않고</u>, `KafkaTemplate#setProducerInterceptor(...)`로 interceptor를 연결한다.

`KafkaTemplate`은 다음 시점에 interceptor를 호출한다.

- 레코드를 보내기 직전: `onSend(ProducerRecord)`
- broker가 publish 요청을 확인한 뒤: `onAcknowledgement(RecordMetadata, Exception)`

공식 문서에 따르면 `onAcknowledgement`는 producer가 사용자 callback을 호출하기 **직전** 실행된다. 따라서 전송 결과를 관찰할 수 있지만, callback의 완료 이후 처리를 가로채는 기능은 아니다.

```java
@Bean
MyProducerInterceptor myProducerInterceptor(SomeBean someBean) {
    return new MyProducerInterceptor(someBean);
}

@Bean
KafkaTemplate<String, String> kafkaTemplate(
        ProducerFactory<String, String> producerFactory,
        MyProducerInterceptor myProducerInterceptor) {

    KafkaTemplate<String, String> template = new KafkaTemplate<>(producerFactory);
    template.setProducerInterceptor(myProducerInterceptor);
    return template;
}
```

`MyProducerInterceptor`는 Apache Kafka의 `ProducerInterceptor<K, V>`를 구현한다. Spring은 이 구현체를 빈으로 생성하므로, 필요한 의존성을 생성자로 받는다.

```java
public class MyProducerInterceptor implements ProducerInterceptor<String, String> {

    private final SomeBean bean;

    public MyProducerInterceptor(SomeBean bean) {
        this.bean = bean;
    }

    @Override
    public ProducerRecord<String, String> onSend(ProducerRecord<String, String> record) {
        this.bean.someMethod("producer interceptor");
        return record;
    }
}
```

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[애플리케이션] --> B[KafkaTemplate.send]
    B --> C[Spring 관리 ProducerInterceptor.onSend]
    C --> D[Kafka Producer.send]
    D --> E[Kafka broker]
    E --> F[전송 결과 callback]
    F --> G[Spring 관리 ProducerInterceptor.onAcknowledgement]
    G --> H[사용자 callback과 CompletableFuture 완료]
```

`onSend`는 `ProducerRecord`를 반환한다. 즉 interceptor는 같은 record를 반환할 수도 있고, 수정하거나 새 record를 반환하여 이후 전송에 반영할 수도 있다. `onAcknowledgement`는 성공 시 metadata를, 실패 시 exception을 받는다.

## 여러 interceptor

`KafkaTemplate`에는 interceptor 하나만 설정한다. 여러 Spring 관리 interceptor를 모두 적용하려면 **`CompositeProducerInterceptor`로 묶어 설정해야 한다.** delegate는 추가한 순서대로 호출된다.

```java
template.setProducerInterceptor(new CompositeProducerInterceptor<>(
        tracingInterceptor, auditingInterceptor));
```

순서가 결과에 영향을 준다. 앞 interceptor가 반환한 record가 뒤 interceptor의 입력이 된다. 특히 여러 interceptor가 같은 header 또는 key·value를 변경한다면 이 순서를 명시적으로 결정해야 한다.

## 라이브러리 소스 확인

공개 설정 지점은 [`KafkaTemplate#setProducerInterceptor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L350-L353)다. `KafkaTemplate`이 `ProducerInterceptor`를 보관한다.

전송 경로에서 [`KafkaTemplate#doSend`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L800-L826)는 먼저 `onSend`를 실행하고, 그 반환값을 Kafka producer에 전달한다.

```java
ProducerRecord<K, V> interceptedRecord = interceptorProducerRecord(producerRecord);
Future<RecordMetadata> sendFuture = producer.send(interceptedRecord, callback);
```

결과 callback을 만드는 [`KafkaTemplate#buildCallback`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L848-L858)은 사용자 `CompletableFuture`와 `ProducerListener`를 처리하기 전에 `onAcknowledgement(metadata, exception)`를 호출한다. `KafkaTemplate`이 파기될 때는 등록된 interceptor의 [`close()`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L1001-L1010)도 호출한다.

여러 구현체를 묶는 대표 구현체는 [`CompositeProducerInterceptor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/CompositeProducerInterceptor.java)다. 이 구현체는 delegate의 `onSend`, `onAcknowledgement`, `close`, `configure`를 등록 순서대로 호출한다. 각 delegate의 callback 예외는 로그를 남기고 다음 delegate 처리를 계속한다.

## 설정과 제약

- 이 방식은 `KafkaTemplate`을 통해 수행하는 전송에 적용된다. interceptor를 `KafkaTemplate`에 연결하지 않으면 Spring Bean으로 선언했더라도 실행되지 않는다.
- `onAcknowledgement`는 전송 callback 경로에서 실행된다. 오래 걸리거나 블로킹되는 작업을 넣으면 전송 결과 처리가 지연될 수 있다.
- **여러 interceptor를 등록할 때 `KafkaTemplate#setProducerInterceptor`를 반복 호출하면 마지막 interceptor만 남는다.** 모두 적용하려면 `CompositeProducerInterceptor`를 한 번 설정한다.
- 이 문서는 Spring이 관리하는 interceptor 방식이다. Apache Kafka producer 설정으로 등록하는 interceptor의 bean 주입 방식은 [Wiring Spring Beans into Producer/Consumer Interceptors](spring-kafka-wiring-spring-beans-interceptors)에서 다룬다.

## 참고

- [Spring Kafka 공식 Reference](https://docs.spring.io/spring-kafka/reference/kafka/producer-interceptor-managed-in-spring.html)
- [KafkaTemplate v4.1.1 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)
- [CompositeProducerInterceptor v4.1.1 소스](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/CompositeProducerInterceptor.java)
