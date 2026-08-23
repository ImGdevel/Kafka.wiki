# `@KafkaListener` as a Meta Annotation

상위 문서: [Receiving Messages](spring-kafka-receiving-messages)
공식 문서: [`@KafkaListener` as a Meta Annotation](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-meta.html)
기준 버전: Spring Kafka **4.1.1**

> **메타 애너테이션은 반복되는 `@KafkaListener` 설정을 하나의 사용자 정의 애너테이션으로 묶어, 그 애너테이션이 붙은 메서드를 Kafka 메시지 처리 메서드로 등록한다.**

## 사용 시점

여러 리스너가 같은 concurrency, container factory, 오류 처리기처럼 **동일한 설정 조합**을 사용할 때 선언을 한곳에 묶는다. 호출하는 쪽은 필요한 토픽과 소비자 식별자만 지정한다.

토픽·그룹·동시성 설정이 리스너마다 달라지고 공통 설정이 거의 없다면 일반 `@KafkaListener`를 직접 쓰는 편이 더 명확하다.

## 선언

Spring Kafka 2.2부터 `@KafkaListener`를 다른 애너테이션의 메타 애너테이션으로 사용할 수 있다. 사용자 정의 애너테이션의 속성과 원본 `@KafkaListener` 속성은 Spring Framework의 `@AliasFor`로 연결한다.

```java
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@KafkaListener
public @interface MyThreeConsumersListener {

    @AliasFor(annotation = KafkaListener.class, attribute = "id")
    String id();

    @AliasFor(annotation = KafkaListener.class, attribute = "topics")
    String[] topics();

    @AliasFor(annotation = KafkaListener.class, attribute = "concurrency")
    String concurrency() default "3";
}
```

```java
@MyThreeConsumersListener(id = "my.group", topics = "my.topic")
void listen(String in) {
    // 메시지 처리
}
```

`topics`, `topicPattern`, `topicPartitions` 중 **최소 하나는 반드시 alias**해야 수신 대상을 지정할 수 있다. consumer factory에 `group.id`가 없다면 `id` 또는 `groupId`도 alias하는 것이 일반적이다.

위 예제에서 `concurrency`의 기본값 `3`은 사용자 정의 애너테이션이 고정한 기본값이다. 메서드에서 `concurrency`를 따로 지정하면 그 값이 사용된다.

## 구성 요소와 흐름

```mermaid
flowchart LR
    A[사용자 정의 메타 애너테이션] --> B[병합된 KafkaListener 설정]
    B --> C[KafkaListenerAnnotationBeanPostProcessor]
    C --> D[MethodKafkaListenerEndpoint]
    D --> E[리스너 컨테이너]
    E --> F[메시지 처리 메서드]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B primary
    class C,D accent
    class E,F note
```

메타 애너테이션은 별도 리스너 구현체가 아니다. Spring은 alias가 적용된 `@KafkaListener` 설정을 찾아 endpoint를 만들고, endpoint가 컨테이너와 메시지 리스너를 구성한다. 실제 메시지 전달 구조는 [`@KafkaListener` Annotation](spring-kafka-listener-annotation)에서 다룬다.

## 라이브러리 소스 확인

대표 구현체는 [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)다. `@EnableKafka`가 이 Bean post-processor를 등록한다.

이 구현체는 Spring의 `AnnotatedElementUtils.findMergedAnnotation(element, KafkaListener.class)`로 메서드에서 직접 붙은 애너테이션과 메타 애너테이션을 모두 병합해 `KafkaListener`로 찾는다. 이후 `processKafkaListener(...)`가 [`MethodKafkaListenerEndpoint`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java)를 만들고 등록한다.

따라서 `@AliasFor`는 메시지를 전달하는 동작을 추가하는 장치가 아니라, **사용자 정의 애너테이션의 값을 `@KafkaListener`의 설정값으로 연결하는 장치**다. 등록·컨테이너 생성·메서드 호출 경로는 일반 `@KafkaListener`와 같다.

## 제약

- 사용자 정의 애너테이션은 메서드에 적용할 수 있도록 `@Target(ElementType.METHOD)`를 둔다.
- 런타임에 Spring이 애너테이션을 찾아야 하므로 `@Retention(RetentionPolicy.RUNTIME)`이 필요하다.
- 수신 대상 alias 없이 concurrency 같은 속성만 고정하면, 리스너가 구독할 토픽을 정할 수 없다.
- `id` 또는 `groupId`를 제공하지 않으면 consumer factory의 `group.id` 설정에 의존한다.

## 참고

- [공식 Reference](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages/listener-meta.html)
- [`KafkaListenerAnnotationBeanPostProcessor`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java)
- [`MethodKafkaListenerEndpoint`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java)
