# Specifying a ListenerContainerFactory

공식 문서: [Specifying a ListenerContainerFactory](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-topic-lcf.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** retry·DLT listener도 지정한 `KafkaListenerContainerFactory`를 기반으로 만들려면 `listenerContainerFactory`를 지정한다.

## 사용 시점

원본 리스너의 기본 factory와 다른 consumer 설정, container 설정 또는 관측 설정을 retry/DLT endpoint에 적용해야 할 때 사용한다.

```java
@RetryableTopic(listenerContainerFactory = "retryFactory")
@KafkaListener(topics = "orders")
void listen(String value) {
}
```

## 호출 관계

`@RetryableTopic`의 속성은 annotation processor가 `RetryTopicConfiguration`으로 변환할 때 읽는다. `RetryTopicConfigurer`는 지정 이름의 `KafkaListenerContainerFactory`를 찾아 원본·retry·DLT endpoint를 등록한다. 이름이 없으면 관련 기본 factory를 사용한다.

전용 factory는 retry policy를 바꾸는 설정이 아니라 **그 policy로 생성되는 container의 기반 factory를 고르는 설정**이다.

## 출처

- [Spring Kafka 4.1.1 Reference - ListenerContainerFactory](https://docs.spring.io/spring-kafka/reference/retrytopic/retry-topic-lcf.html)
- [RetryableTopic (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/annotation/RetryableTopic.java)
- [RetryTopicConfigurer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java)
