# Changing KafkaBackOffException Logging Level

공식 문서: [Changing KafkaBackOffException Logging Level](https://docs.spring.io/spring-kafka/reference/retrytopic/change-kboe-logging-level.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** retry topic의 아직 이르지 않은 레코드가 발생시키는 `KafkaBackOffException`의 로그 레벨은 retry container error handler에서 조정한다.

## 사용 시점

backoff 대기 중인 레코드가 정상적인 retry 흐름으로 반복 기록되어 로그가 과도할 때, 관측 정책에 맞춰 이 예외의 로그 레벨을 정한다.

```java
@Override
protected void configureCustomizers(CustomizersConfigurer customizers) {
    customizers.customizeErrorHandler(handler ->
            handler.setLogLevel(KafkaException.Level.WARN));
}
```

## 호출 관계

retry listener가 예정된 재시도 시각보다 앞선 레코드를 만난다. `KafkaBackoffAwareMessageListenerAdapter`가 backoff 처리를 거쳐 `KafkaBackOffException`을 발생시키고, retry endpoint에 설치된 `DefaultErrorHandler`가 설정된 level로 기록한다.

로그 level 변경은 retry delay, destination 선택, DLT 전송 정책을 바꾸지 않는다.

## 출처

- [Spring Kafka 4.1.1 Reference - KafkaBackOffException Logging](https://docs.spring.io/spring-kafka/reference/retrytopic/change-kboe-logging-level.html)
- [KafkaBackoffAwareMessageListenerAdapter (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaBackoffAwareMessageListenerAdapter.java)
- [DefaultErrorHandler (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java)
