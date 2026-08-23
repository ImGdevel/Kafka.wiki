# RetryableTopic 등록과 컨테이너 생성

관련 문서: [RetryableTopic 인덱스](spring-kafka-non-blocking-retries), [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler), [커스터마이징 표면](spring-kafka-retrytopic-customization)

소스: [RetryTopicConfigurer](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java), [EndpointCustomizerFactory](https://github.com/spring-projects/spring-kafka/tree/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic).

## 등록 단위

`@RetryableTopic`은 listener method 하나에 retry 옵션을 덧붙이는 방식이 아니다. 주 endpoint 하나에서 다음 endpoint 집합을 만들고 각각을 `KafkaListenerEndpointRegistrar`에 등록한다.

```text
main endpoint
retry endpoint 1 ... retry endpoint N
DLT endpoint 또는 NoOps
```

원본은 기존 endpoint를 재사용한다. retry와 DLT는 새 endpoint이며 retry endpoint에는 원본 listener ID가 `mainListenerId`로 보관된다. 이 ID가 이후 목적지 resolver와 recoverer의 체인을 찾는 키다.

## 실제 등록 코드

Spring Kafka `RetryTopicConfigurer`의 진입점이다.

```java
public void processMainAndRetryListeners(EndpointProcessor endpointProcessor,
        MethodKafkaListenerEndpoint<?, ?> mainEndpoint,
        RetryTopicConfiguration configuration,
        KafkaListenerEndpointRegistrar registrar,
        @Nullable KafkaListenerContainerFactory<?> factory,
        String defaultContainerFactoryBeanName) {

    String id = mainEndpoint.getId();
    if (id == null) {
        id = "no.id.provided";
    }
    DestinationTopicProcessor.Context context = new DestinationTopicProcessor.Context(id,
            configuration.getDestinationTopicProperties());
    configureEndpoints(mainEndpoint, endpointProcessor, factory, registrar, configuration, context,
            defaultContainerFactoryBeanName);
    this.destinationTopicProcessor.processRegisteredDestinations(getTopicCreationFunction(configuration), context);
}
```

`DestinationTopic.Properties`는 main, retry, DLT, NoOps 목적지의 순서를 담는다. 마지막 호출은 이 체인을 resolver에 등록하고, 자동 생성이 켜졌다면 topic bean도 등록한다.

endpoint별 분기는 다음 코드 그대로다.

```java
KafkaListenerContainerFactory<?> resolvedFactory =
        destinationTopicProperties.isMainEndpoint()
                ? resolveAndConfigureFactoryForMainEndpoint(factory, defaultFactoryBeanName, configuration)
                : resolveAndConfigureFactoryForRetryEndpoint(factory, defaultFactoryBeanName, configuration);

MethodKafkaListenerEndpoint<?, ?> endpoint;
if (destinationTopicProperties.isMainEndpoint()) {
    endpoint = mainEndpoint;
}
else {
    endpoint = new MethodKafkaListenerEndpoint<>();
    endpoint.setId(mainEndpoint.getId());
    endpoint.setMainListenerId(mainEndpoint.getId());
}

registrar.registerEndpoint(endpoint, resolvedFactory);
```

실제 구현은 multi-method listener면 `MultiMethodKafkaListenerEndpoint`를 복제하고, `@DltHandler`가 있으면 DLT endpoint의 handler method만 교체한다. [소스 범위](https://github.com/spring-projects/spring-kafka/blob/v3.3.11/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurer.java#L306-L475)

## Factory decorator

원본 endpoint와 retry/DLT endpoint 모두 원래 `ConcurrentKafkaListenerContainerFactory`를 resolve한 후 decorator로 반환한다.

```java
return this.listenerContainerFactoryConfigurer.decorateFactory(resolvedFactory);
```

따라서 원본 factory의 consumer factory, deserializer, ack mode, concurrency 같은 기반 설정은 사용하지만, RetryableTopic 컨테이너의 error handler와 message listener adapter는 decorator가 다시 설정한다. 이 동작의 상세는 [ErrorHandler와 blocking retry](spring-kafka-retrytopic-errorhandler)에 있다.

`listenerContainerFactory`를 `@RetryableTopic`에 지정하면 retry/DLT용 factory를 선택할 수 있다. 원본과 retry의 소비자 설정을 분리하려면 이 지점을 사용한다.

## 토픽 등록

`autoCreateTopics`가 참이면 다음 코드가 topic마다 `TopicForRetryable` bean을 만든다.

```java
protected void createNewTopicBeans(Collection<String> topics,
        RetryTopicConfiguration.TopicCreation config) {

    topics.forEach(topic -> {
        DefaultListableBeanFactory bf = (DefaultListableBeanFactory) this.beanFactory;
        String beanName = topic + "-topicRegistrationBean";
        if (!bf.containsBean(beanName)) {
            bf.registerSingleton(beanName,
                    new TopicForRetryable(topic, config.getNumPartitions(), config.getReplicationFactor()));
        }
    });
}
```

이는 Kafka broker에 직접 AdminClient 호출을 하는 코드가 아니다. `KafkaAdmin`이 해당 `NewTopic` 계열 bean을 처리하는 구성일 때 실제 토픽이 만들어진다. 운영에서는 auto creation보다 IaC/관리 절차로 파티션 수, replication factor, retention, ACL을 명시하는 편이 안전하다.

## 확인 항목

- main listener ID가 명시되어 있는가. ID 변경은 resolver에 등록된 체인의 키 변경이다.
- retry/DLT topic의 파티션 수와 원본 파티션 수가 호환되는가.
- retry/DLT 컨테이너 group ID와 concurrency가 원본과 분리되어도 되는가.
- DLT handler를 지정하지 않은 경우 logging handler가 실제로 DLT를 소비한다는 점을 인지했는가.
