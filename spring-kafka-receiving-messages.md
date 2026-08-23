# Receiving Messages

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)

공식 문서: [Receiving Messages](https://docs.spring.io/spring-kafka/reference/kafka/receiving-messages.html)

## 공식 문서 내부 주제

1. [Message Listeners](spring-kafka-message-listeners)
2. [Message Listener Containers](spring-kafka-message-listener-containers)
3. [Manually Committing Offsets](spring-kafka-manually-committing-offsets)
4. [Asynchronous `@KafkaListener` Return Types](spring-kafka-asynchronous-listener-return-types)
5. [`@KafkaListener` Annotation](spring-kafka-listener-annotation)
6. [Obtaining the Consumer `group.id`](spring-kafka-obtaining-consumer-group-id)
7. [Container Thread Naming](spring-kafka-container-thread-naming)
8. [`@KafkaListener` as a Meta Annotation](spring-kafka-listener-meta-annotation)
9. [`@KafkaListener` on a Class](spring-kafka-listener-on-a-class)
10. [`@KafkaListener` Attribute Modification](spring-kafka-listener-attribute-modification)
11. [`@KafkaListener` Lifecycle Management](spring-kafka-listener-lifecycle-management)
12. [`@KafkaListener` `@Payload` Validation](spring-kafka-listener-payload-validation)
13. [Rebalancing Listeners](spring-kafka-rebalancing-listeners)
14. [Enforcing Consumer Rebalance](spring-kafka-enforcing-consumer-rebalance)
15. [Forwarding Listener Results using `@SendTo`](spring-kafka-forwarding-listener-results)
16. [Filtering Messages](spring-kafka-filtering-messages)
17. [Retrying Deliveries](spring-kafka-retrying-deliveries)
18. [Starting `@KafkaListener`s in Sequence](spring-kafka-starting-listeners-in-sequence)
19. [Using `KafkaTemplate` to Receive](spring-kafka-kafka-template-to-receive)

## 정리 순서

1. 리스너 인터페이스와 record/batch 처리 모델
2. 메시지 리스너 컨테이너와 오프셋 커밋
3. `@KafkaListener` 선언, 속성, 생명주기
4. 리밸런싱, 필터, 재시도, 순차 시작
5. 응답 발행과 `KafkaTemplate` 기반 수신
