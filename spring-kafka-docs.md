# Spring Kafka 문서 인덱스

상위 문서: [전체 문서 인덱스](README)

- 기존 Reference 정리 기준: Spring Kafka 4.1.1. 개별 페이지의 기준 버전과 검증 범위를 우선한다.
- 공식 문서: [Spring for Apache Kafka Reference](https://docs.spring.io/spring-kafka/reference/)

## 연결과 발행

- [Using Spring for Apache Kafka](spring-kafka-using-spring)
- [Connecting to Kafka](spring-kafka-connecting-to-kafka)
- [Configuring Topics](spring-kafka-configuring-topics)
- [Sending Messages](spring-kafka-sending-messages)
- [Producer Interceptor Managed in Spring](spring-kafka-producer-interceptor-managed)
- [Wiring Spring Beans into Producer/Consumer Interceptors](spring-kafka-wiring-spring-beans-interceptors)
- [JAAS and Kerberos](spring-kafka-jaas-and-kerberos)
- [Kafka Operations](kafka-operations)
- [CloudEvents와 Spring Kafka](cloudevents-spring-kafka)

## 수신과 리스너

- [Receiving Messages](spring-kafka-receiving-messages)
- [Message Listeners](spring-kafka-message-listeners)
- [Message Listener Containers](spring-kafka-message-listener-containers)
- [Manually Committing Offsets](spring-kafka-manually-committing-offsets)
- [Asynchronous @KafkaListener Return Types](spring-kafka-asynchronous-listener-return-types)
- [@KafkaListener Annotation](spring-kafka-listener-annotation)
- [Obtaining the Consumer group.id](spring-kafka-obtaining-consumer-group-id)
- [Container Thread Naming](spring-kafka-container-thread-naming)
- [@KafkaListener as a Meta Annotation](spring-kafka-listener-meta-annotation)
- [@KafkaListener on a Class](spring-kafka-listener-on-a-class)
- [@KafkaListener Attribute Modification](spring-kafka-listener-attribute-modification)
- [@KafkaListener Lifecycle Management](spring-kafka-listener-lifecycle-management)
- [@KafkaListener @Payload Validation](spring-kafka-listener-payload-validation)
- [Rebalancing Listeners](spring-kafka-rebalancing-listeners)
- [Enforcing Consumer Rebalance](spring-kafka-enforcing-consumer-rebalance)
- [Forwarding Listener Results using @SendTo](spring-kafka-forwarding-listener-results)
- [Filtering Messages](spring-kafka-filtering-messages)
- [Retrying Deliveries](spring-kafka-retrying-deliveries)
- [Starting @KafkaListeners in Sequence](spring-kafka-starting-listeners-in-sequence)
- [Using KafkaTemplate to Receive](spring-kafka-kafka-template-to-receive)
- [Kafka Queues (Share Consumer)](spring-kafka-kafka-queues-share-consumer)

## 컨테이너와 관측

- [Listener Container Properties](spring-kafka-listener-container-properties)
- [Dynamically Creating Containers](spring-kafka-dynamically-creating-containers)
- [Application Events](spring-kafka-application-events)
- [Topic/Partition Initial Offset](spring-kafka-topic-partition-initial-offset)
- [Seeking to a Specific Offset](spring-kafka-seeking-specific-offset)
- [Container Factory](spring-kafka-container-factory)
- [Thread Safety](spring-kafka-thread-safety)
- [Monitoring](spring-kafka-monitoring)
- [Pausing and Resuming Listener Containers](spring-kafka-pausing-listener-containers)
- [Pausing and Resuming Partitions on Listener Containers](spring-kafka-pausing-listener-partitions)

## 직렬화와 헤더

- [Serialization, Deserialization, and Message Conversion](spring-kafka-serialization-deserialization-message-conversion)
- [Message Headers](spring-kafka-message-headers)
- [Null Payloads and Log Compaction of Tombstone Records](spring-kafka-tombstone-records)

## 트랜잭션과 오류 처리

- [DLT 도착 이후 복구 운영](dlt-recovery)
- [Transactions](spring-kafka-transactions)
- [Exactly Once Semantics](spring-kafka-exactly-once-semantics)
- [Handling Exceptions](spring-kafka-handling-exceptions)
- [Kafka 트랜잭션 전체 목차](kafka-transactions)
- [Spring Producer 트랜잭션 심화](transaction-spring-producer)
- [트랜잭션 컨테이너와 오프셋](transaction-spring-container)
- [DB 동기화와 Outbox](transaction-database-outbox)
- [트랜잭션 재시도와 DLT](transaction-retry-dlt)

## 비차단 재시도

- [Non-Blocking Retries](spring-kafka-non-blocking-retries)
- [How the Pattern Works](spring-kafka-retry-pattern)
- [Back Off Delay Precision](spring-kafka-retry-backoff-delay-precision)
- [Configuration](spring-kafka-retry-configuration)
- [Programmatic Construction](spring-kafka-retry-programmatic-construction)
- [Features](spring-kafka-retry-features)
- [Combining Blocking and Non-Blocking Retries](spring-kafka-retry-combining-blocking-non-blocking)
- [Accessing Delivery Attempts](spring-kafka-retry-accessing-delivery-attempts)
- [Topic Naming](spring-kafka-retry-topic-naming)
- [Multiple Listeners, Same Topic(s)](spring-kafka-retry-multiple-listeners)
- [DLT Strategies](spring-kafka-retry-dlt-strategies)
- [Specifying a ListenerContainerFactory](spring-kafka-retry-listener-container-factory)
- [Accessing Topics' Information at Runtime](spring-kafka-retry-runtime-topic-information)
- [Changing KafkaBackOffException Logging Level](spring-kafka-retry-kafka-backoff-exception-logging)

## 재시도 구현 흐름

- [RetryableTopic 등록과 컨테이너 생성](spring-kafka-retrytopic-registration)
- [RetryableTopic 실패 라우팅과 DLT](spring-kafka-retrytopic-routing)
- [RetryableTopic 지연과 파티션 Pause](spring-kafka-retrytopic-backoff)
- [RetryableTopic ErrorHandler와 Blocking Retry](spring-kafka-retrytopic-errorhandler)
- [RetryableTopic 트랜잭션과 AfterRollbackProcessor](spring-kafka-retrytopic-transactions)
- [RetryableTopic 커스터마이징 표면](spring-kafka-retrytopic-customization)

## 프로젝트와 작성 기준

- [이 프로젝트의 Spring Kafka 코드 읽기](spring-kafka-in-this-project)
- [CommonErrorHandler DLT 트랜잭션 실험](spring-kafka-common-error-handler-dlt-transaction-experiment)
- [Spring Kafka 문서 작성 가이드](spring-kafka-doc-writing-guide)
