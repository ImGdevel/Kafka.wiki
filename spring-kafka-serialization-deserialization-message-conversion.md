# Serialization, Deserialization, and Message Conversion

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Serialization, Deserialization, and Message Conversion](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **직렬화·역직렬화는 Kafka에 저장할 바이트와 Java 값을 바꾸고, 메시지 변환은 그 값을 `@KafkaListener` 메서드가 받을 payload와 Spring `Message`로 바꾼다.**

## 사용 시점

Kafka record의 key와 value는 브로커에서 `byte[]`로 취급된다. 따라서 Java 객체를 보내거나 받을 때는 항상 serializer와 deserializer가 필요하다. `String`, 숫자처럼 Kafka 기본 Serde로 충분하면 Kafka 설정만 지정한다. JSON 객체, 한 토픽의 여러 타입, 역직렬화 실패의 복구, 또는 `@KafkaListener` 메서드 매개변수로의 추가 변환이 필요할 때 Spring Kafka의 구현체와 message converter를 선택한다.

<u>직렬화와 메시지 변환은 다른 단계다.</u> 전자는 Producer/Consumer 경계에서 동작하고, 후자는 Spring Messaging API와 애플리케이션 메서드 사이에서 동작한다.

```mermaid
flowchart LR
    A[Java 값] --> B[Serializer]
    B --> C[ProducerRecord byte value]
    C --> D[Kafka topic]
    D --> E[ConsumerRecord byte value]
    E --> F[Deserializer]
    F --> G[Java 값]
    G --> H[MessageConverter]
    H --> I[@KafkaListener 매개변수]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,G,I primary
    class B,F accent
    class C,D,E,H note
```

## Kafka Serde 설정

Apache Kafka의 `Serializer<T>`와 `Deserializer<T>`가 key/value를 바이트와 Java 값 사이에서 변환하는 계약이다. 일반적으로 Producer/Consumer 설정에 클래스를 넣는다.

```java
consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class);
consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class);
producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
```

`DefaultKafkaProducerFactory`와 `DefaultKafkaConsumerFactory`에는 클래스 설정 대신 serializer/deserializer 인스턴스 또는 `Supplier`를 전달할 수 있다. `Supplier`는 Producer 또는 Consumer를 만들 때마다 호출된다. `ObjectMapper`처럼 미리 구성한 의존성이 필요한 Serde라면 이 방식을 사용한다.

## 문자열과 JSON

### 문자열 표현

[`ToStringSerializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/ToStringSerializer.java)는 객체의 `toString()` 결과를 전송하고, [`ParseStringDeserializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/ParseStringDeserializer.java)는 `Function<String, T>` 또는 `BiFunction<String, Headers, T>`로 다시 만든다.

```java
ToStringSerializer<Thing> serializer = new ToStringSerializer<>();
ParseStringDeserializer<Thing> deserializer =
        new ParseStringDeserializer<>(Thing::parse);
```

기본적으로 serializer는 type 정보를 header에 넣는다. `ToStringSerializer.ADD_TYPE_INFO_HEADERS=false`로 끌 수 있다. parser 메서드를 설정으로 지정할 때는 <u>정적 메서드</u>여야 하며 `(String)` 또는 `(String, Headers)` 시그니처를 가져야 한다. 기본 charset은 UTF-8이다.

### JSON

[`JacksonJsonSerializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/JacksonJsonSerializer.java)는 Java 객체를 JSON `byte[]`로 만들고, [`JacksonJsonDeserializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/JacksonJsonDeserializer.java)는 target type과 JSON bytes를 받아 객체를 만든다.

```java
JacksonJsonDeserializer<Thing> deserializer =
        new JacksonJsonDeserializer<>(Thing.class);
```

JSON serializer는 기본으로 type 정보를 header에 넣고 (`ADD_TYPE_INFO_HEADERS=true`), deserializer는 기본으로 이를 사용한 뒤 제거한다 (`USE_TYPE_INFO_HEADERS=true`, `REMOVE_TYPE_INFO_HEADERS=true`). Header가 없을 때는 `KEY_DEFAULT_TYPE` 또는 `VALUE_DEFAULT_TYPE`이 fallback target type이다.

**외부 producer가 만든 type header를 무비판적으로 신뢰하면 안 된다.** `TRUSTED_PACKAGES`의 기본값은 `java.util`, `java.lang`이며, 허용할 패키지를 명시적으로 추가해야 한다. `*`는 모든 패키지를 허용한다.

`TYPE_MAPPINGS`는 `token:className` 목록이다. 송신 측은 클래스 이름을 token으로, 수신 측은 token을 호환되는 클래스 이름으로 매핑한다. 이 방법은 header에 Java의 실제 클래스 이름을 그대로 노출하지 않고 producer와 consumer의 패키지명이 달라도 타입을 맞추는 데 쓴다.

```java
producerProps.put(JacksonJsonSerializer.TYPE_MAPPINGS,
        "cat:com.example.outbound.Cat");
consumerProps.put(JacksonJsonDeserializer.TYPE_MAPPINGS,
        "cat:com.example.inbound.Cat");
```

header 대신 고정 target type만 사용하려면 `new JacksonJsonDeserializer<>(Thing.class, false)`로 `useHeadersIfPresent`를 끈다. 데이터나 header에서 타입을 결정해야 하면 `KEY_TYPE_METHOD` 또는 `VALUE_TYPE_METHOD`에 `public static` type-resolver 메서드를 설정한다. 이 메서드는 `JavaType`을 반환하며, 지정하면 다른 type 결정 방식보다 우선한다.

## 여러 형식·여러 타입 선택

한 serializer가 항상 같은 형식만 처리할 수 없다면 다음 구현체로 선택을 분리한다.

| 구현체 | 선택 기준 | 동작과 주의점 |
| --- | --- | --- |
| [`DelegatingSerializer` / `DelegatingDeserializer`](https://github.com/spring-projects/spring-kafka/tree/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer) | record header selector | selector가 맞는 delegate Serde를 선택한다. producer에서 일치 항목이 없으면 `IllegalStateException`, consumer에서 header 또는 일치 항목이 없으면 raw `byte[]`를 반환한다. |
| [`DelegatingByTypeSerializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/DelegatingByTypeSerializer.java) | Java runtime type | 값 타입별 serializer map을 선택한다. assignable type 매칭을 쓸 때 모호한 매칭이 가능하므로 순서가 있는 `Map`이 필요할 수 있다. |
| [`DelegatingByTopicSerializer` / `DelegatingByTopicDeserializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/DelegatingByTopicSerialization.java) | topic 이름 정규식 | topic pattern과 매칭되는 Serde를 선택한다. 매칭이 없을 때의 기본 Serde와 대소문자 구분 여부를 설정할 수 있다. |

같은 토픽에 서로 다른 타입을 보내야 하면 header selector 방식, 서로 다른 토픽의 wire format이 다르면 topic 방식이 맞다. 표준 Kafka Serde가 지원하는 일부 타입은 `DelegatingSerializer`가 selector header와 별도 설정 없이 타입의 클래스 이름을 selector로 사용해 동적으로 Serde를 만든다.

## 역직렬화 실패와 재시도

### `RetryingDeserializer`

[`RetryingDeserializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/RetryingDeserializer.java)는 실제 deserializer(delegate)의 `deserialize()` 호출을 Spring Retry의 `RetryOperations`로 감싼다. 네트워크 의존 decoder처럼 <u>일시적으로 실패할 수 있는 역직렬화</u>에만 사용한다. 실패 callback을 등록하면 재시도 최종 실패에서 대체 값을 만들 수 있다.

### `ErrorHandlingDeserializer`

일반 deserializer가 실패하면 오류는 Consumer `poll()`이 record를 돌려주기 전에 난다. 그래서 리스너나 컨테이너 오류 처리기가 해당 record를 직접 처리할 수 없다. [`ErrorHandlingDeserializer`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/serializer/ErrorHandlingDeserializer.java)는 delegate를 감싸 이 경계를 넘긴다.

```mermaid
flowchart LR
    A[Consumer poll] --> B[ErrorHandlingDeserializer]
    B --> C[delegate deserialize 성공]
    C --> D[ConsumerRecord와 listener]
    B --> E[delegate deserialize 실패]
    E --> F[null 값과 DeserializationException header]
    F --> G[container ErrorHandler]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,D,G primary
    class B,E accent
    class C,F note
```

delegate가 실패하면 이 구현체는 `null`과 원인·raw bytes를 담은 `DeserializationException` header를 만든다. record listener에서는 컨테이너가 이 header를 보고 error handler를 호출하며, record는 리스너로 전달하지 않는다. `failedDeserializationFunction`을 주면 `FailedDeserializationInfo`를 받아 대체 값을 만들고, 그 값은 일반 경로로 리스너에 전달된다.

`ErrorHandlingDeserializer`를 Consumer key/value deserializer로 지정하고, 실제 delegate는 `KEY_DESERIALIZER_CLASS`/`VALUE_DESERIALIZER_CLASS`로 지정한다. batch listener에서는 각 record의 header를 직접 확인하고 실패 index로 `BatchListenerFailedException`을 알려야 한다. **DLT로 raw `byte[]`를 보낼 수 있으므로, recoverer와 함께 쓰는 producer serializer는 일반 객체와 `byte[]` 모두 처리할 수 있어야 한다.**

## Spring Messaging 변환

Serde가 ConsumerRecord의 value를 Java 값으로 만든 뒤에도, Spring Kafka는 `@KafkaListener` 또는 `KafkaTemplate.send(Message<?>)`를 위해 Spring `Message<?>`와 Kafka record 사이를 변환할 수 있다.

| 계약·구현체 | 역할 |
| --- | --- |
| [`KafkaMessageConverter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/KafkaMessageConverter.java) | inbound `ConsumerRecord → Message<?>`, outbound `Message<?> → ProducerRecord` 계약이다. |
| [`MessagingMessageConverter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/MessagingMessageConverter.java) | 기본 record converter 구현체다. |
| [`JacksonJsonMessageConverter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/JacksonJsonMessageConverter.java) | JSON payload 변환을 하는 `MessagingMessageConverter` 구현체다. `String`·`Bytes`·`byte[]` 각각에 맞는 subclass도 제공한다. |
| [`BatchMessagingMessageConverter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/BatchMessagingMessageConverter.java) | 여러 `ConsumerRecord`를 batch `Message`로 바꾸는 구현체다. |

`JacksonJsonMessageConverter`를 consumer 쪽에 사용하면 `ByteArrayDeserializer`, `BytesDeserializer`, `StringDeserializer` 중 하나와 조합한다. `byte[]` 또는 `Bytes` 조합이 String으로의 중간 변환을 피하므로 더 효율적이다. Producer의 `KafkaTemplate.send(Message<?>)`에는 converter와 wire serializer를 짝지어야 한다.

| converter | Producer serializer |
| --- | --- |
| `StringJacksonJsonMessageConverter` | `StringSerializer` |
| `BytesJacksonJsonMessageConverter` | `BytesSerializer` |
| `ByteArrayJacksonJsonMessageConverter` | `ByteArraySerializer` |

컨테이너 팩토리에는 `setRecordMessageConverter()`를, `KafkaTemplate`에는 converter를 설정한다. Spring Boot에서는 converter bean을 만들면 자동 구성된 template 및 container factory에 연결된다.

```java
factory.setRecordMessageConverter(new JacksonJsonMessageConverter());

@KafkaListener(topics = "json-data")
void listen(Cat cat) {
    // converter가 listener parameter Cat을 target type으로 사용
}
```

method-level `@KafkaListener`만 매개변수 타입 추론을 converter에 제공할 수 있다. class-level `@KafkaListener`는 payload가 변환된 뒤에야 `@KafkaHandler`를 고르므로, 이 추론 방식에 의존할 수 없다.

## 라이브러리 호출 흐름

record listener의 대표 구현체인 [`RecordMessagingMessageListenerAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java)는 컨테이너가 호출하는 `onMessage()`를 구현한다. 상위 [`MessagingMessageListenerAdapter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java)는 converter의 `toMessage()`를 호출해 record를 Spring `Message`로 만들고, handler adapter를 통해 `@KafkaListener` 메서드를 호출한다.

```mermaid
flowchart LR
    A[KafkaMessageListenerContainer] --> B[RecordMessagingMessageListenerAdapter]
    B --> C[MessagingMessageConverter.toMessage]
    C --> D[Spring Message]
    D --> E[@KafkaListener method]
    F[KafkaTemplate.send Message] --> G[MessagingMessageConverter.fromMessage]
    G --> H[ProducerRecord]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,E,F,H primary
    class C,G accent
    class D note
```

`MessagingMessageConverter.fromMessage()`는 outbound payload를 `ProducerRecord.value()`로, `toMessage()`는 inbound `ConsumerRecord.value()`를 payload로 사용한다. `SmartMessageConverter`를 추가하면 이 전후에 content type 같은 `MessageHeaders`를 바탕으로 payload 변환을 위임할 수 있다. `SmartMessageConverter`가 `null`을 반환하면 원래 message를 그대로 사용한다.

## Batch payload와 메서드 인자 확장

batch listener에는 `BatchMessagingMessageConverter` 안에 `JacksonJsonMessageConverter`를 넣을 수 있다. 기본 target type은 listener 인자에서 추론한다. 변환 실패 record는 payload list의 해당 위치에 `null`, `KafkaHeaders.CONVERSION_FAILURES`에는 같은 위치의 `ConversionException`을 남긴다. listener는 그 index를 `BatchListenerFailedException`으로 error handler에 전달할 수 있다.

`ConversionService`의 `Converter`, `GenericConverter`, `Formatter` bean은 기본 listener method parameter resolver에 등록된다. 이를 이용하면 ConsumerFactory나 container factory의 기본 설정을 바꾸지 않고 listener 메서드 인자 변환을 추가할 수 있다. 별도 `MessageHandlerMethodFactory`를 `KafkaListenerConfigurer`로 설정하면 이 자동 등록은 비활성화된다. 더 특수한 인자는 `KafkaListenerEndpointRegistrar.setCustomMethodArgumentResolvers()`로 `HandlerMethodArgumentResolver`를 등록한다.

## 참고

- [공식 Reference: Serialization, Deserialization, and Message Conversion](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html)
- [KafkaMessageConverter API](https://docs.spring.io/spring-kafka/docs/4.1.1/api/org/springframework/kafka/support/converter/KafkaMessageConverter.html)
- [ErrorHandlingDeserializer API](https://docs.spring.io/spring-kafka/docs/4.1.1/api/org/springframework/kafka/support/serializer/ErrorHandlingDeserializer.html)
