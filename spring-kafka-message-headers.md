# Message Headers

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Message Headers](https://docs.spring.io/spring-kafka/reference/kafka/headers.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄: 메시지 헤더 매퍼는 Kafka record의 이름·바이트 값 헤더와 Spring `Message`의 이름·객체 값 헤더를 서로 바꾼다.**

## 사용 시점

payload와 별도로 correlation id, trace 정보처럼 **메시지와 함께 이동해야 하는 부가 정보**를 전달하거나, `KafkaTemplate.send(Message<?>)`와 `@KafkaListener`의 Spring `Message` 모델을 사용할 때 필요하다. Kafka의 `Header`는 `String key()`와 `byte[] value()`만 제공하므로, Java `String`이나 다른 객체 값을 헤더로 주고받으려면 변환 규칙도 정해야 한다.

헤더를 바이트 그대로만 교환하면 되는 경우에는 `SimpleKafkaHeaderMapper`가 맞다. 객체 타입을 보존하며 Spring 애플리케이션끼리 통신해야 하면 `JsonKafkaHeaderMapper`를 사용한다. <u>JSON 타입 정보를 신뢰할 수 없는 producer가 보낸 메시지를 받을 때는</u> trusted package 설정 없이 임의 타입을 역직렬화하지 않는다.

## 공식 동작

Spring Kafka는 `ConsumerRecord`를 Spring `Message<?>`로 바꿀 때 record의 value를 payload로, topic·partition·offset 같은 record 속성을 `KafkaHeaders`로 넣는다. Kafka의 임의 헤더도 `MessageHeaders`에 추가로 매핑한다. 반대 방향에서는 Spring `Message<?>`의 payload가 `ProducerRecord.value()`가 되고, 매핑 대상 헤더가 Kafka `Headers`가 된다.

inbound에서는 기본적으로 모든 Kafka 헤더를 매핑한다. outbound에서는 기본적으로 `id`, `timestamp`, 그리고 ConsumerRecord 속성에 대응하는 헤더는 보내지 않는다. 이 구분은 수신 record의 메타데이터를 다음 record의 사용자 헤더로 잘못 전송하지 않게 한다.

```mermaid
flowchart LR
    A[Spring Message payload와 MessageHeaders] --> B[KafkaHeaderMapper fromHeaders]
    B --> C[ProducerRecord value와 Headers]
    C --> D[Kafka topic]
    D --> E[ConsumerRecord value와 Headers]
    E --> F[KafkaHeaderMapper toHeaders]
    F --> G[Spring Message payload와 MessageHeaders]
    G --> H[@KafkaListener method]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,C,E,G,H primary
    class B,F accent
    class D note
```

## 매퍼 선택과 타입 보존

`KafkaHeaderMapper`는 두 표현 사이의 변환 계약이다.

```java
public interface KafkaHeaderMapper {

    void fromHeaders(MessageHeaders headers, Headers target);

    void toHeaders(Headers source, Map<String, Object> target);
}
```

| 구현체 | outbound | inbound |
| --- | --- | --- |
| [`SimpleKafkaHeaderMapper`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/SimpleKafkaHeaderMapper.java) | raw `byte[]` 헤더를 보낸다. String에 대한 raw 변환을 설정할 수 있다. | `byte[]`를 그대로 받거나 설정에 따라 String으로 바꾼다. |
| [`JsonKafkaHeaderMapper`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/JsonKafkaHeaderMapper.java) | 객체 헤더를 JSON bytes로 바꾸고, 헤더 이름과 원래 Java 타입의 대응표를 `spring_json_header_types` 헤더에 넣는다. | 이 타입 대응표를 읽어 원래 타입으로 변환한다. |

`JsonKafkaHeaderMapper`는 기본적으로 `java.lang`, `java.net`, `java.util`, `org.springframework.util` 패키지의 클래스만 역직렬화한다. 추가 타입은 정확한 패키지명을 `addTrustedPackages()`로 등록해야 한다. **`com.example`를 신뢰해도 `com.example.events`는 자동으로 신뢰되지 않는다.** 신뢰하지 않은 타입은 예외가 아니라 `NonTrustedHeaderType`으로 전달된다.

```java
JsonKafkaHeaderMapper mapper = new JsonKafkaHeaderMapper();
mapper.addTrustedPackages("com.example.events");
```

## 매핑 범위와 raw String

outbound 헤더를 선별하려면 생성자에 패턴을 전달한다. `*`는 앞·뒤 와일드카드로 쓸 수 있고, `!`는 제외를 뜻한다. 첫 번째로 일치한 패턴이 결과를 결정한다. 직접 패턴을 줄 때에는 수신 측에서 읽기 전용인 `id`, `timestamp`를 제외하도록 `!id`, `!timestamp`를 넣는 것이 권장된다.

```java
JsonKafkaHeaderMapper mapper = new JsonKafkaHeaderMapper(
        "!id", "!timestamp", "tenant.*", "*");
```

JSON 형식을 모르는 시스템과 String 헤더를 교환해야 하면 [`AbstractKafkaHeaderMapper`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/AbstractKafkaHeaderMapper.java)의 raw 변환 설정을 쓴다.

```java
JsonKafkaHeaderMapper mapper = new JsonKafkaHeaderMapper();
mapper.setMapAllStringsOut(true);
mapper.setRawMappedHeaders(Map.of("tenant", true));
```

`setMapAllStringsOut(true)`는 모든 outbound String을 기본 UTF-8 `byte[]`로 바꾼다. `rawMappedHeaders`의 값이 `true`인 `tenant`는 inbound에서도 그 `byte[]`를 UTF-8 String으로 되돌린다. 값이 `false`이거나 항목이 없으면 inbound 값은 raw `byte[]`로 남는다.

Spring Kafka 4.0부터 같은 이름의 Kafka 헤더를 여러 개 보존할 수 있다. 기본 동작은 같은 이름이 여러 번 있으면 inbound에서 마지막 값 하나만 남기며, collection도 헤더 하나의 JSON 배열로 직렬화한다. `setMultiValueHeaderPatterns()`에 등록한 이름 또는 와일드카드 패턴만 producer에서 항목별 Kafka 헤더로 쓰고 consumer에서 `List<?>`로 읽는다. **multi-value JSON 헤더의 모든 항목은 같은 Java 타입이어야 한다.**

## 라이브러리 호출 흐름

`MessagingMessageConverter`가 이 계약의 대표 호출자다. 이 구현체는 `toMessage()`에서 `ConsumerRecord.headers()`를 `headerMapper.toHeaders(...)`에 전달해 Spring `MessageHeaders`를 만들고, `fromMessage()`에서 `headerMapper.fromHeaders(...)`를 호출해 `ProducerRecord`용 `RecordHeaders`를 만든다.

```java
// MessagingMessageConverter.toMessage(...)
this.headerMapper.toHeaders(record.headers(), rawHeaders);

// MessagingMessageConverter.fromMessage(...)
this.headerMapper.fromHeaders(headers, recordHeaders);
```

[`MessagingMessageConverter`](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/MessagingMessageConverter.java)는 Jackson이 classpath에 있으면 JSON header mapper를, 없으면 `SimpleKafkaHeaderMapper`를 기본으로 선택한다. `setHeaderMapper(...)`로 이 구현체에 명시적인 매퍼를 주입할 수 있다. batch converter에서는 변환된 헤더가 `KafkaHeaders.BATCH_CONVERTED_HEADERS`의 `List<Map<String, Object>>`에 payload의 같은 인덱스 순서로 들어간다. header mapper가 없으면 raw Kafka `Headers`는 `KafkaHeaders.NATIVE_HEADERS`에 제공된다.

따라서 호출 관계는 `KafkaTemplate` 또는 listener container → `MessagingMessageConverter` → `KafkaHeaderMapper` → `JsonKafkaHeaderMapper`/`SimpleKafkaHeaderMapper`다. 매퍼는 Kafka Consumer를 poll하거나 리스너 메서드를 호출하지 않고, **그 사이에서 헤더 표현만 변환**한다.

## 참고

- [Spring Kafka Reference — Message Headers](https://docs.spring.io/spring-kafka/reference/kafka/headers.html)
- [KafkaHeaderMapper 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/KafkaHeaderMapper.java)
- [AbstractKafkaHeaderMapper 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/AbstractKafkaHeaderMapper.java)
- [MessagingMessageConverter 소스 (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/support/converter/MessagingMessageConverter.java)
