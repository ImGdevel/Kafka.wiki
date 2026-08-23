# Monitoring

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [Monitoring](https://docs.spring.io/spring-kafka/reference/kafka/micrometer.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **Monitoring은 리스너의 처리 시간·성공/실패, `KafkaTemplate` 전송 시간, Kafka 클라이언트 자체 지표를 Micrometer로 수집하는 기능이다.**

## 사용 시점

메시지 소비와 전송이 느려졌는지, 실패가 늘었는지를 **애플리케이션 처리 관점**에서 보고 싶을 때 Timer 또는 Observation을 사용한다. 반면 broker/consumer/producer의 네트워크·버퍼·lag 등 **Kafka 클라이언트 자체 지표**가 필요하면 native metrics를 사용한다.

이 셋은 수집 대상이 다르다. 리스너 Timer는 리스너 호출 결과, `KafkaTemplate` Timer는 전송 결과, native metrics는 생성된 Kafka `Consumer`와 `Producer`의 지표를 수집한다.

## 세 가지 수집 경로

```mermaid
flowchart LR
    R[Kafka Consumer Record] --> C[Listener Container]
    C --> L[Listener method]
    L --> LT[spring.kafka.listener Timer]
    P[KafkaTemplate send] --> KT[spring.kafka.template Timer]
    CF[ConsumerFactory creates Consumer] --> MCL[MicrometerConsumerListener]
    PF[ProducerFactory creates Producer] --> MPL[MicrometerProducerListener]
    MCL --> N[Kafka client native metrics]
    MPL --> N
    LT --> MR[MeterRegistry]
    KT --> MR
    N --> MR
```

## 리스너와 `KafkaTemplate` Timer

Micrometer가 classpath에 있고 애플리케이션 컨텍스트에 `MeterRegistry`가 하나 있으면, 리스너 컨테이너는 리스너 호출 Timer를 자동으로 만들고 갱신한다. `ContainerProperties.micrometerEnabled`를 `false`로 설정하면 이를 끈다.

- meter 이름: `spring.kafka.listener`
- 기본 tag: `name`(컨테이너 bean 이름), `result`(`success`/`failure`), `exception`(`none`/`ListenerExecutionFailedException`)
- concurrent 컨테이너는 스레드별 meter를 만들며 `name`에 `-0`부터 `-concurrency-1`까지 suffix를 붙인다.
- `micrometerTags`로 정적 tag를, `micrometerTagsProvider`로 `ConsumerRecord` 기반 동적 tag를 더할 수 있다.

`KafkaTemplate`도 같은 조건에서 전송 Timer를 자동으로 갱신하며, `KafkaTemplate.micrometerEnabled`로 끌 수 있다.

- meter 이름: `spring.kafka.template`
- 기본 tag: `name`(template bean 이름), `result`, `exception`(`none` 또는 실패 예외 클래스 이름)
- `micrometerTags`와 `setMicrometerTagsProvider(...)`로 `ProducerRecord` 기반 tag를 추가할 수 있다.

<u>동적 tag는 record마다 새로운 조합을 만들 수 있다.</u> tag 값의 가짓수가 무제한인 값(예: 메시지 키나 주문 번호)이 되지 않도록 설계해야 meter 수가 과도하게 늘지 않는다.

## Micrometer Observation

Timer만으로 시간·성공 여부를 보는 것을 넘어 trace와 연결해야 할 때 Observation을 쓴다. `KafkaTemplate`과 listener container에서 각각 `observationEnabled`를 `true`로 설정한다. **Observation을 켜면 기존 Micrometer Timer는 Observation이 관리하므로 비활성화된다.**

```java
KafkaTemplate<String, String> template = // ...
template.setObservationEnabled(true);

ContainerProperties properties = // ...
properties.setObservationEnabled(true);
```

`KafkaTemplateObservationConvention` 또는 `KafkaListenerObservationConvention`을 등록하면 timer와 trace에 tag를 추가할 수 있다. 기본 구현체는 template에는 `bean.name`, container에는 `listener.id` tag를 넣는다. 각 context의 `record`에서 `ProducerRecord` 또는 `ConsumerRecord` 정보를 얻어 동적 tag를 정할 수 있다.

Observation의 sender/receiver context `remoteServiceName`은 `KafkaAdmin`이 조회하는 Kafka `clusterId`를 사용한다. 권한 등의 이유로 조회할 수 없으면 `KafkaAdmin`에 cluster ID를 직접 설정하여 template과 container에 주입할 수 있다. 4.1.1부터 `describeCluster` 실패는 기본 5분인 `clusterIdRetryInterval`이 지난 뒤에만 다시 시도한다. `Duration.ZERO`이면 이전 버전처럼 매번 조회를 시도한다.

**일반 batch listener에는 Observation을 지원하지 않는다.** 이 경우 Micrometer Timer가 사용된다. batch 안의 각 record에 Observation을 만들려면 container factory에서 `recordObservationsInBatch`를 `true`로 설정한다. 단, 생성된 Observation은 listener 메서드로 전파되지 않는다.

```java
factory.getContainerProperties().setRecordObservationsInBatch(true);
```

## Kafka 클라이언트 native metrics

`ConsumerFactory`와 `ProducerFactory`에 factory listener를 추가하면, Consumer/Producer가 생성·종료될 때 `KafkaClientMetrics`를 `MeterRegistry`에 bind/unbind한다. consumer/producer ID는 `spring.id` tag로 추가된다.

```java
DefaultKafkaConsumerFactory<String, String> consumerFactory = // ...
consumerFactory.addListener(new MicrometerConsumerListener<>(meterRegistry));

DefaultKafkaProducerFactory<String, String> producerFactory = // ...
producerFactory.addListener(new MicrometerProducerListener<>(meterRegistry));
```

## 라이브러리 소스 확인

`KafkaTemplate`은 전송할 때 Observation을 시작하고, `doSend(...)`에서 Timer sample을 시작한다. producer callback은 성공 시 `successTimer(...)`, 실패 시 `failureTimer(...)`를 호출하고 Observation을 종료한다. 따라서 template Timer의 성공·실패는 broker 전송 callback 결과에 대응한다.

```java
Object sample = this.micrometerHolder.start();
producer.send(interceptedRecord, buildCallback(..., sample, observation));
```

[KafkaTemplate `doSend` 구현](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java)

컨테이너의 대표 구현체인 `KafkaMessageListenerContainer`는 `ContainerProperties`에서 `ObservationRegistry`와 `observationEnabled` 설정을 받아 consumer 실행 객체를 만든다. 이 컨테이너가 리스너 호출을 감싸 Timer/Observation을 적용한다.

[KafkaMessageListenerContainer](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)

`MicrometerConsumerListener`와 `MicrometerProducerListener`는 각각 `ConsumerFactory.Listener`, `ProducerFactory.Listener`의 구현체다. factory가 client 추가/제거를 알리면 이 구현체가 상위 클래스 `KafkaMetricsSupport`의 `bindClient`/`unbindClient`를 호출한다.

```java
public synchronized void consumerAdded(String id, Consumer<K, V> consumer) {
    bindClient(id, consumer);
}
```

[MicrometerConsumerListener](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/MicrometerConsumerListener.java) · [MicrometerProducerListener](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/MicrometerProducerListener.java) · [KafkaMetricsSupport](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/core/KafkaMetricsSupport.java)

## 참고

- [Spring Kafka Monitoring 공식 문서](https://docs.spring.io/spring-kafka/reference/kafka/micrometer.html)
- [Micrometer Observation 공식 문서](https://docs.micrometer.io/micrometer/reference/observation.html)
