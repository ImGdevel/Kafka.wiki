# CloudEvents 검증 실습

상위 문서: [CloudEvents 문서 인덱스](kafka-cloudevents)

실행일: 2026-09-06

## 환경

- JDK 24.0.2
- CloudEvents API·Core·Kafka·JSON Jackson·HTTP Basic 4.0.1
- Kafka clients 3.9.1, Jackson 2.19.4
- 실제 실행: Windows에서 javac로 컴파일한 뒤 java로 실행
- Kafka broker, HTTP 서버, Spring 컨테이너 없이 serializer와 reader/writer를 호출

## 재현 구성

별도 Java 프로젝트의 src/main/java에 아래 두 클래스를 저장한다. 준비된 Gradle 환경에서 다음 의존성과 application task를 사용할 수 있다. 기존 Kafka 애플리케이션의 build.gradle을 바꾸는 예제가 아니다.

```groovy
plugins { id 'application' }
repositories { mavenCentral() }

dependencies {
    implementation 'io.cloudevents:cloudevents-kafka:4.0.1'
    implementation 'io.cloudevents:cloudevents-json-jackson:4.0.1'
    implementation 'io.cloudevents:cloudevents-http-basic:4.0.1'
    implementation 'org.apache.kafka:kafka-clients:3.9.1'
    implementation 'com.fasterxml.jackson.core:jackson-core:2.19.4'
    implementation 'com.fasterxml.jackson.core:jackson-databind:2.19.4'
    implementation 'com.fasterxml.jackson.core:jackson-annotations:2.19.4'
}
application { mainClass = 'CloudEventsChecks' }
tasks.register('httpBridge', JavaExec) {
    classpath = sourceSets.main.runtimeClasspath
    mainClass = 'CloudEventsHttpBridgeCheck'
}
```

Gradle의 run은 첫 검사, httpBridge는 두 번째 검사를 실행하는 구성이다. 이 Gradle task 자체는 실행하지 않았고, 아래 동일 소스를 위 버전 jar classpath에서 javac/java로 실행했다.

## SDK 검사 코드

CloudEventsChecks.java:


```java
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import io.cloudevents.core.provider.EventFormatProvider;
import io.cloudevents.core.message.Encoding;
import io.cloudevents.kafka.*;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

public class CloudEventsChecks {
    static int checks = 0;
    static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    static CloudEvent event() {
        return CloudEventBuilder.v1().withId("evt-42")
            .withSource(URI.create("urn:example:orders"))
            .withType("com.example.order.created.v1")
            .withSubject("orders/42")
            .withExtension("tenantid", "tenant-a")
            .withData("application/json", bytes("{\"orderId\":42}"))
            .build();
    }
    static void check(String name, boolean condition) {
        if (!condition) throw new AssertionError(name);
        checks++; System.out.println("PASS " + name);
    }
    static void fails(String name, Runnable code) {
        try { code.run(); } catch (RuntimeException ex) {
            check(name + " -> " + ex.getClass().getSimpleName(), true); return;
        }
        throw new AssertionError(name + " unexpectedly succeeded");
    }
    static CloudEventSerializer serializer(Encoding encoding) {
        CloudEventSerializer s = new CloudEventSerializer();
        s.configure(Map.of(CloudEventSerializer.ENCODING_CONFIG, encoding,
            CloudEventSerializer.EVENT_FORMAT_CONFIG,"application/cloudevents+json"), false);
        return s;
    }
    public static void main(String[] args) {
        CloudEvent input = event();
        try (CloudEventDeserializer d = new CloudEventDeserializer()) {
            for (Encoding mode : new Encoding[]{Encoding.BINARY, Encoding.STRUCTURED}) {
                try (CloudEventSerializer s = serializer(mode)) {
                    RecordHeaders h = new RecordHeaders();
                    byte[] value = s.serialize("orders", h, input);
                    CloudEvent out = d.deserialize("orders", h, value);
                    check(mode + " identity-data-extension", out.getId().equals(input.getId())
                        && out.getSource().equals(input.getSource())
                        && out.getExtension("tenantid").equals("tenant-a")
                        && Arrays.equals(out.getData().toBytes(), input.getData().toBytes()));
                    check(mode + " content-type", new String(h.lastHeader("content-type").value(), StandardCharsets.UTF_8)
                        .equals(mode == Encoding.BINARY ? "application/json" : "application/cloudevents+json"));
                    if (mode == Encoding.STRUCTURED) {
                        h.remove("content-type");
                        fails("structured without content-type", () -> d.deserialize("orders", h, value));
                    }
                }
            }
            fails("ordinary JSON is not CloudEvent", () -> d.deserialize("orders", new RecordHeaders(), bytes("{\"x\":1}")));
            fails("headerless overload", () -> d.deserialize("orders", bytes("{}")));
            fails("missing id builder", () -> CloudEventBuilder.v1().withSource(URI.create("urn:x")).withType("x").build());
            fails("unknown structured format", () -> {
                try (CloudEventSerializer s = new CloudEventSerializer()) {
                    s.configure(Map.of(CloudEventSerializer.ENCODING_CONFIG,"STRUCTURED",
                        CloudEventSerializer.EVENT_FORMAT_CONFIG,"application/cloudevents+unknown"),false);
                }
            });
            try (CloudEventSerializer s = serializer(Encoding.BINARY)) {
                RecordHeaders h = new RecordHeaders(); h.add("ce_id", bytes("old-id"));
                s.serialize("orders",h,input);
                int n=0; for (var header:h.headers("ce_id")) n++;
                check("binary appends duplicate ce_id", n==2);
                CloudEvent noData=CloudEventBuilder.from(input).withoutData().build();
                RecordHeaders emptyHeaders=new RecordHeaders();
                byte[] empty=s.serialize("orders",emptyHeaders,noData);
                check("binary absent data has null record value", empty==null);
                check("binary absent data can decode with headers", d.deserialize("orders",emptyHeaders,empty).getData()==null);
                fails("serializer null object", () -> s.serialize("orders",new RecordHeaders(),null));
            }
            try (PartitionKeyExtensionInterceptor i=new PartitionKeyExtensionInterceptor()) {
                CloudEvent keyed=CloudEventBuilder.from(input).withExtension("partitionkey","order-42").build();
                ProducerRecord<Object,CloudEvent> in=new ProducerRecord<>("orders",2,null,"old-key",keyed);
                var out=i.onSend(in);
                check("partitionkey replaces key but preserves explicit partition", out.key().equals("order-42") && out.partition()==2);
                check("partitionkey stays in event",out.value().getExtension("partitionkey").equals("order-42"));
            }
            var format=EventFormatProvider.getInstance().resolveFormat("application/cloudevents+json");
            CloudEvent binary=CloudEventBuilder.from(input).withData("application/octet-stream",new byte[]{1,2,3}).build();
            String json=new String(format.serialize(binary),StandardCharsets.UTF_8);
            check("binary data_base64",json.contains("data_base64") && json.contains("AQID"));
            check("unknown provider format is null",EventFormatProvider.getInstance().resolveFormat("application/unknown")==null);
        }
        System.out.println("TOTAL " + checks);
    }
}
```

## SDK 실행 결과

| 검사 | 결과 |
| --- | --- |
| Binary와 structured의 식별자·data·확장 보존 | 통과, 2건 |
| 각 모드의 content-type | 통과, 2건 |
| Structured에서 content-type 제거 | CloudEventRWException |
| 일반 JSON을 CloudEvent로 파싱 | CloudEventRWException |
| headers 없는 overload | UnsupportedOperationException |
| id 없는 builder | IllegalStateException |
| 미등록 structured format 설정 | IllegalArgumentException |
| 기존 ce_id 헤더에 재직렬화 | 같은 이름 헤더 2개 |
| data 없는 binary 이벤트 | null value, headers로 복원 가능 |
| null CloudEvent 객체 직렬화 | NullPointerException |
| partitionkey interceptor | key 교체, 명시적 partition 유지, 확장 보존 |
| 바이너리 data JSON 표현 | data_base64에 AQID |
| 미등록 format 조회 | null |

전체 17개 검사가 통과했고 마지막 출력은 TOTAL 17이었다. 예외는 기대한 실패 조건을 확인한 결과다. null value와 중복 헤더의 운영 영향은 [Kafka Binding](cloudevents-kafka-binding)과 [데이터와 포맷](cloudevents-formats)에 설명한다.

## HTTP 중계 코드

CloudEventsHttpBridgeCheck.java:


```java
import io.cloudevents.CloudEvent;
import io.cloudevents.http.HttpMessageFactory;
import io.cloudevents.kafka.CloudEventDeserializer;
import io.cloudevents.kafka.CloudEventSerializer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.header.internals.RecordHeaders;

public class CloudEventsHttpBridgeCheck {
    public static void main(String[] args) {
        Map<String,String> http = Map.of("ce-specversion","1.0", "ce-id","bridge-1",
            "ce-source","urn:example:orders", "ce-type","com.example.order.created.v1",
            "ce-tenantid","tenant-a", "content-type","application/json");
        byte[] body="{\"orderId\":42}".getBytes(StandardCharsets.UTF_8);
        CloudEvent input=HttpMessageFactory.createReader(http,body).toEvent();
        try (CloudEventSerializer s=new CloudEventSerializer();
             CloudEventDeserializer d=new CloudEventDeserializer()) {
            s.configure(Map.of(),false);
            RecordHeaders kafka=new RecordHeaders();
            byte[] value=s.serialize("orders",kafka,input);
            if (kafka.lastHeader("ce_id")==null || kafka.lastHeader("ce-id")!=null)
                throw new AssertionError("Kafka header mapping");
            CloudEvent restored=d.deserialize("orders",kafka,value);
            Map<String,String> outgoing=new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            AtomicReference<byte[]> outputBody=new AtomicReference<>();
            HttpMessageFactory.createWriter(outgoing::put,outputBody::set).writeBinary(restored);
            if (!outgoing.get("ce-id").equals("bridge-1") || !outgoing.get("ce-tenantid").equals("tenant-a")
                || !Arrays.equals(body,outputBody.get())) throw new AssertionError("HTTP restore");
            System.out.println("PASS HTTP ce-id -> Kafka ce_id -> HTTP ce-id");
            System.out.println("PASS identity, extension and data preserved");
        }
    }
}
```

## HTTP 중계 결과

```text
PASS HTTP ce-id -> Kafka ce_id -> HTTP ce-id
PASS identity, extension and data preserved
```

HTTP binary를 읽어 Kafka binary로 쓰고 다시 HTTP binary로 변환했다. 실제 네트워크 송수신 대신 각 binding 구현을 직접 호출했다.

## 미실행 범위

- Spring Kafka listener·ErrorHandlingDeserializer·DLT 통합
- Kafka transaction·offset·리밸런싱
- HTTP 서버의 인증·응답·전송 실패
- CESQL 엔진과 Knative Trigger 실행
- Debezium CDC와 Schema Registry 통합
- OpenTelemetry span 수집

각 구성 예제는 공식 문서와 소스로 대조했으며, 위 항목의 실행 성공으로 표현하지 않는다.

## 근거

- [CloudEventSerializer 4.0.1](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/CloudEventSerializer.java)
- [KafkaMessageFactory 4.0.1](https://github.com/cloudevents/sdk-java/blob/v4.0.1/kafka/src/main/java/io/cloudevents/kafka/KafkaMessageFactory.java)
- [HTTP Basic SDK 4.0.1](https://github.com/cloudevents/sdk-java/blob/v4.0.1/docs/http-basic.md)
