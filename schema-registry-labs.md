# Schema Registry와 Avro 연동 실습

상위 문서: [Schema Registry](schema-registry)

2026-09-06에 독립 Registry와 Kafka 브로커에서 21개 검사를 실행했다. 스키마 등록·호환성 REST API, Confluent Avro serializer/deserializer, 실제 Kafka 바이트 전송을 사용했다. Mock Registry를 사용하지 않았다.

## 환경

| 항목 | 값 |
| --- | --- |
| Kafka broker | apache/kafka:4.1.2, 단일 KRaft |
| Registry | confluentinc/cp-schema-registry:8.3.1 |
| Registry image digest | sha256:f0cfd047a839c1ace54d93b92e3459f0d03dc3b5c9db1192a2246fd79b4f44c4 |
| Serializer·Registry client | 컨테이너 배포본 8.3.1 |
| Kafka client jar | 컨테이너 배포본 8.3.1-ccs |
| Avro | 1.12.1 |
| 컴파일 | Corretto 24.0.2, --release 17 |
| 실행 JVM | Registry 컨테이너 Temurin 25.0.3 |
| 데이터 | GenericRecord, Avro payload prefix 방식 |
| 자동 등록 | false, REST로 먼저 등록 |
| 네트워크 | 독립 Docker bridge, 호스트 포트 미공개 |

이 조합에서 아래 기능을 확인한 것이며 모든 버전의 지원·호환성 인증을 의미하지 않는다. 업무 토픽과 Registry 저장소는 단일 복제 실습 설정이다. HA·인증·TLS는 검증하지 않았다.

## Schema 행렬

| schema | 필드 | 목적 |
| --- | --- | --- |
| v1 | eventId:string, amountMinor:long | 과거 데이터 |
| v2 | v1 + currency:string, default KRW | 기본값을 사용하는 확장 |
| bad | v2 + mandatory:string, 기본값 없음 | 호환성 실패 |

v1의 eventId=e-42, amountMinor=1000을 직렬화한다. 금액의 통화가 원래 KRW였다는 의미는 예제의 전제다. default를 읽는 데 성공했다고 실제 과거 업무 데이터의 의미까지 검증된 것은 아니다.

## 결과

| 검사 | 관측 |
| --- | --- |
| 1–3 | v1 등록, 동일 등록의 ID 재사용, 불필요한 version 증가 없음 |
| 4–5 | v2의 backward 검사 통과, subject version 2 등록 |
| 6–8 | 기본값 없는 필수 필드 추가 거절, HTTP 409, version 유지 |
| 9–10 | prefix에서 v1 schema ID 확인, REST ID 조회로 writer schema 복원 |
| 11 | 기본 Generic reader는 writer schema 사용 |
| 12 | 명시한 v2 reader가 과거 바이트의 currency에 KRW 적용 |
| 13 | v1 reader가 v2 데이터를 읽고 추가 필드 제외 |
| 14 | 호환되지 않는 명시적 reader의 역직렬화 실패 |
| 15 | 잘못된 wire prefix 거절 |
| 16–17 | 실제 Kafka 전송 후 바이트 일치, v2 reader로 과거 이벤트 복원 |
| 18–21 | 직전 버전과 전체 과거 버전의 호환성 차이 재현 |

실제 실행의 마지막 출력:

```text
RESULT 21 checks passed; subject=registry-lab-4e7ba5d0-e4aa-438d-b6e4-1e3e3cf91852-value
```

실행 시 로깅 binder 부재와 JDK의 Unsafe 경고가 출력됐지만 예외 없이 21개 assertion을 통과했다. 이 실습 classpath의 로그 출력을 운영 logging 구성으로 사용하는 것은 아니다.

## Generic reader와 최신 버전

Registry에 v2를 등록한 뒤 v1 바이트를 기본 Generic reader로 읽으면 결과 schema에는 currency가 없다. 등록 이력의 latest를 자동 reader schema로 선택하는 동작이 아니기 때문이다.

이번 실습은 deserialize의 reader schema 인자에 v2를 명시해 Avro projection을 검사했다. Spring의 실제 consumer에서 같은 결과를 원하면 사용하는 deserializer, 생성한 SpecificRecord, reader 선택 설정을 별도로 확인한다. REST 등록만으로 기존 애플리케이션의 DTO가 바뀌지 않는다.

## Transitive 반례

추가 subject 두 개로 다음 이력을 만든다.

| 버전 | 필드 |
| --- | --- |
| h1 | x:string, 기본값 없음 |
| h2 | 필드 없음 |
| h3 | x:int, default 0 |

h2는 h1의 x를 무시하며 읽을 수 있다. h3는 h2에 없는 x를 기본값 0으로 읽을 수 있다. 하지만 h3가 h1의 string x를 int로 읽을 수는 없다.

실제로 BACKWARD subject에는 h3가 등록됐고, BACKWARD_TRANSITIVE subject에는 HTTP 409로 거절됐다. 직전 버전 검사 통과를 장기 DLT·과거 토픽 전체에 대한 호환성 증거로 사용하면 안 된다.

## Kafka 전송 범위

Confluent serializer가 생성한 bytes를 ByteArraySerializer로 Kafka에 넣고 ByteArrayDeserializer로 꺼낸 뒤 Confluent deserializer에 전달했다. 전송 전후 bytes를 비교하고 reader schema를 명시하여 과거 이벤트를 복원했다.

이는 serializer와 broker 전송을 분리해 wire 표현을 관찰하는 구성이다. KafkaProducer의 value.serializer에 KafkaAvroSerializer를 직접 지정한 통합 경로나 Spring listener container는 이번 실행에 포함하지 않는다. 원문을 DLT에서 다루는 경우의 바이트 보존을 이해하기 위한 검사이며 실제 DLT 라우팅을 실행한 것은 아니다.

## 재현

Docker와 JDK 17 이상이 필요하다. 아래 Java 소스를 RegistryChecks.java로 저장하고 새 작업 폴더에서 실행한다. 컨테이너·네트워크 이름이 이미 존재한다면 소유자를 확인하고 다른 이름을 사용한다.

PowerShell 기동 명령:

```powershell
docker network create kafka-wiki-schema-20260906
docker run --detach --name kafka-wiki-schema-broker --network kafka-wiki-schema-20260906 --memory 1g -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka-wiki-schema-broker:9092 -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 apache/kafka:4.1.2
docker run --detach --name kafka-wiki-registry --network kafka-wiki-schema-20260906 --memory 1g -e SCHEMA_REGISTRY_HOST_NAME=kafka-wiki-registry -e SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081 -e SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS=PLAINTEXT://kafka-wiki-schema-broker:9092 -e SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR=1 -e SCHEMA_REGISTRY_HEAP_OPTS='-Xms256m -Xmx512m' confluentinc/cp-schema-registry:8.3.1
docker logs kafka-wiki-registry --tail 10
```

Registry의 Server started 로그를 확인한다. 컨테이너의 배포 라이브러리를 그대로 사용한다. Windows로 symlink를 직접 복사하지 않도록 컨테이너 안에서 실제 jar로 복사한 뒤 가져온다.

```powershell
docker exec kafka-wiki-registry sh -c 'mkdir -p /tmp/lab-jars && cp -L /usr/share/java/kafka-serde-tools/*.jar /tmp/lab-jars/'
docker exec kafka-wiki-registry sh -c 'cp -L /usr/share/java/schema-registry/kafka-clients-8.3.1-ccs.jar /tmp/lab-jars/'
docker cp kafka-wiki-registry:/tmp/lab-jars ./compile-jars
javac --release 17 -cp "./compile-jars/*" RegistryChecks.java
docker cp ./RegistryChecks.class kafka-wiki-registry:/tmp/RegistryChecks.class
docker exec kafka-wiki-registry java -cp "/tmp/lab-jars/*:/tmp" RegistryChecks
```

jar 경로는 8.3.1 이미지 기준이다. 다른 이미지에서 경로와 의존 버전이 같다고 가정하지 않는다. 이 방식은 재현용이며 애플리케이션 의존성 관리 방식을 대체하지 않는다.

## 전체 코드

실제로 컴파일·실행한 전체 소스다. HTTP 성공·실패 상태와 Avro 결과를 assertion으로 검사한다.

```java
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import com.fasterxml.jackson.databind.*;
import org.apache.avro.Schema;
import org.apache.avro.generic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.*;
import io.confluent.kafka.serializers.*;

public class RegistryChecks {
    static final String URL="http://localhost:8081";
    static final String BOOT="kafka-wiki-schema-broker:9092";
    static final String TOPIC="registry-lab-"+UUID.randomUUID();
    static final String SUBJECT=TOPIC+"-value";
    static final ObjectMapper JSON=new ObjectMapper();
    static final HttpClient HTTP=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    static int checks;
    static final String V1="""
        {"type":"record","name":"OrderCreated","namespace":"example","fields":[
          {"name":"eventId","type":"string"},{"name":"amountMinor","type":"long"}]}
        """;
    static final String V2="""
        {"type":"record","name":"OrderCreated","namespace":"example","fields":[
          {"name":"eventId","type":"string"},{"name":"amountMinor","type":"long"},
          {"name":"currency","type":"string","default":"KRW"}]}
        """;
    static final String BAD="""
        {"type":"record","name":"OrderCreated","namespace":"example","fields":[
          {"name":"eventId","type":"string"},{"name":"amountMinor","type":"long"},
          {"name":"currency","type":"string","default":"KRW"},
          {"name":"mandatory","type":"string"}]}
        """;
    static HttpResponse<String> request(String method,String path,Object body) throws Exception {
        HttpRequest.Builder b=HttpRequest.newBuilder(URI.create(URL+path))
            .timeout(Duration.ofSeconds(15)).header("Content-Type","application/vnd.schemaregistry.v1+json");
        b.method(method,body==null?HttpRequest.BodyPublishers.noBody()
            :HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        return HTTP.send(b.build(),HttpResponse.BodyHandlers.ofString());
    }
    static Map<String,String> schema(String text) { return Map.of("schemaType","AVRO","schema",text); }
    static JsonNode success(String method,String path,Object body) throws Exception {
        HttpResponse<String> r=request(method,path,body);
        if(r.statusCode()!=200) throw new AssertionError(r.statusCode()+" "+r.body());
        return JSON.readTree(r.body());
    }
    static int register(String subject,String schema) throws Exception {
        return success("POST","/subjects/"+subject+"/versions",schema(schema)).get("id").asInt();
    }
    static boolean compatible(String subject,String version,String schema) throws Exception {
        return success("POST","/compatibility/subjects/"+subject+"/versions/"+version,schema(schema))
            .get("is_compatible").asBoolean();
    }
    static void check(boolean ok,String label) {
        if(!ok) throw new AssertionError(label);
        System.out.println("PASS "+(++checks)+" "+label);
    }
    public static void main(String[] args) throws Exception {
        success("PUT","/config/"+SUBJECT,Map.of("compatibility","BACKWARD"));
        int id1=register(SUBJECT,V1);
        check(id1>0,"v1 registered");
        check(register(SUBJECT,V1)==id1,"same schema registration reuses ID");
        check(success("GET","/subjects/"+SUBJECT+"/versions",null).size()==1,"same registration adds no version");
        check(compatible(SUBJECT,"latest",V2),"defaulted field is backward compatible");
        int id2=register(SUBJECT,V2);
        check(id2!=id1 && success("GET","/subjects/"+SUBJECT+"/versions/latest",null)
            .get("version").asInt()==2,"v2 has separate ID and subject version");
        check(!compatible(SUBJECT,"latest",BAD),"new required field without default fails compatibility");
        check(request("POST","/subjects/"+SUBJECT+"/versions",schema(BAD)).statusCode()==409,"incompatible registration rejected HTTP 409");
        check(success("GET","/subjects/"+SUBJECT+"/versions",null).size()==2,"rejection adds no version");
        Schema s1=new Schema.Parser().parse(V1),s2=new Schema.Parser().parse(V2);
        GenericRecord old=new GenericData.Record(s1);old.put("eventId","e-42");old.put("amountMinor",1000L);
        Map<String,Object> config=new HashMap<>();
        config.put("schema.registry.url",URL);
        config.put("auto.register.schemas",false);
        try(KafkaAvroSerializer serializer=new KafkaAvroSerializer();
            KafkaAvroDeserializer decoder=new KafkaAvroDeserializer()) {
            serializer.configure(config,false);decoder.configure(config,false);
            byte[] bytes=serializer.serialize(TOPIC,old);
            check(bytes[0]==0 && ByteBuffer.wrap(bytes,1,4).getInt()==id1,"payload prefix carries v1 schema ID");
            Schema fetched=new Schema.Parser().parse(success("GET","/schemas/ids/"+id1,null).get("schema").asText());
            check(fetched.equals(s1),"schema ID lookup returns writer schema");
            GenericRecord defaultRead=(GenericRecord)decoder.deserialize(TOPIC,bytes);
            check(defaultRead.getSchema().getField("currency")==null,"default generic reader uses writer schema, not latest");
            GenericRecord upgraded=(GenericRecord)decoder.deserialize(TOPIC,bytes,s2);
            check(upgraded.get("currency").toString().equals("KRW")
                && upgraded.get("eventId").toString().equals("e-42"),"explicit v2 reader supplies default for old bytes");
            GenericRecord current=new GenericData.Record(s2);
            current.put("eventId","e-43");current.put("amountMinor",2000L);current.put("currency","USD");
            GenericRecord projected=(GenericRecord)decoder.deserialize(TOPIC,serializer.serialize(TOPIC,current),s1);
            check(projected.getSchema().equals(s1) && projected.get("eventId").toString().equals("e-43"),"old reader projects v2 bytes");
            boolean failed=false;
            try { decoder.deserialize(TOPIC,bytes,new Schema.Parser().parse(BAD)); }
            catch(SerializationException expected) { failed=true; }
            check(failed,"incompatible explicit reader fails deserialization");
            byte[] malformed=bytes.clone();malformed[0]=99;failed=false;
            try { decoder.deserialize(TOPIC,malformed); }
            catch(SerializationException expected) { failed=true; }
            check(failed,"invalid wire prefix rejected");
            try(Admin a=Admin.create(Map.of("bootstrap.servers",BOOT))) {
                a.createTopics(List.of(new NewTopic(TOPIC,1,(short)1))).all().get(15,TimeUnit.SECONDS);
            }
            try(KafkaProducer<String,byte[]> p=new KafkaProducer<>(
                    Map.of("bootstrap.servers",BOOT),new StringSerializer(),new ByteArraySerializer())) {
                p.send(new ProducerRecord<>(TOPIC,0,"order-42",bytes)).get(15,TimeUnit.SECONDS);
            }
            Properties cp=new Properties();cp.put("bootstrap.servers",BOOT);cp.put("group.id",TOPIC);
            cp.put("enable.auto.commit","false");
            try(KafkaConsumer<String,byte[]> c=new KafkaConsumer<>(cp,new StringDeserializer(),new ByteArrayDeserializer())) {
                TopicPartition tp=new TopicPartition(TOPIC,0);c.assign(List.of(tp));c.seekToBeginning(List.of(tp));
                long end=System.nanoTime()+Duration.ofSeconds(15).toNanos();
                ConsumerRecord<String,byte[]> received=null;
                while(received==null && System.nanoTime()<end)
                    for(ConsumerRecord<String,byte[]> r:c.poll(Duration.ofMillis(200))) received=r;
                check(received!=null && Arrays.equals(bytes,received.value()),"Kafka transport preserves Avro wire bytes");
                GenericRecord replay=(GenericRecord)decoder.deserialize(TOPIC,received.value(),s2);
                check(replay.get("eventId").toString().equals("e-42")
                    && replay.get("currency").toString().equals("KRW"),"broker read with v2 reader restores old event");
            }
        }
        // Pairwise backward compatibility does not imply compatibility with all history.
        String t1="{\"type\":\"record\",\"name\":\"History\",\"fields\":[{\"name\":\"x\",\"type\":\"string\"}]}";
        String t2="{\"type\":\"record\",\"name\":\"History\",\"fields\":[]}";
        String t3="{\"type\":\"record\",\"name\":\"History\",\"fields\":[{\"name\":\"x\",\"type\":\"int\",\"default\":0}]}";
        String pair=TOPIC+"-pair",all=TOPIC+"-all";
        success("PUT","/config/"+pair,Map.of("compatibility","BACKWARD"));
        register(pair,t1);register(pair,t2);
        check(compatible(pair,"latest",t3),"v3 can read latest v2");
        check(!compatible(pair,"1",t3),"v3 cannot read oldest v1");
        register(pair,t3);
        check(success("GET","/subjects/"+pair+"/versions",null).size()==3,"pairwise BACKWARD accepts v3");
        success("PUT","/config/"+all,Map.of("compatibility","BACKWARD_TRANSITIVE"));
        register(all,t1);register(all,t2);
        check(request("POST","/subjects/"+all+"/versions",schema(t3)).statusCode()==409,"BACKWARD_TRANSITIVE rejects v3");
        System.out.println("RESULT "+checks+" checks passed; subject="+SUBJECT);
    }
}
```

## 한계와 정리

- Avro GenericRecord만 검사했다. Protobuf·JSON Schema·SpecificRecord는 미검증이다.
- Registry 장애 시 cache 동작, 인증, 다중 노드, 재시작 영속성은 미검증이다.
- 환경 간 schema ID 이전과 과거 schema 삭제 영향은 미검증이다.
- 실제 업무 의미·Spring 애플리케이션 호환성·DLT 서비스는 검증하지 않았다.

실습 종료 후 아래 컨테이너와 네트워크를 정리했다. 영속 볼륨을 연결하지 않아 실습 schema·topic도 함께 제거됐다. 다운로드한 이미지는 남긴다.

```powershell
docker stop kafka-wiki-registry kafka-wiki-schema-broker
docker rm kafka-wiki-registry kafka-wiki-schema-broker
docker network rm kafka-wiki-schema-20260906
```

## 근거

- [Registry Docker 설정](https://docs.confluent.io/platform/current/installation/docker/config-reference.html)
- [Registry REST API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
- [호환성 정책](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Deserializer reader schema API 8.3.1](https://github.com/confluentinc/schema-registry/blob/v8.3.1/avro-serializer/src/main/java/io/confluent/kafka/serializers/KafkaAvroDeserializer.java)
