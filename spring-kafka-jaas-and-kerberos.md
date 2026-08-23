# JAAS and Kerberos

상위 문서: [Using Spring for Apache Kafka](spring-kafka-using-spring)
공식 문서: [JAAS and Kerberos](https://docs.spring.io/spring-kafka/reference/kafka/kerberos.html)
기준 버전: Spring Kafka 4.1.1

> **Kerberos로 Kafka 클라이언트를 인증해야 하면, `KafkaJaasLoginModuleInitializer` Bean이 JVM의 `KafkaClient` JAAS 항목을 애플리케이션 시작 시 등록한다.**

## 사용 시점

Kafka 브로커가 Kerberos 인증을 요구하고, producer·consumer가 keytab과 principal을 사용해 로그인해야 할 때 사용한다. 이 Bean은 Kafka 브로커 인증 자체를 수행하지 않는다. Kafka 클라이언트가 읽을 **JAAS 로그인 모듈 설정을 JVM에 준비**하는 역할이다.

애플리케이션을 실행할 때 `-Djava.security.auth.login.config=...`로 별도 JAAS 파일을 지정했다면, 그 파일의 설정이 우선하며 이 Bean은 프로그램 방식 설정을 덮어쓰지 않는다.

## 공식 구성

Reference는 `KafkaJaasLoginModuleInitializer`를 Spring Bean으로 등록하고 control flag와 로그인 모듈 옵션을 설정한다. 기본 로그인 모듈은 `com.sun.security.auth.module.Krb5LoginModule`이고, 기본 control flag는 `REQUIRED`다.

```java
@Bean
KafkaJaasLoginModuleInitializer jaasConfig() throws IOException {
    KafkaJaasLoginModuleInitializer initializer = new KafkaJaasLoginModuleInitializer();
    initializer.setControlFlag(KafkaJaasLoginModuleInitializer.ControlFlag.REQUIRED);
    initializer.setOptions(Map.of(
            "useKeyTab", "true",
            "storeKey", "true",
            "keyTab", "<keytab-path>",
            "principal", "<principal>"));
    return initializer;
}
```

`keyTab` 경로와 `principal`은 배포 환경의 인증 정보다. 위 예시는 값을 표시하지 않으며, 실제 keytab·자격 증명은 소스 코드나 Wiki에 기록하지 않는다.

<u>Reference의 예제는 `setControlFlag("REQUIRED")`를 사용하지만, 4.1.1 소스의 공개 setter는 `ControlFlag` enum을 받는다.</u> 따라서 위처럼 `KafkaJaasLoginModuleInitializer.ControlFlag.REQUIRED`를 전달하는 것이 4.1.1 구현에 맞는다.

## 구성 요소와 호출 관계

```mermaid
flowchart LR
    B[KafkaJaasLoginModuleInitializer Bean] --> S[Spring singleton 초기화 완료]
    S --> A[afterSingletonsInstantiated]
    A --> J[KafkaClient JAAS 항목 등록]
    J --> C[JVM JAAS Configuration]
    C --> K[Kafka Producer 또는 Consumer]
    K --> R[Kerberos 로그인 모듈]
    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class B,A,J accent
    class S,C,K,R primary
```

## 구현 확인

`KafkaJaasLoginModuleInitializer`는 `SmartInitializingSingleton`과 `DisposableBean`의 구현체다. Spring이 모든 singleton Bean 생성을 끝내면 `afterSingletonsInstantiated()`를 호출한다.

이 메서드는 실행 시작 시 `java.security.auth.login.config` 시스템 속성이 없었던 경우에만 다음 순서로 동작한다.

1. `loginModule`, `controlFlag`, `options`로 `AppConfigurationEntry`를 만든다.
2. 이름이 `KafkaClient`인 JAAS 항목으로 등록한다.
3. 기존 JVM `Configuration`을 delegate로 보관하는 `InternalConfiguration`을 설치한다.
4. 이후 생성되는 Kafka 클라이언트는 `KafkaClient` 이름으로 이 JAAS 항목을 조회해 로그인 모듈을 사용한다.

`InternalConfiguration#getAppConfigurationEntry()`는 기존 설정에 같은 이름의 항목이 있으면 그것을 반환하고, 없을 때만 initializer가 만든 항목을 반환한다. `destroy()`는 프로그램 방식 설정을 사용했던 경우 `java.security.auth.login.config` 속성을 정리한다.

## 설정 경계

- `KafkaJaasLoginModuleInitializer`는 **JVM 전체 JAAS `Configuration`**에 영향을 준다. 하나의 JVM에서 여러 Kafka 인증 구성을 독립적으로 운용해야 한다면 `KafkaClient` 항목이 공유되는 점을 먼저 확인한다.
- 이미 `java.security.auth.login.config`를 실행 옵션으로 지정한 경우에는 프로그램 방식 설정이 적용되지 않는다. 파일 방식과 Bean 방식을 동시에 설정해 결과를 기대하면 안 된다.
- 이 Bean은 JAAS 항목만 만든다. 브로커 주소, 보안 프로토콜, SASL 메커니즘 같은 Kafka 클라이언트 연결 속성은 producer·consumer 설정에서 별도로 구성한다.

## 라이브러리 소스

- [공식 Reference 원문](https://docs.spring.io/spring-kafka/reference/kafka/kerberos.html)
- [Reference 원본 4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka-docs/src/main/antora/modules/ROOT/pages/kafka/kerberos.adoc)
- [KafkaJaasLoginModuleInitializer 구현 4.1.1](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/security/jaas/KafkaJaasLoginModuleInitializer.java)
