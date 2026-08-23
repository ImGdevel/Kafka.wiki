# Accessing Topics' Information at Runtime

공식 문서: [Accessing Topics' Information at Runtime](https://docs.spring.io/spring-kafka/reference/retrytopic/access-topic-info-runtime.html)
기준 버전: Spring for Apache Kafka **4.1.1**

> **한 줄 요약:** 등록된 retry configuration에서 원본·retry·DLT topic의 이름과 성격을 런타임에 조회할 수 있다.

## 사용 시점

자동 생성된 destination topic을 운영 코드, 점검 API 또는 테스트에서 확인해야 할 때 사용한다. suffix와 backoff 설정으로 이름을 추측하지 않는다.

`DestinationTopicContainer`는 등록된 `DestinationTopic.Properties`를 보유하며, destination resolver는 현재 topic과 예외를 입력받아 다음 destination을 결정한다.

```mermaid
flowchart LR
    A["RetryTopicConfigurer 등록"] --> B["DestinationTopicContainer"]
    B --> C["DestinationTopic.Properties"]
    C --> D["원본 / retry / DLT 정보"]
    B --> E["DestinationTopicResolver"]
    E --> F["실패 레코드의 다음 topic 결정"]

    classDef primary fill:#f8fafc,stroke:#334155,color:#0f172a,stroke-width:1px
    classDef accent fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:1px
    classDef note fill:#eff6ff,stroke:#60a5fa,color:#1e3a8a,stroke-dasharray:3 2
    class A,B,E primary
    class C,F accent
    class D note
```

이 정보는 retry destination topology를 관찰하기 위한 것이다. 이를 수정해 이미 등록된 endpoint를 재구성하는 API는 아니다.

## 출처

- [Spring Kafka 4.1.1 Reference - Runtime Topic Information](https://docs.spring.io/spring-kafka/reference/retrytopic/access-topic-info-runtime.html)
- [DestinationTopicContainer (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DestinationTopicContainer.java)
- [DefaultDestinationTopicResolver (v4.1.1)](https://github.com/spring-projects/spring-kafka/blob/v4.1.1/spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DefaultDestinationTopicResolver.java)
