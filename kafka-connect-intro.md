# Kafka Connect 입문

심화 문서: [Debezium CDC와 복구](debezium-cdc-recovery)

Kafka Connect는 외부 시스템과 Kafka 사이의 데이터 이동을 “코드 작성”보다 “연결 파이프라인 운영” 관점에서 다룰 때 선택하는 도구다.

이 저장소 기준으로는 아직 Connect를 상시 운영하지 않는다.
그래서 이 문서는 도입 판단 기준과 로컬 검증 절차를 짧게 정리한다.

<br />

## 【언제 Connect를 쓰고, 언제 애플리케이션 코드를 쓰는가】

Connect를 우선 검토하는 경우:
- 외부 시스템 연동이 반복적이고, 로직보다 안정적 수집/적재가 중요한 경우
- 소스/싱크가 늘어날 가능성이 크고 운영 API로 제어해야 하는 경우
- 오프셋, 재시도, 태스크 분산 같은 운영 기능을 프레임워크에 맡기고 싶은 경우

애플리케이션 코드를 유지하는 경우:
- 메시지 처리 과정에 비즈니스 규칙이 깊게 들어가는 경우
- 트랜잭션 경계가 서비스 로직과 강하게 결합된 경우
- 커넥터 설정만으로 표현하기 어려운 분기/보상 로직이 필요한 경우

<br />

## 【Connect 내부 구성에서 먼저 보는 항목】

```mermaid
flowchart LR
  C1["외부 시스템"]
  C2["Connector"]
  C3["Task"]
  C4["Kafka Topic"]
  C5["Offset / Config / Status 내부 토픽"]

  C1 --> C2
  C2 --> C3
  C3 --> C4
  C2 --> C5

  classDef primary fill:#e5e7eb,stroke:#1f2937,color:#1f2937,stroke-width:1px
  classDef accent fill:#9ca3af,stroke:#1f2937,color:#1f2937,stroke-width:1px
  class C1,C4 primary
  class C2,C3,C5 accent
```

핵심은 Connector와 Task를 운영 단위로 분리해 보는 것이다.

- Connector: 연결 정의와 설정 단위
- Task: 실제 병렬 실행 단위
- 내부 토픽: 설정/오프셋/상태 저장소

Distributed 모드에서는 내부 토픽 품질이 전체 안정성을 좌우한다.

<br />

## 【실무에서 먼저 고정하는 설정 포인트】

- 내부 설정 토픽(connect-configs), 오프셋 토픽(connect-offsets), 상태 토픽(connect-status)의 복제 계수
- Converter 설정(문자열/JSON/Avro 등)과 스키마 정책
- tasks.max 값과 파티션 수의 균형
- 오류 허용 정책(errors.tolerance)과 실패 레코드 처리 정책

개발 환경에서는 복제 계수를 1로 두는 경우가 많지만, 운영에서는 브로커 장애 전파를 반드시 고려한다.

<br />

## 【현재 저장소 기준 로컬 검증 순서】

적용 위치:
- [docker-compose.yml](https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml)

로컬 검증 흐름:

1. Connect 워커 기동

```bash
docker compose up -d kafka-connect
curl http://localhost:8083/
```

2. 플러그인 확인

```bash
curl http://localhost:8083/connector-plugins
```

3. FileStream Source 등록 후 토픽 유입 확인

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "file-source-connector",
    "config": {
      "connector.class": "org.apache.kafka.connect.file.FileStreamSourceConnector",
      "tasks.max": "1",
      "file": "/tmp/kafka-connect-data/test.txt",
      "topic": "file-topic"
    }
  }'
```

4. 컨슈머로 결과 확인

```bash
docker exec -it kafka kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic file-topic \
  --from-beginning
```

이 정도까지 확인되면 Connect 워커, 커넥터 등록, 토픽 유입 경로가 정상이라는 판단 근거가 된다.

<br />

## 【운영 시점 체크 포인트】

- 재시작 이후에도 오프셋이 이어지는지
- 커넥터 상태가 FAILED로 전환되는 패턴이 있는지
- 입력 시스템 지연이 커질 때 Task 수 조정으로 회복 가능한지
- 데이터 포맷 변경 시 Converter/스키마 충돌이 발생하는지

Connect는 “코드 없는 연동”이 아니라 “운영 대상이 늘어나는 구조”라는 관점으로 보는 편이 맞다.

<br />

## 【Streams와 경계】

- Connect: 시스템 간 데이터 이동 중심
- Streams: Kafka 내부 스트림 가공/집계 중심

스트림 변환이 본질이면 [Kafka Streams 입문](kafka-streams-intro),
연동 자동화가 본질이면 Connect가 맞다.

<br />

## Reference
- https://kafka.apache.org/documentation/#connect
- https://kafka.apache.org/quickstart
- https://kafka.apache.org/41/generated/connect_config.html
