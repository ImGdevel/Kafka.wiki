# Kafka Connect

시스템 간 데이터 이동을 반복적인 배치 작업이 아닌 상시 파이프라인으로 둔다.

<br>
## 구성

```mermaid
flowchart LR
  S["Source Connector"] --> K["Kafka Topic"]
  K --> T["Transform"]
  T --> C["Sink Connector"]
```

<br>
## 핵심 개념

- Source Connector: 외부에서 Kafka로 적재
- Sink Connector: Kafka를 다른 시스템으로 전달
- Converter: 데이터 직렬화/역직렬화 포맷 담당
- Task: 커넥터 인스턴스의 실제 동작 단위

<br>
## 주요 설정

- `connector.class`
- `tasks.max`
- `topics` 또는 `topics.regex`
- `consumer/group.id`, `producer/acks`(커넥터 내부 사용 시)
- `errors.tolerance`, `errors.log.enable`

<br>
## 운영 확인 포인트

- distributed 모드일수록 worker 수와 task 할당 상태를 함께 점검
- connector 상태가 `FAILED`로 오래 붙어 있으면 전환 규칙과 offset 이동을 점검
- 재시작 시 데이터 중복 적재 경로를 중복 방지 기준과 함께 기록

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/kafka-connect/user-guide/
