# Kafka Connect

Kafka와 외부 시스템을 플러그인으로 연결하는 실행 경로다.

<br />
## 구성

```mermaid
flowchart LR
  Src["Source Connector"] --> Topic["Kafka Topic"]
  Topic --> Snk["Sink Connector"]
  Snk --> System["DB / Search / API"]
```

<br />
## 설정 포인트

- Source/Sink는 별도 커넥터 타입으로 관리한다.
- `connector.class`, `topics`, `tasks.max`를 먼저 고정한다.
- 변환이 필요하면 `transforms`를 명시한다.

<br />
## 동작 점검

- 커넥터 상태는 RUNNING/FAILED를 먼저 본다.
- 오류 건수는 별도 알람 규칙으로 분리한다.
- 오프셋 기반 상태를 유지해 재시작 시 재처리를 점검한다.

<br />
## 테스트 명령

```bash
curl -s http://localhost:8083/connectors
curl -s -X PUT -H "Content-Type: application/json" --data @connector.json http://localhost:8083/connectors/my-conn/config
```
