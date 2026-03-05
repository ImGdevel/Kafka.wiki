# Consumer Lag 모니터링

Lag는 실무에서 가장 먼저 보는 지표다.

<br />
## 핵심 정의

```mermaid
flowchart LR
  E["log end offset"] --> D["lag 계산"]
  C["committed offset"] --> D
  D --> L["미처리 메시지"]
```

<br />
## 확인 명령

```bash
./bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group study-group --describe
```

<br />
## 기준 항목

| 항목 | 확인 방식 |
|---|---|
| 파티션별 lag | 높은 순 정렬 |
| 전체 그룹 lag | 그룹 총합 추이 |
| 재조정 빈도 | group 상태 로그 |

<br />
## 운영 반응

- lag 상위 파티션부터 처리 경로를 분리 점검한다.
- lag가 누적되면 컨슈머 처리량 vs 외부 I/O를 분리한다.
- 장애 후 lag 복귀 시간은 SLO에 포함한다.
