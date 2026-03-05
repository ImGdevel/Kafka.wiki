# 복제와 ISR

복제는 가용성과 데이터 보존의 기본 장치다.  
ISR은 leader 동기 상태를 빠르게 판단하는 기준점이다.

<br>
## 구성

```mermaid
flowchart LR
  L["Leader"] --> F1["Follower 0"]
  L --> F2["Follower 1"]
  F1 --> I["ISR 집합"]
  F2 --> I
```

<br>
## 핵심 포인트

- leader가 쓰기 확정의 기준이다.
- follower는 leader 로그를 복제해 장애 복구를 준비한다.
- ISR에서 이탈한 replica는 가용성 판단에 직접 반영된다.

<br>
## 설정 연동

`acks`와 `min.insync.replicas`는 함께 봐야 한다.

- `acks=all`, `min.insync.replicas=2`: 더 높은 안정성, 느린 리더 승인
- `acks=1`, `min.insync.replicas=1`: 가용성 우선, 유실 허용 범위 확대

<br>
## 운영 대응

- ISR 감소 반복은 follower 디스크/네트워크 이슈부터 점검
- leader 변경 빈도가 높으면 브로커 자원 병목 또는 네트워크 경향을 확인
- 로컬처럼 replica 수가 낮은 환경에서는 장애 전파 범위를 명확히 기록

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/design/
- https://kafka.apache.org/42/configuration/producer-configs/
