# 성능 튜닝

처리는 producer, broker, consumer를 같이 본다.  
한쪽 설정만 변경해도 전체 체인이 영향을 받기 때문이다.

<br>
## 점검 순서

```mermaid
flowchart LR
  A["지표 수집"] --> B["Producer 병목 분석"]
  B --> C["Consumer 병목 분석"]
  C --> D["Broker 병목 분석"]
  D --> E["설정 1개씩 변경"]
  E --> F["재측정"]
```

<br>
## Producer 관점

- `linger.ms` 과 `batch.size`로 처리량/지연 균형
- `compression.type`은 네트워크 비용 절감 효과 확인
- `acks`와 재시도는 안정성 우선도와 직접 연결

<br>
## Consumer 관점

- `max.poll.records`는 한 번에 처리할 양을 제한한다.
- `max.poll.interval.ms`는 처리 루프와 외부 API 호출 시간과 맞춰야 한다.
- `Consumer lag`를 기준으로 병렬 처리와 키 분포를 조정한다.

<br>
## Broker 관점

- partition 수와 replica 수가 처리량과 복구시간에 직접 영향
- ISR 변동은 내부 I/O와 브로커 네트워크 부담을 가늠한다.
- 로그/세그먼트 압축 이력은 오래된 로그가 쌓였는지 확인한다.

<br>
## 실무 적용 규칙

- 동시에 1~2개 설정만 바꾼다.
- 변경 전/후 로그를 비교해 가설을 검증한다.
- 지표 반응이 없으면 설정 원점으로 되돌리고 다른 축을 바꿔 본다.

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/operations/monitoring/
- https://kafka.apache.org/42/configuration/producer-configs/
- https://kafka.apache.org/42/configuration/consumer-configs/
