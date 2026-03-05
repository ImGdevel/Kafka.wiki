# 성능 튜닝

처리량과 지연은 같은 수치에서 동시에 최적화되지 않는다.

<br />
## 병목 구분

```mermaid
flowchart LR
  P["Producer"] --> N["네트워크"]
  N --> B["Broker"]
  B --> C["Consumer"]
  B --> S["스토리지"]
```

<br />
## Producer 튜닝

- `linger.ms`를 올리면 요청 횟수가 줄고 지연이 증가한다.
- `batch.size`는 적정 배치량을 만든다.
- 압축 사용은 네트워크 절약, CPU 상승으로 트레이드오프가 생긴다.

<br />
## Consumer 튜닝

- `max.poll.records`를 통해 처리 폭을 맞춘다.
- `fetch.max.wait.ms`는 응답 지연과 호출 횟수를 조정한다.
- 외부 의존 처리 시간은 lag에 직접 반영된다.

<br />
## Broker 튜닝

- 파티션 수를 늘리면 병렬성은 늘지만 파티션 수를 과도하게 키우면 오버헤드가 증가한다.
- 복제 수와 disk throughput는 대용량 처리에서 병목이 된다.
- `num.replica.fetchers`는 follower 처리량에 영향 준다.

<br />
## 점검 방법

- 변경은 한 항목씩 적용한다.
- 변화 전후 lag, CPU, throughput를 함께 비교한다.
- 임계치 넘김이 반복되면 설정 재조정 후 테스트한다.
