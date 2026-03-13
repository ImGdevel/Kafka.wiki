# 컨슈머 그룹 리밸런싱 문제

## 1. 언제 발생하는가

| 트리거 | 설명 |
|---|---|
| 컨슈머 인스턴스 추가 | 새 앱 기동, scale-out |
| 컨슈머 인스턴스 제거 | 앱 종료, scale-in |
| 앱 재시작 | 배포, 크래시 후 재기동 |
| `session.timeout.ms` 초과 | 컨슈머가 일정 시간 heartbeat 미전송 시 브로커가 사망으로 판단 |
| `max.poll.interval.ms` 초과 | `poll()` 호출 간격이 설정값 초과 (처리 지연) |

---

## 2. 어떤 문제가 생기는가

### Eager Rebalancing (기본 동작, RangeAssignor / RoundRobinAssignor)

```
리밸런싱 트리거
  → 그룹 내 모든 컨슈머가 보유 파티션을 전부 반납
  → Coordinator가 새 할당 계산
  → 모든 컨슈머가 새 파티션 할당받아 소비 재개
```

**문제:**
- **Stop-The-World**: 파티션 반납 ~ 재할당 완료 기간 동안 **그룹 전체 소비 중단**
- **RangeAssignor 부하 불균형**: 파티션이 컨슈머 순서대로 연속 배정되어 특정 컨슈머에 쏠릴 수 있음

```
예시 — RangeAssignor, 3 토픽 × 3 파티션, 컨슈머 2개:
  Consumer-1: topic-A[0,1], topic-B[0,1], topic-C[0,1]  (6개)
  Consumer-2: topic-A[2],   topic-B[2],   topic-C[2]    (3개)
  → 부하 불균형
```

---

## 3. 어떻게 해결하는가

### CooperativeStickyAssignor

```
리밸런싱 트리거
  1라운드: 이동이 필요한 파티션만 선별하여 반납
  → 나머지 파티션은 계속 소비 (중단 없음)
  2라운드: 반납된 파티션을 새 컨슈머에게 배정
  → 전체 소비 중단 없이 점진적 재할당 완료
```

| 항목 | RangeAssignor (기본) | CooperativeStickyAssignor |
|---|---|---|
| 리밸런싱 방식 | Eager (전체 반납) | Cooperative (점진 이동) |
| 소비 중단 | Stop-The-World | 없음 (이동 파티션만 순간 중단) |
| 할당 안정성 | 낮음 | 높음 (Sticky) |
| 부하 균등성 | RangeAssignor는 불균형 가능 | 균등 배분 |

> **주의**: 기존 컨슈머(RangeAssignor)와 새 컨슈머(CooperativeStickyAssignor)가 동일 그룹에 혼재하면 프로토콜 불일치로 무한 리밸런싱이 발생한다. 모든 인스턴스를 동시에 재시작해야 한다.

---

## 4. 현재 코드 적용 결과

**`notification-worker-app/application.yaml`**

```yaml
consumer:
  partition-assignment-strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

**`kafka-study/application.yaml`** — 기존부터 설정됨

```yaml
consumer:
  partition-assignment-strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

---

## 5. 실제 동작 확인 (시나리오 테스트)

worker-app 재시작 시 **2단계 리밸런싱** 확인:

```
1라운드 (generation 7): 기존 컨슈머들이 파티션 반납 + 신규 컨슈머가 임시로 모든 파티션 할당
  [consumer-1] Revoke previously assigned partitions notification.requested-0
  [consumer-2] Revoke previously assigned partitions notification.requested-1
  [consumer-3] Revoke previously assigned partitions notification.requested-2
  → 신규 컨슈머(consumer-1-new): Assignment(partitions=[0,1,2])

2라운드 (generation 8): 3개 컨슈머에게 1개씩 균등 배분
  consumer-1-new → [notification.requested-0]
  consumer-2-new → [notification.requested-1]
  consumer-3-new → [notification.requested-2]
```

관련 문서: [클러스터 시나리오 테스트 결과](notification-clustering-test-results)
