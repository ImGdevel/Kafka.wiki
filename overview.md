# Kafka 개요

Kafka는 이벤트를 로그로 축적해 여러 소비자가 독립적으로 읽는 형태로 처리한다.
이 저장소는 그 동작을 작은 실습 단위로 확인한 기록이다.

<br>
## 한줄 구조

```mermaid
flowchart LR
  P["Producer"] --> T["Topic"]
  T --> B["Broker Log"]
  B --> G["Consumer Group"]
  G --> C["DB/업무 로직"]
```

<br>
## Kafka를 쓰는 이유

- 생산자와 소비자 애플리케이션을 분리할 수 있다.
- 처리 실패 시점에 따라 메시지를 재처리하기 쉬운 상태를 유지한다.
- 로그 기반으로 이벤트 이력과 현재 상태를 같이 다룰 수 있다.

<br>
## 핵심 구성

- Producer: 메시지 레코드를 토픽에 기록
- Topic: 논리적 카테고리와 보존 정책 단위
- Partition: 병렬 처리와 순서 보장 단위를 나누는 경계
- Consumer Group: 파티션 배분과 확장 지점을 제공
- Broker: 저장, 복제, 파티션 리더 역할

<br>
## 보이는 지표

- Topic 당 partition 수와 replica 수가 병목 분포를 만든다.
- Consumer lag가 커지면 처리 속도보다 조회 설계가 병목일 수 있다.
- DLT 적재량은 비즈니스 예외와 외부 의존 이슈를 구분하는 수치가 된다.

<br>
## 이 저장소 포커스

- Producer/Consumer 설정 상호작용
- 오프셋 커밋과 재처리 전략
- 리밸런싱, lag, DLT 운영
- 직렬화 방식과 스키마 변경 대응
- 성능 튜닝과 장애 복기

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/
- https://kafka.apache.org/42/design/
