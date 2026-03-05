# 복제/ISR

## 구성
- leader replica: 읽기/쓰기 처리
- follower replica: leader 동기화
- ISR: 동기화 상태 replica 집합

## 안정성 설정
- `acks=all`
- `min.insync.replicas`

## 점검
- under-replicated partitions
- leader 선출 이벤트
- broker 장애 시 데이터 가용성

관련 문서: [Consumer Lag 모니터링](monitoring-consumer-lag)
