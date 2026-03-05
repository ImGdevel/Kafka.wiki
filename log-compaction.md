# 로그 컴팩션

## 목적
- key별 최신 상태 유지
- 장기 누적 로그 크기 관리

## 사용 시점
- 상태 저장형 토픽
- 캐시 재구축 소스

## 핵심 설정
- `cleanup.policy=compact`
- `min.cleanable.dirty.ratio`
- `min.compaction.lag.ms`

## 주의
- tombstone 삭제 시점을 `delete.retention.ms`와 함께 확인한다.
