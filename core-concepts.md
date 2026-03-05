# 핵심 개념

## Topic
- 메시지 분류 단위.
- 예: `study-topic`.

## Partition
- 토픽 내부 로그 분할 단위.
- 병렬 처리 단위이기도 하다.
- 순서는 partition 내부에서만 보장된다.

## Offset
- partition 내 메시지 위치.
- consumer는 offset 커밋으로 재시작 지점을 관리한다.

## Consumer Group
- 같은 group 내 consumer는 partition을 분담한다.
- group이 다르면 같은 메시지를 독립 소비한다.

## Replication / ISR
- leader replica가 읽기/쓰기를 처리한다.
- follower replica가 동기화한다.
- ISR은 in-sync replica 집합이다.

## Retention / Compaction
- retention: 시간/용량 기준 삭제.
- compaction: key 기준 최신 값 유지.

다음 문서:
- [Producer](producer)
- [Consumer](consumer)
