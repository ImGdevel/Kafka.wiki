# 키/파티션/순서

## 원칙
- 순서는 partition 내부에서만 보장된다.
- 같은 key는 같은 partition으로 라우팅된다.

```mermaid
flowchart LR
  A["key=user-1"] --> P1["partition-0"]
  B["key=user-1"] --> P1
  C["key=user-2"] --> P2["partition-1"]
```

## 실습
```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"key":"user-1","message":"m1"}'

curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"key":"user-1","message":"m2"}'
```

확인 포인트:
- 동일 key의 partition 값
- offset 증가 순서
