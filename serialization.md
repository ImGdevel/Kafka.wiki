# 직렬화/역직렬화

## 선택 기준
- 단순 문자열: `StringSerializer/StringDeserializer`
- 구조화 데이터: JSON 또는 Avro/Protobuf

## 체크 항목
- producer/consumer serializer 쌍 일치
- schema 변경 시 호환성
- 오류 데이터 처리 경로(DLT)

## 실무 팁
- 메시지 버전 필드를 payload에 둔다.
- 역직렬화 실패는 별도 토픽으로 분리한다.

관련 문서: [멱등/트랜잭션](idempotent-producer-exactly-once)
