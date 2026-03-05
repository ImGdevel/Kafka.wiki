# 멱등/트랜잭션

## 멱등 프로듀서
- 동일 레코드 재전송 시 중복 기록을 줄인다.
- 핵심 설정: `enable.idempotence=true`

## 트랜잭션
- 다중 레코드 전송을 원자적으로 처리한다.
- 핵심 설정: `transactional.id`, `transaction-id-prefix`

## 단일 브로커 실습 주의
- [docker-compose.yml](https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml) 에 트랜잭션 상태 로그 관련 설정이 필요하다.

## 확인 포인트
- 커밋 케이스: 레코드 노출
- 롤백 케이스: 레코드 미노출
- 중복 전송 시 결과
