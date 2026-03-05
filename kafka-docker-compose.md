# docker compose 기동 실패

## 증상
- `docker compose up -d` 실패
- 이미지 태그 pull 오류

## 원인
- 존재하지 않는 Kafka 이미지 태그 사용

## 조치
- [docker-compose.yml](https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml)에서 이미지 태그 교정
- 컨테이너 재기동 후 브로커 상태 확인

## 확인
- 앱 기동 후 메시지 발행/소비 정상 동작
