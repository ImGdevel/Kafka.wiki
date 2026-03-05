# 로컬 실행: docker-compose(KRaft)

## 설정 파일
- [docker-compose.yml](https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml)
- [kafka-study/src/main/resources/application.yaml](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/resources/application.yaml)

## 실행
```bash
docker compose up -d
docker compose ps
```

## 앱 실행
```bash
./gradlew :kafka-study:bootRun
```

## 메시지 테스트
```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"message":"hello kafka"}'
```

## 종료
```bash
docker compose down -v
```

문제 발생 시: [docker compose 기동 실패](kafka-docker-compose)
