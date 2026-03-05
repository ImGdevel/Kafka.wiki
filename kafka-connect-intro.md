# Kafka Connect 입문

## 목적
- 외부 시스템과 Kafka 연동 자동화
- 커넥터 설정 중심 운영

## 구성
- source connector: 외부 -> Kafka
- sink connector: Kafka -> 외부

## 로컬 확인
- [docker-compose.yml](https://github.com/ImGdevel/spring_kafka/blob/main/docker-compose.yml)
- Connect REST API 상태

## 운영 체크
- connector 상태(FAILED/RUNNING)
- task 오류 로그
- 재시도/오프셋 상태
