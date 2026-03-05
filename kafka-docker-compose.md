# Docker Compose 운영 가이드

로컬 재현과 장애 재현에서 동일한 기준을 유지하는 용도로 관리한다.

<br>
## 구조

```mermaid
flowchart LR
  F["docker-compose.yml"] --> K["Kafka 1 Broker"]
  K --> A["kafka-study app"]
  K --> M["management/확인 포인트"]
```

<br>
## 실행 명령

```bash
docker compose up -d
docker compose ps
docker compose logs -f kafka
docker compose down -v
```

<br>
## 주요 체크

- 포트 충돌: 기본 `9092` 점유 여부
- listener 설정: `PLAINTEXT://localhost:9092`가 앱 접근과 일치하는지
- 토픽 생성 정책: auto create 허용 여부
- 볼륨 유지: `down -v`는 상태 삭제를 동반

<br>
## 장애 대응

- broker 미기동: 컨테이너 재시작 상태와 환경변수 오타 확인
- 반복 실패: 이미지/볼륨 상태 초기화로 클린 재생성
- 앱 기동 실패: `KAFKA_ADVERTISED_LISTENERS`와 consumer 설정의 bootstrap 주소 일치 확인

<br>
## 참고(공식 문서)

- https://kafka.apache.org/42/getting-started/docker/
- https://kafka.apache.org/42/configuration/
