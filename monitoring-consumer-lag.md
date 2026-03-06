# Consumer Lag 모니터링

Consumer Lag은 소비 지연의 결과값이다.

이 문서에서는 지금 프로젝트 로컬 환경에서 바로 볼 수 있는 Lag 확인 절차만 정리한다.

<br />

## 【Lag 계산 기준】

Lag은 아래 차이로 본다.

- 최신 오프셋(Log End Offset)
- 그룹 커밋 오프셋(Committed Offset)

Lag = Log End Offset - Committed Offset

즉, 발행 속도가 소비 속도보다 빠르거나, 컨슈머가 멈추면 Lag이 오른다.

<br />

## 【현재 프로젝트에서 Lag이 오르는 대표 상황】

- 처리 로직이 느려질 때
- 리밸런싱으로 소비가 잠시 멈출 때
- 예외/재시도로 처리 시간이 길어질 때
- 컨슈머 인스턴스가 내려갔을 때

관련 코드:
- [MessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/MessageListener.java)
- [DltMessageListener.java](https://github.com/ImGdevel/spring_kafka/blob/main/kafka-study/src/main/java/com/study/kafka/messaging/DltMessageListener.java)

<br />

## 【CLI로 Lag 보는 기본 명령】

컨테이너 이름은 kafka 기준이다.

```bash
docker exec -it kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

```bash
docker exec -it kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group study-group \
  --describe
```

출력에서 보는 핵심 컬럼:

- CURRENT-OFFSET
- LOG-END-OFFSET
- LAG

<br />

## 【Lag을 의도적으로 만들고 다시 줄이는 실습】

```bash
docker compose up -d
./gradlew bootRun
```

```bash
for i in {1..200}; do
  curl -s -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d "{\"message\":\"msg-$i\"}" > /dev/null &
done
wait
```

즉시 Lag 확인:

```bash
docker exec -it kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group study-group \
  --describe
```

잠시 기다린 뒤 같은 명령으로 다시 확인하면, 정상 처리 중이면 Lag이 줄어든다.

<br />

## 【오프셋 리셋을 쓸 때 주의】

리셋은 운영에서 가장 사고가 많이 나는 구간이다.

- earliest 리셋: 재처리 급증 가능
- latest 리셋: 미처리 메시지 스킵 가능

리셋 실행 전에는 컨슈머 프로세스를 멈춘 뒤 진행하는 것이 안전하다.

```bash
docker exec -it kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group study-group \
  --topic study-topic \
  --reset-offsets \
  --to-earliest \
  --execute
```

<br />

## 【지표를 붙일 때 현재 환경에서의 현실적인 방법】

현재 application.yaml에는 Actuator metrics 노출 설정이 없다.
즉, 기본 상태에서는 /actuator/metrics를 바로 조회할 수 없다.

메트릭이 필요하면 먼저 노출 설정을 추가한 뒤 아래 경로로 확인한다.

- kafka.consumer.records-lag-max
- kafka.consumer.fetch-rate
- kafka.consumer.commit-rate

이 구간은 앱 성능 문서와 같이 보면 판단이 빠르다.
[성능 튜닝](performance-tuning)

<br />

## 【운영에서 경보를 걸 때 보는 패턴】

- Lag이 계속 증가: 소비량이 발행량을 못 따라감
- Lag이 계단형 급증: 리밸런싱 또는 외부 의존성 지연 의심
- Lag이 장시간 0: 정상일 수 있지만 트래픽 자체가 없는지도 같이 확인

Lag 숫자 하나만으로 결론 내리면 놓치는 경우가 많다.
발행량, 처리시간, 리밸런싱 로그를 같이 봐야 한다.

## Reference
- https://kafka.apache.org/documentation/#basic_ops_consumer_group
- https://kafka.apache.org/documentation/#monitoring
- https://docs.spring.io/spring-boot/reference/actuator/metrics.html
