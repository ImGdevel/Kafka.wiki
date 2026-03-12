# Kafka 설정 옵션 레퍼런스

Apache Kafka 공식 문서(trunk 기준) 기반 설정 파라미터 정리.
목적별·분류별로 정리하여 설정 선택 시 빠른 참조용으로 활용한다.

> **참조 버전**: Apache Kafka trunk (3.x 최신)
> **출처**: [apache/kafka GitHub](https://github.com/apache/kafka/tree/trunk/docs)

---

## 1. Broker 설정

Kafka 브로커 프로세스(`server.properties`)에 적용되는 설정. 클러스터 전체에 영향을 미치므로 변경 시 주의.

### 1.1 네트워크 & 리스너

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `listeners` | `PLAINTEXT://:9092` | 브로커가 바인딩할 프로토콜 및 포트 목록 |
| `advertised.listeners` | `listeners` 값 | 클라이언트에 공개되는 리스너 주소. Docker/NAT 환경에서는 외부 IP로 설정 필수 |
| `listener.security.protocol.map` | `PLAINTEXT:PLAINTEXT,SSL:SSL,...` | 리스너 이름 → 보안 프로토콜 매핑 |
| `num.network.threads` | `3` | 네트워크 요청 처리 스레드 수 |
| `socket.send.buffer.bytes` | `102400` (100 KB) | TCP 송신 소켓 버퍼 크기 |
| `socket.receive.buffer.bytes` | `102400` (100 KB) | TCP 수신 소켓 버퍼 크기 |
| `socket.request.max.bytes` | `104857600` (100 MB) | 단일 요청 최대 크기 |

### 1.2 스레드 & 큐

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `num.io.threads` | `8` | 디스크 I/O 처리 스레드 수. 디스크 수에 맞게 조정 |
| `queued.max.requests` | `500` | I/O 스레드로 전달 대기 중인 최대 요청 수 |
| `background.threads` | `10` | 내부 백그라운드 작업(로그 정리 등) 처리 스레드 수 |
| `num.replica.fetchers` | `1` | 팔로워 브로커가 리더에서 데이터를 복제하는 fetcher 스레드 수 |

### 1.3 로그 저장

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `log.dirs` | `/tmp/kafka-logs` | 로그 세그먼트 파일 저장 경로. 여러 디스크 사용 시 콤마로 구분 |
| `num.partitions` | `1` | 토픽 생성 시 기본 파티션 수 |
| `default.replication.factor` | `1` | 자동 생성 토픽의 기본 복제 팩터 |
| `log.flush.interval.messages` | `Long.MAX_VALUE` | 메시지 N개마다 fsync 수행. 기본값은 OS에 위임 |
| `log.flush.interval.ms` | 미설정 | N ms마다 fsync 수행. 미설정 시 `log.flush.scheduler.interval.ms` 사용 |

### 1.4 로그 보존

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `log.retention.hours` | `168` (7일) | 로그 보존 기간(시간). `log.retention.ms`가 우선 |
| `log.retention.ms` | 미설정 | 로그 보존 기간(ms). 설정 시 hours/minutes 무시. `-1`은 무제한 |
| `log.retention.bytes` | `-1` (무제한) | 파티션당 최대 로그 크기(bytes). 초과 시 오래된 세그먼트 삭제 |
| `log.segment.bytes` | `1073741824` (1 GB) | 로그 세그먼트 파일 하나의 최대 크기 |
| `log.segment.ms` | `604800000` (7일) | 세그먼트를 롤링하는 시간 간격 |

### 1.5 로그 압축

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `log.cleanup.policy` | `delete` | 로그 정리 방식. `delete`(오래된 세그먼트 삭제), `compact`(키 기준 최신 값만 유지), 또는 둘 다 |
| `log.cleaner.enable` | `true` | Log Compaction 기능 활성화 |
| `log.cleaner.threads` | `1` | 로그 정리 스레드 수 |
| `log.cleaner.min.cleanable.ratio` | `0.5` | dirty 로그 비율이 이 값을 초과해야 정리 시작 |
| `log.cleaner.delete.retention.ms` | `86400000` (1일) | Compact 토픽에서 tombstone 레코드 보존 기간 |

### 1.6 복제

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `min.insync.replicas` | `1` | `acks=all` 시 쓰기 성공으로 인정할 최소 동기화된 복제본 수. 2 이상 권장 |
| `unclean.leader.election.enable` | `false` | ISR 외 복제본의 리더 선출 허용 여부. `true`는 데이터 유실 위험 |
| `replica.lag.time.max.ms` | `30000` (30초) | 팔로워가 이 시간 동안 응답 없으면 ISR에서 제거 |
| `replica.fetch.max.bytes` | `1048576` (1 MB) | 팔로워가 한 번에 가져오는 최대 데이터 크기 |

### 1.7 컨트롤러 & 메타데이터 (KRaft)

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `process.roles` | 미설정 | KRaft 모드 역할. `broker`, `controller`, 또는 `broker,controller` |
| `controller.quorum.voters` | 미설정 | KRaft 컨트롤러 쿼럼 목록. 예: `1@host1:9093,2@host2:9093` |
| `metadata.log.dir` | `log.dirs` 첫 번째 값 | KRaft 메타데이터 로그 저장 경로 |
| `controller.listener.names` | 미설정 | 컨트롤러 통신에 사용할 리스너 이름 |

### 1.8 모니터링

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `metric.reporters` | 빈 목록 | 커스텀 메트릭 리포터 클래스 목록 |
| `metrics.num.samples` | `2` | 메트릭 계산에 사용할 샘플 수 |
| `metrics.sample.window.ms` | `30000` (30초) | 메트릭 샘플 윈도우 크기 |
| `metrics.recording.level` | `INFO` | 메트릭 기록 레벨. `INFO` 또는 `DEBUG` |

### 1.9 기타

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `auto.create.topics.enable` | `true` | 존재하지 않는 토픽에 메시지 발행 시 자동 생성 여부. 프로덕션에서는 `false` 권장 |
| `delete.topic.enable` | `true` | 토픽 삭제 명령 허용 여부 |
| `message.max.bytes` | `1048588` (~1 MB) | 브로커가 허용하는 최대 메시지 크기 (압축 포함) |
| `compression.type` | `producer` | 브로커 저장 압축 방식. `producer`는 프로듀서 설정 그대로 저장 |

---

## 2. Producer 설정

클라이언트 사이드 메시지 발행 동작을 제어. Spring Kafka는 `spring.kafka.producer.*` 또는 `KafkaTemplate` 빈 설정으로 주입.

### 2.1 연결 & 기본

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `bootstrap.servers` | `localhost:9092` | 초기 연결에 사용할 브로커 주소 목록. 전체 목록 불필요, 2~3개면 충분 |
| `client.id` | 빈 문자열 | 로그 및 모니터링에서 클라이언트 식별자로 사용 |
| `metadata.max.age.ms` | `300000` (5분) | 파티션 리더십 변경 감지를 위한 메타데이터 강제 갱신 주기 |

### 2.2 신뢰성

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `acks` | `all` (Kafka 3.0+, 이전은 `1`) | 쓰기 확인 방식. `0`(확인 없음), `1`(리더만), `all`/`-1`(ISR 전체 확인) |
| `enable.idempotence` | `true` (Kafka 3.0+) | 프로듀서 멱등성 활성화. 네트워크 재시도로 인한 중복 발행 방지. `acks=all` 필요 |
| `transactional.id` | 미설정 | 트랜잭션 프로듀서 식별자. 설정 시 `initTransactions()` 호출 필요 |
| `transaction.timeout.ms` | `60000` (1분) | 브로커가 트랜잭션 완료를 기다리는 최대 시간 |

### 2.3 배치 & 성능

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `batch.size` | `16384` (16 KB) | 같은 파티션으로 전송할 메시지를 묶는 배치 크기 |
| `linger.ms` | `0` | 배치 전송 전 대기 시간. 0은 즉시 전송. 처리량 향상을 위해 1~10ms 설정 |
| `buffer.memory` | `33554432` (32 MB) | 전송 대기 중인 메시지를 버퍼링하는 총 메모리 |
| `compression.type` | `none` | 메시지 압축 방식. `none`, `gzip`, `snappy`, `lz4`, `zstd` |
| `max.block.ms` | `60000` (1분) | 버퍼가 꽉 찼을 때 `send()` 블로킹 최대 시간 |

### 2.4 재시도

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `retries` | `Integer.MAX_VALUE` (Kafka 2.1+) | 일시적 오류 시 재시도 횟수. `enable.idempotence=true`이면 순서 보장 |
| `retry.backoff.ms` | `100` | 재시도 간격(ms) |
| `delivery.timeout.ms` | `120000` (2분) | `send()` 호출부터 최종 성공/실패까지 허용 시간. `retries`보다 이 값이 우선 |
| `request.timeout.ms` | `30000` (30초) | 브로커 응답 대기 최대 시간 |

### 2.5 직렬화

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `key.serializer` | 필수 설정 | 메시지 키 직렬화 클래스. 예: `StringSerializer`, `LongSerializer` |
| `value.serializer` | 필수 설정 | 메시지 값 직렬화 클래스. 예: `StringSerializer`, `JsonSerializer` |

### 2.6 파티셔닝

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `partitioner.class` | 미설정 (기본 파티셔너) | 커스텀 파티셔너 클래스. Kafka 3.3+ 기본은 `UniformStickyPartitioner` |
| `partitioner.ignore.keys` | `false` | 키가 있어도 라운드로빈으로 파티션 할당 |

---

## 3. Consumer 설정

메시지 소비 동작 제어. Spring Kafka는 `spring.kafka.consumer.*` 또는 `@KafkaListener` + `ConcurrentKafkaListenerContainerFactory`로 설정.

### 3.1 연결 & 그룹

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `bootstrap.servers` | `localhost:9092` | 초기 연결 브로커 주소 목록 |
| `group.id` | 미설정 | 컨슈머 그룹 ID. 같은 그룹 내 파티션을 분배하여 병렬 처리 |
| `client.id` | 빈 문자열 | 클라이언트 식별자 |
| `group.instance.id` | 미설정 | Static Membership 식별자. 설정 시 리밸런싱 빈도 감소 |

### 3.2 오프셋

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `auto.offset.reset` | `latest` | 오프셋 없을 때 시작 위치. `earliest`(처음부터), `latest`(최신부터), `none`(예외) |
| `enable.auto.commit` | `true` | 오프셋 자동 커밋 여부. `false`로 설정 시 수동 커밋 (`commitSync`/`commitAsync`) |
| `auto.commit.interval.ms` | `5000` (5초) | 자동 커밋 주기. `enable.auto.commit=true`일 때만 동작 |

### 3.3 폴링 & 성능

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `fetch.min.bytes` | `1` | 브로커가 응답하기 전 최소 데이터 크기. 높이면 처리량↑ 레이턴시↑ |
| `fetch.max.bytes` | `52428800` (50 MB) | 단일 fetch 요청의 최대 응답 크기 |
| `fetch.max.wait.ms` | `500` | `fetch.min.bytes` 미충족 시 브로커 최대 대기 시간 |
| `max.poll.records` | `500` | `poll()` 한 번에 반환하는 최대 레코드 수 |
| `max.poll.interval.ms` | `300000` (5분) | `poll()` 호출 간격 최대 허용 시간. 초과 시 컨슈머 탈퇴 및 리밸런싱 |

### 3.4 세션 & 하트비트

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `session.timeout.ms` | `45000` (45초) | 브로커가 컨슈머 장애로 판단하는 하트비트 미수신 최대 시간 |
| `heartbeat.interval.ms` | `3000` (3초) | 코디네이터로 하트비트 전송 주기. `session.timeout.ms`의 1/3 이하 권장 |

### 3.5 직렬화

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `key.deserializer` | 필수 설정 | 메시지 키 역직렬화 클래스. 예: `StringDeserializer` |
| `value.deserializer` | 필수 설정 | 메시지 값 역직렬화 클래스. 예: `StringDeserializer`, `JsonDeserializer` |

### 3.6 기타

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `isolation.level` | `read_uncommitted` | 트랜잭션 격리 수준. `read_committed`로 설정 시 커밋된 메시지만 소비 |
| `partition.assignment.strategy` | `RangeAssignor,CooperativeStickyAssignor` | 파티션 할당 전략 클래스 목록 |
| `allow.auto.create.topics` | `true` | 존재하지 않는 토픽 구독 시 자동 생성 허용 여부 |

---

## 4. Topic 설정 (per-topic override)

브로커 기본값을 토픽 단위로 재정의. `kafka-topics.sh --alter --config` 또는 AdminClient API로 설정.

### 4.1 보존

| 파라미터 | 기본값 (브로커 설정 상속) | 설명 |
|---|---|---|
| `retention.ms` | `604800000` (7일) | 메시지 보존 기간(ms). `-1`은 무제한 |
| `retention.bytes` | `-1` (무제한) | 파티션당 최대 로그 크기. 초과 시 오래된 세그먼트 삭제 |
| `delete.retention.ms` | `86400000` (1일) | Compact 토픽에서 삭제 표시(tombstone) 보존 기간 |

### 4.2 세그먼트

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `segment.bytes` | `1073741824` (1 GB) | 세그먼트 파일 최대 크기. 작을수록 로그 압축 빈도 증가 |
| `segment.ms` | `604800000` (7일) | 크기와 무관하게 세그먼트 롤링 주기 |

### 4.3 압축

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `cleanup.policy` | `delete` | 로그 정리 방식. `delete`, `compact`, 또는 `delete,compact` |
| `compression.type` | `producer` | 저장 압축 방식. `producer`는 프로듀서 압축 방식 그대로 유지 |
| `min.compaction.lag.ms` | `0` | 메시지 생성 후 압축 대상이 되기까지 최소 경과 시간 |
| `max.compaction.lag.ms` | `Long.MAX_VALUE` | 메시지가 압축되지 않고 유지되는 최대 시간 |

### 4.4 복제 & 신뢰성

| 파라미터 | 기본값 (브로커 설정 상속) | 설명 |
|---|---|---|
| `min.insync.replicas` | `1` | `acks=all` 시 쓰기 성공으로 인정할 최소 ISR 수 |
| `unclean.leader.election.enable` | `false` | ISR 외 복제본의 리더 선출 허용. `true`는 가용성 우선, `false`는 데이터 무결성 우선 |

### 4.5 기타

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `max.message.bytes` | `1048588` (~1 MB) | 토픽에 저장 가능한 최대 메시지 크기 |
| `message.timestamp.type` | `CreateTime` | 타임스탬프 출처. `CreateTime`(프로듀서 기준), `LogAppendTime`(브로커 기준) |
| `message.timestamp.difference.max.ms` | `Long.MAX_VALUE` | `CreateTime`과 브로커 시간의 최대 허용 차이. 초과 시 메시지 거부 |

---

## 5. Kafka Streams 설정

Kafka Streams DSL/Processor API 애플리케이션 설정. `StreamsConfig` 또는 Spring의 `spring.kafka.streams.*`로 주입.

> **주의**: Kafka Streams는 내부적으로 사용하는 프로듀서/컨슈머의 일부 기본값을 오버라이드한다.
> 아래 표에서 *(Streams 오버라이드)* 표기는 일반 Producer/Consumer 기본값과 다른 Streams 전용 기본값이다.

### 5.1 필수

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `application.id` | 필수 설정 | Streams 애플리케이션 고유 식별자. Kafka 컨슈머 그룹 ID로도 사용 |
| `bootstrap.servers` | 필수 설정 | 연결할 Kafka 브로커 주소 목록 |

### 5.2 성능

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `num.stream.threads` | `1` | 스트림 처리 스레드 수. 처리량 향상을 위해 파티션 수에 맞게 조정 |
| `commit.interval.ms` | `30000` (30초) / `100ms` (EOS) | 오프셋 커밋 주기. `processing.guarantee=exactly_once_v2` 활성화 시 자동으로 `100ms`로 변경 |
| `statestore.cache.max.bytes` | `10485760` (10 MB) | 스레드당 상태 저장소 캐시 최대 크기. 쓰기 배치 크기에 영향 |
| `poll.ms` | `100` | 새 레코드 폴링 대기 시간(ms) |
| `linger.ms` *(Streams 오버라이드)* | `100` | Streams 내부 프로듀서의 기본값. 일반 프로듀서(`0`)와 다름 |
| `max.poll.records` *(Streams 오버라이드)* | `1000` | Streams 내부 컨슈머의 기본값. 일반 컨슈머(`500`)와 다름 |
| `auto.offset.reset` *(Streams 오버라이드)* | `earliest` | Streams 내부 컨슈머의 기본값. 일반 컨슈머(`latest`)와 다름 |

### 5.3 상태 저장소

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `state.dir` | `/tmp/kafka-streams` | RocksDB 등 로컬 상태 저장소 경로 |
| `dsl.store.suppliers.class` | `BuiltInDslStoreSuppliers.RocksDBDslStoreSuppliers` | DSL 상태 저장소 구현체. `InMemoryDslStoreSuppliers`로 교체 가능 |
| `rocksdb.config.setter` | 미설정 | RocksDB 옵션 커스터마이징 클래스 (`RocksDBConfigSetter` 구현) |

### 5.4 예외 처리

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `deserialization.exception.handler` | `LogAndFailExceptionHandler` | 역직렬화 오류 처리. `LogAndContinueExceptionHandler`로 바꾸면 스킵 |
| `production.exception.handler` | `DefaultProductionExceptionHandler` | 레코드 발행 오류 처리. 기본은 `FAIL` |

### 5.5 재시도 & 복구

| 파라미터 | 기본값 | 설명 |
|---|---|---|
| `processing.guarantee` | `at_least_once` | 처리 보장 수준. `exactly_once_v2` 설정 시 트랜잭션 활성화 (브로커 2.5+ 필요) |
| `acceptable.recovery.lag` | `10000` | Standby 태스크가 Active로 승격될 수 있는 최대 오프셋 지연 |
| `max.task.idle.ms` | `0` | 여러 입력 토픽 조인 시 느린 파티션 대기 최대 시간 |
| `task.timeout.ms` | `300000` (5분) | 태스크가 복구 불가 오류 발생 전 재시도하는 최대 시간 |
