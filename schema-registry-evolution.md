# 스키마 호환성과 배포

상위 문서: [Schema Registry](schema-registry)

## 읽기 방향

| 정책 | 확인 |
| --- | --- |
| BACKWARD | 새 reader가 이전 writer의 데이터를 읽는가 |
| FORWARD | 이전 reader가 새 writer의 데이터를 읽는가 |
| FULL | 양방향으로 가능한가 |
| TRANSITIVE 계열 | 직전 버전뿐 아니라 과거 전체 이력까지 검사하는가 |

장기간 DLT와 과거 데이터를 다시 읽어야 한다면 직전 버전과의 검사만으로 충분한지 확인한다. 구조 호환성은 업무 의미·성능·검증 규칙의 호환성을 보장하지 않는다.

[실제 Registry 검사](schema-registry-labs)에서 string 필드 제거 후 같은 이름의 int 필드를 default와 함께 추가하는 이력을 사용했다. 직전 버전 기준 BACKWARD 등록은 성공했지만 가장 오래된 writer와는 호환되지 않았고, BACKWARD_TRANSITIVE 등록은 거절됐다.

## Avro 필드 추가

[등록 예제](schema-registry-serdes)에 다음 필드를 추가한다고 하자.

```json
{"name":"currency","type":"string","default":"KRW"}
```

새 reader가 이전 기록을 읽을 때 없는 currency에 기본값을 적용할 수 있다. 하지만 과거 모든 금액이 KRW였다는 업무 전제가 틀리면 디코딩 성공이 오히려 잘못된 결과를 만든다. 원래 데이터 의미를 확인한 뒤 기본값을 정한다.

Avro의 default는 writer가 필드를 임의로 생략해도 된다는 일반 규칙이 아니다. Protobuf 필드 번호와 reserved 규칙, JSON Schema의 required·additionalProperties는 별도의 규칙이다. 포맷 간 필드 변경 표를 그대로 복사하지 않는다.

## 배포 순서

Backward 중심으로 새 reader가 과거 입력을 처리하게 만든 뒤 producer를 전환하는 흐름을 검토한다. Forward 중심이라면 기존 reader가 새 입력을 읽는 조건을 먼저 확보한다. 실제 순서는 여러 소비자, 상태 저장소, DLT decoder, 롤백 버전까지 포함해 검증한다.

등록 전에 독립 실습 Registry의 호환성 API로 검사하는 PowerShell 예다. 서버 실행은 미검증이다.

```powershell
$schemaText = Get-Content -Raw ./order-v2.avsc
$compatibilityBody = @{schemaType='AVRO'; schema=$schemaText} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri 'http://localhost:8081/compatibility/subjects/orders-value/versions/latest' -ContentType 'application/vnd.schemaregistry.v1+json' -Body $compatibilityBody
```

latest 대상 검사를 과거 모든 버전 검사와 동일하게 취급하지 않는다. 사용 중인 호환성 정책과 API의 검사 대상을 확인하고 CI에서 필요한 과거 schema 조합을 추가한다.

## 테스트 행렬

| writer | reader | 확인 |
| --- | --- | --- |
| 구버전 | 신버전 | 기존 토픽·DLT replay |
| 신버전 | 구버전 | 미전환 소비자·롤백 |
| 가장 오래 보존된 버전 | 현재 버전 | 장기 복구 |
| 현재 버전 | 현재 버전 | 정상 왕복과 업무 검증 |

등록 거절, consumer 해석 실패, 업무 검증 실패를 서로 다른 오류로 기록한다. Registry 장애를 데이터 자체의 영구 오류로 분류하지 않는다.

[Avro 실습](schema-registry-labs)은 구 writer→신 reader, 신 writer→구 reader, 비호환 reader 실패와 HTTP 409 등록 거절을 실행했다. 업무 검증과 실제 배포 전환은 포함하지 않는다.

## 보존과 삭제

과거 원문을 읽는 데 필요한 스키마를 삭제하면 Kafka에 데이터가 남아도 복구할 수 없을 수 있다. Registry 정리·DLT retention·외부 보관소·decoder 지원 기간을 함께 관리한다. 환경 이전은 schema 내용과 참조 관계까지 보존한다.

근거: [호환성 정책](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html), [API 검사](https://docs.confluent.io/platform/current/schema-registry/develop/api.html), [Avro 명세](https://avro.apache.org/docs/1.12.0/specification/).
