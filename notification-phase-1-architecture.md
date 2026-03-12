# kafka-notification 1단계 아키텍처

## 구성

- Client
- `notification-producer-app`
- Kafka
- `notification-worker-app`
- `notification-provider-sandbox`

## 경계

- HTTP 진입점은 Producer만 노출
- Worker는 `notification.requested` 소비와 결과 이벤트 발행 담당
- 외부 Provider 대신 샌드박스 sender 사용

## 상태

- 조회 상태는 메모리 기반
- 재시작 후 상태 복구 불가
- 멱등 소비 / 멱등 전송 저장소 없음

## 링크

- [1단계 설계](notification-phase-1-design)
- [XML 소스](notification-phase-1-architecture.drawio)
- [PR #2](https://github.com/ImGdevel/spring_kafka/pull/2)

## Draw.io MCP

- [1단계 draw.io MCP](https://app.diagrams.net/?grid=0&pv=0&border=10&edit=_blank#create=%7B%22type%22%3A%22xml%22%2C%22compressed%22%3Atrue%2C%22data%22%3A%225Zhfb6M4EMA%2FjR8TGUOI8wg03b2Hk1ZqpZPuzQETUAGzxmnS%2B%2FQ3NoZAoLvtqpdudFJFYWYYk%2FnNjP8gNypPaV5wRHAmGoXcO0QIq%2BtlkrO9ZGWzrLgCEehLkeRpzpPWhmDiL7C7cMijQ5AbYGwuS4zx36092%2FPKOkwkOy5z0cqfuWxyUVk33nK9dNZa424RDkCv%2F9zIjg8PuR2xzljDndZHxUo%2BkC6cBZNxliseq4Pkl946n%2BXpi2R19qdIeAGS5NS6cAjFrdvkpZWsiRXsZTe6cxY85P%2FYwZ3O7JAnvBkZKiEKlddjYSyqCj5xJGNSiuPYLBXFeNQaYjkRPMSsmEr%2FyhOVWamP8Vnxlef7zA696RQl64ytoMlYIo4D0TSOXTSlEOpV9TnkES%2BKAcV2nPv3v9j%2FRtmn1S%2F7iotcO2nTkRUHG8ZoIG7USxddKQ5VYvLeQW541Gn2ULNYa4%2BQTyDLVFlYNRRTEYlCSPOumzBO0xjkjZLiiQ80fkz5LgVNXxWKn179qc6PWEyynIuSK%2FkCz9ajZ%2FHa%2FO4T9zjIli4FskGi%2BFbGbILue89vCjzY2Ni%2FG1EtRXKIuZxAqoSCNhQzBT1k0VktoGUh4kNYTwxC%2BvXx8Ru8FXz7wwwQ6us2QtRF1EHbO32ziawwcFCItXATIBp9KPw0TUk8Cz%2Fxd%2F7KvxL8vrgtfYdO6fcZMaTfp8T18Uv%2B%2FcAbBYH%2FEf%2FlhdmAGzSyWt9ChsS8ad7PjsZ8nt2OrrwVvhK7Fb5gR2bY4Rl2n1e5kjeHYtpcR9wa02f7eh3pUgbrkf8NUDJXjL8X0KOQTz9rxK3NRRs2PdfXXXUbonCDqDdqx5stCiJjE%2Bp2DDb0fmwToJCY7gw3Lgrblh1qibaHlg3ONx87X684Tby5LKFk5%2FrXatlrOs6S2ZY9N2F%2FYstuWJXsxOmnE%2FYzrJXlorfus2VbQuEb9%2FdwfShY%2FKT%2Fc2ApP5Qxd4Dyeo7xxl%2B77FqMHXyDkLsN2AAFAAr0HgaedoUAaKPYn0GdOyxPJtuZi6jCAOIgYz5drism91xN14i%2FwEHyApLyefwpnxBSMikZ0x0DtPH0DbTA4O5tne%2B%2FRzFelg9hjJZiN0zDfSuN6dx2dRoXy98hjvOkfcMsvFkWAdbRbuMPuzfS7t4oCqkB5Ju93dVZDFdJQxCDafGGSaxmSQCG0OlWZyv9De1qLvDMLhtQUVsqmzsUeqZUSKcNNLDfh9N523LDmPz5grk44njtMKSdX0wVwZV%2BxlQ%2F3Dze7FRvbF45HrXvDw6ix%2BfeoO2OvluFfcEc0hvJvw%3D%3D%22%7D)
