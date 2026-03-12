# kafka-notification 3단계 아키텍처

## 구성

- `notification-producer-app`
- Producer PostgreSQL
- `OutboxRelay`
- Kafka
- `notification-worker-app`
- Worker PostgreSQL
- `SentNotificationStore`

## 경계

- Producer는 Outbox 릴레이와 결과 상태 반영 담당
- Worker는 처리 이력과 전송 멱등 저장소를 함께 사용
- Kafka 소비는 `read_committed` 기준

## 상태

- Outbox 릴레이는 Kafka TX 기반
- 상태 갱신은 `ACCEPTED -> SENT/FAILED` 경계로 제한
- Kafka TX 커밋 후 JPA 커밋 실패 구간은 여전히 남아 있음
- 최종 방어선은 `processed_notifications`

## 링크

- [3단계 설계](notification-phase-3-design)
- [XML 소스](notification-phase-3-architecture.drawio)
- [PR #4](https://github.com/ImGdevel/spring_kafka/pull/4)

## Draw.io MCP

- [3단계 draw.io MCP](https://app.diagrams.net/?grid=0&pv=0&border=10&edit=_blank#create=%7B%22type%22%3A%22xml%22%2C%22compressed%22%3Atrue%2C%22data%22%3A%223Zltk5s2EMc%2FjV7aIx4NL8G%2BpDNN20udmWT65kaAbBiD5Qpxtvvpu0ICg8G9yyXjs3u5yeDdRfLpt3%2BtFpA1Lw6rLKfIxCkrBbIWyDTJbjdNMrLmpCinWyrABP6CJdkqo4mKMbHpTrA1McwvhomswMTwH8ZTjPFfKp6s6VYPmHCyn2ZM2Z8pLzO21cPY09nUmEmP9YBwAH75a831%2FPAh0zPuUlJSS42xJQXtWCfWhPA4zQSNRcXp%2BWjNmMXhIye79DeW0BwsyUENYdg2VsMmR2XxGsOaN7MbJ8My%2B0dPbjRhVZbQshcoGMtFtusbY7bdwlfs2QjnbN8PW7G8P%2BsO1nJgWMYkH1q%2FZolItdXF%2BOT4hWbrVE%2FtN46CNMHaUKYkYfuOabiOzWpyxsRF92nJ5zTPOxTVPB%2B%2B%2F8b2b%2BRtWr15rB1nSRVTrhOS5JVeyC0TkOMxEZCgkyZqAnpApotM60CQFX6uKD8uKX%2FOYikb9DBHoYP8ubwITOQ52uhZyDPQw0JegFcaAxRi5MFFiHxlrNdcHBuQnFXbpJaYATPtZUYvdySW3j2kLthSUeTaDbrN5yxnvL7XWq1WZhyDvRScbWjHk7iR67jgaQUo6OHiqhr%2FhX0gKMoKKvgRPusRPZ1JWkpGk1n7U2KarralnZxsA4kWw7od%2BlWQIUZzfnM6JNEgIR7bTMGPsD%2BuOV1%2B%2FtRJhm7CPHH6d0VLUXb8rBIROzzRZ1jecoAb1LaTl%2FExz4A7f5l5pBLkU3QpCRz5bywJ3PrnSklgGP0ssMayAN9WFnCak%2BMgAf6oAf6pfC3WX8lqQyDwy7d6vLDeSvnmsYryrExBwD9X2NS9IOyZH8EqXoepbZ0p2x5hao4xxe%2FGdKM4nTHV9FqanJLkKWZFkQkh2XUctaClDctvCkjlajYfVgROTkPWjaphW4lpWX4%2Fby%2Bm47wjz7Gda%2FGe2ffHe8%2F45qWyrmLOijrXf7vSsiZHk6funcP9%2B0dUnTjUS%2Bwxyp4ZWdfbqbHzioJtjWF%2Bv61aIRwp1181%2F%2FFi%2FVqs%2F9%2ByjGfOi3XZ8G4LdimYaul6pJewJr93KC5VVMt6EV2I%2BIkSpgaIeDZG1XdnFrkaVeu8Mo9J2LgtqtQYIJVNkx8g365bKhMFC%2FkdxjspaLVUJwW3PKDAGXCl2ySQnTV8inIWb%2FogT9RP1ZQmgyb7DBFMwCoeN08eek2kIHxNxVg%2F8Qaw8igqsuf%2B13kHRuYIoxAFH1DoyQtoZmXbu0C%2BizwfAtVhuQFkyADpDZA3bHWvB6ipE11E7WH%2FjulYlw62ui2RqFwU2vUFqMWr1bKQluvD6HRXXQ7tAf2OOdgDDucNhXoe5EoZSNn4yHsPBJ1mqIvgdGa%2BYwbOaDWBIuJ7WgdBUziUApQmgvphXd3MXXiOV%2B9ygV%2FfqMQ0l%2FQC%2FA4Au93NkODdVxt3lKHcuWytHygpel%2FzUWjox6ihoemdnQhayd0OqPYoe8eUZiOUAqm0UD3gBiADpcnDnF0f4AJ5dGh15auS5Mnj3c3sh91z3c1zqmMuvInR93feefVfsYG3ecumHPqG%2Bn1gbfkX%22%7D)
