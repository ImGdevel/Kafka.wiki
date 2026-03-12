# kafka-notification 2단계 아키텍처

## 구성

- Client
- `notification-producer-app`
- Producer PostgreSQL
- `OutboxRelay`
- Kafka
- `notification-worker-app`
- Worker PostgreSQL

## 경계

- Producer는 요청 저장과 조회 API 담당
- `OutboxRelay`가 HTTP 요청 경로 밖에서 Kafka 발행 담당
- Worker는 소비, retry, 결과 이벤트 발행 담당
- 처리 이력은 `processed_notifications`가 보관

## 상태

- 조회 상태는 DB로 이동
- 중복 소비는 DB 이력으로 차단
- 전송 멱등 저장소와 Outbox Kafka TX 보강은 아직 없음

## 링크

- [2단계 설계](notification-phase-2-design)
- [XML 소스](notification-phase-2-architecture.drawio)
- [PR #3](https://github.com/ImGdevel/spring_kafka/pull/3)

## Draw.io MCP

- [2단계 draw.io MCP](https://app.diagrams.net/?grid=0&pv=0&border=10&edit=_blank#create=%7B%22type%22%3A%22xml%22%2C%22compressed%22%3Atrue%2C%22data%22%3A%225Zltc%2BI2EMc%2FjV7CyA8Y%2BaUhSTvTXHttenMzfZORLRk8GOTKIkA%2FfVe2bGRsmuQmA2Gay2TM7loy%2Bv13Vzojb77ep1nOkYuXolTIu0OuS4tizDK6kHRdjjdcgQn8a8GyNOOsjnGxG4ywN3LcPx0XeZGD4Q%2FGY4zxX3U8XfCNGZBJuhtnora%2FcFlmYmOG8cfTsTPVHu8e4Qj8%2Btebm%2FnhQ2ZmLJa05G49xoauuWUduSMqk2WmeKK2kp%2BO1oy53v8kabH8IhjPwcL29RCOj3E9LDvUFtIYFrKZ3TkanrJ%2FzOROE7bNGC87gUqIXGVF15iIzQYesWOjUopdNywVeXfWAtayZ3hKaN63fs%2BYWhpr0HwN7fiZZ4ulmTpsHGvaBBtDuaRM7CxTfx2b1ZRCqLPu45LPeZ5bFOt5Ht5%2FY%2FsdZSurHx4ryTM9SC1Hmm%2FNMs4tc6kOzepKsd2wSvcO8mY7LbOngibauwM9gW2p1rlxQzLlc5ELWd3rMcpJmoC9VFKsuOUJEsLjFDxtVii%2BP%2FtVnf9i0VM5F2uu5AE%2BmxF9g9fou8W9s9TS2JaWUAJjo0agi3bkNy08xJi1fzeiQgq2TbjsQdoIBWUooQpqyKiJGkHJQm4Ay7qneknv5yiMUOjri5mLojs9C1xHGJHqIrxH0aSafWZcxEPEQfd3%2BiKcN%2FEOmmFthNHI%2FEOVkaapmwwqgwVxMAkupIxWCocTGVjSaGNsabSB19MGi3vq%2BNrKBn%2BFfraQ%2FOn3R0sZtnqeJf97y0tVWn6xVbHYP%2FMXWN%2ByxxuqY6Evk0OeAXj5OvS4VshjfE4FE%2F1vsD5UP5dSwUmB8Jy%2BChzyuVQgeU4PPQH8VgH84%2Bj7sHTlwZl0nYYx9NPLgJqcpqs%2FACoYAEWuxmlF0xXtcfqltg4m5tgkJqA6E1BWfRrrJ4ftEoUNLDubrFAtEl6W7ydOEj5MPCYTf3Ip4tPgdeLDBRpfDflOyNVrrbuOOWncX6Jfv0WP%2BpmTFWq6s2wf%2BsN2ZRNOmD%2BElrixd7Gq6%2BBTtjfQfGtuA633u4E%2B3HhNFnL2bKvgf9RiHUy6sG%2Bhx3KnB4hvWKSPrPApzgWkaQfGMSuP9ZGz3un1ZFVhArGVCe%2BfzhSVC676R4If4KD3Cyp76T7KFZbU7WXO0HHl4fyZ5OQMc3E%2B3aPZEKG6OtwwI2%2BA0QxFD2hG9AWcCQGHPhYGiISGS3iHZn7lBYJ%2BRS3S8e5bTpKXo9ZUbptbu5W%2BYWT%2Bm9LqVVJAOTBenWjkGH95ZNYJx6bVbqhvmNbk7bRIoBNG0woRuQYG6wBjYzhucm%2BYQzDIAZY%2FJCYXoqbvtFkDeVH%2F39lnaEb2UaNP5%2BYb0XSAT6T56GYCFx6a9fgMVjXdsupiRvSe4tNk0U1t6qqYM%2B89zP3WG6buCy3wNu%2B0aoe5oXr7Vln%2BBQ%3D%3D%22%7D)
