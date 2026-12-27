# Agent Manager (Go)

Постоянные агенты на Go с динамической загрузкой навыков.

## Docker

```bash
docker build -t agent-manager .
docker run -p 8080:8080 -e OPENAI_API_KEY=sk-... agent-manager
```

Открой http://localhost:8080

## REST API

- GET/POST /api/agents
- GET/PUT/DELETE /api/agents/:id
- POST /api/agents/:id/message
- GET/POST /api/providers
- Webhooks: POST /webhook/:agentId/:secret

Подробнее в исходниках.
