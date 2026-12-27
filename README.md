# Agent Manager (Go)

Постоянные агенты на Go с динамической загрузкой навыков.

## Рутины (Go Routines)

Каждая рутина агента запускается в **отдельной горутине**.

Формат в YAML:

```yaml
routines:
  - name: "Ежедневный дайджест"
    interval: "24h"          # Go duration: 30m, 2h, 24h и т.д.
    prompt: "Сделай обзор новостей"
```

- Интервал парсится через `time.ParseDuration`
- Каждая рутина живёт независимо
- При остановке агента все рутины корректно завершаются
- Вызов LLM из рутины тоже идёт в отдельной горутине, чтобы не блокировать планировщик

## Docker

### Сборка и запуск

```bash
docker build -t agent-manager .
docker run -p 8080:8080 \
  -e OPENAI_API_KEY=sk-... \
  -v $(pwd)/data/agents:/app/agents \
  -v $(pwd)/data/skills:/app/skills \
  agent-manager
```

### docker-compose

```bash
export OPENAI_API_KEY=sk-...
docker compose up -d
```

Память и конфиги агентов сохраняются в `./data/`.

Открой http://localhost:8080

## Внешние API и Webhooks

### Webhook для агента

В YAML агента:

```yaml
webhook:
  secret: "my-secret"
  path: "/webhook/agent-id/my-secret"
```

Отправка события:

```bash
curl -X POST http://localhost:8080/webhook/integrator/demo-secret-123 \
  -H "Content-Type: application/json" \
  -d '{"type":"alert","message":"Сервер упал"}'
```

Агент получит сообщение и обработает его.

### Внешние инструменты (Tools)

```yaml
tools:
  - name: weather
    description: "Погода"
    url: "https://api.open-meteo.com/v1/forecast"
    method: GET
```

Вызов через API:

```bash
curl -X POST http://localhost:8080/api/agents/integrator/call-tool \
  -H "Content-Type: application/json" \
  -d '{"name":"weather","args":{"latitude":50.1,"longitude":8.6}}'
```

Добавление инструмента:

```bash
curl -X POST http://localhost:8080/api/agents/integrator/tools \
  -H "Content-Type: application/json" \
  -d '{"name":"status","url":"https://status.example.com","method":"GET"}'
```

### Агенты

| Метод | Путь | Описание |
|-------|------|----------|
| GET | `/api/agents` | Список агентов |
| POST | `/api/agents` | Создать агента |
| GET | `/api/agents/:id` | Получить агента |
| PUT | `/api/agents/:id` | Изменить агента |
| DELETE | `/api/agents/:id` | Удалить агента |
| POST | `/api/agents/:id/start` | Запустить |
| POST | `/api/agents/:id/stop` | Остановить |
| GET | `/api/agents/:id/status` | Статус |
| POST | `/api/agents/:id/message` | Отправить сообщение |
| GET | `/api/agents/:id/history` | История чата |

### Провайдеры

| Метод | Путь | Описание |
|-------|------|----------|
| GET | `/api/providers` | Список |
| POST | `/api/providers` | Создать / обновить |
| DELETE | `/api/providers/:id` | Удалить |

### Пример создания агента

```bash
curl -X POST http://localhost:8080/api/agents \
  -H "Content-Type: application/json" \
  -d '{
    "name": "Аналитик",
    "description": "Анализ данных",
    "system_prompt": "Ты аналитик.",
    "skills": ["research-summary"],
    "model": {
      "primary": {
        "name": "openai",
        "base_url": "https://api.openai.com/v1",
        "model": "gpt-4o-mini",
        "priority": 100
      },
      "fallbacks": [
        {"name": "groq", "base_url": "https://api.groq.com/openai/v1", "model": "llama-3.1-70b-versatile", "priority": 50}
      ]
    }
  }'
```

### Пример изменения

```bash
curl -X PUT http://localhost:8080/api/agents/аналитик \
  -H "Content-Type: application/json" \
  -d '{"name": "Аналитик", "system_prompt": "Новый промпт", "skills": ["research-summary"]}'
```

У каждого провайдера можно задать **priority** (чем выше — тем раньше пробуется).

```yaml
model:
  primary:
    name: "openai"
    base_url: "https://api.openai.com/v1"
    model: "gpt-4o-mini"
    priority: 100
  fallbacks:
    - name: "groq"
      base_url: "https://api.groq.com/openai/v1"
      model: "llama-3.1-70b-versatile"
      priority: 50
    - name: "ollama"
      base_url: "http://localhost:11434/v1"
      model: "llama3.1"
      priority: 10
```

Система сортирует всех провайдеров по приоритету и пробует от большего к меньшему.  
Если приоритет не указан — считается 0.

В веб-интерфейсе формат запасных: `name|base_url|model|priority`

У каждого агента можно указать основной провайдер и несколько запасных (как в OpenBot).

```yaml
model:
  primary:
    name: "openai"
    base_url: "https://api.openai.com/v1"
    model: "gpt-4o-mini"
    api_key: ""
  fallbacks:
    - name: "groq"
      base_url: "https://api.groq.com/openai/v1"
      model: "llama-3.1-70b-versatile"
      api_key: ""
    - name: "ollama"
      base_url: "http://localhost:11434/v1"
      model: "llama3.1"
      api_key: ""
```

При ошибке основного провайдера система автоматически пробует запасные по порядку.  
Ключ можно задать в конфиге или через `OPENAI_API_KEY`.

В конфиге агента можно указать подписку:

```yaml
kafka:
  brokers:
    - "localhost:9092"
  topics:
    - "ai-news"
    - "alerts"
  group: "my-agent-group"
```

При старте агент поднимает слушатель.  
Пока это заглушка — в продакшене заменяется на `kafka-go` или `sarama`.

Событие можно инжектить вручную:
```
POST /api/agents/:id/event
{"source":"kafka","payload":"..."}
```

## Взаимодействие агентов

Один агент может писать другому:
```
POST /api/agents/:from/send
{"to":"code-reviewer","message":"Проверь этот код..."}
```

Получатель обрабатывает сообщение в своём контексте (системный промпт + навыки + память).

## Структура

```
agents/          # YAML-конфиги агентов
skills/          # папки с SKILL.md
templates/       # HTML
main.go
```

Агенты стартуют автоматически при запуске и продолжают работать, пока процесс жив.
