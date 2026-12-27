# Build stage
FROM golang:1.22-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /agent-manager .

# Runtime stage
FROM alpine:3.20

RUN apk add --no-cache ca-certificates tzdata

WORKDIR /app

COPY --from=builder /agent-manager /app/agent-manager
COPY --from=builder /src/templates /app/templates
COPY --from=builder /src/agents /app/agents
COPY --from=builder /src/skills /app/skills
COPY --from=builder /src/providers.yaml /app/providers.yaml

RUN mkdir -p /app/agents /app/skills

EXPOSE 8080

ENV GIN_MODE=release

ENTRYPOINT ["/app/agent-manager"]
