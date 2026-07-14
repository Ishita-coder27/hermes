.PHONY: up down logs ps test lint build bench tidy

COMPOSE := docker compose -f deploy/docker-compose.yml

## Infra
up:            ## Start local infra (postgres, redis, prometheus, grafana)
	$(COMPOSE) up -d

down:          ## Stop and remove local infra
	$(COMPOSE) down

logs:          ## Tail infra logs
	$(COMPOSE) logs -f

ps:            ## Show running containers
	$(COMPOSE) ps

## Go
build:         ## Build all binaries into ./bin
	go build -o bin/ ./cmd/...

test:          ## Run unit + chaos tests (integration tests skip without infra)
	go test ./... -race -count=1

itest:         ## Run integration tests against `make up` services (redis + postgres)
	HERMES_REDIS_ADDR=localhost:6379 \
	HERMES_PG_DSN="postgres://hermes:hermes@localhost:5433/hermes?sslmode=disable" \
	go test ./test/integration -v -count=1

run-infra:     ## Run the server on real Redis + Postgres backends
	HERMES_REDIS_ADDR=localhost:6379 \
	HERMES_PG_DSN="postgres://hermes:hermes@localhost:5433/hermes?sslmode=disable" \
	go run ./cmd/hermes

lint:          ## Vet + format check
	go vet ./...
	gofmt -l .

tidy:          ## Sync go.mod/go.sum
	go mod tidy

bench:         ## Run load/throughput benchmark harness
	go test ./test/load/... -bench=. -benchmem
