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

test:          ## Run unit + integration tests
	go test ./... -race -count=1

lint:          ## Vet + format check
	go vet ./...
	gofmt -l .

tidy:          ## Sync go.mod/go.sum
	go mod tidy

bench:         ## Run load/throughput benchmark harness
	go test ./test/load/... -bench=. -benchmem
