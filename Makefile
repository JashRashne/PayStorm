export REVISION := $(shell git rev-parse --short HEAD 2>/dev/null || echo dev)
TEST_DATABASE_URL := postgres://paystorm:paystorm@localhost:5433/paystorm

.PHONY: up demo quarantine backup recovery-test load crash-test test test-db check logs ps db down reset

up: ## Build and start everything
	docker compose build setup
	docker compose up -d
demo: ## Send one payment and follow it to PostgreSQL
	docker compose run --rm --no-deps demo
quarantine: ## List messages that could not be processed
	docker compose run --rm --no-deps quarantine
backup: ## Save PostgreSQL to data/backups
	scripts/backup.sh
recovery-test: ## Prove that a backup and a rebuild from Kafka both work
	scripts/recovery-test.sh
load: ## Send payments at a fixed rate, then check every one (STEPS="500:30s,1000:30s")
	scripts/load-test.sh
crash-test: ## Crash every part during traffic, then check every payment
	scripts/crash-test.sh
test: ## Fast tests, no Docker needed
	go test -race ./...
test-db: ## Storage tests against the running PostgreSQL
	TEST_DATABASE_URL=$(TEST_DATABASE_URL) go test -race -count=1 ./internal/storage
check: ## Formatting and static checks
	test -z "$$(gofmt -l .)"
	go vet ./...
logs:
	docker compose logs -f api screener writer
ps:
	docker compose ps -a
db: ## Open a SQL prompt
	docker compose exec postgres psql -U paystorm
down: ## Stop everything and keep the data
	docker compose down
reset: ## Stop everything and DELETE the local data
	docker compose down -v
