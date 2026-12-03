TEST_DATABASE_URL ?= postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable
export TEST_DATABASE_URL

.PHONY: build test test-short lint up down smoke

build:
	go build -o bin/ ./cmd/...

test:
	go test -race -count=1 ./...

test-short:
	go test -short ./...

lint:
	golangci-lint run ./...

up:
	docker compose up -d --build

down:
	docker compose down -v

smoke:
	./scripts/smoke.sh
