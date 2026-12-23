.PHONY: up down reset test build api worker sim sim-order demo docker-full docker-demo web

up:
	docker compose up -d

down:
	docker compose --profile demo down

reset:
	docker compose --profile demo down -v
	docker compose up -d

docker-full:
	docker compose --profile full up --build

docker-demo:
	docker compose --profile demo up --build

test:
	go test -race -v -count=1 ./internal/...

build:
	mkdir -p bin
	go build -o bin/api ./cmd/api
	go build -o bin/worker ./cmd/worker
	go build -o bin/sim ./cmd/sim

api:
	go run ./cmd/api

worker:
	KEDON_CHAOS_CRASH_AFTER_TRANSFER=$(CHAOS) go run ./cmd/worker

sim:
	go run ./cmd/sim

sim-order:
	go run ./cmd/sim -order

demo:
	./scripts/demo.sh

web:
	cd web && npm run dev
