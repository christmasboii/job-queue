# test, race, chaos and bench need a Postgres that you can create schemas in:
#   make race DB=postgres://user:pass@localhost:5432/scratch
# Without DB they use DATABASE_URL from the environment.
ifndef DB
DB := $(or $(DATABASE_URL),postgres://postgres:postgres@localhost:5432/postgres)
endif
export DATABASE_URL := $(DB)
export TEST_DATABASE_URL := $(DB)

.PHONY: build lint test race chaos cluster bench up down

build:
	mkdir -p bin results
	go build -o bin/ ./cmd/...

lint:
	go vet ./...
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }

test:
	go test -p 1 -parallel 2 ./...

# One package at a time: together they need more than the 100 connections of a
# stock Postgres.
race:
	go test -race -p 1 -parallel 2 ./...

# Drops and recreates the schema jq_chaos. About a minute for each mode.
chaos: build
	bin/chaos -mode tx -out results/chaos-tx.json
	bin/chaos -mode naive -out results/chaos-naive.json

# Needs Docker, and brings its own databases. About 70 seconds for each run.
cluster: build
	bin/cluster -scenario partition -out results/cluster-partition.json
	bin/cluster -scenario failover -out results/cluster-failover-sync.json
	bin/cluster -scenario failover -async -out results/cluster-failover-async.json

# Drops and recreates the schema jq_bench. Run it on a quiet machine.
bench: build
	bin/bench -out results/bench.json

up:
	docker compose up --build -d

down:
	docker compose down
