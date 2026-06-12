.PHONY: deps build run-consumer run-producer up down migrate test

deps:
	go mod tidy

build:
	go build -o bin/producer ./cmd/producer
	go build -o bin/consumer ./cmd/consumer

run-consumer: build
	DATABASE_URL="postgres://logs:logs@localhost:5432/logs?sslmode=disable" ./bin/consumer

run-producer: build
	./bin/producer -tps 1000 -kafka-brokers localhost:9092 -kafka-topic logs

up:
	docker compose up -d

down:
	docker compose down
