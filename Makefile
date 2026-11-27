# Shortcuts. Every command is also written out in README.md.
.PHONY: build test up down demo logs

build: ## build the five jars (four services + the event mediator)
	./mvnw -q package -DskipTests

test: ## unit tests (+ one Testcontainers test if Docker is running)
	./mvnw verify

up: build ## build and start RabbitMQ, the four services and the event mediator
	docker compose up -d --build --wait

down: ## stop everything and delete RabbitMQ's data
	docker compose down -v

demo: ## run the seven lessons against the running system
	scripts/demo.sh

logs: ## follow the logs of all services
	docker compose logs -f
