SHELL := /bin/bash
COMPOSE := docker compose

-include .env
export

TOPIC_RAW ?= weather_stream
TOPIC_TRANSFORMED ?= weather_transformed
KAFKA_BROKER ?= kafka:9092
STREAMLIT_PORT ?= 8501

CITY ?= Paris
COUNTRY ?= France
INTERVAL ?= 30

.DEFAULT_GOAL := help
.PHONY: help
help:
	@echo "Targets disponibles :"
	@grep -E '^[a-zA-Z0-9_-]+:.*?##' Makefile | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-22s\033[0m %s\n", $$1, $$2}'

.PHONY: up
up:
	$(COMPOSE) up -d zookeeper kafka kafka-ui namenode datanode spark-master spark-worker app streamlit

.PHONY: down
down:
	$(COMPOSE) down

.PHONY: clean
clean:
	$(COMPOSE) down -v

.PHONY: clean-all
clean-all:
	$(COMPOSE) down --rmi all --volumes --remove-orphans

.PHONY: nuke
nuke:
	docker system prune -af --volumes

.PHONY: ps
ps:
	$(COMPOSE) ps

.PHONY: logs-%
logs-%:
	$(COMPOSE) logs -f $*

.PHONY: sh-%
sh-%:
	docker exec -it $* bash

.PHONY: init
init: up topics

.PHONY: all
all: init spark-transform spark-aggregates

.PHONY: demo
demo: all
	@echo "Demarrage producteur météo (detached) CITY=$(CITY) COUNTRY=$(COUNTRY) INTERVAL=$(INTERVAL)s"
	docker exec -d app bash -lc 'echo "[start] producer @ $$(date -Is)" >> /tmp/producer.log && nohup python3 /app/producer_current_weather.py "$(CITY)" "$(COUNTRY)" "$(INTERVAL)" >> /tmp/producer.log 2>&1 &'
	@echo "Demarrage consommateur HDFS (detached)"
	docker exec -d app bash -lc 'echo "[start] consumer_hdfs @ $$(date -Is)" >> /tmp/consumer_hdfs.log && nohup python3 /app/consumer_hdfs_writer.py >> /tmp/consumer_hdfs.log 2>&1 &'
	$(MAKE) run-check

.PHONY: stop-demo
stop-demo:
	- docker exec app bash -lc 'pkill -f "producer_current_weather.py" || true'
	- docker exec app bash -lc 'pkill -f "consumer_hdfs_writer.py" || true'
	@echo "Processus de démo stoppés."

.PHONY: topics
topics:
	docker exec kafka bash -lc 'kafka-topics --create --topic $(TOPIC_RAW) --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1 || true'
	docker exec kafka bash -lc 'kafka-topics --create --topic $(TOPIC_TRANSFORMED) --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1 || true'
	docker exec kafka bash -lc 'kafka-topics --list --bootstrap-server kafka:9092'

.PHONY: topic-list
topic-list:
	docker exec kafka bash -lc 'kafka-topics --list --bootstrap-server $(KAFKA_BROKER)'

.PHONY: spark-transform
spark-transform:
	$(COMPOSE) up -d spark-transform

.PHONY: spark-aggregates
spark-aggregates:
	$(COMPOSE) up -d spark-aggregates

.PHONY: spark-stop
spark-stop:
	- $(COMPOSE) rm -s -f spark-transform spark-aggregates

.PHONY: producer-static
producer-static:
	docker exec -it app python3 /app/producer_static.py

.PHONY: consumer-print
consumer-print:
	@: $(eval TOPIC ?= $(TOPIC_RAW))
	docker exec -it kafka bash -lc 'kafka-console-consumer --bootstrap-server kafka:9092 --topic $(TOPIC) --from-beginning'

.PHONY: producer-weather
producer-weather:
	docker exec -it app python3 /app/producer_current_weather.py $(CITY) $(COUNTRY) $(INTERVAL)

.PHONY: consumer-hdfs
consumer-hdfs:
	docker exec -it app python3 /app/consumer_hdfs_writer.py

.PHONY: check
check:
	@echo "Kafka-UI:    http://localhost:8080"
	@echo "NameNode UI: http://localhost:9870"
	@echo "Streamlit:   http://localhost:$(STREAMLIT_PORT)"

.PHONY: open-kafka-ui
open-kafka-ui:
	@echo "http://localhost:8080"

.PHONY: open-hdfs-ui
open-hdfs-ui:
	@echo "http://localhost:9870"

.PHONY: open-streamlit
open-streamlit:
	@echo "http://localhost:$(STREAMLIT_PORT)"

.PHONY: run
run:
	$(MAKE) init
	$(MAKE) spark-transform
	$(MAKE) spark-aggregates
	@echo "-> Attente courte (Spark warmup)..."; sleep 5
	@echo "-> Lancement producer météo (detached): CITY=$(CITY) COUNTRY=$(COUNTRY) INTERVAL=$(INTERVAL)s"
	docker exec -d app bash -lc 'echo "[start] producer @ $$(date -Is)" >> /tmp/producer.log && nohup python3 /app/producer_current_weather.py "$(CITY)" "$(COUNTRY)" "$(INTERVAL)" >> /tmp/producer.log 2>&1 &'
	@echo "-> Lancement consumer HDFS (detached)"
	docker exec -d app bash -lc 'echo "[start] consumer_hdfs @ $$(date -Is)" >> /tmp/consumer_hdfs.log && nohup python3 /app/consumer_hdfs_writer.py >> /tmp/consumer_hdfs.log 2>&1 &'
	$(MAKE) run-check

.PHONY: run-check
run-check:
	@echo "== Vérif processus (app) =="; \
	docker exec app bash -lc 'ps -ef | grep -E "producer_current_weather.py|consumer_hdfs_writer.py" | grep -v grep || echo "⚠️  Aucun process producteur/consommateur trouvé"'
	@echo ""; echo "== Logs (app) =="; \
	docker exec app bash -lc 'echo "--- /tmp/producer.log ---"; tail -n 8 /tmp/producer.log 2>/dev/null || echo "(vide)"; echo "--- /tmp/consumer_hdfs.log ---"; tail -n 8 /tmp/consumer_hdfs.log 2>/dev/null || echo "(vide)"'
	@echo ""; echo "== Vérif HDFS (France/Paris) via NameNode =="; \
	docker exec namenode bash -lc 'curl -sf "http://localhost:9870/webhdfs/v1/hdfs-data/France/Paris/alerts.jsonl?op=OPEN&user.name=hdfs" | tail -n 5 || echo "⚠️  Fichier introuvable ou vide (attends le prochain event, INTERVAL=$(INTERVAL)s)"'
	@echo ""; echo "== Vérif messages transformés (weather_transformed) =="; \
	docker exec kafka bash -lc 'timeout 5s kafka-console-consumer --bootstrap-server kafka:9092 --topic $(TOPIC_TRANSFORMED) --from-beginning --max-messages 1 || true'
	@echo ""; $(MAKE) check
	@echo "✓ Si Streamlit n'affiche rien tout de suite, patiente 30–60s puis rafraîchis."

.PHONY: stop
stop:
	- docker exec app bash -lc 'pkill -f "producer_current_weather.py" || true'
	- docker exec app bash -lc 'pkill -f "consumer_hdfs_writer.py" || true'
	- $(MAKE) spark-stop
	@echo "✓ Processus détachés et jobs Spark stoppés. (L'infra tourne encore : make down / make clean si besoin.)"

.PHONY: halt
halt:
	$(MAKE) stop
	$(MAKE) down
	@echo "✓ Infra arrêtée. (make clean pour purger les volumes/HDFS)"

.PHONY: status
status:
	$(MAKE) ps
	$(MAKE) topic-list || true
	@echo "Logs utiles: make logs-kafka | logs-spark-transform | logs-spark-aggregates | logs-app"
