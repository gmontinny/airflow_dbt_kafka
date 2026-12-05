COMPOSE_FILE = docker-compose-airflow.yml

build:
	docker compose -f $(COMPOSE_FILE) build airflow-worker spark-connect hive-metastore

up:
	docker compose -f $(COMPOSE_FILE) up -d

down:
	docker compose -f $(COMPOSE_FILE) down

down-volumes:
	docker compose -f $(COMPOSE_FILE) down -v

start: build up

restart: down up

logs:
	docker compose -f $(COMPOSE_FILE) logs -f

ps:
	docker compose -f $(COMPOSE_FILE) ps

# Rebuild seletivo
rebuild-spark:
	docker compose -f $(COMPOSE_FILE) build spark-connect
	docker compose -f $(COMPOSE_FILE) up -d spark-connect

rebuild-worker:
	docker compose -f $(COMPOSE_FILE) build airflow-worker
	docker compose -f $(COMPOSE_FILE) up -d airflow-worker

rebuild-hive:
	docker compose -f $(COMPOSE_FILE) build hive-metastore
	docker compose -f $(COMPOSE_FILE) up -d hive-metastore

# Kafka
kafka-topics:
	docker compose -f $(COMPOSE_FILE) exec airflow-worker python -m src.create_kafka_topics

kafka-produce:
	docker compose -f $(COMPOSE_FILE) exec airflow-worker python -m src.producer_csv_kafka

# dbt
dbt-run:
	docker compose -f $(COMPOSE_FILE) exec airflow-worker dbt run --project-dir /opt/airflow/dbt_olist --profiles-dir /opt/airflow/dbt_olist

dbt-test:
	docker compose -f $(COMPOSE_FILE) exec airflow-worker dbt test --project-dir /opt/airflow/dbt_olist --profiles-dir /opt/airflow/dbt_olist

dbt-docs:
	docker compose -f $(COMPOSE_FILE) exec airflow-worker dbt docs generate --project-dir /opt/airflow/dbt_olist --profiles-dir /opt/airflow/dbt_olist
