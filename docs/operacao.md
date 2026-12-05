# Guia de Operação e Troubleshooting

## Verificação de Saúde dos Serviços

```bash
# Status geral
make ps

# Logs de um serviço específico
docker compose -f docker-compose-airflow.yml logs -f kafka
docker compose -f docker-compose-airflow.yml logs -f spark-connect
docker compose -f docker-compose-airflow.yml logs -f hive-metastore
```

---

## Problemas Comuns

### Hive Metastore não inicia

**Sintoma:** `hive-metastore` em estado `unhealthy` ou reiniciando.

**Causa mais comum:** `postgres-hive` ainda não está pronto quando o metastore tenta conectar.

**Solução:**
```bash
docker compose -f docker-compose-airflow.yml restart hive-metastore
```

Se persistir, verifique os logs:
```bash
docker compose -f docker-compose-airflow.yml logs postgres-hive
docker compose -f docker-compose-airflow.yml logs hive-metastore
```

---

### Spark Connect não conecta ao MinIO

**Sintoma:** `java.io.IOException: No FileSystem for scheme: s3a` ou `Connection refused` para `minio:9000`.

**Causa:** JARs S3A não carregados ou MinIO não saudável.

**Verificação:**
```bash
# Verificar se MinIO está saudável
docker compose -f docker-compose-airflow.yml ps minio

# Verificar se os buckets foram criados
docker compose -f docker-compose-airflow.yml logs minio-client
```

**Solução:** aguardar `minio-client` completar (`service_completed_successfully`) antes de usar o Spark.

---

### Kafka não aceita conexões

**Sintoma:** `NoBrokersAvailable` ou timeout no `_wait_for_broker`.

**Verificação:**
```bash
docker compose -f docker-compose-airflow.yml exec kafka \
  kafka-topics --bootstrap-server kafka:9093 --list
```

**Causa comum:** `CLUSTER_ID` inválido após reset de volumes. Solução:
```bash
make down-volumes
make start
```

---

### Schema Registry retorna 404 ao buscar schema

**Sintoma:** `requests.exceptions.HTTPError: 404` na task `stream_to_bronze`.

**Causa:** schemas não foram registrados antes do streaming.

**Solução:** garantir que `setup_kafka_topics` rodou com sucesso antes de `stream_to_bronze`. Na DAG, a dependência já está configurada. Para rodar manualmente:
```bash
make kafka-topics
```

---

### dbt falha com `Table not found`

**Sintoma:** `Table 'iceberg.raw_olist_staging.bronze_orders' does not exist`.

**Causa:** `stream_to_bronze` não rodou ou não gravou dados suficientes.

**Verificação via Trino:**
```bash
docker compose -f docker-compose-airflow.yml exec trino \
  trino --execute "SHOW TABLES IN iceberg.raw_olist_staging"
```

---

### Worker Airflow sem memória

**Sintoma:** task `stream_to_bronze` morta com `OOMKilled`.

**Causa:** o Spark Connect roda no container `spark-connect`, mas o worker ainda carrega o cliente PySpark.

**Solução:** aumentar memória do Docker Desktop para ≥ 8 GB ou reduzir `STREAM_DURATION_SECONDS`.

---

## Reset Completo

```bash
# Para tudo e remove volumes (dados serão perdidos)
make down-volumes

# Reinicia do zero
make start
```

---

## Inspecionar Dados

### Via Kafka UI
Acesse http://localhost:8082 para ver tópicos, mensagens e schemas.

### Via Trino CLI
```bash
docker compose -f docker-compose-airflow.yml exec trino trino

# Listar tabelas Bronze
SHOW TABLES IN iceberg.raw_olist_staging;

# Contar registros Bronze
SELECT COUNT(*) FROM iceberg.raw_olist_staging.bronze_orders;

# Ver tabelas Gold
SHOW TABLES IN iceberg.raw_olist_marts;

# Query na fct_orders
SELECT order_status, COUNT(*), SUM(total_order_value)
FROM iceberg.raw_olist_marts.fct_orders
GROUP BY order_status
ORDER BY 2 DESC;
```

### Via MinIO Console
Acesse http://localhost:9001 (usuário: `minioadmin` / senha: `minioadmin`) para navegar nos arquivos Parquet do warehouse.

---

## Reprocessamento

Para reprocessar do zero sem reiniciar toda a infraestrutura:

```bash
# 1. Limpar checkpoints do Spark Streaming
docker compose -f docker-compose-airflow.yml exec spark-connect \
  bash -c "rm -rf /tmp/spark-checkpoints/*"

# 2. Dropar tabelas Bronze no Trino (opcional)
docker compose -f docker-compose-airflow.yml exec trino \
  trino --execute "DROP TABLE IF EXISTS iceberg.raw_olist_staging.bronze_orders"
# ... repetir para cada tabela

# 3. Executar a DAG novamente no Airflow
```

---

## Monitoramento de DLQ

Mensagens que falharam na serialização Avro vão para tópicos `*.dlq`:

```bash
# Via Kafka UI: http://localhost:8082
# Filtrar tópicos com sufixo .dlq

# Via CLI
docker compose -f docker-compose-airflow.yml exec kafka \
  kafka-console-consumer \
  --bootstrap-server kafka:9093 \
  --topic olist.raw.orders.dlq \
  --from-beginning \
  --max-messages 10
```
