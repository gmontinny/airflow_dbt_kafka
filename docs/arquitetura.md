# Arquitetura Técnica

## Visão Geral do Fluxo de Dados

```
CSV files (data/)
     │
     ▼
[produce_to_kafka]
  confluent-kafka + Avro
  Schema Registry (BACKWARD compat)
  DLQ automático
     │
     ▼  9 tópicos Kafka (KRaft, sem ZooKeeper)
     │
     ▼
[stream_to_bronze]
  Spark Connect 4.x (gRPC sc://spark-connect:15002)
  Structured Streaming — availableNow na DAG
  from_avro() — descarta 5 bytes prefixo Confluent
  Escrita Iceberg append + checkpointing S3A
     │
     ▼  raw_olist_staging.bronze_* (Iceberg, MinIO)
     │
     ▼
[dbt_silver]
  dbt run --select staging
  Trino → Iceberg (catálogo iceberg)
  Views: dedup por kafka_offset, cast de tipos, normalização
     │
     ▼  raw_olist_staging.stg_* (views Trino)
     │
     ▼
[dbt_gold]
  dbt run --select marts
  Trino → Iceberg incremental merge
  Particionamento: month(order_date)
  post_hook: OPTIMIZE
     │
     ▼  raw_olist_marts.fct_orders / dim_customers / dim_sellers
```

---

## Decisões de Design

### 1. Airflow 3.x com TaskFlow API

A DAG usa exclusivamente o decorator `@task` (TaskFlow API), que:
- Elimina boilerplate de `PythonOperator`
- Passa dados entre tasks via XCom automaticamente (retorno da função)
- Torna o grafo de dependências explícito no código (`t1 >> t2`)

O Airflow 3.x separou o webserver em `api-server` (REST API) e manteve o `scheduler`, `dag-processor` e `triggerer` como processos independentes — mais resiliente que o Airflow 2.x.

### 2. Kafka KRaft (sem ZooKeeper)

O broker usa modo KRaft (Kafka Raft Metadata), disponível desde Kafka 3.x e padrão no Kafka 4.x:
- Elimina ZooKeeper como dependência externa
- Metadados do cluster gerenciados pelo próprio broker via Raft consensus
- Reduz latência de eleição de líder e simplifica operação

Listeners configurados:
- `INTERNAL://kafka:9093` — comunicação entre serviços Docker
- `EXTERNAL://0.0.0.0:9092` — acesso do host (ferramentas de dev)
- `CONTROLLER://kafka:9094` — protocolo Raft (interno)

### 3. Serialização Avro com Schema Registry

Cada tópico tem um schema Avro registrado sob o subject `<topic>-value` com compatibilidade `BACKWARD`:
- Consumidores na versão N leem mensagens produzidas na versão N-1
- Permite adicionar campos opcionais sem redeployment dos consumidores
- Wire format Confluent: `[0x00 magic | schema_id uint32 BE | avro binary]`

O Schema Registry valida cada mensagem antes de chegar ao broker — mensagens fora do contrato são rejeitadas no produtor.

### 4. Por que não usar `apache-airflow-providers-apache-kafka`

O provider Kafka do Airflow oferece `ProduceToTopicOperator` e `ConsumeFromTopicOperator`. Não foi utilizado porque:

- **Produção**: o provider não suporta serialização Avro com Schema Registry. Seria necessário usar `confluent-kafka` de qualquer forma para o wire format Confluent.
- **Consumo**: o `ConsumeFromTopicOperator` processa mensagens no worker do Airflow, sem as garantias do Spark Structured Streaming (checkpointing, exactly-once, paralelismo por partição, escrita Iceberg nativa).

O provider seria adequado para: sensores que aguardam mensagens para disparar DAGs, ou produção de mensagens simples sem schema Avro.

### 5. Spark Connect vs. Spark local

O Spark Connect (modo `sc://`) separa o driver do cliente:
- O servidor Spark roda em container dedicado com todos os JARs (Kafka, Iceberg, S3A)
- O cliente Python (worker Airflow) conecta via gRPC sem JVM local
- Múltiplos clientes podem compartilhar o mesmo servidor
- O worker Airflow não precisa de `SPARK_HOME` nem JARs

### 6. Iceberg como formato de tabela

Apache Iceberg foi escolhido sobre Delta Lake e Hudi porque:
- Suporte nativo no Trino (conector `iceberg`) — necessário para o dbt
- `incremental_strategy=merge` no dbt-trino requer Iceberg (Delta não é suportado pelo conector Trino)
- `OPTIMIZE` via SQL no Trino (post_hook dbt); expiração de snapshots não é automática
- Particionamento oculto: `month(order_date)` sem expor a coluna de partição

### 7. Hive Metastore como catálogo

O Hive Metastore armazena os metadados das tabelas Iceberg (localização S3, schema, partições). Tanto o Spark quanto o Trino apontam para o mesmo metastore:
- Spark: `spark.sql.catalog.spark_catalog.uri=thrift://hive-metastore:9083`
- Spark: `spark.sql.catalogImplementation=hive` para que o catálogo de sessão compartilhe os namespaces do Hive
- Trino: `hive.metastore.uri=thrift://hive-metastore:9083`

Isso garante que tabelas criadas pelo Spark sejam visíveis no Trino (e vice-versa) sem sincronização manual.

### 8. dbt com Trino

O dbt usa o adaptador `dbt-trino` conectando ao catálogo `iceberg` do Trino. A escolha do Trino sobre Spark SQL direto para o dbt:
- Trino tem latência menor para queries analíticas (sem overhead de inicialização do Spark)
- `incremental_strategy=merge` é suportado nativamente pelo conector Iceberg do Trino
- Separação de responsabilidades: Spark para ingestão/streaming, Trino para transformações SQL

---

## Esquema de Dados

### Bronze (raw_olist_staging.bronze_*)

Todas as tabelas Bronze têm os campos originais do CSV + metadados de ingestão:

```
<campos do dataset>
kafka_key           STRING   -- chave de partição Kafka (business key)
kafka_offset        STRING   -- offset da mensagem (usado para dedup no Silver)
kafka_timestamp     STRING   -- timestamp de produção no broker
ingestion_timestamp STRING   -- timestamp de gravação pelo Spark
```

### Silver (views — raw_olist_staging.stg_*)

Views Trino sobre as tabelas Bronze com:
- Deduplicação por `kafka_offset DESC` (mantém a mensagem mais recente)
- Cast de tipos (strings → timestamps, decimals, integers)
- Normalização de strings (LOWER/UPPER/TRIM)
- Join de produtos com tradução de categorias

### Gold (raw_olist_marts.*)

| Tabela | Granularidade | Partição | Unique Key |
|--------|--------------|----------|------------|
| `fct_orders` | 1 linha / pedido | `month(order_date)` | `order_id` |
| `dim_customers` | 1 linha / cliente único | — | `customer_unique_id` |
| `dim_sellers` | 1 linha / vendedor | — | `seller_id` |

`fct_orders` agrega pagamentos (`stg_order_payments`) e itens (`stg_order_items`) por `order_id`, calculando:
- `total_payment_value`, `primary_payment_type`, `max_installments`
- `total_items`, `total_order_value`, `total_freight_value`
- `delivery_days`, `delivered_on_time` (SLA)

---

## Configuração de Rede Docker

Todos os serviços compartilham a rede `pipeline_network` (bridge). Comunicação interna usa nomes de serviço como hostname:

```
airflow-worker → kafka:9093          (Kafka interno)
airflow-worker → schema-registry:8081
airflow-worker → spark-connect:15002 (gRPC)
spark-connect  → kafka:9093
spark-connect  → hive-metastore:9083 (thrift)
spark-connect  → minio:9000          (S3A)
trino          → hive-metastore:9083
trino          → minio:9000
```
