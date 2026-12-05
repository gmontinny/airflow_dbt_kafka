# Pipeline de Dados em Tempo Real com Arquitetura Medalha: Airflow, Spark Connect, Kafka, dbt e Apache Iceberg

**Revista Brasileira de Engenharia e Ciência de Dados — Edição 2025**

**Autores:** Equipe de Engenharia de Dados Olist Pipeline Project

---

## Resumo

Este artigo descreve o projeto, a implementação e as decisões técnicas de um pipeline de dados moderno baseado na arquitetura medalha (Bronze → Silver → Gold), utilizando Apache Airflow 3.x como orquestrador, Apache Kafka com serialização Avro como camada de mensageria, Apache Spark Connect 4.x para ingestão via Structured Streaming, dbt com Trino para transformações SQL declarativas e Apache Iceberg sobre MinIO como formato de tabela analítica. O pipeline processa o dataset público de e-commerce brasileiro da Olist, composto por aproximadamente 1,5 milhão de registros distribuídos em 9 datasets. São discutidas as decisões de design, os desafios de integração entre componentes de versões recentes, as garantias de qualidade de dados implementadas e as lições aprendidas durante o desenvolvimento.

**Palavras-chave:** Engenharia de Dados, Arquitetura Medalha, Apache Kafka, Apache Spark, Apache Iceberg, dbt, Airflow, Streaming de Dados, Data Lakehouse.

---

## 1. Introdução

A crescente demanda por decisões baseadas em dados em tempo real impõe desafios significativos às equipes de engenharia de dados. Pipelines tradicionais baseados em processamento batch apresentam latências que podem inviabilizar casos de uso analíticos modernos, como monitoramento de SLA de entregas, detecção de fraudes e análise de comportamento de clientes em tempo real.

A arquitetura medalha, popularizada pelo conceito de Data Lakehouse, organiza os dados em camadas progressivas de qualidade: Bronze (dados brutos), Silver (dados limpos e tipados) e Gold (dados agregados e prontos para consumo analítico). Essa abordagem combina a flexibilidade de um data lake com as garantias de qualidade de um data warehouse.

Este trabalho apresenta uma implementação completa dessa arquitetura utilizando exclusivamente ferramentas open-source de última geração, todas conteinerizadas via Docker Compose, tornando o ambiente reproduzível em qualquer máquina com Docker Desktop. O dataset escolhido é o Brazilian E-Commerce Public Dataset da Olist, disponível publicamente no Kaggle, com dados reais de pedidos, clientes, produtos, vendedores e avaliações de uma plataforma de marketplace brasileira.

O objetivo não é apenas demonstrar a integração técnica entre as ferramentas, mas documentar as decisões de design, os problemas encontrados com versões recentes dos componentes e as soluções adotadas — informações que raramente aparecem na documentação oficial mas são críticas para implementações em produção.

---

## 2. Dataset e Contexto de Negócio

O dataset Olist contém dados reais anonimizados de uma plataforma de marketplace brasileiro, cobrindo o período de 2016 a 2018. São 9 arquivos CSV com aproximadamente 1,5 milhão de registros no total.

| Dataset | Registros | Chave | Descrição |
|---------|-----------|-------|-----------|
| `olist_orders_dataset.csv` | 99.441 | `order_id` | Pedidos com status e timestamps |
| `olist_order_items_dataset.csv` | 112.650 | `order_id` | Itens por pedido com preço e frete |
| `olist_order_payments_dataset.csv` | 103.886 | `order_id` | Pagamentos por pedido |
| `olist_order_reviews_dataset.csv` | 99.224 | `review_id` | Avaliações dos clientes |
| `olist_customers_dataset.csv` | 99.441 | `customer_id` | Dados de clientes |
| `olist_products_dataset.csv` | 32.951 | `product_id` | Catálogo de produtos |
| `olist_sellers_dataset.csv` | 3.095 | `seller_id` | Dados de vendedores |
| `olist_geolocation_dataset.csv` | 1.000.163 | `zip_code_prefix` | Coordenadas por CEP |
| `product_category_name_translation.csv` | 71 | `category_name` | Tradução PT→EN de categorias |

As perguntas analíticas que o pipeline responde incluem: Qual o tempo médio de entrega por estado? Quais vendedores têm maior taxa de entrega no prazo? Qual o valor de vida útil (LTV) dos clientes por região? Quais categorias de produto têm maior ticket médio?

---

## 3. Arquitetura Geral

### 3.1 Visão Macro

O pipeline é composto por quatro estágios principais, orquestrados pelo Apache Airflow 3.x:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        AIRFLOW 3.x  (Orquestrador)                          │
│                                                                             │
│  setup_kafka_topics → produce_to_kafka → stream_to_bronze                  │
│                                               ↓                             │
│                                    dbt_silver → dbt_gold → dbt_test        │
└─────────────────────────────────────────────────────────────────────────────┘
         │                    │                       │
         ▼                    ▼                       ▼
  ┌─────────────┐   ┌──────────────────┐   ┌──────────────────────┐
  │    Kafka    │   │  Spark Connect   │   │    dbt + Trino       │
  │  (KRaft)   │   │   4.x  (gRPC)    │   │                      │
  │  9 tópicos │   │ Structured       │   │  staging/ (Silver)   │
  │  + 9 DLQs  │   │ Streaming        │   │  marts/   (Gold)     │
  └─────────────┘   └──────────────────┘   └──────────────────────┘
         │                    │                       │
         ▼                    ▼                       ▼
  ┌─────────────────────────────────────────────────────────────────┐
  │              MinIO (S3-compatível) + Apache Iceberg             │
  │                                                                 │
  │  s3a://warehouse/                                               │
  │  ├── raw_olist_staging/  ← Bronze (Kafka → Spark Streaming)    │
  │  └── raw_olist_marts/    ← Gold   (dbt marts incrementais)     │
  └─────────────────────────────────────────────────────────────────┘
                             │
                   ┌─────────────────┐
                   │  Hive Metastore │  ← catálogo Iceberg (thrift)
                   │  + Trino        │  ← engine SQL para dbt
                   └─────────────────┘
```

### 3.2 Camadas da Arquitetura Medalha

| Camada | Tecnologia | Schema | Descrição |
|--------|-----------|--------|-----------|
| **Ingestão** | Kafka + Avro + Schema Registry | `olist.raw.*` | CSVs → tópicos Kafka com contrato Avro |
| **Bronze** | Spark Structured Streaming + Iceberg | `raw_olist_staging.bronze_*` | Dados brutos com metadados Kafka |
| **Silver** | dbt views + Trino | `raw_olist_staging.stg_*` | Dados limpos, tipados, desduplicados |
| **Gold** | dbt incremental merge + Iceberg | `raw_olist_marts.*` | Fatos e dimensões analíticos |

### 3.3 Stack Tecnológico

| Componente | Versão | Função |
|-----------|--------|--------|
| Apache Airflow | 3.3.1 | Orquestração e agendamento |
| Apache Kafka (KRaft) | Confluent 8.0.0 | Mensageria e streaming |
| Confluent Schema Registry | 8.0.0 | Contratos Avro centralizados |
| Apache Spark Connect | 4.0.1 | Processamento distribuído via gRPC |
| Apache Iceberg | 1.12.0 | Formato de tabela analítica |
| dbt-trino | 1.8.0 | Transformações SQL declarativas |
| Trino | latest | Engine SQL distribuída |
| Hive Metastore | 3.1.3 | Catálogo de metadados |
| MinIO | alpine:3.20 | Armazenamento S3-compatível |
| Python | 3.12 | Linguagem dos scripts e DAG |

### 3.4 Serviços e Portas

| Serviço | Porta | Acesso |
|---------|-------|--------|
| Airflow UI | 8085 | http://localhost:8085 |
| Kafka | 9092 | Bootstrap externo |
| Schema Registry | 8081 | REST API |
| Kafka UI | 8082 | http://localhost:8082 |
| MinIO Console | 9001 | http://localhost:9001 |
| Trino | 8083 | JDBC / DataGrip |
| Spark UI | 4040 | http://localhost:4040 |
| Spark Connect | 15002 | gRPC |

---

## 4. Camada de Ingestão: Kafka com Avro

### 4.1 Topologia de Tópicos

Cada dataset Olist possui um tópico Kafka dedicado. A topologia distingue dois tipos de dados com políticas diferentes:

**Tópicos transacionais** (eventos com histórico):
```
olist.raw.orders          — 4 partições, delete, retenção 7 dias
olist.raw.order_items     — 4 partições, delete, retenção 7 dias
olist.raw.order_payments  — 4 partições, delete, retenção 7 dias
olist.raw.order_reviews   — 2 partições, delete, retenção 7 dias
```

**Tópicos dimensionais** (entidades com upsert):
```
olist.raw.customers           — 2 partições, compact
olist.raw.products            — 2 partições, compact
olist.raw.sellers             — 2 partições, compact
olist.raw.geolocation         — 2 partições, compact
olist.raw.category_translation — 1 partição,  compact
```

Tópicos dimensionais usam `cleanup.policy=compact`, que mantém apenas o último valor por chave — semântica equivalente a um upsert. Tópicos transacionais usam `cleanup.policy=delete` com retenção de 7 dias.

Cada tópico possui um **Dead Letter Queue (DLQ)** correspondente (`*.dlq`) com retenção de 30 dias para mensagens que falharam na serialização.

### 4.2 Serialização Avro com Schema Registry

Cada mensagem é serializada no **wire format Confluent**:

```
┌────────┬──────────────────┬─────────────────────┐
│ 0x00   │  schema_id (4B)  │  avro binary payload │
│ magic  │  big-endian      │                      │
└────────┴──────────────────┴─────────────────────┘
```

O Schema Registry centraliza os contratos de dados. Cada tópico tem um subject `<topic>-value` com compatibilidade `BACKWARD`, garantindo que consumidores na versão N consigam ler mensagens produzidas na versão N-1.

Exemplo do schema Avro para pedidos:

```python
ORDERS_SCHEMA = {
    "type": "record",
    "name": "Order",
    "namespace": "olist.raw",
    "fields": [
        {"name": "order_id",     "type": "string"},
        {"name": "customer_id",  "type": ["null", "string"], "default": None},
        {"name": "order_status", "type": ["null", "string"], "default": None},
        {"name": "order_purchase_timestamp",
         "type": ["null", "string"], "default": None},
        {"name": "_source_file", "type": ["null", "string"], "default": None},
    ],
}
```

O campo `_source_file` é adicionado pelo produtor para rastreabilidade — permite identificar qual arquivo CSV originou cada mensagem.

### 4.3 Produtor com Garantias Transacionais

O produtor implementa checkpointing transacional por arquivo, garantindo que lotes confirmados não sejam republicados em caso de reexecução:

```python
def produce_file(file_path, mapping, value_serializer, dlq_serializer):
    # Lê o arquivo e calcula hash SHA-256
    data = file_path.read_bytes()
    key = _checkpoint_key(file_path, mapping, hashlib.sha256(data).hexdigest())

    # Cria produtor transacional dedicado por arquivo
    transactional = _build_producer(_transactional_id(file_path, mapping))
    transactional.init_transactions(timeout)

    # Verifica checkpoint anterior
    committed = _read_checkpoint(key)
    if committed is None:
        _assert_topics_never_used(mapping)  # segurança: tópico deve estar vazio
        committed = 0

    for chunk in pd.read_csv(io.BytesIO(data), chunksize=5000, dtype=str):
        transactional.begin_transaction()
        try:
            # Produz mensagens + checkpoint na mesma transação
            for _, row in chunk.iterrows():
                transactional.produce(topic=mapping.topic, ...)
            transactional.produce(topic=CHECKPOINT_TOPIC, key=key,
                                  value=json.dumps({"rows": rows_seen}))
            transactional.commit_transaction()
        except Exception:
            transactional.abort_transaction()
            raise
```

O checkpoint é armazenado no tópico compactado `olist.producer.checkpoints`. Cada lote e seu checkpoint são confirmados na mesma transação Kafka — se o processo for interrompido no meio, o lote inteiro é abortado e reprocessado na próxima execução sem duplicatas.

### 4.4 Dead Letter Queue

Registros com chave ausente ou falha de serialização são enviados automaticamente para o DLQ correspondente com envelope de diagnóstico:

```python
envelope = {
    "source_topic":  "olist.raw.orders",
    "source_file":   "olist_orders_dataset.csv",
    "partition_key": None,
    "raw_payload":   json.dumps(record),
    "error_type":    "ValueError",
    "error_message": "Chave 'order_id' ausente ou vazia.",
    "failed_at_ms":  1735689600000,
}
```

---

## 5. Camada Bronze: Spark Connect e Structured Streaming

### 5.1 Spark Connect — Arquitetura sem JVM Local

O Apache Spark 4.x introduziu o Spark Connect como modo de operação padrão. Diferente do modo tradicional onde o driver Spark roda no mesmo processo da aplicação, o Spark Connect expõe um servidor gRPC que aceita planos lógicos de clientes remotos:

```
┌─────────────────────┐         gRPC (sc://)        ┌──────────────────────┐
│  Airflow Worker     │ ──────────────────────────► │  Spark Connect       │
│  (Python puro)      │         porta 15002          │  Server (JVM)        │
│                     │                              │                      │
│  SparkSession       │                              │  Todos os JARs:      │
│  .builder           │                              │  - Kafka connector   │
│  .remote(url)       │                              │  - Iceberg runtime   │
│  .getOrCreate()     │                              │  - Hadoop S3A        │
│                     │                              │  - Avro              │
└─────────────────────┘                              └──────────────────────┘
```

Vantagens desta abordagem:
- O worker Airflow não precisa de JVM, `SPARK_HOME` nem JARs
- Múltiplos clientes compartilham o mesmo servidor Spark
- Isolamento de falhas: crash no cliente não derruba o servidor
- Menor consumo de memória no worker

A conexão é estabelecida com uma única linha:

```python
spark = SparkSession.builder.remote("sc://spark-connect:15002").getOrCreate()
```

### 5.2 Pacotes Carregados no Servidor

O servidor Spark carrega os pacotes necessários via `spark.jars.packages` no `spark-defaults.conf`:

```properties
spark.jars.packages=\
  org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1,\
  org.apache.spark:spark-avro_2.13:4.0.1,\
  org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.12.0,\
  org.apache.hadoop:hadoop-aws:3.3.6,\
  com.amazonaws:aws-java-sdk-bundle:1.12.262
```

Um ponto crítico: as versões do `hadoop-aws` e `aws-java-sdk-bundle` devem ser idênticas entre o Spark Connect e o Hive Metastore. Versões diferentes do mesmo namespace Hadoop causam comportamento imprevisível no S3AFileSystem.

### 5.3 Deserialização do Wire Format Confluent

O Kafka armazena as mensagens no wire format Confluent, que inclui 5 bytes de prefixo antes do payload Avro puro. O Spark precisa descartar esses bytes antes de chamar `from_avro()`:

```python
df_parsed = df_raw.select(
    # Descarta os 5 bytes de prefixo (magic byte + schema_id 4 bytes)
    # substring() no Spark usa índice base 1
    from_avro(
        expr("substring(value, 6)"),
        avro_schema_str
    ).alias("_data"),
    expr("CAST(key AS STRING)").alias("kafka_key"),
    expr("CAST(offset AS STRING)").alias("kafka_offset"),
    expr("CAST(timestamp AS STRING)").alias("kafka_timestamp"),
)
```

### 5.4 Trigger availableNow

O pipeline usa `trigger(availableNow=True)` em vez de streaming contínuo. Esse modo processa todos os dados disponíveis no momento da execução e termina — comportamento ideal para pipelines orquestrados por Airflow onde a task deve ter início e fim definidos:

```python
def _start_stream(spark, topic, table, schema):
    df_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("kafka.isolation.level", "read_committed")
        .load()
    )
    # ... transformações ...
    query = (
        df_parsed.writeStream
        .format("iceberg")
        .outputMode("append")
        .trigger(availableNow=True)          # processa e termina
        .option("checkpointLocation", f"s3a://spark-demo/checkpoints/{table}")
        .toTable(f"spark_catalog.raw_olist_staging.{table}")
    )
    return query

# Aguarda todos os streams terminarem
for query in queries:
    query.awaitTermination()
```

O `isolation.level=read_committed` garante que apenas mensagens de transações confirmadas sejam lidas — essencial para consumir corretamente os dados produzidos pelo produtor transacional.

### 5.5 Schema das Tabelas Bronze

Todas as tabelas Bronze são criadas com os campos originais do dataset mais metadados de ingestão:

```sql
CREATE TABLE IF NOT EXISTS spark_catalog.raw_olist_staging.bronze_orders (
    `order_id`                      STRING,
    `customer_id`                   STRING,
    `order_status`                  STRING,
    `order_purchase_timestamp`      STRING,
    `order_approved_at`             STRING,
    `order_delivered_carrier_date`  STRING,
    `order_delivered_customer_date` STRING,
    `order_estimated_delivery_date` STRING,
    `_source_file`                  STRING,
    -- Metadados Kafka
    `kafka_key`           STRING,
    `kafka_offset`        STRING,
    `kafka_timestamp`     STRING,
    `ingestion_timestamp` STRING
)
USING iceberg
LOCATION 's3a://warehouse/raw_olist_staging/bronze_orders'
```

Todos os campos são `STRING` na Bronze — a tipagem ocorre na camada Silver. Isso evita falhas de ingestão por dados malformados e preserva o dado original para auditoria.

### 5.6 Configuração S3A para MinIO

O Hadoop S3A requer que propriedades de timeout sejam definidas como inteiros em milissegundos. Uma armadilha comum com Hadoop 3.3.x é que valores com sufixo de tempo (como `"60s"`) causam `NumberFormatException` ao inicializar o `S3AFileSystem`:

```properties
# Correto — inteiros em milissegundos
spark.hadoop.fs.s3a.connection.timeout=200000
spark.hadoop.fs.s3a.socket.timeout=200000
spark.hadoop.fs.s3a.connection.establish.timeout=50000
spark.hadoop.fs.s3a.threads.keepalivetime=60000

# Errado — causa NumberFormatException no Hadoop 3.3.x
# spark.hadoop.fs.s3a.connection.timeout=200s
```

---

## 6. Orquestração com Apache Airflow 3.x

### 6.1 Arquitetura do Airflow 3.x

O Airflow 3.x introduziu mudanças arquiteturais significativas em relação ao 2.x:

- **API Server** separado do Webserver — REST API dedicada para integração externa
- **DAG Processor** como processo independente — parse de DAGs isolado do scheduler
- **Task SDK** (`airflow.sdk`) — nova interface para desenvolvimento de tasks
- Remoção de funções depreciadas como `days_ago`

O stack completo do Airflow neste projeto:

```yaml
services:
  airflow-apiserver:   # REST API + UI
  airflow-scheduler:   # Agendamento de DAG runs
  airflow-dag-processor: # Parse periódico das DAGs
  airflow-worker:      # Execução das tasks (CeleryExecutor)
  airflow-triggerer:   # Tasks deferidas
  redis:               # Broker Celery
  postgres-airflow:    # Banco de metadados
```

### 6.2 TaskFlow API

A DAG usa exclusivamente a TaskFlow API com o decorator `@task`, que elimina o boilerplate do `PythonOperator` e passa dados entre tasks via XCom automaticamente pelo retorno da função:

```python
from airflow.sdk import dag, task  # airflow.sdk — correto no Airflow 3.x

@dag(
    dag_id="olist_pipeline",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=3),
        "execution_timeout": timedelta(minutes=30),
    },
)
def olist_pipeline():

    @task(task_id="setup_kafka_topics")
    def setup_kafka_topics() -> dict:
        # Imports pesados DENTRO da função — não no topo do módulo
        from confluent_kafka.admin import AdminClient
        from src.create_kafka_topics import TOPICS, _wait_for_broker
        from src.schemas.registry import register_all, get_registry_client
        # ...
        return {"created": created, "skipped": skipped}

    @task(task_id="stream_to_bronze")
    def stream_to_bronze() -> dict:
        from src.stream_kafka_to_bronze import run_bronze_available_now
        return run_bronze_available_now()

    t1 = setup_kafka_topics()
    t2 = produce_to_kafka()
    t3 = stream_to_bronze()
    t4 = dbt_silver()
    t5 = dbt_gold()
    t6 = dbt_test()

    t1 >> t2 >> t3 >> t4 >> t5 >> t6
```

### 6.3 Decisão Crítica: Imports Dentro das Funções

O scheduler do Airflow faz parse periódico de todas as DAGs para detectar mudanças. Se imports de nível de módulo tentarem conectar a serviços externos (Spark, Kafka, Schema Registry), o parse falhará quando esses serviços estiverem indisponíveis:

```python
# ERRADO — executado no parse da DAG pelo scheduler
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://spark-connect:15002").getOrCreate()

# CORRETO — executado apenas quando a task roda
@task
def stream_to_bronze():
    from pyspark.sql import SparkSession  # import dentro da função
    spark = SparkSession.builder.remote(...).getOrCreate()
```

### 6.4 Fluxo da DAG

```
setup_kafka_topics
  └─ Cria 18 tópicos (9 dados + 9 DLQs)
  └─ Registra 10 schemas Avro no Schema Registry
       │
       ▼
produce_to_kafka
  └─ Lê 9 CSVs em chunks de 5.000 linhas
  └─ Serializa com Avro + Schema Registry
  └─ Checkpointing transacional por arquivo
       │
       ▼
stream_to_bronze
  └─ Spark Connect: 9 streams paralelos
  └─ trigger(availableNow=True)
  └─ Grava em tabelas Iceberg Bronze
       │
       ▼
dbt_silver
  └─ dbt run --select staging
  └─ 6 views Trino sobre tabelas Bronze
       │
       ▼
dbt_gold
  └─ dbt run --select marts
  └─ 3 tabelas Iceberg incrementais
       │
       ▼
dbt_test
  └─ Testes de unicidade, not_null, accepted_values
```

---

## 7. Camada Silver: dbt com Trino

### 7.1 Por que Trino para o dbt

O dbt suporta múltiplos adaptadores SQL. A escolha do Trino sobre Spark SQL direto foi motivada por:

- **Latência**: Trino tem latência menor para queries analíticas — sem overhead de inicialização do Spark para cada execução dbt
- **Suporte a merge incremental**: o conector Iceberg do Trino suporta `incremental_strategy=merge` nativamente
- **Separação de responsabilidades**: Spark para ingestão/streaming, Trino para transformações SQL
- **Catálogo compartilhado**: Spark e Trino apontam para o mesmo Hive Metastore — tabelas criadas pelo Spark são imediatamente visíveis no Trino

### 7.2 Modelos Staging (Silver)

Os modelos staging são materializados como **views** — sem custo de armazenamento adicional, sempre refletem o estado atual da Bronze. Cada modelo implementa três operações:

1. **Deduplicação** por `kafka_offset DESC` — mantém a mensagem mais recente por chave de negócio
2. **Tipagem** — converte strings para tipos corretos (TIMESTAMP, DECIMAL, INTEGER)
3. **Normalização** — padroniza strings (LOWER/UPPER/TRIM)

Exemplo do modelo `stg_orders`:

```sql
WITH source AS (
    SELECT * FROM {{ source('iceberg_bronze', 'bronze_orders') }}
),
deduped AS (
    SELECT
        order_id,
        customer_id,
        LOWER(TRIM(order_status))                          AS order_status,
        TRY_CAST(order_purchase_timestamp AS TIMESTAMP)    AS order_purchased_at,
        TRY_CAST(order_approved_at        AS TIMESTAMP)    AS order_approved_at,
        ingestion_timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY CAST(kafka_offset AS BIGINT) DESC     -- mais recente primeiro
        ) AS row_num
    FROM source
    WHERE order_id IS NOT NULL AND TRIM(order_id) <> ''
)
SELECT
    order_id, customer_id, order_status,
    order_purchased_at,
    CAST(order_purchased_at AS DATE)                       AS order_date,
    CASE WHEN order_status = 'delivered'
         THEN TRUE ELSE FALSE END                          AS is_delivered,
    CASE
        WHEN order_delivered_customer_at IS NOT NULL
         AND order_purchased_at IS NOT NULL
        THEN DATE_DIFF('day', order_purchased_at,
                       order_delivered_customer_at)
    END                                                    AS delivery_days,
    ingestion_timestamp
FROM deduped
WHERE row_num = 1
```

O uso de `TRY_CAST` em vez de `CAST` é intencional — dados malformados retornam `NULL` em vez de falhar a query inteira.

### 7.3 Suporte a Dois Modos de Pipeline

Todos os modelos staging suportam dois modos via variável dbt, permitindo usar o mesmo código para pipelines de streaming e batch:

```sql
{% if var('pipeline', 'streaming') == 'batch' %}
    -- Lê de tabelas Parquet ingeridas via Spark batch
    SELECT * FROM {{ source('raw_olist', 'orders') }}
{% else %}
    -- Lê das tabelas Bronze Iceberg (padrão)
    SELECT * FROM {{ source('iceberg_bronze', 'bronze_orders') }}
{% endif %}
```

```bash
# Modo streaming (padrão na DAG)
dbt run --vars 'pipeline: streaming'

# Modo batch (para reprocessamento histórico)
dbt run --vars 'pipeline: batch'
```

---

## 8. Camada Gold: Marts Incrementais

### 8.1 Estratégia Incremental

Os marts Gold usam `incremental_strategy=merge` com `unique_key`. O Trino executa um `MERGE INTO` na tabela Iceberg, atualizando registros existentes e inserindo novos:

```sql
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='order_id',
    on_schema_change='append_new_columns',
    post_hook=[
        "ALTER TABLE {{ this }} EXECUTE optimize(file_size_threshold => '32MB')"
    ]
) }}

{% if is_incremental() %}
WITH _watermark AS (
    SELECT MAX(dbt_updated_at) - INTERVAL '3' DAY AS cutoff
    FROM {{ this }}
),
orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
    WHERE TRY_CAST(ingestion_timestamp AS TIMESTAMP)
          >= (SELECT cutoff FROM _watermark)
),
{% else %}
WITH orders AS (SELECT * FROM {{ ref('stg_orders') }}),
{% endif %}
```

A janela de 3 dias no watermark garante que pedidos com itens ou pagamentos tardios sejam recalculados corretamente.

### 8.2 Modelo fct_orders

A tabela fato agrega dados de três fontes — pedidos, pagamentos e itens:

```sql
SELECT
    o.order_id, o.customer_id, o.order_status,
    o.order_purchased_at, o.order_date,
    o.is_delivered, o.delivery_days,
    CASE
        WHEN o.is_delivered
         AND o.order_delivered_customer_at <= o.order_estimated_delivery_at
        THEN TRUE ELSE FALSE
    END                                          AS delivered_on_time,
    COALESCE(p.total_payment_value, 0)           AS total_payment_value,
    COALESCE(p.payment_count, 0)                 AS payment_count,
    p.primary_payment_type,
    COALESCE(i.total_items, 0)                   AS total_items,
    COALESCE(i.total_order_value, 0)             AS total_order_value,
    CURRENT_TIMESTAMP                            AS dbt_updated_at
FROM orders o
LEFT JOIN payments_agg p ON o.order_id = p.order_id
LEFT JOIN items_agg    i ON o.order_id = i.order_id
```

### 8.3 Dimensões

**dim_customers** — calcula LTV e recência por cliente único:

```sql
SELECT
    c.customer_unique_id,
    COALESCE(o.total_orders, 0)    AS total_orders,
    COALESCE(o.lifetime_value, 0)  AS lifetime_value,
    COALESCE(o.avg_order_value, 0) AS avg_order_value,
    DATE_DIFF('day', o.last_order_at, CURRENT_TIMESTAMP) AS days_since_last_order,
    CURRENT_TIMESTAMP              AS dbt_updated_at
FROM stg_customers c
LEFT JOIN order_metrics o ON c.customer_id = o.customer_id
```

**dim_sellers** — métricas de performance por vendedor:

```sql
SELECT
    s.seller_id, s.seller_city, s.seller_state,
    COALESCE(i.total_orders, 0)      AS total_orders,
    COALESCE(i.total_revenue, 0)     AS total_revenue,
    COALESCE(i.avg_item_price, 0)    AS avg_item_price,
    COALESCE(i.distinct_products, 0) AS distinct_products,
    CURRENT_TIMESTAMP                AS dbt_updated_at
FROM stg_sellers s
LEFT JOIN item_metrics i ON s.seller_id = i.seller_id
```

### 8.4 Otimização de Arquivos Iceberg

O `post_hook` de cada mart executa `OPTIMIZE` após o merge para compactar arquivos pequenos gerados pelo Iceberg:

```sql
ALTER TABLE raw_olist_marts.fct_orders
EXECUTE optimize(file_size_threshold => '32MB')
```

O Iceberg usa Copy-on-Write por padrão no Trino — cada merge gera novos arquivos Parquet. Sem compactação periódica, o número de arquivos cresce indefinidamente, degradando a performance de leitura.

---

## 9. Apache Iceberg como Formato de Tabela

### 9.1 Por que Iceberg

A escolha do Apache Iceberg sobre Delta Lake e Apache Hudi foi baseada em três critérios:

**Suporte nativo no Trino**: o conector `iceberg` do Trino suporta todas as operações necessárias — `CREATE TABLE`, `MERGE INTO`, `OPTIMIZE`, leitura de snapshots históricos. O Delta Lake não tem conector oficial no Trino.

**Compatibilidade Spark + Trino via Hive Metastore**: ambos os engines apontam para o mesmo catálogo Hive. Tabelas criadas pelo Spark são imediatamente visíveis no Trino sem sincronização manual.

**Particionamento oculto**: o Iceberg suporta `month(order_date)` como função de particionamento sem expor a coluna de partição ao usuário — queries sem filtro de data não precisam especificar a partição.

### 9.2 Catálogo Compartilhado

O Hive Metastore funciona como catálogo central para Spark e Trino:

```
Spark Connect                    Trino
     │                              │
     │  thrift://hive-metastore:9083│
     └──────────────┬───────────────┘
                    │
            ┌───────────────┐
            │ Hive Metastore│
            │  (PostgreSQL) │
            └───────────────┘
                    │
            ┌───────────────┐
            │     MinIO     │
            │  s3a://warehouse/
            └───────────────┘
```

Configuração no Spark:
```properties
spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkSessionCatalog
spark.sql.catalog.spark_catalog.type=hive
spark.sql.catalog.spark_catalog.uri=thrift://hive-metastore:9083
spark.sql.catalog.spark_catalog.warehouse=s3a://warehouse/
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
```

Configuração no Trino (`iceberg.properties`):
```properties
connector.name=iceberg
hive.metastore.uri=thrift://hive-metastore:9083
iceberg.file-format=PARQUET
s3.endpoint=http://minio:9000
s3.path-style-access=true
s3.aws-access-key=minioadmin
s3.aws-secret-key=minioadmin
```

---

## 10. Lições Aprendidas e Problemas Resolvidos

### 10.1 Conflito pyspark vs pyspark-client

O provider `apache-airflow-providers-apache-spark` declara `pyspark-client` como dependência obrigatória. O `pyspark-client 4.3.0` conflita com `pyspark==4.0.0` — ambos registram o namespace `pyspark` com estruturas internas diferentes, causando `ImportError: cannot import name 'SparkExecutorInfo'` em runtime.

**Solução**: remover completamente `apache-airflow-providers-apache-spark` do `requirements.txt`. A conexão Spark Connect é feita diretamente via `SparkSession.builder.remote()`, sem necessidade do provider.

### 10.2 NumberFormatException no Hadoop S3A

O erro `NumberFormatException: For input string: "60s"` ocorre quando o Hadoop 3.3.x tenta parsear propriedades de timeout do S3A como `long`. O Hadoop espera inteiros em milissegundos, mas algumas configurações padrão ou variáveis de ambiente podem conter valores com sufixo de tempo.

**Solução**: definir explicitamente todas as propriedades de timeout como inteiros no `spark-defaults.conf` e no `metastore-site.xml`:

```properties
fs.s3a.connection.timeout=200000
fs.s3a.socket.timeout=200000
fs.s3a.threads.keepalivetime=60000
```

### 10.3 Versões Incompatíveis do Hadoop entre Spark e Hive

O Hive Metastore 3.1.3 usa Hadoop 3.1.x internamente. Ao adicionar `hadoop-aws:3.1.0` ao Hive para suporte S3A, a versão diferente do Spark (`hadoop-aws:3.3.6`) causava comportamento imprevisível no `S3AFileSystem`.

**Solução**: usar exatamente as mesmas versões de `hadoop-aws` e `aws-java-sdk-bundle` no Hive Metastore e no Spark Connect.

### 10.4 Parse de DAG com Imports Pesados

O scheduler do Airflow 3.x faz parse periódico de todas as DAGs. Imports de `pyspark`, `confluent_kafka` ou qualquer módulo que tente conectar a serviços externos no topo do arquivo causam falha no parse quando os serviços estão indisponíveis.

**Solução**: todos os imports pesados devem estar dentro do corpo das funções `@task`, não no nível do módulo.

### 10.5 execution_timeout no Airflow 3.x

No Airflow 3.x, `execution_timeout` não é aceito diretamente no decorator `@task`. Deve ser declarado em `default_args` no nível da DAG:

```python
# ERRADO no Airflow 3.x
@task(execution_timeout=timedelta(minutes=30))
def minha_task(): ...

# CORRETO
default_args = {"execution_timeout": timedelta(minutes=30)}

@dag(default_args=default_args)
def minha_dag():
    @task
    def minha_task(): ...
```

### 10.6 fastavro não Instalado Automaticamente

O pacote `confluent-kafka` não instala `fastavro` automaticamente, mesmo sendo obrigatório para o `AvroSerializer`. A ausência causa `ModuleNotFoundError` apenas em runtime, quando o serializer é instanciado — não durante a instalação.

**Solução**: declarar `fastavro>=1.9.0` explicitamente no `requirements.txt`.

### 10.7 Imagens MinIO Indisponíveis no Docker Hub

As imagens `minio/minio` e `minio/mc` do Docker Hub têm restrições de acesso em alguns ambientes corporativos e CI/CD.

**Solução**: construir localmente a partir de `alpine:3.20` com `apk add minio` e `apk add minio-client`. O binário no Alpine é `mcli` (não `mc`):

```dockerfile
FROM alpine:3.20
RUN apk add --no-cache minio-client
ENTRYPOINT ["/bin/sh", "-c"]
```

---

## 11. Qualidade de Dados com dbt Test

O dbt executa testes automatizados após cada execução dos modelos. Os testes cobrem:

**Unicidade e não-nulidade** em todas as chaves primárias:
```yaml
- name: order_id
  tests: [unique, not_null]
```

**Valores aceitos** para campos categóricos:
```yaml
- name: order_status
  tests:
    - accepted_values:
        values: [delivered, shipped, canceled, invoiced,
                 processing, created, approved, unavailable]
- name: payment_type
  tests:
    - accepted_values:
        values: [credit_card, boleto, voucher, debit_card, not_defined]
```

**Integridade referencial** entre fatos e dimensões é garantida pela lógica de JOIN nos modelos Gold — pedidos sem cliente ou sem itens recebem `COALESCE(..., 0)` em vez de falhar.

---

## 12. Consultas Analíticas de Exemplo

Com o pipeline completo executado, as seguintes queries estão disponíveis via Trino (DataGrip, DBeaver ou CLI):

**Taxa de entrega no prazo por estado:**
```sql
SELECT
    c.customer_state,
    COUNT(*)                                          AS total_pedidos,
    SUM(CASE WHEN f.delivered_on_time THEN 1 END)    AS entregues_no_prazo,
    ROUND(
        100.0 * SUM(CASE WHEN f.delivered_on_time THEN 1 END) / COUNT(*), 1
    )                                                 AS pct_no_prazo
FROM iceberg.raw_olist_marts.fct_orders f
JOIN iceberg.raw_olist_staging.stg_customers c
  ON f.customer_id = c.customer_id
WHERE f.is_delivered = TRUE
GROUP BY c.customer_state
ORDER BY pct_no_prazo DESC;
```

**Top 10 vendedores por receita:**
```sql
SELECT
    seller_id, seller_city, seller_state,
    total_orders,
    total_revenue,
    avg_item_price,
    distinct_products
FROM iceberg.raw_olist_marts.dim_sellers
ORDER BY total_revenue DESC
LIMIT 10;
```

**LTV médio por estado:**
```sql
SELECT
    customer_state,
    COUNT(*)                                    AS total_clientes,
    ROUND(AVG(lifetime_value), 2)               AS ltv_medio,
    ROUND(AVG(total_orders), 1)                 AS pedidos_medio,
    ROUND(AVG(days_since_last_order), 0)        AS dias_desde_ultimo_pedido
FROM iceberg.raw_olist_marts.dim_customers
GROUP BY customer_state
ORDER BY ltv_medio DESC;
```

---

## 13. Conclusão

Este trabalho demonstrou a viabilidade de construir um pipeline de dados moderno e completo utilizando exclusivamente ferramentas open-source de última geração, todas conteinerizadas e reproduzíveis com um único comando (`make start`).

A arquitetura medalha provou ser uma escolha acertada para este domínio: a separação clara entre Bronze (fidelidade ao dado original), Silver (qualidade e tipagem) e Gold (valor analítico) facilita a manutenção, o reprocessamento e a auditoria de dados.

As principais contribuições técnicas deste trabalho são:

1. **Integração Spark Connect 4.x com Airflow 3.x** sem JVM no worker, usando gRPC como protocolo de comunicação — padrão que deve se tornar dominante em pipelines Python modernos.

2. **Produtor Kafka com checkpointing transacional** que garante exatamente-uma-vez na produção de CSVs, com DLQ automático e rastreabilidade completa por arquivo e conteúdo.

3. **Trigger availableNow** no Spark Structured Streaming como ponte entre streaming e batch — permite usar a semântica de streaming (checkpointing, exactly-once, Iceberg nativo) em pipelines orquestrados com início e fim definidos.

4. **Catálogo Iceberg compartilhado** entre Spark e Trino via Hive Metastore — elimina a necessidade de sincronização manual de metadados entre engines.

5. **Documentação de problemas reais** com versões recentes dos componentes — conflitos de dependências, formatos de configuração incompatíveis e comportamentos não documentados que raramente aparecem em tutoriais.

Como trabalhos futuros, destacam-se: a migração do Hive Metastore para o Project Nessie (catálogo Iceberg nativo com versionamento Git-like), a adição de monitoramento com Prometheus e Grafana, e a implementação de testes de contrato de dados com Great Expectations integrado ao dbt.

---

## Referências

1. **Apache Airflow Documentation** — Airflow 3.x TaskFlow API. Disponível em: https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html

2. **Apache Spark Documentation** — Spark Connect Overview. Disponível em: https://spark.apache.org/docs/latest/spark-connect-overview.html

3. **Apache Kafka Documentation** — KRaft Mode. Disponível em: https://kafka.apache.org/documentation/#kraft

4. **Apache Iceberg Documentation** — Spark Writes, Trino Connector. Disponível em: https://iceberg.apache.org/docs/latest/

5. **Confluent Schema Registry** — Wire Format Specification. Disponível em: https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html

6. **dbt Documentation** — Trino Adapter, Incremental Models. Disponível em: https://docs.getdbt.com/docs/core/connect-data-platform/trino-setup

7. **Trino Documentation** — Iceberg Connector. Disponível em: https://trino.io/docs/current/connector/iceberg.html

8. **Olist Brazilian E-Commerce Dataset** — Kaggle. Disponível em: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

9. **DATABRICKS** — Medallion Architecture. Disponível em: https://www.databricks.com/glossary/medallion-architecture

10. **ZAHARIA, M. et al.** — Apache Spark: A Unified Engine for Big Data Processing. *Communications of the ACM*, v. 59, n. 11, p. 56–65, 2016.

11. **KREPS, J.; NARKHEDE, N.; RAO, J.** — Kafka: A Distributed Messaging System for Log Processing. *Proceedings of the NetDB Workshop*, 2011.

12. **ARMBRUST, M. et al.** — Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics. *CIDR*, 2021.

13. **Hadoop AWS S3A Documentation** — S3A Committers, Timeouts. Disponível em: https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html

14. **MinIO Documentation** — Alpine Linux Deployment. Disponível em: https://min.io/docs/minio/linux/index.html

---

*Artigo submetido à Revista Brasileira de Engenharia e Ciência de Dados.*
*Código-fonte disponível em: github.com/olist-pipeline/airflow-dbt-kafka*
