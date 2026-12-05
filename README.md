# Pipeline de Dados Olist — Arquitetura Medalha

Pipeline de dados completo usando **Airflow 3.x**, **Apache Spark Connect 4.x**, **Apache Kafka**, **dbt** e **Apache Iceberg** sobre **MinIO (S3)**, orquestrado via **Dev Container**.

---

## Arquitetura

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           AIRFLOW 3.x (Orquestrador)                        │
│                                                                             │
│  setup_kafka_topics → produce_to_kafka → stream_to_bronze                  │
│                                               ↓                             │
│                                         dbt_silver → dbt_gold → dbt_test   │
└─────────────────────────────────────────────────────────────────────────────┘
         │                    │                    │
         ▼                    ▼                    ▼
  ┌─────────────┐    ┌──────────────────┐   ┌──────────────────────────────┐
  │    Kafka    │    │  Spark Connect   │   │         dbt + Trino          │
  │  (KRaft)   │    │     4.x gRPC     │   │                              │
  │             │    │                  │   │  staging/ → marts/           │
  │ 9 tópicos  │    │ Structured       │   │  (Silver)    (Gold)          │
  │ + 9 DLQs   │    │ Streaming        │   │                              │
  └─────────────┘    └──────────────────┘   └──────────────────────────────┘
         │                    │                         │
         ▼                    ▼                         ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                    MinIO (S3) + Apache Iceberg                          │
  │                                                                         │
  │  s3a://warehouse/                                                       │
  │  ├── raw_olist_staging/   ← Bronze (Kafka → Spark Streaming)           │
  │  └── raw_olist_marts/     ← Gold   (dbt marts incrementais)            │
  └─────────────────────────────────────────────────────────────────────────┘
                              │
                    ┌─────────────────┐
                    │  Hive Metastore │  ← catálogo de tabelas Iceberg
                    │  + Trino        │  ← engine SQL para dbt
                    └─────────────────┘
```

### Camadas (Medalha)

| Camada | Tecnologia | Localização | Descrição |
|--------|-----------|-------------|-----------|
| **Ingestão** | Kafka + Avro | `olist.raw.*` | CSVs → tópicos Kafka com schema Avro |
| **Bronze** | Spark Streaming + Iceberg | `raw_olist_staging.bronze_*` | Dados brutos com metadados Kafka |
| **Silver** | dbt views + Trino | `raw_olist_staging.*` | Dados limpos, tipados, desduplicados |
| **Gold** | dbt incremental + Iceberg | `raw_olist_marts.*` | Fatos e dimensões analíticos |

---

## Serviços

| Serviço | Porta | Descrição |
|---------|-------|-----------|
| Airflow UI | `8085` | Interface web do Airflow 3.x |
| Kafka | `9092` | Broker Kafka KRaft (acesso externo) |
| Schema Registry | `8081` | Confluent Schema Registry |
| Kafka UI | `8082` | Interface web para inspecionar tópicos |
| MinIO Console | `9001` | Interface web do MinIO |
| MinIO API | `9000` | Endpoint S3-compatível |
| Trino | `8083` | Engine SQL distribuída |
| Hive Metastore | `9083` | Catálogo de metadados (thrift) |
| Spark Connect | `15002` | gRPC endpoint do Spark Connect |
| Spark UI | `4040` | Interface web do Spark |

---

## Estrutura do Projeto

```
airflow_dbt_kafka/
├── .devcontainer/
│   ├── devcontainer.json       # Configuração do Dev Container
│   └── Dockerfile              # Imagem do ambiente de desenvolvimento
├── airflow-worker/
│   └── Dockerfile              # Worker Airflow com dependências do pipeline
├── dags/
│   └── olist_pipeline.py       # DAG principal (Airflow 3.x TaskFlow API)
├── data/                       # CSVs do dataset Olist
├── dbt_olist/
│   ├── models/
│   │   ├── staging/            # Camada Silver (views)
│   │   └── marts/              # Camada Gold (incrementais Iceberg)
│   ├── dbt_project.yml
│   └── profiles.yml            # Conexão Trino
├── docs/
│   ├── arquitetura.md          # Decisões de design detalhadas
│   └── operacao.md             # Troubleshooting e operação
├── hive-metastore/
│   ├── Dockerfile
│   └── conf/metastore-site.xml
├── minio-client/
│   └── Dockerfile              # alpine:3.20 + apk add minio-client
├── minio-server/
│   └── Dockerfile              # alpine:3.20 + apk add minio
├── spark-connect/
│   ├── Dockerfile
│   └── conf/spark-defaults.conf
├── src/
│   ├── schemas/
│   │   ├── avro_schemas.py     # Contratos Avro dos 9 datasets
│   │   └── registry.py         # Registro no Schema Registry
│   ├── create_kafka_topics.py  # Setup idempotente de tópicos
│   ├── producer_csv_kafka.py   # CSV → Kafka (Avro + DLQ)
│   └── stream_kafka_to_bronze.py # Kafka → Iceberg Bronze
├── trino/
│   └── catalog/iceberg.properties
├── docker-compose-airflow.yml
├── .env
├── Makefile
├── pyproject.toml
└── requirements.txt
```

---

## Pré-requisitos

- Docker Desktop ≥ 4.x com WSL2 (Windows) ou Docker Engine (Linux/macOS)
- VS Code com extensão **Dev Containers** ou **JetBrains** com plugin Docker
- Mínimo 8 GB RAM disponível para Docker

---

## Início Rápido

### 1. Subir o stack completo

```bash
make start
# equivalente a: make build && make up
```

### 2. Aguardar os serviços ficarem saudáveis

```bash
make ps
# Todos os serviços devem mostrar "healthy" ou "running"
```

### 3. Acessar o Airflow

- URL: http://localhost:8085
- Usuário: `airflow` / Senha: `airflow`
- Ativar e executar a DAG `olist_pipeline`

### 4. Executar manualmente via Makefile

```bash
# Criar tópicos Kafka + registrar schemas
make kafka-topics

# Produzir CSVs para o Kafka
make kafka-produce

# Executar modelos dbt
make dbt-run

# Executar testes dbt
make dbt-test
```

---

## DAG: `olist_pipeline`

```
setup_kafka_topics
       │
       ▼
produce_to_kafka
       │
       ▼
stream_to_bronze          ← processa os dados disponíveis no Kafka
       │
       ▼
dbt_silver                ← dbt run --select staging
       │
       ▼
dbt_gold                  ← dbt run --select marts
       │
       ▼
dbt_test                  ← dbt test
```

| Task | Timeout | Retries | Descrição |
|------|---------|---------|-----------|
| `setup_kafka_topics` | 30min | 2 | Cria 9 tópicos + 9 DLQs, registra schemas Avro |
| `produce_to_kafka` | 30min | 2 | Produz 9 CSVs → Kafka com Avro idempotente |
| `stream_to_bronze` | 30min | 2 | Spark Streaming Kafka → Iceberg Bronze |
| `dbt_silver` | 30min | 2 | Views Silver via Trino |
| `dbt_gold` | 30min | 2 | Marts Gold incrementais via Trino |
| `dbt_test` | 30min | 2 | Testes de qualidade dbt |

O streaming usa `availableNow` e aguarda a conclusão dos tópicos antes de iniciar o dbt. O limite de execução da tarefa é definido por `execution_timeout` na DAG.

### Decisões de implementação da DAG (Airflow 3.x)

- **TaskFlow API (`@task`)** — elimina boilerplate de `PythonOperator`, passa dados entre tasks via XCom automaticamente pelo retorno da função.
- **`days_ago` removido** — função depreciada e removida no Airflow 3.x. Substituída por `datetime(2025, 1, 1)` diretamente no `start_date`.
- **`execution_timeout` em `default_args`** — no Airflow 3.x o parâmetro não é aceito diretamente no decorator `@task`; deve ser declarado em `default_args` no nível da DAG.
- **Imports pesados dentro das funções** — `pyspark`, `confluent_kafka` e `src.*` são importados dentro do corpo de cada `@task`, não no topo do arquivo. O scheduler do Airflow faz parse da DAG periodicamente; imports de nível de módulo que tentam conectar a serviços externos (Schema Registry, Spark) causariam falha no parse.
- **`subprocess.run` sem `check=True` nas tasks dbt** — `check=True` lança `CalledProcessError` antes de capturar o stderr para a mensagem de erro customizada. O retorno é verificado manualmente via `returncode`.

---

## Kafka

### Por que não usar `apache-airflow-providers-apache-kafka`?

O provider Kafka do Airflow (`ProduceToTopicOperator`, `ConsumeFromTopicOperator`) é adequado para pipelines simples. Este projeto **não o utiliza** por duas razões:

1. **Serialização Avro com Schema Registry**: o provider não suporta o wire format Confluent (`[0x00 | schema_id 4B | avro binary]`). Seria necessário usar `confluent-kafka` de qualquer forma para serializar/deserializar com o Schema Registry.

2. **Consumo via Spark Structured Streaming**: o consumo dos tópicos é feito pelo Spark com checkpointing, paralelismo por partição e semântica exactly-once gravando em Iceberg. O `ConsumeFromTopicOperator` processaria mensagens no worker do Airflow, sem essas garantias.

O provider seria útil em cenários como: sensor que aguarda uma mensagem para disparar outra DAG, ou produção de mensagens simples sem schema Avro.

### Tópicos criados

| Tópico | Partições | Política | Retenção |
|--------|-----------|----------|----------|
| `olist.raw.orders` | 4 | delete | 7 dias |
| `olist.raw.order_items` | 4 | delete | 7 dias |
| `olist.raw.order_payments` | 4 | delete | 7 dias |
| `olist.raw.order_reviews` | 2 | delete | 7 dias |
| `olist.raw.customers` | 2 | compact | — |
| `olist.raw.products` | 2 | compact | — |
| `olist.raw.sellers` | 2 | compact | — |
| `olist.raw.geolocation` | 2 | compact | — |
| `olist.raw.category_translation` | 1 | compact | — |
| `*.dlq` (9 tópicos) | 1 | delete | 30 dias |

Tópicos transacionais usam `cleanup.policy=delete` (retenção por tempo). Dimensões usam `compact` (mantém último valor por chave — semântica de upsert).

### Garantias do produtor

- `enable.idempotence=True` — sem duplicatas em retries de rede
- Transações e checkpoints em `olist.producer.checkpoints` evitam republicar lotes confirmados; arquivos alterados ou históricos sem checkpoint são recusados.
- Consumidores devem usar `read_committed`; duplicatas anteriores e reprocessamentos sem checkpoints exigem reconciliação manual (veja `docs/operacao.md`).
- `acks=all` — confirmação de todos os ISRs
- `compression.type=zstd` — ~40-60% menor que sem compressão
- DLQ automático para registros com chave ausente ou falha de serialização

---

## Spark Connect

O Spark Connect expõe um servidor gRPC na porta `15002`. O Airflow worker e os scripts Python se conectam via `SparkSession.builder.remote("sc://spark-connect:15002")` — sem JVM local, sem `SPARK_HOME`.

### Pacotes carregados no servidor

| Pacote | Versão | Uso |
|--------|--------|-----|
| `spark-sql-kafka-0-10` | 4.0.1 | Leitura de tópicos Kafka |
| `spark-avro` | 4.0.1 | Deserialização Avro (`from_avro`) |
| `iceberg-spark-runtime-4.0` | 1.12.0 | Escrita em tabelas Iceberg |
| `hadoop-aws` | 3.3.6 | Acesso S3A ao MinIO |
| `aws-java-sdk-bundle` | 1.12.262 | Credenciais AWS/MinIO |

### Deserialização Avro (wire format Confluent)

```
Bytes Kafka value: [0x00 | schema_id (4 bytes) | avro binary payload]
                    ↑ magic byte Confluent

Spark SQL: substring(value, 6)  ← descarta os 5 bytes de prefixo (índice base 1)
           from_avro(...)        ← deserializa o payload puro
```

---

## MinIO

O MinIO é construído localmente via Dockerfile baseado em `alpine:3.20` com `apk add minio` e `apk add minio-client`. Isso evita dependência de imagens do Docker Hub (`minio/minio`, `minio/mc`) que podem ter restrições de acesso.

O `minio-client` cria os buckets `spark-demo` e `warehouse` na inicialização usando o binário `mcli` (nome do binário no Alpine, diferente do `mc` usado em outras distribuições).

---

## dbt

### Modelos

```
staging/ (Silver — views, sem materialização física)
├── stg_orders.sql          ← dedup por kafka_offset, cast de timestamps
├── stg_customers.sql       ← dedup por customer_unique_id
├── stg_order_items.sql     ← dedup por (order_id, order_item_id), cast decimal
├── stg_order_payments.sql  ← dedup por (order_id, payment_sequential)
├── stg_products.sql        ← join com tradução de categorias
└── stg_sellers.sql         ← normalização de cidade/estado

marts/ (Gold — incremental merge, Iceberg particionado)
├── fct_orders.sql          ← fato de pedidos com métricas de pagamento e itens
├── dim_customers.sql       ← dimensão de clientes com LTV e recência
└── dim_sellers.sql         ← dimensão de vendedores com métricas de performance
```

### Variável `pipeline`

Todos os modelos staging suportam dois modos via variável dbt:

```bash
# Modo streaming (padrão) — lê das tabelas Bronze Iceberg
dbt run --vars 'pipeline: streaming'

# Modo batch — lê direto dos CSVs ingeridos via Spark batch
dbt run --vars 'pipeline: batch'
```

### Estratégia incremental (marts)

Os marts usam `incremental_strategy=merge` com `unique_key`. `fct_orders` recalcula os pedidos para incorporar itens e pagamentos tardios.

Os `post_hook` dos marts executam `OPTIMIZE` para compactar arquivos pequenos. A expiração de snapshots não é executada automaticamente.

---

## Dependências Python

### `requirements.txt` (airflow-worker)

| Pacote | Versão mínima | Motivo |
|--------|--------------|--------|
| `pyspark` | 4.0.0 | Cliente Spark Connect (gRPC) |
| `pyarrow` | 10.0.0 | Serialização Arrow para Spark Connect |
| `pandas` | 2.0.0 | Leitura de CSVs em chunks no produtor |
| `numpy` | 1.26.0 | Dependência transitiva de pandas/pyarrow |
| `grpcio` | 1.74.0 | Transporte gRPC do Spark Connect |
| `grpcio-status` | 1.74.0 | Status codes gRPC |
| `protobuf` | 4.25.0 | Serialização de mensagens gRPC |
| `confluent-kafka` | 2.3.0 | Produtor Kafka com suporte a Schema Registry |
| `fastavro` | 1.9.0 | Dependência do `confluent-kafka[avro]` para serialização Avro |
| `dbt-trino` | 1.8.0 | Adaptador dbt para Trino |
| `apache-airflow-providers-fab` | — | Autenticação FAB no Airflow 3.x |
| `apache-airflow-providers-celery` | 3.0.0 | CeleryExecutor no Airflow 3.x |
| ~~`apache-airflow-providers-apache-spark`~~ | — | **Não usar** — instala `pyspark-client` que conflita com `pyspark==4.0.0` |
| `python-dotenv` | 1.1.1 | Carregamento de `.env` nos scripts standalone |
| `requests` | 2.31.0 | Busca de schemas no Schema Registry via HTTP |

> **Nota:** `fastavro` não é instalado automaticamente com `confluent-kafka` — deve ser declarado explicitamente. Sua ausência causa `ModuleNotFoundError` apenas em runtime, quando o Schema Registry Avro serializer é instanciado.

---

## Variáveis de Ambiente

| Variável | Padrão | Descrição |
|----------|--------|-----------|
| `SPARK_CONNECT_URL` | `sc://spark-connect:15002` | Endpoint gRPC do Spark Connect |
| `KAFKA_BROKERS` | `kafka:9093` | Bootstrap servers (interno Docker) |
| `KAFKA_SCHEMA_REGISTRY` | `http://schema-registry:8081` | URL do Schema Registry |
| `MINIO_ACCESS_KEY` | `minioadmin` | Credencial MinIO |
| `MINIO_SECRET_KEY` | `minioadmin` | Credencial MinIO |
| `MINIO_ENDPOINT` | `http://minio:9000` | Endpoint S3 do MinIO |
| `TRINO_HOST` | `trino` | Host do Trino |
| `TRINO_PORT` | `8080` | Porta do Trino (mapeada para `8083` no host) |
| `DATA_DIR` | `/opt/airflow/work-dir/data` | Caminho dos CSVs no container |
| `DBT_PROJECT_DIR` | `/opt/airflow/dbt_olist` | Diretório do projeto dbt |
| `DBT_PROFILES_DIR` | `/opt/airflow/dbt_olist` | Diretório do profiles.yml |

---

## Comandos Úteis

```bash
# Stack
make start              # build + up
make down               # para os containers
make down-volumes       # para e remove volumes (reset completo)
make logs               # tail de todos os logs
make ps                 # status dos containers

# Rebuild seletivo
make rebuild-spark      # reconstrói e reinicia spark-connect
make rebuild-worker     # reconstrói e reinicia airflow-worker
make rebuild-hive       # reconstrói e reinicia hive-metastore

# Kafka
make kafka-topics       # cria tópicos + registra schemas
make kafka-produce      # produz CSVs para o Kafka

# dbt
make dbt-run            # executa todos os modelos
make dbt-test           # executa todos os testes
make dbt-docs           # gera documentação dbt
```

---

## Dataset Olist

9 arquivos CSV do [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce):

| Arquivo | Registros aprox. | Chave |
|---------|-----------------|-------|
| `olist_orders_dataset.csv` | 99.441 | `order_id` |
| `olist_order_items_dataset.csv` | 112.650 | `order_id` |
| `olist_order_payments_dataset.csv` | 103.886 | `order_id` |
| `olist_order_reviews_dataset.csv` | 99.224 | `review_id` |
| `olist_customers_dataset.csv` | 99.441 | `customer_id` |
| `olist_products_dataset.csv` | 32.951 | `product_id` |
| `olist_sellers_dataset.csv` | 3.095 | `seller_id` |
| `olist_geolocation_dataset.csv` | 1.000.163 | `geolocation_zip_code_prefix` |
| `product_category_name_translation.csv` | 71 | `product_category_name` |

---

## Problemas Conhecidos e Soluções

| Problema | Causa | Solução |
|----------|-------|---------|
| `ModuleNotFoundError: No module named 'fastavro'` | `fastavro` não é instalado automaticamente com `confluent-kafka` | Declarar `fastavro>=1.9.0` explicitamente no `requirements.txt` |
| `ImportError: cannot import name 'days_ago'` | `days_ago` foi removido no Airflow 3.x | Usar `datetime(2025, 1, 1)` diretamente no `start_date` |
| `pull access denied for minio/minio` ou `minio/mc` | Imagens do Docker Hub com restrição de acesso | Usar `build: ./minio-server` e `build: ./minio-client` com `alpine:3.20 + apk` |
| DAG com erro de parse no scheduler | Imports de `pyspark` ou conexões de rede no topo do módulo | Mover todos os imports pesados para dentro do corpo das funções `@task` |
| `ImportError: cannot import name 'SparkExecutorInfo'` | `apache-airflow-providers-apache-spark` instala `pyspark-client` que conflita com `pyspark==4.0.0` | Remover `apache-airflow-providers-apache-spark` do `requirements.txt` — a conexão Spark Connect é feita diretamente via `SparkSession.builder.remote()`, sem necessidade do provider |
| `set_compatibility` mascarando erro de `register_schema` | Ambos no mesmo bloco `try/except` | Separar em blocos `try/except` independentes |

---

## Documentação Adicional

- [`docs/arquitetura.md`](docs/arquitetura.md) — fluxo de dados detalhado, decisões de design, esquema por camada, configuração de rede
- [`docs/operacao.md`](docs/operacao.md) — troubleshooting, reset, inspeção de dados via Trino/MinIO/Kafka UI, monitoramento de DLQ
