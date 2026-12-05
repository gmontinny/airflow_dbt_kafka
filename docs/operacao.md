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

**Causa possível:** `CLUSTER_ID` incompatível com os metadados existentes. Investigue os logs e a configuração antes de qualquer recuperação. Não remova volumes como procedimento de diagnóstico: isso pode apagar dados e checkpoints.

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

**Solução:** aumentar memória do Docker Desktop para ≥ 8 GB e verificar os logs do worker e do Spark.

---

## Reset Completo

**Atenção:** este procedimento é destrutivo. Só execute após backup, reconciliação e aprovação de um plano de recuperação; remover volumes ou checkpoints pode causar perda de dados ou duplicação.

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
SHOW TABLES IN iceberg.raw_olist_staging_raw_olist_marts;

# Query na fct_orders
SELECT order_status, COUNT(*), SUM(total_order_value)
FROM iceberg.raw_olist_staging_raw_olist_marts.fct_orders
GROUP BY order_status
ORDER BY 2 DESC;
```

### Via MinIO Console
Acesse http://localhost:9001 (usuário: `minioadmin` / senha: `minioadmin`) para navegar nos arquivos Parquet do warehouse.

---

## Reprocessamento

Os checkpoints estão em `s3a://spark-demo/stream-1/checkpoints`, não em `/tmp`. Removê-los faz o Spark reler os offsets ainda disponíveis no Kafka; manter as tabelas Bronze ao fazê-lo pode duplicar dados. Planeje o reprocessamento e faça backup antes de alterar checkpoints ou tabelas, levando em conta a retenção e compactação dos tópicos.

O produtor mantém o progresso no tópico compactado `olist.producer.checkpoints`: não o apague nem altere sua política de retenção. Cada lote e seu checkpoint são confirmados na mesma transação; consumidores devem usar `read_committed`. O controle identifica o conteúdo completo do arquivo: uma versão alterada é recusada quando há checkpoint anterior. Sem checkpoint, a publicação também é recusada se os tópicos de dados ou DLQ tiverem histórico.

Essa proteção não elimina duplicatas já presentes no Kafka ou na Bronze antes de sua implantação. Antes da primeira execução, avalie e reconcilie os dados existentes; não apague tabelas ou checkpoints sem um plano de recuperação e backup. Restaurar checkpoints antigos, recriar tópicos ou perder o tópico de controle também pode causar duplicação ou perda de dados.

## Registro das alterações — 5 de dezembro de 2026

### Revisão Prata e Ouro

- **Correção do hook da Ouro:** `fct_orders` deixou de executar `expire_snapshots` automaticamente, pois `older_than` não é aceito pelo Trino. `OPTIMIZE` permanece nos três marts. A expiração deve ser planejada separadamente, após definir retenção e avaliar o impacto no histórico; nenhum snapshot foi removido por esta alteração.
- A falha do hook anterior pode ter ocorrido após o `merge`: antes de repetir `dbt_gold`, verifique o estado e as contagens de `fct_orders`; `dim_customers` foi ignorada na tentativa registrada. Não é necessário reiniciar o Compose para aplicar a mudança se os modelos estiverem montados no worker. Não remova volumes ou checkpoints.

- O YAML de `dbt_olist/profiles.yml` passou a citar a expressão da porta, mantendo a conversão para inteiro. `dbt debug` confirmou o perfil e a conexão ao Trino; `dbt compile` compilou os nove modelos em modo streaming.
- `stg_customers` mantém uma linha por `customer_id`, preservando pedidos de uma mesma pessoa com identificadores diferentes. `stg_products` desduplica traduções por categoria normalizada. `dim_customers` agrega todos os identificadores da pessoa e escolhe um registro representativo pelo menor `customer_id`.
- `fct_orders` recalcula todos os pedidos em cada execução incremental para incorporar itens e pagamentos tardios; isso aumenta o custo. O `merge` não remove registros que desaparecerem da origem. `dbt_test` agora falha na DAG quando há erros de qualidade.
- Os nomes atuais dos esquemas usam o prefixo padrão do dbt: `raw_olist_staging_raw_olist_staging` e `raw_olist_staging_raw_olist_marts`. Eles foram preservados para não migrar ou duplicar tabelas existentes. A Bronze permanece em `raw_olist_staging`.
- Os testes locais dos modelos usam SQLite e não substituem a execução real no Trino. Faça validação controlada, incluindo duas execuções e reconciliação de contagens, antes de confiar nos resultados. Os hooks de otimização da Ouro alteram arquivos das tabelas.

- **Bronze:** a DAG passou a chamar a implementação compartilhada de `src/stream_kafka_to_bronze.py`, em modo `availableNow`, aguardando os streams e propagando falhas. Os checkpoints continuam no armazenamento S3A; a execução completa da DAG não foi validada.
- **Produtor:** a publicação usa transações Kafka e checkpoints por arquivo e conteúdo; lotes confirmados não devem ser republicados nas condições descritas em Reprocessamento. Linhas iguais legítimas são preservadas. A proteção não cobre produtores externos concorrentes nem substitui a reconciliação do histórico. Não houve teste com broker real.
- **Hive Metastore:** a imagem usa as bibliotecas S3A compatíveis com o Hadoop incluído. O script `hive-metastore/start-metastore.sh` valida o esquema existente e inicializa apenas quando não encontra tabelas no esquema público do banco. O serviço foi verificado saudável após reinicialização e o Trino consultou os esquemas; a inicialização com banco vazio não foi testada.
- **Catálogo Spark:** `spark.sql.catalogImplementation=hive` foi adicionado a `spark-connect/conf/spark-defaults.conf`. Antes da correção, o catálogo em memória do Spark via `raw_olist_staging`, mas o Hive não, causando `InvalidObjectException` ao criar `bronze_orders`. O teste de configuração passou, mas a criação da tabela Bronze e a DAG completa ainda não foram validadas.
- **Dependências e testes:** a importação PySpark usada pela DAG funcionou no `airflow-worker` verificado, mas o erro anterior de importação não foi reproduzido nem comprovadamente corrigido em outros contêineres. Na última execução da suíte completa, 12 testes do produtor falharam por usar uma assinatura antiga de `produce_file`; eles ainda precisam ser atualizados e executados novamente.

### Aplicar a configuração do catálogo Spark

A imagem Spark foi reconstruída, mas o contêiner precisa ser recriado para carregar a configuração. Em uma janela segura, após confirmar que não há tarefas Spark em execução:

```bash
docker compose -f docker-compose-airflow.yml up -d --build --no-deps --force-recreate spark-connect
docker compose -f docker-compose-airflow.yml ps spark-connect
docker compose -f docker-compose-airflow.yml logs --tail=100 spark-connect
```

Não remova volumes, tabelas ou checkpoints. Depois, valide a criação da Bronze e a visibilidade no Trino em execução controlada, respeitando a reconciliação do histórico antes de republicar dados. Reiniciar o contêiner não resolve automaticamente as duplicatas existentes.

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
