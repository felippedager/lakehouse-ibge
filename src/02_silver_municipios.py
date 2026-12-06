# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver_municipios · da Bronze para a Silver com contrato, DQ e MERGE idempotente
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `uf` (mesma fatia usada na Bronze) |
# MAGIC | **Entra** | `ibge.bronze.municipios_<uf>_raw` |
# MAGIC | **Sai** | `ibge.silver.municipios` (1 linha por município, `id` único) |
# MAGIC | **Chave** | `id` |
# MAGIC | **Versão** | `_hash_conteudo` (SHA-256 dos atributos de negócio; segundo `MERGE` mexe em **0 linhas**) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0 · Contrato explícito da Silver
# MAGIC Schema explícito com `COMMENT` em todas as colunas, `PRIMARY KEY` informativa e `delta.enableChangeDataFeed = true`.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ibge;
# MAGIC CREATE SCHEMA  IF NOT EXISTS ibge.silver;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS ibge.silver.municipios (
# MAGIC   id                    INT       NOT NULL COMMENT 'Código IBGE oficial do município (7 dígitos)',
# MAGIC   nome                  STRING    NOT NULL COMMENT 'Nome oficial do município',
# MAGIC   microrregiao_id       INT       COMMENT 'Código da microrregião geográfica',
# MAGIC   microrregiao_nome     STRING    COMMENT 'Nome da microrregião geográfica',
# MAGIC   mesorregiao_id        INT       COMMENT 'Código da mesorregião geográfica',
# MAGIC   mesorregiao_nome      STRING    COMMENT 'Nome da mesorregião geográfica',
# MAGIC   regiao_imediata_id    INT       COMMENT 'Código da região geográfica imediata',
# MAGIC   regiao_imediata_nome  STRING    COMMENT 'Nome da região geográfica imediata',
# MAGIC   uf_sigla              STRING    NOT NULL COMMENT 'Sigla da Unidade da Federação (ex: SP, MG)',
# MAGIC   uf_nome               STRING    COMMENT 'Nome completo da Unidade da Federação',
# MAGIC   regiao_nome           STRING    COMMENT 'Nome da Grande Região (Norte, Nordeste, Sudeste, Sul, Centro-Oeste)',
# MAGIC   _dq_alerta            STRING    COMMENT 'Nulo se passou em todas as regras de DQ; caso contrário, lista os alertas',
# MAGIC   _hash_conteudo        STRING    NOT NULL COMMENT 'SHA-256 dos campos de negócio usado como critério de versão no MERGE',
# MAGIC   _arquivo_origem       STRING    COMMENT 'Arquivo JSON da landing de onde veio esta versão',
# MAGIC   _atualizado_na_silver TIMESTAMP COMMENT 'Timestamp da gravação na Silver',
# MAGIC   CONSTRAINT municipios_pk PRIMARY KEY (id)
# MAGIC )
# MAGIC COMMENT 'Municípios brasileiros consolidados da API de Localidades do IBGE. Grão: 1 linha por id.'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

UFS_DISPONIVEIS = ["SP", "MG", "RJ", "BA", "PR", "RS", "SC", "CE", "PE", "GO"]
dbutils.widgets.dropdown("uf", "SP", UFS_DISPONIVEIS)

UF     = dbutils.widgets.get("uf").strip().upper()
BRONZE = f"ibge.bronze.municipios_{UF.lower()}_raw"
SILVER = "ibge.silver.municipios"

print(f"Processando {BRONZE} -> {SILVER}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Normalização, tipos e decisão de escopo
# MAGIC **Decisão de escopo:** mantemos **todos** os municípios retornados pela API do IBGE para a UF selecionada,
# MAGIC preservando a hierarquia territorial completa (microrregião, mesorregião, região imediata, UF e grande região).

# COMMAND ----------

df_raw = spark.table(BRONZE)
total_bronze = df_raw.count()

# Auto Loader sem inferColumnTypes grava objetos JSON aninhados como STRING.
# Usamos get_json_object quando for STRING, ou acesso direto quando for STRUCT.
if dict(df_raw.dtypes).get("microrregiao") == "string":
    micro_id        = F.get_json_object("microrregiao", "$.id")
    micro_nome      = F.get_json_object("microrregiao", "$.nome")
    meso_id         = F.get_json_object("microrregiao", "$.mesorregiao.id")
    meso_nome       = F.get_json_object("microrregiao", "$.mesorregiao.nome")
    reg_imed_id     = F.get_json_object("`regiao-imediata`", "$.id")
    reg_imed_nome   = F.get_json_object("`regiao-imediata`", "$.nome")
    uf_sigla        = F.get_json_object("microrregiao", "$.mesorregiao.UF.sigla")
    uf_nome         = F.get_json_object("microrregiao", "$.mesorregiao.UF.nome")
    regiao_nome     = F.get_json_object("microrregiao", "$.mesorregiao.UF.regiao.nome")
else:
    micro_id        = F.col("microrregiao.id")
    micro_nome      = F.col("microrregiao.nome")
    meso_id         = F.col("microrregiao.mesorregiao.id")
    meso_nome       = F.col("microrregiao.mesorregiao.nome")
    reg_imed_id     = F.col("`regiao-imediata`.id")
    reg_imed_nome   = F.col("`regiao-imediata`.nome")
    uf_sigla        = F.col("microrregiao.mesorregiao.UF.sigla")
    uf_nome         = F.col("microrregiao.mesorregiao.UF.nome")
    regiao_nome     = F.col("microrregiao.mesorregiao.UF.regiao.nome")

df_norm = (
    df_raw
    .select(
        F.col("id").cast("int").alias("id"),
        F.trim(F.col("nome")).alias("nome"),
        micro_id.cast("int").alias("microrregiao_id"),
        F.trim(micro_nome).alias("microrregiao_nome"),
        meso_id.cast("int").alias("mesorregiao_id"),
        F.trim(meso_nome).alias("mesorregiao_nome"),
        reg_imed_id.cast("int").alias("regiao_imediata_id"),
        F.trim(reg_imed_nome).alias("regiao_imediata_nome"),
        F.upper(F.trim(uf_sigla)).alias("uf_sigla"),
        F.trim(uf_nome).alias("uf_nome"),
        F.trim(regiao_nome).alias("regiao_nome"),
        F.col("_arquivo_origem"),
        F.col("_ingerido_em"),
    )
)

# Deduplicação por id caso a Bronze tenha recebido o mesmo arquivo mais de uma vez
janela = Window.partitionBy("id").orderBy(F.col("_ingerido_em").desc())
df_dedup = (
    df_norm
    .withColumn("_rn", F.row_number().over(janela))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_ingerido_em")
)

total_dedup = df_dedup.count()
print(f"Contagem de escopo ({UF}): Bronze={total_bronze} | Após deduplicação por id={total_dedup}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Data Quality na Silver (3 regras baseadas nos dados)
# MAGIC
# MAGIC | Regra | Condição | Ação decidida |
# MAGIC |---|---|---|
# MAGIC | **DQ1 · Chave e nome íntegros** | `id IS NOT NULL` e `nome IS NOT NULL` | **Falha o Job** (`raise ValueError`) se houver qualquer violação |
# MAGIC | **DQ2 · Código IBGE válido** | `id` entre `1100000` e `5399999` (padrão de 7 dígitos do IBGE) | **Marca** em `_dq_alerta` se fora do intervalo (mantém a linha) |
# MAGIC | **DQ3 · UF consistente** | `uf_sigla` igual ao parâmetro `UF` e com 2 caracteres | **Marca** em `_dq_alerta` se inconsistente (mantém a linha) |

# COMMAND ----------

# DQ1: Chave e nome não nulos
violacoes_dq1 = df_dedup.filter(F.col("id").isNull() | F.col("nome").isNull()).count()
print(f"DQ1 (id ou nome nulo): {violacoes_dq1} linha(s) violando")
if violacoes_dq1 > 0:
    raise ValueError(f"DQ1 falhou: {violacoes_dq1} registro(s) com id ou nome nulo em {BRONZE}")

# DQ2: Código IBGE de 7 dígitos (1100000 a 5399999)
cond_id_invalido = (F.col("id") < 1100000) | (F.col("id") > 5399999)
violacoes_dq2 = df_dedup.filter(cond_id_invalido).count()
print(f"DQ2 (id fora de [1100000, 5399999]): {violacoes_dq2} linha(s) violando -> serão marcadas em _dq_alerta")

# DQ3: UF consistente com a fatia
cond_uf_invalida = F.col("uf_sigla").isNull() | (F.col("uf_sigla") != F.lit(UF))
violacoes_dq3 = df_dedup.filter(cond_uf_invalida).count()
print(f"DQ3 (uf_sigla diferente de {UF}): {violacoes_dq3} linha(s) violando -> serão marcadas em _dq_alerta")

df_dq = (
    df_dedup
    .withColumn("_alerta_id", F.when(cond_id_invalido, F.lit("CODIGO_IBGE_FORA_FAIXA")))
    .withColumn("_alerta_uf", F.when(cond_uf_invalida, F.lit("UF_INCONSISTENTE")))
    .withColumn("_dq_alerta", F.concat_ws("; ", F.col("_alerta_id"), F.col("_alerta_uf")))
    .withColumn(
        "_dq_alerta",
        F.when(F.col("_dq_alerta") == "", F.lit(None).cast("string")).otherwise(F.col("_dq_alerta"))
    )
    .drop("_alerta_id", "_alerta_uf")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · MERGE por `id` com condição de versão (`_hash_conteudo`)
# MAGIC Como a API de Localidades do IBGE não expõe `updated_at`, calculamos `_hash_conteudo` (SHA-256) sobre os atributos de negócio.
# MAGIC - Se o `id` não existe na Silver: **INSERT**.
# MAGIC - Se o `id` existe e `_hash_conteudo` mudou: **UPDATE**.
# MAGIC - Se o `id` existe e `_hash_conteudo` é igual: **ignorado** (o 2º `MERGE` mexe em **0 linhas**).

# COMMAND ----------

colunas_negocio = [
    "nome", "microrregiao_id", "microrregiao_nome",
    "mesorregiao_id", "mesorregiao_nome",
    "regiao_imediata_id", "regiao_imediata_nome",
    "uf_sigla", "uf_nome", "regiao_nome", "_dq_alerta"
]

df_pronto = (
    df_dq
    .withColumn(
        "_hash_conteudo",
        F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in colunas_negocio]), 256)
    )
    .withColumn("_atualizado_na_silver", F.current_timestamp())
)

silver_delta = DeltaTable.forName(spark, SILVER)

(
    silver_delta.alias("t")
    .merge(df_pronto.alias("s"), "t.id = s.id")
    .whenMatchedUpdateAll(condition="t._hash_conteudo <> s._hash_conteudo")
    .whenNotMatchedInsertAll()
    .execute()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência do último MERGE (0 linhas na 2ª execução)

# COMMAND ----------

spark.sql(f"DESCRIBE HISTORY {SILVER} LIMIT 3").select(
    "version", "timestamp", "operation",
    "operationMetrics.numTargetRowsInserted",
    "operationMetrics.numTargetRowsUpdated",
    "operationMetrics.numTargetRowsDeleted"
).show(truncate=False)