# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_gold_municipios · da Silver para as respostas de negócio
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `ibge.silver.municipios` |
# MAGIC | **Sai** | `ibge.gold.municipios_por_uf_regiao` e `ibge.gold.municipios_por_mesorregiao` |
# MAGIC | **Regra** | `CREATE OR REPLACE TABLE` com `COMMENT` e conferência de soma contra a Silver |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ibge;
# MAGIC CREATE SCHEMA  IF NOT EXISTS ibge.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Pergunta 1: Quantos municípios existem por Grande Região e UF, e qual o peso percentual de cada UF na região?

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ibge.gold.municipios_por_uf_regiao
# MAGIC COMMENT 'Distribuição de municípios por Grande Região e UF. Origem: ibge.silver.municipios'
# MAGIC AS
# MAGIC SELECT regiao_nome,
# MAGIC        uf_sigla,
# MAGIC        uf_nome,
# MAGIC        count(*) AS total_municipios,
# MAGIC        round(100.0 * count(*) / sum(count(*)) OVER (PARTITION BY regiao_nome), 2) AS pct_na_regiao
# MAGIC FROM ibge.silver.municipios
# MAGIC GROUP BY regiao_nome, uf_sigla, uf_nome
# MAGIC ORDER BY regiao_nome, total_municipios DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ibge.gold.municipios_por_uf_regiao

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Pergunta 2: Quantos municípios e microrregiões existem por mesorregião em cada UF?

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ibge.gold.municipios_por_mesorregiao
# MAGIC COMMENT 'Total de municípios e microrregiões distintas por UF e mesorregião. Origem: ibge.silver.municipios'
# MAGIC AS
# MAGIC SELECT uf_sigla,
# MAGIC        mesorregiao_nome,
# MAGIC        count(*) AS total_municipios,
# MAGIC        count(DISTINCT microrregiao_id) AS total_microrregioes,
# MAGIC        count_if(_dq_alerta IS NOT NULL) AS com_alerta_dq
# MAGIC FROM ibge.silver.municipios
# MAGIC GROUP BY uf_sigla, mesorregiao_nome
# MAGIC ORDER BY uf_sigla, total_municipios DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM ibge.gold.municipios_por_mesorregiao

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Conferência: soma das tabelas Gold contra a Silver

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'silver.municipios' AS camada, count(*) AS total_registros
# MAGIC FROM ibge.silver.municipios
# MAGIC UNION ALL
# MAGIC SELECT 'gold.municipios_por_uf_regiao' AS camada, sum(total_municipios) AS total_registros
# MAGIC FROM ibge.gold.municipios_por_uf_regiao
# MAGIC UNION ALL
# MAGIC SELECT 'gold.municipios_por_mesorregiao' AS camada, sum(total_municipios) AS total_registros
# MAGIC FROM ibge.gold.municipios_por_mesorregiao;