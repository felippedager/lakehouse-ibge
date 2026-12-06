# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01_bronze_ingestao · Municípios do IBGE da API até a Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `uf` (ex: `SP`, `MG`, `RJ`, `BA`, `PR`, `RS`) · `extrair` (`sim` ou `nao`) |
# MAGIC | **Entra** | API de Localidades do IBGE (`/api/v1/localidades/estados/{uf}/municipios`) |
# MAGIC | **Sai** | `/Volumes/ibge/bronze/landing/municipios/uf=<UF>/municipios.json` e `ibge.bronze.municipios_<uf>_raw` |
# MAGIC | **Memória** | `/Volumes/ibge/bronze/checkpoints/municipios/<uf>` (um checkpoint por fatia) |
# MAGIC | **Regra** | **Um notebook de Bronze para todas as fatias.** A landing, o checkpoint e a tabela saem do parâmetro `uf`. |

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ibge;
# MAGIC CREATE SCHEMA  IF NOT EXISTS ibge.bronze;
# MAGIC CREATE SCHEMA  IF NOT EXISTS ibge.silver;
# MAGIC CREATE SCHEMA  IF NOT EXISTS ibge.gold;
# MAGIC CREATE VOLUME  IF NOT EXISTS ibge.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS ibge.bronze.checkpoints;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Parâmetros e caminhos derivados
# MAGIC Ninguém escolhe caminho de landing ou nome de tabela à mão: tudo deriva de `uf`.

# COMMAND ----------

import json
import os
import time

import requests
from pyspark.sql import functions as F

UFS_DISPONIVEIS = ["SP", "MG", "RJ", "BA", "PR", "RS", "SC", "CE", "PE", "GO"]

dbutils.widgets.dropdown("uf", "SP", UFS_DISPONIVEIS)
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

UF      = dbutils.widgets.get("uf").strip().upper()
EXTRAIR = dbutils.widgets.get("extrair") == "sim"

URL_API = f"https://servicodados.ibge.gov.br/api/v1/localidades/estados/{UF}/municipios"
LANDING = f"/Volumes/ibge/bronze/landing/municipios/uf={UF}"
CKPT    = f"/Volumes/ibge/bronze/checkpoints/municipios/{UF.lower()}"
TABELA  = f"ibge.bronze.municipios_{UF.lower()}_raw"

print(f"uf={UF}  extrair={EXTRAIR}")
print(f"  API     : {URL_API}")
print(f"  Landing : {LANDING}/")
print(f"  Ckpt    : {CKPT}")
print(f"  Tabela  : {TABELA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Extração: API → Landing (com conferência de contagem)
# MAGIC Consulta a API do IBGE para a UF selecionada, grava o JSON no Volume e confere a contagem de registros
# MAGIC gravados contra o total retornado pela API.

# COMMAND ----------

def chamar_api(url, tentativas=5):
    for i in range(tentativas):
        r = requests.get(url, timeout=60)
        if r.status_code == 429 or r.status_code >= 500:
            espera = 2 ** i
            print(f"  HTTP {r.status_code} em {url}, tentando novamente em {espera}s...")
            time.sleep(espera)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"Falha após {tentativas} tentativas em {url}")


if EXTRAIR:
    os.makedirs(LANDING, exist_ok=True)

    dados = chamar_api(URL_API)
    total_api = len(dados)
    caminho = f"{LANDING}/municipios.json"

    with open(caminho, "w", encoding="utf-8") as f:
        json.dump(dados, f, ensure_ascii=False)

    with open(caminho, "r", encoding="utf-8") as f:
        total_gravado = len(json.load(f))

    print(f"Conferência Landing vs API ({UF}):")
    print(f"  Retornado pela API : {total_api}")
    print(f"  Gravado na Landing : {total_gravado}")
    assert total_gravado == total_api and total_api > 0, (
        f"Divergência na extração para {UF}: API={total_api}, gravado={total_gravado}"
    )
    print(f"  Arquivo            : {caminho}")
    print("  Status: OK (contagem idêntica)")
else:
    print("Extração pulada (extrair=nao). Lendo arquivos já existentes na Landing.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Ingestão: Landing → Bronze (Auto Loader)
# MAGIC Lê o JSON da Landing de forma incremental com `cloudFiles` e grava na tabela Bronze
# MAGIC com metadados de rastreabilidade (`_arquivo_origem`, `_ingerido_em`, `_uf_param`).

# COMMAND ----------

df_bronze = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", "true")
    .option("cloudFiles.schemaLocation", f"{CKPT}/schema")
    .load(LANDING)
    .withColumn("_arquivo_origem", F.col("_metadata.file_path"))
    .withColumn("_ingerido_em", F.current_timestamp())
    .withColumn("_uf_param", F.lit(UF))
)

query = (
    df_bronze.writeStream
    .option("checkpointLocation", f"{CKPT}/data")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TABELA)
)
query.awaitTermination()

contagem_bronze = spark.table(TABELA).count()
print(f"Tabela {TABELA} atualizada. Total de linhas na Bronze: {contagem_bronze}")