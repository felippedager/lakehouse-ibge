# Lakehouse IBGE · Municípios (API até a Gold)

Projeto completo de Engenharia de Dados no **Databricks (Unity Catalog)** da extração da API até a camada Gold, seguindo a arquitetura Medalhão.

## Escolha da API

- **Fonte:** [API de Localidades do IBGE](https://servicodados.ibge.gov.br/api/v1/localidades/estados/SP/municipios)
- **Formato:** JSON, gratuita, sem autenticação e sem bloqueio de Cloudflare.
- **Volume:** dezenas a centenas de registros por UF (~5.570 municípios no Brasil todo), adequado para a cota diária do Databricks Free Edition.
- **Fatiamento natural:** parâmetro `uf` (`SP`, `MG`, `RJ`, `BA`, `PR`, `RS`, etc.), usado como widget na Bronze.
- **Chave e versão no MERGE:**
  - **Chave (`id`):** Código oficial do município no IBGE (7 dígitos, `INT`).
  - **Critério de versão (`_hash_conteudo`):** Como a API de Localidades do IBGE não expõe um campo `updated_at`, calculamos um hash **SHA-256** (`_hash_conteudo`) sobre todos os atributos de negócio na Silver. No `MERGE`, a atualização só ocorre quando `target._hash_conteudo <> source._hash_conteudo`. Assim, ao reprocessar a mesma fatia sem alterações na origem, o segundo `MERGE` mexe em **0 linhas**.

## Estrutura do Projeto

- [`01_bronze_ingestao.py`](01_bronze_ingestao.py): Cria o catálogo `ibge`, schemas (`bronze`, `silver`, `gold`) e volumes (`landing`, `checkpoints`). Extrai o JSON por `uf`, confere a contagem contra o total retornado pela API e ingere na Bronze via Auto Loader (`cloudFiles`).
- [`02_silver_municipios.py`](02_silver_municipios.py): Cria a tabela `ibge.silver.municipios` com contrato explícito (`COMMENT` em todas as colunas), aplica 3 regras de Data Quality (DQ1: chave/nome não nulos; DQ2: código IBGE na faixa oficial; DQ3: `uf_sigla` consistente com a fatia) e executa `MERGE` idempotente por `id` + `_hash_conteudo`.
- [`03_gold_municipios.py`](03_gold_municipios.py): Gera duas tabelas Gold com `CREATE OR REPLACE TABLE` e `COMMENT` (`municipios_por_uf_regiao` e `municipios_por_mesorregiao`) e confere a soma de registros contra a Silver.

## Como executar no Databricks

1. Importe os 3 arquivos `.py` para uma pasta no seu Workspace do Databricks.
2. Execute `01_bronze_ingestao.py` escolhendo a `uf` desejada no widget (ex: `SP`).
3. Execute `02_silver_municipios.py` com a mesma `uf`. Rode uma segunda vez para validar no `DESCRIBE HISTORY` que `numTargetRowsInserted = 0` e `numTargetRowsUpdated = 0`.
4. Execute `03_gold_municipios.py` para gerar as visões analíticas e validar a conferência contra a Silver.
